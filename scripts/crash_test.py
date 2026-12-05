"""Real SIGKILL / recovery demonstration for the append-only block volume.

Flow per cycle::

  1. A fresh volume is created and every block is populated (real
     ``seg-*.blk`` files + mapping directory + ``gc/gc-checkpoint.log``).
  2. ``crash_worker.py`` is spawned as a separate process: one writer thread
     runs a long ordered overwrite stream while the in-process GC thread
     reclaims segments.
  3. The driver watches the completed-op log, the worker heartbeat and the
     *read-only* scan of the GC checkpoint log.  As soon as a GC_BEGIN..MOVE
     round is observed open (or thresholds are reached), it sends
     ``SIGKILL`` to the worker -- no cleanup, no close.
  4. The driver opens the volume, which runs crash recovery (journal replay,
     break-point reconciliation, unfinished-round sweep).  Every block is
     verified against the done-log oracle with the single in-flight write
     ambiguity that SIGKILL can create modelled explicitly.
  5. A continuation phase (ordered full pass + extra overwrite stream, GC on)
     exercises the recovered volume; then ``gc_drain``, strict oracle
     verification, close and a *second* reopen verify durability.

Output: ``--out`` JSON with ``pass`` and per-cycle detail.  Exit code is 0
only when every cycle is clean and at least one genuine unfinished GC round
was recovered from the kill.

The unittest ``CrashScriptIntegrationTests`` invokes ``--quick``.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import struct
import subprocess
import sys
import time
import traceback
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from blockvolume import codec  # noqa: E402
from blockvolume.config import VolumeConfig  # noqa: E402
from blockvolume.metrics import Metrics  # noqa: E402
from blockvolume.volume import BlockVolume  # noqa: E402
from blockvolume.workload import (  # noqa: E402
    WorkloadSpec,
    generate_bid_stream,
    make_payload,
    payload_op_index,
    run_populate,
    verify_payloads,
)

# Op-index bases keep every phase's encoded op strictly ordered across cycles
# and phases (init ops are 0..K-1).
KILL_BASE = 5_000_000
CONT_BASE = 20_000_000
BASE_STRIDE = 100_000_000


# ----------------------------------------------------------------- log parsing
def parse_done_log(path: Path) -> list[tuple[int, int]]:
    """Tolerant parser for ``"op bid"`` completed-op lines (tail may be torn)."""
    entries: list[tuple[int, int]] = []
    try:
        text = Path(path).read_text(errors="replace")
    except OSError:
        return entries
    for line in text.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        try:
            op, bid = int(parts[0]), int(parts[1])
        except ValueError:
            continue
        entries.append((op, bid))
    return entries


def count_newlines(path: Path) -> int:
    try:
        with open(path, "rb") as fh:
            return fh.read().count(b"\n")
    except OSError:
        return 0


def read_status(path: Path) -> dict:
    try:
        return json.loads(Path(path).read_text())
    except (OSError, ValueError):
        return {}


def scan_gc_journal_readonly(path: Path) -> dict[int, dict]:
    """Parse checkpoint frames without mutating/truncating the live log.

    Returns ``gc_id -> {seg, moves, done}``; stops at the first torn frame.
    """
    info: dict[int, dict] = {}
    try:
        data = Path(path).read_bytes()
    except OSError:
        return info
    pos, size = 0, len(data)
    while pos + codec.FRAME_HDR_SIZE <= size:
        head = data[pos:pos + codec.FRAME_HDR_SIZE]
        try:
            kind, length, _fcrc, _h = codec.decode_frame_header(head)
        except ValueError:
            break
        if length > (1 << 20) or pos + codec.FRAME_HDR_SIZE + length > size:
            break
        payload = data[pos + codec.FRAME_HDR_SIZE:
                       pos + codec.FRAME_HDR_SIZE + length]
        if codec.crc32(head[:12] + payload) != _fcrc:
            break
        try:
            if kind == codec.GC_BEGIN and len(payload) >= 20:
                gid, seg, _epoch = struct.unpack_from("<QIQ", payload, 0)
                info[gid] = {"seg": seg, "moves": 0, "done": False}
            elif kind == codec.GC_MOVE and len(payload) >= 56:
                gid = struct.unpack_from("<Q", payload, 0)[0]
                rec = info.get(gid)
                if rec is None:
                    old_seg = struct.unpack_from("<I", payload, 16)[0]
                    info[gid] = {"seg": old_seg, "moves": 1, "done": False}
                else:
                    rec["moves"] += 1
            elif kind == codec.GC_DONE and len(payload) >= 12:
                gid = struct.unpack_from("<Q", payload, 0)[0]
                if gid in info:
                    info[gid]["done"] = True
        except struct.error:
            break
        pos += codec.FRAME_HDR_SIZE + length
    return info


def open_rounds(info: dict[int, dict]) -> list[dict]:
    return [{"gc_id": g, **r} for g, r in info.items()
            if not r["done"] and r["moves"] > 0]


# ----------------------------------------------------------------- oracles
def merge_log_max(*paths: Path) -> dict[int, int]:
    latest: dict[int, int] = {}
    for p in paths:
        for op, bid in parse_done_log(p):
            if bid not in latest or op > latest[bid]:
                latest[bid] = op
    return latest


def verify_after_kill(vol: BlockVolume, k: int, bs: int,
                      complete_logs: list[Path], current_log: Path,
                      current_base: int) -> dict:
    """Exact-ish oracle that models the single in-flight write at SIGKILL.

    Every line in ``current_log`` records a write that already returned; a
    SIGKILL can only leave the *next* iteration's commit unlogged (the worker
    is single-threaded and logs after each write).  For each block the served
    payload must therefore be either the max logged op, or exactly the next
    sequential op ``base + N`` (N = parsed lines) with matching bytes.
    Anything older than a logged op is a lost acknowledged update.
    """
    logged_max = merge_log_max(*complete_logs, current_log)
    cur_entries = parse_done_log(current_log)
    gap_op = current_base + len(cur_entries)

    hard: list[dict] = []
    gap_committed: list[int] = []
    checked = 0
    for bid in range(k):
        checked += 1
        try:
            data = vol.read(bid)
            act_op, act_bid = payload_op_index(data)
        except Exception as exc:  # noqa: BLE001
            hard.append({"bid": bid, "problem": f"read_error: {exc!r}"})
            continue
        if act_bid != bid:
            hard.append({"bid": bid, "problem": f"wrong_bid {act_bid}"})
            continue
        try:
            if data != make_payload(act_op, bid, bs):
                hard.append({"bid": bid, "problem": "payload_bytes_mismatch",
                              "act_op": act_op})
                continue
        except Exception as exc:  # noqa: BLE001
            hard.append({"bid": bid, "problem": f"payload_build: {exc!r}"})
            continue
        exp = logged_max.get(bid)
        if exp is not None and act_op == exp:
            continue
        if act_op == gap_op:
            gap_committed.append(bid)
            continue
        hard.append({"bid": bid, "problem": "stale_or_unexpected_op",
                     "logged_max": exp, "act_op": act_op,
                     "gap_op": gap_op})
    return {
        "checked": checked,
        "hard_mismatches": hard,
        "gap_unlogged_committed_bids": gap_committed,
        "gap_op": gap_op,
    }


def continuation_phase(vol: BlockVolume, cont_log: Path, base: int,
                       k: int, bs: int, stream_ops: int, seed: int) -> dict:
    """Ordered full pass over every block, then a deterministic overwrite stream.

    All ops use bases above every kill-phase op and are logged after the write
    returns, so the merged max-op oracle is strictly exact afterwards.
    """
    spec = WorkloadSpec(
        seed=seed, num_blocks=k, overwrite_ops=stream_ops,
        workers=1, distribution="uniform", shard="affinity",
    )
    bids = generate_bid_stream(spec)
    n_pass = 0
    n_stream = 0
    with open(cont_log, "a", buffering=1) as fh:
        for b in range(k):
            op = base + b
            vol.write(b, make_payload(op, b, bs))
            fh.write(f"{op} {b}\n")
            n_pass += 1
        for i, bid in enumerate(bids):
            op = base + k + i
            vol.write(bid, make_payload(op, bid, bs))
            fh.write(f"{op} {bid}\n")
            n_stream += 1
    return {"pass_ops": n_pass, "stream_ops": n_stream}


def artifact_inventory(root: Path) -> dict:
    inv: dict = {"segments": [], "mapping": [], "gc": [], "meta": []}
    total_blk = 0
    for p in sorted((root / "segments").glob("seg-*.blk")):
        inv["segments"].append({"name": p.name, "bytes": p.stat().st_size})
        total_blk += p.stat().st_size
    for sub, key in (("mapping", "mapping"), ("gc", "gc"), ("meta", "meta")):
        d = root / sub
        if d.exists():
            for p in sorted(d.iterdir()):
                if p.is_file():
                    inv[key].append({"name": p.name, "bytes": p.stat().st_size})
    inv["segment_file_count"] = len(inv["segments"])
    inv["segment_bytes_total"] = total_blk
    return inv


# ----------------------------------------------------------------- main driver
def run_cycle(*, cycle: int, root: Path, workdir: Path, k: int,
              cfg: VolumeConfig, quick: bool, policy: str) -> dict:
    done_log = workdir / f"done.c{cycle}.log"
    status_path = workdir / f"status.c{cycle}.json"
    worker_log_path = workdir / f"worker.c{cycle}.log"
    cont_log = workdir / f"cont.c{cycle}.log"
    recovery_dump = workdir / f"recovery.c{cycle}.json"
    gc_journal = root / "gc" / "gc-checkpoint.log"

    op_base = KILL_BASE + cycle * BASE_STRIDE
    cont_base = CONT_BASE + cycle * BASE_STRIDE
    seed = 9001 + cycle * 101

    min_done = 120 if quick else 700
    min_gc_rounds = 1 if quick else 4
    kill_deadline_s = 90.0 if quick else 300.0
    mid_round_wait_s = 8.0 if quick else 25.0
    cont_stream_ops = 1200 if quick else 6000

    for p in (done_log, status_path, cont_log):
        try:
            p.unlink()
        except FileNotFoundError:
            pass

    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
    worker_fh = open(worker_log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, str(REPO_ROOT / "scripts" / "crash_worker.py"),
         "--root", str(root),
         "--num-blocks", str(k),
         "--ops", "2000000",
         "--seed", str(seed),
         "--done", str(done_log),
         "--status", str(status_path),
         "--op-base", str(op_base)],
        stdout=worker_fh, stderr=subprocess.STDOUT, env=env,
        cwd=str(REPO_ROOT),
    )

    detail: dict = {"cycle": cycle, "op_base": op_base, "cont_base": cont_base}
    t_start = time.monotonic()
    trigger = None
    threshold_since = None
    last_status: dict = {}
    try:
        while time.monotonic() - t_start < kill_deadline_s:
            rc = proc.poll()
            if rc is not None:
                worker_fh.close()
                tail = worker_log_path.read_text(errors="replace")[-4000:]
                raise RuntimeError(
                    f"worker exited early with rc={rc}\n--- worker log ---\n{tail}")

            lines = count_newlines(done_log)
            st = read_status(status_path)
            if st:
                last_status = st
            jinfo = scan_gc_journal_readonly(gc_journal)
            open_rounds_now = open_rounds(jinfo)

            if lines >= min_done and st.get("gc_rounds", 0) >= min_gc_rounds:
                if threshold_since is None:
                    threshold_since = time.monotonic()
                    detail["threshold_reached_at_s"] = round(
                        time.monotonic() - t_start, 2)
                if open_rounds_now:
                    trigger = {
                        "reason": "mid_gc_round",
                        "lines": lines,
                        "gc_rounds_status": st.get("gc_rounds"),
                        "open_rounds": open_rounds_now[:3],
                        "elapsed_s": round(time.monotonic() - t_start, 2),
                    }
                    break
                if time.monotonic() - threshold_since > mid_round_wait_s:
                    trigger = {
                        "reason": "threshold_wait_open_timeout",
                        "lines": lines,
                        "gc_rounds_status": st.get("gc_rounds"),
                        "open_rounds_seen": [
                            {"gc_id": g, **r} for g, r in jinfo.items()
                            if not r["done"]][:5],
                        "elapsed_s": round(time.monotonic() - t_start, 2),
                    }
                    break
            elif lines >= min_done * 2 and st.get("gc_rounds", 0) >= 1:
                # Strong progress but the round-count heartbeat is lagging.
                if open_rounds_now:
                    trigger = {
                        "reason": "mid_gc_round_lagging_heartbeat",
                        "lines": lines,
                        "open_rounds": open_rounds_now[:3],
                        "elapsed_s": round(time.monotonic() - t_start, 2),
                    }
                    break
            time.sleep(0.02)
        if trigger is None:
            trigger = {"reason": "deadline",
                       "lines": count_newlines(done_log),
                       "status": last_status,
                       "elapsed_s": round(time.monotonic() - t_start, 2)}

        # ---- the actual kill: SIGKILL, no graceful shutdown ----
        os.kill(proc.pid, signal.SIGKILL)
        proc.wait(timeout=15)
        detail["kill_returncode"] = proc.returncode
        detail["kill_trigger"] = trigger
    finally:
        try:
            worker_fh.close()
        except OSError:
            pass

    time.sleep(0.1)  # let kernel release the dead process's file handles
    entries = parse_done_log(done_log)
    detail["done_lines_final"] = len(entries)
    detail["last_worker_status"] = {
        kk: last_status.get(kk) for kk in
        ("ops_done", "gc_rounds", "gc_moved", "gc_race_skips",
         "stall_events", "stall_ms", "free_total", "registry", "fatal")
    }
    detail["journal_open_after_kill"] = open_rounds(
        scan_gc_journal_readonly(gc_journal))[:5]
    detail["worker_log_tail"] = worker_log_path.read_text(
        errors="replace")[-1500:] if worker_log_path.exists() else ""

    # ---- reopen: recovery runs here ----
    events: list[dict] = []
    rec_metrics = Metrics()
    vol = BlockVolume.open(root, metrics=rec_metrics,
                           event_sink=events.append)
    rec_events = [e for e in events if e.get("event") == "recovery_complete"]
    detail["recovery_events"] = rec_events
    detail["recovery_other_events"] = [
        {k: e.get(k) for k in ("event", "gc_id", "seg", "policy", "error")}
        for e in events if e.get("event") != "recovery_complete"][-20:]
    recovery = rec_events[0] if rec_events else {}
    recovery_dump.write_text(json.dumps(
        {"recovery": recovery, "events_tail": events[-50:]},
        indent=2, default=str))

    complete_before = [workdir / "init.log"] + [
        workdir / f"cont.c{c}.log" for c in range(cycle)]
    after = verify_after_kill(
        vol, k, cfg.block_size, complete_before, done_log, op_base)
    detail["verify_mismatches_after_reopen"] = len(after["hard_mismatches"])
    detail["verify_after_reopen_detail"] = after
    if after["hard_mismatches"]:
        # Keep the volume around only long enough for the report; fail fast.
        rep = vol.verify_all()
        detail["verify_all_after_reopen"] = rep
        vol.close()
        detail["gc_errors"] = list(vol.gc_errors)
        detail["pass"] = False
        return detail

    # ---- continuation on the recovered volume ----
    vol.start_gc()
    cont_info = continuation_phase(
        vol, cont_log, cont_base, k, cfg.block_size,
        stream_ops=cont_stream_ops, seed=seed + 777)
    vol.stop_gc(timeout=60)
    drain = vol.gc_drain()
    detail["continuation"] = cont_info
    detail["drain"] = drain

    all_logs = ([workdir / "init.log"]
                + [workdir / f"done.c{c}.log" for c in range(cycle + 1)]
                + [workdir / f"cont.c{c}.log" for c in range(cycle + 1)])
    expected = merge_log_max(*all_logs)
    bad_live = verify_payloads(vol, expected, cfg.block_size)
    rep_live = vol.verify_all()
    detail["strict_mismatches_live"] = len(bad_live)
    detail["verify_all_live"] = rep_live
    detail["gc_errors"] = list(vol.gc_errors)
    table = vol.utilization_table()
    detail["utilization_table_after_cont"] = table
    vol.close()

    # ---- second reopen: durability of the continued state ----
    v2 = BlockVolume.open(root, metrics=Metrics())
    try:
        bad_reopen = verify_payloads(v2, expected, cfg.block_size)
        rep_reopen = v2.verify_all()
        detail["strict_mismatches_final_reopen"] = len(bad_reopen)
        detail["verify_all_final"] = rep_reopen
        detail["artifact_inventory"] = artifact_inventory(root)
    finally:
        v2.close()

    detail["verify_mismatches_final"] = (
        len(bad_reopen) + rep_reopen["mismatches"])
    detail["pass"] = (
        detail["verify_mismatches_after_reopen"] == 0
        and detail["verify_mismatches_final"] == 0
        and detail["strict_mismatches_live"] == 0
        and rep_live["mismatches"] == 0
        and detail["gc_errors"] == []
        and not drain["limited"]
        and proc.returncode == -9
    )
    return detail


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--quick", action="store_true",
                    help="small geometry / one cycle (used by unittest)")
    ap.add_argument("--out", default="/workspace/results/crash_test.json")
    ap.add_argument("--root", default="/workspace/runs/crash/vol")
    ap.add_argument("--cycles", type=int, default=None)
    ap.add_argument("--policy", default="lowutil",
                    choices=["lowutil", "benefit"])
    args = ap.parse_args()

    cycles = 1 if args.quick else (args.cycles or 2)
    root = Path(args.root)
    workdir = root.parent
    out_path = Path(args.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    if args.quick:
        k, cap, nseg, reserve = 128, 16, 20, 2
        wal_bytes = 8192
    else:
        k, cap, nseg, reserve = 512, 32, 26, 2
        wal_bytes = 65536

    # Fresh workspace for a deterministic run.
    shutil.rmtree(workdir, ignore_errors=True)
    workdir.mkdir(parents=True, exist_ok=True)

    cfg = VolumeConfig(
        block_size=4096, seg_records=cap, num_segments=nseg,
        reserve_free=reserve, fsync_commit=False,
        wal_checkpoint_bytes=wal_bytes, gc_policy=args.policy,
        max_victim_util=0.92, bid_lock_stripes=64,
    )

    started = time.strftime("%Y-%m-%d %H:%M:%S")
    result: dict = {
        "pass": False, "started_at": started, "quick": args.quick,
        "cycles_planned": cycles, "cycles": 0, "policy": args.policy,
        "config": cfg.to_dict(), "num_blocks": k,
        "root": str(root), "workdir": str(workdir),
        "cycles_detail": [],
    }

    try:
        # ---- initial populated volume (clean creation) ----
        init_log = workdir / "init.log"
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        spec = WorkloadSpec(seed=20261126, num_blocks=k,
                            overwrite_ops=0, workers=1, shard="affinity")
        with open(init_log, "w") as fh:
            run_populate(vol, spec, done_log=fh)
        pop_rep = vol.verify_all()
        vol.close()
        result["populate_verify"] = pop_rep
        if pop_rep["mismatches"] != 0:
            raise RuntimeError(f"populate verification failed: {pop_rep}")

        for c in range(cycles):
            print(f"[crash-test] cycle {c + 1}/{cycles} starting "
                  f"(K={k}, cap={cap}, N={nseg}, policy={args.policy})",
                  flush=True)
            detail = run_cycle(cycle=c, root=root, workdir=workdir, k=k,
                               cfg=cfg, quick=args.quick, policy=args.policy)
            result["cycles_detail"].append(detail)
            rec = detail.get("recovery_events", [{}])[0]
            print(
                f"[crash-test] cycle {c + 1}: kill_rc={detail.get('kill_returncode')} "
                f"trigger={detail['kill_trigger']['reason']} "
                f"done_lines={detail.get('done_lines_final')} "
                f"recovery(unfinished={rec.get('rounds_unfinished')}, "
                f"replayed={rec.get('rounds_replayed')}) "
                f"after_reopen_bad={detail['verify_mismatches_after_reopen']} "
                f"final_bad={detail['verify_mismatches_final']} "
                f"gc_errors={len(detail['gc_errors'])} "
                f"pass={detail['pass']}",
                flush=True,
            )
            if not detail["pass"]:
                break

        recovered_unfinished = sum(
            (d.get("recovery_events") or [{}])[0].get("rounds_unfinished", 0)
            for d in result["cycles_detail"])
        result["recovered_unfinished_rounds_total"] = recovered_unfinished
        result["pass"] = (
            len(result["cycles_detail"]) == cycles
            and all(d["pass"] for d in result["cycles_detail"])
            and recovered_unfinished >= 1
        )
    except Exception as exc:  # noqa: BLE001
        result["fatal"] = repr(exc)
        result["traceback"] = traceback.format_exc()[-4000:]
        print(f"[crash-test] FATAL: {exc!r}", flush=True)
        traceback.print_exc()
    finally:
        result["finished_at"] = time.strftime("%Y-%m-%d %H:%M:%S")
        # Contract used by tests/test_engine.py: top-level number of cycles
        # actually executed (distinct from cycles_planned).
        result["cycles"] = len(result["cycles_detail"])
        tmp_out = out_path.with_suffix(out_path.suffix + ".tmp")
        tmp_out.write_text(json.dumps(result, indent=2, ensure_ascii=False,
                                      default=str))
        os.replace(tmp_out, out_path)
        print(f"[crash-test] wrote {out_path} pass={result['pass']}",
              flush=True)

    return 0 if result["pass"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
