"""Paired benchmark: fixed low-utilization-first vs estimated-benefit GC.

Runs a deterministic sustained-overwrite workload on the real on-disk block
volume for every scenario x policy x replicate, recording:

  * write amplification (data bytes / user bytes, record count ratio,
    including the post-workload convergence drain);
  * foreground stall events / total wait / latency percentiles (the
    low-space write-headroom mechanism);
  * foreground write latency percentiles and throughput;
  * GC rounds, moved records, race recheck skips, victim-utilization
    distributions (from ``events.jsonl``), drain cost;
  * an exact correctness oracle (commit-order observer + done log) checked
    in-process and after a reopen.

Artifacts per run under ``runs/bench/<scenario>/<policy>/rep<k>/``:
``vol/`` (real segment files, mapping directory, GC checkpoint log),
``init.log``, ``ow.log``, ``events.jsonl``, ``samples.jsonl``.
Per-run result JSON lands in ``results/bench/runs/<name>.json``; the
aggregate ``results/bench.json`` is rewritten after every run so an
interrupted matrix still leaves usable data.

Examples::

    python3 scripts/run_bench.py --smoke                 # fast self-check
    python3 scripts/run_bench.py                         # full matrix
    python3 scripts/run_bench.py --reps 2 --scenarios standard,tight
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from blockvolume.config import VolumeConfig  # noqa: E402
from blockvolume.metrics import Metrics, percentile  # noqa: E402
from blockvolume.volume import BlockVolume  # noqa: E402
from blockvolume.workload import (  # noqa: E402
    WorkloadSpec,
    expected_from_commit_observer,
    latest_done_per_bid,
    run_overwrite,
    run_populate,
    verify_payloads,
)

RUNS_ROOT = REPO_ROOT / "runs" / "bench"
RESULTS_DIR = REPO_ROOT / "results" / "bench"
AGG_PATH = REPO_ROOT / "results" / "bench.json"

# Scenario geometry.  All scenarios share the workload generator; the policy is
# the only variable within a paired (scenario, rep) comparison.
SCENARIOS: dict[str, dict] = {
    # Roomier geometry: ~2x slot budget vs live keyspace; random updates
    # scatter stale records across segments of widely differing utilization.
    "standard": dict(
        num_blocks=1536, overwrite_ops=24000, workers=4,
        distribution="uniform", zipf_alpha=1.15, seed=20261126,
        seg_records=64, num_segments=48, reserve_free=2,
        max_victim_util=0.92, wal_checkpoint_bytes=262_144,
    ),
    # Low-space geometry: only ~1.25x slots vs live blocks; the reserve
    # headroom protocol and foreground stall accounting are exercised hard.
    "tight": dict(
        num_blocks=1536, overwrite_ops=18000, workers=4,
        distribution="uniform", zipf_alpha=1.15, seed=20261127,
        seg_records=64, num_segments=30, reserve_free=2,
        max_victim_util=0.90, wal_checkpoint_bytes=131_072,
    ),
    # Skewed access: a hot subset is rewritten repeatedly; sealed segments
    # carry very different dead/live mixes and ages -- the cost-benefit
    # scheduler's intended advantage.
    "skew": dict(
        num_blocks=1536, overwrite_ops=24000, workers=4,
        distribution="zipf", zipf_alpha=1.15, seed=20261126,
        seg_records=64, num_segments=48, reserve_free=2,
        max_victim_util=0.92, wal_checkpoint_bytes=262_144,
    ),
}

SMOKE_OVERRIDES = dict(
    num_blocks=96, overwrite_ops=600, workers=2,
    seg_records=16, num_segments=14, reserve_free=2,
    wal_checkpoint_bytes=16_384,
)


def histogram(values: list[float], lo: float, hi: float, bins: int = 20) -> dict:
    if not values:
        return {"lo": lo, "hi": hi, "bins": bins, "counts": []}
    lo = min(lo, min(values))
    hi = max(hi, max(values) + 1e-9)
    width = (hi - lo) / bins if hi > lo else 1.0
    counts = [0] * bins
    for v in values:
        j = int((v - lo) / width)
        if j >= bins:
            j = bins - 1
        if j < 0:
            j = 0
        counts[j] += 1
    edges = [round(lo + i * width, 6) for i in range(bins + 1)]
    return {"edges": edges, "counts": counts}


def hist_ns_to_ms(h: dict) -> dict:
    if not h.get("edges"):
        return h
    return {"edges_ms": [round(e / 1e6, 4) for e in h["edges"]],
            "counts": h["counts"]}


class Sampler(threading.Thread):
    def __init__(self, vol: BlockVolume, path: Path, t0: float,
                 interval: float = 0.25):
        super().__init__(name="bench-sampler", daemon=True)
        self.vol = vol
        self.path = path
        self.t0 = t0
        self.interval = interval
        self.stop_evt = threading.Event()

    def run(self) -> None:
        with open(self.path, "w", buffering=1) as fh:
            while not self.stop_evt.is_set():
                try:
                    with self.vol._space_cond:
                        free_general = len(self.vol.free_indices)
                        reserve = len(self.vol._reserve)
                    snap = self.vol.metrics.snapshot()
                    rec = {
                        "t": round(time.perf_counter() - self.t0, 3),
                        "free_total": free_general + reserve,
                        "free_general": free_general,
                        "reserve": reserve,
                        "used_segments": self.vol.used_segment_count(),
                        "active_idx": self.vol.active_seg.idx
                        if self.vol.active_seg else None,
                        "gc_idx": self.vol.gc_seg.idx
                        if self.vol.gc_seg else None,
                        "gc_rounds": snap["gc_rounds"],
                        "gc_moved": snap["gc_moved_records"],
                        "stall_events": snap["stall_events"],
                        "stall_ms_cum": round(snap["stall_ms"], 2),
                    }
                    fh.write(json.dumps(rec) + "\n")
                except Exception:  # noqa: BLE001
                    pass
                self.stop_evt.wait(self.interval)

    def stop(self) -> None:
        self.stop_evt.set()
        self.join(timeout=5)


def run_one(*, scenario: str, policy: str, rep: int, scfg: dict,
            seed: int, smoke: bool) -> dict:
    name = f"{scenario}_{policy}_rep{rep}"
    run_dir = RUNS_ROOT / scenario / policy / f"rep{rep}"
    result_path = RESULTS_DIR / "runs" / f"{name}.json"
    run_dir.mkdir(parents=True, exist_ok=True)
    RESULTS_DIR.joinpath("runs").mkdir(parents=True, exist_ok=True)

    # Fresh physical state for this job (resume logic lives in main).
    if run_dir.exists():
        shutil.rmtree(run_dir, ignore_errors=True)
    run_dir.mkdir(parents=True, exist_ok=True)
    vol_root = run_dir / "vol"
    init_log = run_dir / "init.log"
    ow_log = run_dir / "ow.log"
    events_path = run_dir / "events.jsonl"
    samples_path = run_dir / "samples.jsonl"

    cfg = VolumeConfig(
        block_size=4096,
        seg_records=scfg["seg_records"],
        num_segments=scfg["num_segments"],
        reserve_free=scfg["reserve_free"],
        fsync_commit=False,
        wal_checkpoint_bytes=scfg["wal_checkpoint_bytes"],
        gc_policy=policy,
        max_victim_util=scfg["max_victim_util"],
        bid_lock_stripes=256,
    )
    spec = WorkloadSpec(
        seed=seed,
        num_blocks=scfg["num_blocks"],
        overwrite_ops=scfg["overwrite_ops"],
        workers=scfg["workers"],
        distribution=scfg["distribution"],
        zipf_alpha=scfg["zipf_alpha"],
        shard="affinity",
    )

    t_wall0 = time.perf_counter()
    ev_fh = open(events_path, "w", buffering=1)
    rec_events: list[dict] = []

    def sink(event: dict) -> None:
        e = dict(event)
        e["wall_s"] = round(time.perf_counter() - t_wall0, 4)
        ev_fh.write(json.dumps(e, default=str) + "\n")
        if e.get("event") == "recovery_complete":
            rec_events.append(e)

    record: dict = {
        "name": name, "scenario": scenario, "policy": policy, "rep": rep,
        "seed": seed, "smoke": smoke,
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "run_dir": str(run_dir), "result_path": str(result_path),
        "config": cfg.to_dict(), "spec": dataclasses.asdict(spec),
    }

    metrics = Metrics()
    vol = BlockVolume.create(vol_root, cfg, metrics=metrics, event_sink=sink)
    latest_payload, on_commit = expected_from_commit_observer()
    vol.on_commit = on_commit

    # ---- populate (not counted in the measured overwrite window) ----
    t_pop0 = time.perf_counter()
    with open(init_log, "w") as fh:
        run_populate(vol, spec, done_log=fh)
    populate_s = time.perf_counter() - t_pop0
    pop_rep = vol.verify_all()

    metrics.reset_phase()
    ow_start_ns = time.perf_counter_ns()
    sampler = Sampler(vol, samples_path, t_wall0)
    sampler.start()
    t_ow0 = time.perf_counter()
    vol.start_gc()
    try:
        run_overwrite(vol, spec, done_log_path=ow_log)
        overwrite_s = time.perf_counter() - t_ow0
        vol.stop_gc(timeout=60)
    finally:
        try:
            vol.stop_gc(timeout=30)
        except Exception:  # noqa: BLE001
            pass
    ow_end_ns = time.perf_counter_ns()
    snap_overwrite = metrics.snapshot()

    t_drain0 = time.perf_counter()
    drain = vol.gc_drain()
    drain_s = time.perf_counter() - t_drain0
    snap_final = metrics.snapshot()
    sampler.stop()

    # ---- exact correctness oracles on the live volume ----
    observer_bad = [b for b in range(spec.num_blocks)
                    if b in latest_payload and vol.read(b) != latest_payload[b]]
    expected_op = latest_done_per_bid(init_log)
    expected_ow = latest_done_per_bid(ow_log)
    for b, op in expected_ow.items():
        if op > expected_op.get(b, -1):
            expected_op[b] = op
    done_bad_live = verify_payloads(vol, expected_op, cfg.block_size)
    verify_live = vol.verify_all()
    table = vol.utilization_table()
    gc_errors = list(vol.gc_errors)
    vol.close()
    ev_fh.flush()

    # ---- reopen: recovery + durability re-check ----
    reopen_events: list[dict] = []

    def sink_reopen(event: dict) -> None:
        sink(event)
        if event.get("event") == "recovery_complete":
            reopen_events.append(event)

    m2 = Metrics()
    v2 = BlockVolume.open(vol_root, metrics=m2, event_sink=sink_reopen)
    try:
        done_bad_reopen = verify_payloads(v2, expected_op, cfg.block_size)
        verify_reopen = v2.verify_all()
        obs_reopen_bad = sum(
            1 for b in range(spec.num_blocks)
            if v2.read(b) != latest_payload.get(b))
    finally:
        v2.close()
    ev_fh.close()

    # ---- compact distributions for the report/charts ----
    write_lat_ms = [v / 1e6 for v in metrics.write_latency_ns]
    stall_ms = [v / 1e6 for v in metrics.stall_durations_ns]
    victim_utils = [
        l / c for l, c in zip(metrics.gc_victim_live, metrics.gc_victim_cap)
        if c
    ]
    gc_round_ms = [v / 1e6 for v in metrics.gc_round_durations_ns]

    record.update({
        "duration_total_s": round(time.perf_counter() - t_wall0, 3),
        "timing": {
            "populate_s": round(populate_s, 3),
            "overwrite_s": round(overwrite_s, 3),
            "overwrite_ops_per_s": round(spec.overwrite_ops / max(overwrite_s, 1e-9), 1),
            "drain_s": round(drain_s, 3),
            "drain_rounds": drain["rounds"],
            "drain_limited": drain["limited"],
            "drain_duration_ns": drain["duration_ns"],
            "overwrite_window_ns": ow_end_ns - ow_start_ns,
        },
        "populate_verify": pop_rep,
        "metrics_overwrite_window": snap_overwrite,
        "metrics_final": snap_final,
        "distributions": {
            "write_latency_ms_hist": hist_ns_to_ms(histogram(
                write_lat_ms, 0, percentile(sorted(write_lat_ms), 99) or 1, 24)),
            "stall_ms_hist": hist_ns_to_ms(histogram(
                stall_ms, 0, percentile(sorted(stall_ms), 99) or 1, 20)),
            "victim_util_hist": histogram(victim_utils, 0.0, 1.0, 20),
            "gc_round_ms_hist": hist_ns_to_ms(histogram(
                gc_round_ms, 0, percentile(sorted(gc_round_ms), 99) or 1, 20)),
            "stall_samples": len(stall_ms),
            "victim_samples": len(victim_utils),
        },
        "verification": {
            "observer_bad": len(observer_bad),
            "observer_bad_sample": observer_bad[:10],
            "done_log_expected_blocks": len(expected_op),
            "done_log_bad_live": len(done_bad_live),
            "done_log_bad_live_sample": done_bad_live[:10],
            "verify_all_live": verify_live,
            "done_log_bad_reopen": len(done_bad_reopen),
            "done_log_bad_reopen_sample": done_bad_reopen[:10],
            "verify_all_reopen": verify_reopen,
            "observer_bad_reopen": obs_reopen_bad,
            "recovery_events_reopen": reopen_events,
        },
        "gc_errors": gc_errors,
        "utilization_table_final": table,
        "events_file": str(events_path),
        "samples_file": str(samples_path),
        "artifact_bytes": sum(
            p.stat().st_size for p in run_dir.rglob("*") if p.is_file()),
        "verification_ok": (
            len(observer_bad) == 0
            and len(done_bad_live) == 0
            and verify_live["mismatches"] == 0
            and len(done_bad_reopen) == 0
            and verify_reopen["mismatches"] == 0
            and obs_reopen_bad == 0
            and gc_errors == []
            and not drain["limited"]
            and pop_rep["mismatches"] == 0
        ),
    })

    result_path.write_text(json.dumps(record, indent=2, ensure_ascii=False,
                                      default=str))
    return record


def _is_complete_record(r: dict) -> bool:
    return (
        isinstance(r.get("metrics_final"), dict)
        and isinstance(r.get("timing"), dict)
        and isinstance(r.get("distributions"), dict)
    )


def aggregate() -> dict:
    records = []
    if RESULTS_DIR.exists():
        for p in sorted(RESULTS_DIR.glob("runs/*.json")):
            try:
                records.append(json.loads(p.read_text()))
            except (OSError, ValueError):
                continue
    agg: dict = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "num_runs": len(records),
        "completed_runs": 0,
        "scenarios": {},
        "failures": [],
    }
    for r in records:
        if not r.get("verification_ok") or not _is_complete_record(r):
            agg["failures"].append({
                "name": r.get("name"), "scenario": r.get("scenario"),
                "policy": r.get("policy"), "rep": r.get("rep"),
                "timed_out": bool(r.get("timed_out")),
                "error": r.get("error") or (
                    "verification failed" if r.get("verification_ok") is False
                    else "incomplete record"
                ),
                "job_log": r.get("job_log"),
            })
    complete = [r for r in records if _is_complete_record(r)]
    agg["completed_runs"] = len(complete)
    keys = [
        ("wa_data", lambda r: r["metrics_final"]["write_amplification_data"]),
        ("wa_records", lambda r: r["metrics_final"]["write_amplification_records"]),
        ("wa_total_incl_meta",
         lambda r: r["metrics_final"]["write_amplification_total_incl_meta"]),
        ("overwrite_s", lambda r: r["timing"]["overwrite_s"]),
        ("ops_per_s", lambda r: r["timing"]["overwrite_ops_per_s"]),
        ("drain_s", lambda r: r["timing"]["drain_s"]),
        ("drain_rounds", lambda r: r["timing"]["drain_rounds"]),
        ("stall_events", lambda r: r["metrics_final"]["stall_events"]),
        ("stall_ms", lambda r: r["metrics_final"]["stall_ms"]),
        ("stall_p99_ms",
         lambda r: r["metrics_final"]["stall_latency_ns"]["p99"] / 1e6),
        ("stall_max_ms",
         lambda r: r["metrics_final"]["stall_latency_ns"]["max"] / 1e6),
        ("write_p50_ms",
         lambda r: r["metrics_final"]["write_latency_ns"]["p50"] / 1e6),
        ("write_p95_ms",
         lambda r: r["metrics_final"]["write_latency_ns"]["p95"] / 1e6),
        ("write_p99_ms",
         lambda r: r["metrics_final"]["write_latency_ns"]["p99"] / 1e6),
        ("gc_rounds", lambda r: r["metrics_final"]["gc_rounds"]),
        ("gc_moved", lambda r: r["metrics_final"]["gc_moved_records"]),
        ("gc_race_skips", lambda r: r["metrics_final"]["gc_race_skips"]),
        ("gc_victim_util_mean",
         lambda r: r["metrics_final"]["gc_victim_util_mean"]),
    ]
    by: dict[tuple[str, str], list[dict]] = {}
    for r in records:
        by.setdefault((r["scenario"], r["policy"]), []).append(r)
    for (scn, pol), rs in sorted(by.items()):
        bucket = agg["scenarios"].setdefault(scn, {}).setdefault(pol, {})
        bucket["reps"] = len(rs)
        bucket["all_verified"] = all(r.get("verification_ok") for r in rs)
        for key, fn in keys:
            vals = [fn(r) for r in rs]
            mean = sum(vals) / len(vals) if vals else 0.0
            var = sum((v - mean) ** 2 for v in vals) / len(vals) if len(vals) > 1 else 0.0
            bucket[key] = {
                "values": [round(v, 4) for v in vals],
                "mean": round(mean, 4),
                "std": round(var ** 0.5, 4),
            }
    AGG_PATH.write_text(json.dumps(agg, indent=2, ensure_ascii=False))
    return agg


def configure_paths(args: argparse.Namespace) -> None:
    global AGG_PATH, RUNS_ROOT, RESULTS_DIR
    AGG_PATH = Path(args.out)
    if args.smoke:
        RUNS_ROOT = REPO_ROOT / "runs" / "bench-smoke"
        RESULTS_DIR = REPO_ROOT / "results" / "bench-smoke"
        AGG_PATH = REPO_ROOT / "results" / "bench.smoke.json"
    else:
        RUNS_ROOT = (Path(args.runs_root) if args.runs_root
                     else REPO_ROOT / "runs" / "bench")
        RESULTS_DIR = (Path(args.results_dir) if args.results_dir
                       else REPO_ROOT / "results" / "bench")


def _job_scfg(scenario: str, rep: int, smoke: bool) -> tuple[dict, int]:
    if smoke:
        scfg = dict(SCENARIOS[scenario])
        scfg.update(SMOKE_OVERRIDES)
        return scfg, 20261126
    scfg = dict(SCENARIOS[scenario])
    return scfg, scfg["seed"] + rep * 7919


def run_single_cli(args: argparse.Namespace) -> int:
    """Child entry: execute exactly one (scenario, policy, rep) job."""
    scenario, policy, rep_s = args.one
    rep = int(rep_s)
    name = f"{scenario}_{policy}_rep{rep}"
    result_path = RESULTS_DIR / "runs" / f"{name}.json"
    scfg, seed = _job_scfg(scenario, rep, bool(args.smoke))
    print(f"[bench-one] {name} START seed={seed} K={scfg['num_blocks']} "
          f"ops={scfg['overwrite_ops']} cap={scfg['seg_records']} "
          f"N={scfg['num_segments']} runs_root={RUNS_ROOT}", flush=True)
    try:
        rec = run_one(scenario=scenario, policy=policy, rep=rep, scfg=scfg,
                      seed=seed, smoke=bool(args.smoke))
    except Exception as exc:  # noqa: BLE001
        traceback.print_exc()
        marker = {
            "name": name, "scenario": scenario, "policy": policy, "rep": rep,
            "seed": seed, "smoke": bool(args.smoke),
            "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "verification_ok": False, "error": repr(exc),
            "traceback": traceback.format_exc()[-4000:],
        }
        tmp = result_path.with_name(result_path.name + ".tmp")
        tmp.write_text(json.dumps(marker, indent=2, ensure_ascii=False,
                                  default=str))
        os.replace(tmp, result_path)
        return 1
    m = rec["metrics_final"]
    print(
        f"[bench-one] {name} DONE wall={rec['duration_total_s']}s "
        f"ow={rec['timing']['overwrite_s']}s "
        f"WA_data={m['write_amplification_data']:.3f} "
        f"stalls={m['stall_events']} ({m['stall_ms']:.1f}ms) "
        f"gc_rounds={m['gc_rounds']} verified={rec['verification_ok']}",
        flush=True,
    )
    return 0 if rec["verification_ok"] else 2


def _write_failure_marker(result_path: Path, payload: dict) -> None:
    result_path.parent.mkdir(parents=True, exist_ok=True)
    tmp = result_path.with_name(result_path.name + ".tmp")
    tmp.write_text(json.dumps(payload, indent=2, ensure_ascii=False,
                              default=str))
    os.replace(tmp, result_path)


def _tail(path: Path, lines: int = 25) -> str:
    try:
        text = path.read_text(errors="replace").splitlines()
        return "\n".join(text[-lines:])
    except OSError:
        return f"(no log at {path})"


def run_matrix(args: argparse.Namespace) -> int:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "runs").mkdir(parents=True, exist_ok=True)
    (RESULTS_DIR / "logs").mkdir(parents=True, exist_ok=True)
    RUNS_ROOT.mkdir(parents=True, exist_ok=True)

    scenarios = list(SCENARIOS) if args.scenarios == "all" else [
        s.strip() for s in args.scenarios.split(",") if s.strip()]
    policies = [p.strip() for p in args.policies.split(",") if p.strip()]
    for s in scenarios:
        if s not in SCENARIOS:
            raise SystemExit(f"unknown scenario {s!r}; choose from {list(SCENARIOS)}")
    for p in policies:
        if p not in ("lowutil", "benefit"):
            raise SystemExit(f"unknown policy {p!r}")

    jobs: list[tuple[str, str, int]] = []
    if args.smoke:
        jobs.append(("standard", "lowutil", 0))
        jobs.append(("standard", "benefit", 0))
    else:
        for rep in range(args.reps):
            for scn in scenarios:
                for pol in policies:
                    jobs.append((scn, pol, rep))

    print(f"[bench] {len(jobs)} jobs (subprocess watchdog, "
          f"timeout={args.job_timeout}s): "
          f"{[(j[0], j[1], j[2]) for j in jobs]}", flush=True)
    failures = 0
    for idx, (scn, pol, rep) in enumerate(jobs, 1):
        name = f"{scn}_{pol}_rep{rep}"
        result_path = RESULTS_DIR / "runs" / f"{name}.json"
        if result_path.exists() and not args.force:
            try:
                prev = json.loads(result_path.read_text())
                if prev.get("verification_ok") and _is_complete_record(prev):
                    print(f"[bench] ({idx}/{len(jobs)}) {name}: skip "
                          f"(verified result exists)", flush=True)
                    agg = aggregate()
                    print(f"[bench] aggregate -> {AGG_PATH} "
                          f"({agg['completed_runs']}/{agg['num_runs']} complete)",
                          flush=True)
                    continue
            except ValueError:
                pass

        scfg, seed = _job_scfg(scn, rep, bool(args.smoke))
        job_log = RESULTS_DIR / "logs" / f"{name}.job.log"
        cmd = [sys.executable, "-u", str(REPO_ROOT / "scripts" / "run_bench.py"),
               "--one", scn, pol, str(rep)]
        if args.smoke:
            cmd.append("--smoke")
        if args.runs_root:
            cmd += ["--runs-root", str(args.runs_root)]
        if args.results_dir:
            cmd += ["--results-dir", str(args.results_dir)]
        env = {**os.environ, "PYTHONPATH": str(REPO_ROOT),
               "PYTHONUNBUFFERED": "1"}

        print(f"[bench] ({idx}/{len(jobs)}) START {name} seed={seed} "
              f"K={scfg['num_blocks']} ops={scfg['overwrite_ops']} "
              f"cap={scfg['seg_records']} N={scfg['num_segments']} "
              f"log={job_log}", flush=True)
        t0 = time.perf_counter()
        timed_out = False
        rc: int | None = None
        with open(job_log, "wb") as jfh:
            proc = subprocess.Popen(
                cmd, cwd=str(REPO_ROOT), env=env, stdout=jfh,
                stderr=subprocess.STDOUT, start_new_session=True,
            )
            try:
                rc = proc.wait(timeout=args.job_timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, PermissionError):
                    proc.kill()
                try:
                    proc.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
        wall = time.perf_counter() - t0

        if timed_out:
            failures += 1
            print(f"[bench] ({idx}/{len(jobs)}) TIMEOUT {name} after "
                  f"{args.job_timeout}s -- killed process group; "
                  f"last log lines:\n{_tail(job_log)}", flush=True)
            _write_failure_marker(result_path, {
                "name": name, "scenario": scn, "policy": pol, "rep": rep,
                "seed": seed, "smoke": bool(args.smoke),
                "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
                "verification_ok": False, "timed_out": True,
                "job_timeout_s": args.job_timeout, "wall_s": round(wall, 1),
                "job_log": str(job_log),
                "error": f"job exceeded {args.job_timeout}s watchdog",
            })
        elif rc == 0 and result_path.exists():
            try:
                rec = json.loads(result_path.read_text())
            except ValueError:
                rec = {}
            if rec.get("verification_ok") and _is_complete_record(rec):
                m = rec["metrics_final"]
                print(
                    f"[bench] ({idx}/{len(jobs)}) DONE  {name} "
                    f"wall={rec['duration_total_s']}s (child {wall:.0f}s) "
                    f"ow={rec['timing']['overwrite_s']}s "
                    f"({rec['timing']['overwrite_ops_per_s']} ops/s) "
                    f"WA_data={m['write_amplification_data']:.3f} "
                    f"WA_rec={m['write_amplification_records']:.3f} "
                    f"stalls={m['stall_events']} ({m['stall_ms']:.1f}ms) "
                    f"w_p99={m['write_latency_ns']['p99']/1e6:.2f}ms "
                    f"gc_rounds={m['gc_rounds']} moved={m['gc_moved_records']} "
                    f"races={m['gc_race_skips']} "
                    f"drain={rec['timing']['drain_rounds']}r verified=True",
                    flush=True,
                )
            else:
                failures += 1
                print(f"[bench] ({idx}/{len(jobs)}) VERIFY-FAIL {name} "
                      f"rc={rc}; log tail:\n{_tail(job_log)}", flush=True)
        else:
            failures += 1
            print(f"[bench] ({idx}/{len(jobs)}) ERROR {name} rc={rc} "
                  f"wall={wall:.0f}s; log tail:\n{_tail(job_log)}", flush=True)

        agg = aggregate()
        print(f"[bench] aggregate -> {AGG_PATH} "
              f"({agg['completed_runs']}/{agg['num_runs']} complete, "
              f"{len(agg['failures'])} failures)", flush=True)

    agg = aggregate()
    print("\n[bench] ===== summary (means over complete reps) =====",
          flush=True)
    for scn, pols in agg["scenarios"].items():
        for pol, b in pols.items():
            print(
                f"  {scn:9s} {pol:8s} reps={b['reps']} ok={b['all_verified']} "
                f"WA_data={b['wa_data']['mean']:.3f}±{b['wa_data']['std']:.3f} "
                f"WA_rec={b['wa_records']['mean']:.3f} "
                f"stall_ms={b['stall_ms']['mean']:.1f} "
                f"stall_p99={b['stall_p99_ms']['mean']:.2f}ms "
                f"w_p99={b['write_p99_ms']['mean']:.2f}ms "
                f"ops/s={b['ops_per_s']['mean']:.0f} "
                f"moved={b['gc_moved']['mean']:.0f} "
                f"races={b['gc_race_skips']['mean']:.0f}",
                flush=True,
            )
    if agg["failures"]:
        print(f"[bench] failed/incomplete jobs: "
              f"{[f['name'] for f in agg['failures']]}", flush=True)
    print(f"[bench] failures={failures}", flush=True)
    return 1 if failures else 0


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--scenarios", default="all",
                    help="comma list: standard,tight,skew or 'all'")
    ap.add_argument("--policies", default="lowutil,benefit")
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--smoke", action="store_true",
                    help="tiny fast matrix for script validation")
    ap.add_argument("--force", action="store_true",
                    help="rerun jobs even if a verified result JSON exists")
    ap.add_argument("--out", default=str(AGG_PATH))
    ap.add_argument("--runs-root", default=None,
                    help="override root for per-job run directories")
    ap.add_argument("--results-dir", default=None,
                    help="override directory for per-run result JSONs")
    ap.add_argument("--job-timeout", type=float, default=600.0,
                    help="watchdog seconds per job (subprocess killed past it)")
    ap.add_argument("--one", nargs=3, metavar=("SCENARIO", "POLICY", "REP"),
                    default=None,
                    help="internal: run a single job (used by the watchdog)")
    args = ap.parse_args()
    configure_paths(args)
    if args.one is not None:
        return run_single_cli(args)
    return run_matrix(args)


if __name__ == "__main__":
    raise SystemExit(main())
