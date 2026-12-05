"""Crash-test worker: runs a long ordered overwrite stream on a volume.

This process is meant to be SIGKILLed by ``crash_test.py`` while the background
GC thread is active.  It uses a single writer thread (``workers=1``), so the
completed-op log is an exact per-block ordering oracle even across the kill.

It is safe to run directly for manual experiments::

    python3 scripts/crash_worker.py --root /workspace/runs/crash/vol \
        --num-blocks 512 --ops 1000000 --done /tmp/done.log \
        --status /tmp/status.json --op-base 1000000
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from blockvolume.metrics import Metrics  # noqa: E402
from blockvolume.volume import BlockVolume  # noqa: E402
from blockvolume.workload import (  # noqa: E402
    WorkloadSpec,
    generate_bid_stream,
    make_payload,
)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--root", required=True)
    ap.add_argument("--num-blocks", type=int, required=True)
    ap.add_argument("--ops", type=int, default=1_000_000)
    ap.add_argument("--seed", type=int, default=9001)
    ap.add_argument("--done", required=True, help="append-only completed-op log")
    ap.add_argument("--status", required=True, help="heartbeat JSON path")
    ap.add_argument("--op-base", type=int, default=1_000_000)
    args = ap.parse_args()

    # The GC policy is taken from the volume's meta/volume.json (written by
    # the driver when it created the volume); the worker does not override it.
    metrics = Metrics()
    vol = BlockVolume.open(args.root, metrics=metrics)
    bs = vol.config.block_size
    k = args.num_blocks

    spec = WorkloadSpec(
        seed=args.seed, num_blocks=k, overwrite_ops=args.ops,
        workers=1, distribution="uniform", shard="affinity",
    )
    bids = generate_bid_stream(spec)

    done_fh = open(args.done, "a", buffering=1)
    status_path = Path(args.status)
    start = time.perf_counter()
    vol.start_gc()
    try:
        for i in range(args.ops):
            op_index = args.op_base + i
            bid = bids[i]
            vol.write(bid, make_payload(op_index, bid, bs))
            done_fh.write(f"{op_index} {bid}\n")
            if i % 100 == 0:
                snap = metrics.snapshot()
                status_path.write_text(json.dumps({
                    "pid": __import__("os").getpid(),
                    "ops_done": i + 1,
                    "elapsed_s": round(time.perf_counter() - start, 3),
                    "gc_rounds": snap["gc_rounds"],
                    "gc_moved": snap["gc_moved_records"],
                    "gc_race_skips": snap["gc_race_skips"],
                    "stall_events": snap["stall_events"],
                    "stall_ms": round(snap["stall_ms"], 2),
                    "gc_errors": vol.gc_errors[:3],
                    "free_total": vol.free_count(),
                    "registry": vol.used_segment_count(),
                }))
        # Exhausted the planned stream (the driver normally kills first).
        done_fh.flush()
        vol.stop_gc(timeout=30)
        drain = vol.gc_drain()
        status_path.write_text(json.dumps({
            "pid": __import__("os").getpid(),
            "ops_done": args.ops, "finished": True, "drain": drain,
            "gc_errors": vol.gc_errors[:5],
        }))
        vol.close()
        return 0
    except Exception as exc:  # noqa: BLE001
        try:
            status_path.write_text(json.dumps({
                "pid": __import__("os").getpid(),
                "fatal": repr(exc), "gc_errors": vol.gc_errors[:5],
            }))
        except OSError:
            pass
        raise
    finally:
        try:
            done_fh.close()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
