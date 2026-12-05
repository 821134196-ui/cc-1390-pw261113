"""Deterministic overwrite workload.

The operation sequence (bid per op) is generated from a seed with a single
``random.Random`` so that two policy runs with the same scenario execute the
*same* logical update stream.  Two sharding modes are provided:

* ``shard="affinity"`` (default): each bid is owned by exactly one worker
  (``bid % workers``); that worker scans the whole stream and executes only
  its own bids in increasing stream order.  Per-block update order therefore
  matches op-index order and the completed-op log is an exact oracle, while
  ``workers`` threads still run concurrently and GC races with rewrites.
* ``shard="index"``: ops are striped by ``i % workers``.  The same bid can be
  updated by different threads, so commit order is lock-acquisition order and
  a max-op log is NOT a valid oracle; pair this with ``BlockVolume.on_commit``
  for an exact linearization check (used by the concurrency stress test).

Payloads are pure functions of ``(op_index, bid)`` so a recovered volume can
be verified against the last committed operation per block without storing
any data.
"""

from __future__ import annotations

import os
import random
import struct
import threading
from dataclasses import dataclass

from .volume import BlockVolume

PAYLOAD_MARKER = 0x504C4F57  # "WOLP"


def make_payload(op_index: int, bid: int, block_size: int = 4096) -> bytes:
    """Deterministic 4KiB payload encoding op index and bid."""
    head = struct.pack("<QQII", PAYLOAD_MARKER, op_index & 0xFFFFFFFFFFFFFFFF,
                       bid, block_size)
    rng = random.Random((op_index * 1_000_003 + bid * 97 + 0x9E3779B9) & 0xFFFFFFFFFFFFFFFF)
    tail = rng.randbytes(block_size - len(head))
    return head + tail


def payload_op_index(data: bytes) -> tuple[int, int]:
    marker, op_index, bid, _bs = struct.unpack_from("<QQII", data, 0)
    if marker != PAYLOAD_MARKER:
        raise ValueError("not a workload payload")
    return op_index, bid


@dataclass
class WorkloadSpec:
    seed: int = 20261126
    num_blocks: int = 1536        # logical block keyspace K
    init_ops: int | None = None   # default: one init write per block
    overwrite_ops: int = 24000
    workers: int = 4
    distribution: str = "uniform"  # "uniform" | "zipf"
    zipf_alpha: float = 1.15
    hot_fraction: float = 0.2      # fraction of blocks in the hot set for zipf-ish
    shard: str = "affinity"        # "affinity" (per-bid ordered) | "index" (striped)

    def total_ops(self) -> int:
        return (self.num_blocks if self.init_ops is None else self.init_ops) + self.overwrite_ops


def generate_bid_stream(spec: WorkloadSpec) -> list[int]:
    """Return the bid sequence for the overwrite phase."""
    rng = random.Random(spec.seed)
    k = spec.num_blocks
    n = spec.overwrite_ops
    bids: list[int] = []
    if spec.distribution == "uniform":
        bids = [rng.randrange(k) for _ in range(n)]
    elif spec.distribution == "zipf":
        # Exact-ish Zipf via inverse CDF on a fixed ranking (hot ids first).
        ranking = list(range(k))
        rng.shuffle(ranking)
        # Zipf weights 1/rank^alpha over shuffled ranks -> hot set random ids.
        weights = [1.0 / ((r + 1) ** spec.zipf_alpha) for r in range(k)]
        total = sum(weights)
        cum: list[float] = []
        acc = 0.0
        for w in weights:
            acc += w / total
            cum.append(acc)

        def sample() -> int:
            u = rng.random()
            # binary search
            lo, hi = 0, k - 1
            while lo < hi:
                mid = (lo + hi) // 2
                if cum[mid] < u:
                    lo = mid + 1
                else:
                    hi = mid
            return ranking[lo]

        bids = [sample() for _ in range(n)]
    else:
        raise ValueError(f"unknown distribution {spec.distribution!r}")
    return bids


def run_populate(vol: BlockVolume, spec: WorkloadSpec,
                 done_log: int | None = None) -> None:
    """Write every logical block once (op indices 0..K-1, bid == op)."""
    bs = vol.config.block_size
    for bid in range(spec.num_blocks):
        vol.write(bid, make_payload(bid, bid, bs))
        if done_log is not None:
            done_log.write(f"{bid} {bid}\n")
            done_log.flush()


def run_overwrite(vol: BlockVolume, spec: WorkloadSpec,
                  bids: list[int] | None = None,
                  done_log_path: str | os.PathLike | None = None,
                  progress_every: int = 0) -> int:
    """Run the threaded overwrite phase.

    Op indices for overwrites are ``K + i`` so payloads never collide with
    init payloads.  Returns the number of operations executed.
    """
    bs = vol.config.block_size
    k = spec.num_blocks
    if bids is None:
        bids = generate_bid_stream(spec)
    n = len(bids)
    if spec.shard not in ("affinity", "index"):
        raise ValueError(f"unknown shard mode {spec.shard!r}")
    done_fh = open(done_log_path, "a", buffering=1) if done_log_path else None
    done_lock = threading.Lock()
    counters = {"done": 0}
    counter_lock = threading.Lock()
    worker_errors: list[BaseException] = []
    errors_lock = threading.Lock()

    def emit(op_index: int, bid: int) -> None:
        if done_fh is not None:
            with done_lock:
                done_fh.write(f"{op_index} {bid}\n")
        with counter_lock:
            counters["done"] += 1

    def _run_worker(t: int, fn) -> None:
        try:
            fn(t)
        except BaseException as exc:  # captured and re-raised after join
            with errors_lock:
                worker_errors.append(exc)

    def worker_affinity(t: int) -> None:
        # Each bid is owned by one worker; scan in stream order so a bid's
        # updates are applied in strictly increasing op order.
        for i in range(n):
            bid = bids[i]
            if bid % spec.workers != t:
                continue
            op_index = k + i
            vol.write(bid, make_payload(op_index, bid, bs))
            emit(op_index, bid)

    def worker_index(t: int) -> None:
        # Classic striping: maximal same-bid cross-thread interleaving.
        for i in range(t, n, spec.workers):
            op_index = k + i
            bid = bids[i]
            vol.write(bid, make_payload(op_index, bid, bs))
            emit(op_index, bid)

    worker = worker_affinity if spec.shard == "affinity" else worker_index
    threads = [threading.Thread(target=_run_worker, args=(t, worker),
                                name=f"writer-{t}")
               for t in range(spec.workers)]
    for th in threads:
        th.start()
    for th in threads:
        th.join()
    if done_fh is not None:
        done_fh.flush()
        done_fh.close()
    if worker_errors:
        # Never let a dead writer thread produce a "successful" short run:
        # surface the first failure (the benchmark watchdog records it).
        raise RuntimeError(
            f"{len(worker_errors)} writer thread(s) failed; first: "
            f"{worker_errors[0]!r}"
        ) from worker_errors[0]
    return n


def verify_payloads(vol: BlockVolume, expected_op_by_bid: dict[int, int],
                     block_size: int = 4096) -> list[tuple[int, int, int]]:
    """Read every bid and compare its payload's encoded op to the oracle.

    Returns a list of ``(bid, expected_op, actual_op)`` mismatches (empty
    when everything matches).  Uses the engine's own read path (CRC checked).
    """
    bad: list[tuple[int, int, int]] = []
    for bid, exp_op in sorted(expected_op_by_bid.items()):
        data = vol.read(bid)
        act_op, act_bid = payload_op_index(data)
        if act_op != exp_op or act_bid != bid:
            bad.append((bid, exp_op, act_op))
    return bad


def expected_from_commit_observer() -> tuple[dict[int, bytes], object]:
    """Build an ``on_commit`` sink that records the last committed payload
    per bid in commit order (valid for any sharding mode)."""
    latest: dict[int, bytes] = {}
    lock = threading.Lock()

    def on_commit(bid: int, version: int, data: bytes) -> None:
        with lock:
            latest[bid] = data

    return latest, on_commit


def latest_done_per_bid(done_log_path: str | os.PathLike) -> dict[int, int]:
    """Parse the completed-op log into bid -> highest op_index."""
    latest: dict[int, int] = {}
    with open(done_log_path, "r") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            op_s, bid_s = line.split()
            op, bid = int(op_s), int(bid_s)
            if bid not in latest or op > latest[bid]:
                latest[bid] = op
    return latest
