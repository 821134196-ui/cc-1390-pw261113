"""The append-only block volume engine.

Concurrency / crash-consistency model
-------------------------------------
* Logical block ids map to one immutable physical record via the mapping
  directory (snapshot + WAL).  Records are never overwritten in place;
  updates append a new version and the old record becomes garbage.
* Per-bid striped locks serialize the GC "recheck mapping -> copy record ->
  journal -> commit mapping" sequence against a foreground rewrite of the
  same block.  Lock order is always bid-lock -> mapping-WAL / GC-log lock;
  the space allocator (which may wait for GC) is never called while holding
  a bid lock, so there is no lock cycle.
* Segment slots are a fixed budget ``num_segments``.  Foreground allocation
  keeps ``reserve_free`` indices as write headroom and blocks (recording a
  stall) when the margin is exhausted; the background GC thread is kicked
  and returns victim indices by deleting reclaimed segment files.  Every
  popped index is held in a claim ledger until its segment is registered;
  post-pop metadata/IO failures retry in place and otherwise return the index
  to its source pool, and ``reconcile_accounting`` repairs any drift, so a
  transient filesystem error can never leak an index and wedge the volume
  with zero free slots under low space.
* GC progress is journaled to ``gc/gc-checkpoint.log``.  On open, unfinished
  rounds are reconciled against the mapping and resumed from their logged
  break-points.
"""

from __future__ import annotations

import itertools
import json
import os
import threading
import time
import traceback
from pathlib import Path
from typing import Callable

from . import codec
from .codec import FLAG_GC_COPY, REC_SIZE
from .config import VolumeConfig
from .gcjournal import GcJournal, GcMove, GcRoundRecord
from .mapping import MappingStore
from .metrics import Metrics, now_ns
from .policy import Candidate, make_policy, monotonic_ns
from .segment import Segment


class VolumeError(RuntimeError):
    pass


class BlockVolume:
    def __init__(self, root: str | Path, config: VolumeConfig,
                 metrics: Metrics | None = None, policy=None):
        self.root = Path(root)
        self.config = config
        self.metrics = metrics or Metrics()
        self.policy = policy or make_policy(config.gc_policy)

        self.seg_dir = self.root / "segments"
        self.meta_dir = self.root / "meta"
        self.seg_dir.mkdir(parents=True, exist_ok=True)
        self.meta_dir.mkdir(parents=True, exist_ok=True)

        self.mapping = MappingStore(
            self.root, fsync=config.fsync_commit,
            checkpoint_bytes=config.wal_checkpoint_bytes, metrics=self.metrics,
        )
        self.gc_journal = GcJournal(
            self.root, fsync=config.fsync_commit, metrics=self.metrics,
        )

        self._bid_locks = [
            threading.Lock() for _ in range(config.bid_lock_stripes)
        ]
        self._reg_lock = threading.RLock()
        # Serializes meta/state.json writes (FG and GC rotations persist it
        # from different locks/threads; a shared fixed tmp name races with
        # rename on 9p/drvfs).
        self._state_lock = threading.Lock()
        # Segment generation tokens: idx -> epoch of the live segment file.
        # Bumped on every allocation of an index and persisted atomically so
        # recovery can tell a logged victim generation from a recycled index.
        self._epochs_path = self.meta_dir / "seg_epochs.json"
        self._seg_epochs: dict[int, int] = self._load_seg_epochs()
        self.registry: dict[int, Segment] = {}
        # General free pool: feeds foreground active segments.
        self.free_indices: list[int] = list(range(config.num_segments))
        # Protected write headroom: indices earmarked for GC destination
        # segments so reclamation can always proceed even when the general
        # pool is momentarily exhausted under low-space pressure.
        self._reserve: list[int] = []
        self._fg_waiters = 0
        # Indices popped from a pool but not yet registered (the pop ->
        # register window).  Reconciliation treats them as accounted so it can
        # never recycle an index that another thread is constructing.
        self._claims: set[int] = set()

        self._space_cond = threading.Condition()
        self._gc_cond = threading.Condition()
        self._gc_wake = False
        self._gc_stop = threading.Event()
        self._gc_thread: threading.Thread | None = None
        self._gc_run_lock = threading.Lock()
        # Separate rotation gates: a foreground rotation may park inside the
        # space allocator under low space; it must never block the GC target
        # rotation that is the only path back to a free index.
        self._active_lock = threading.RLock()
        self._gc_target_lock = threading.RLock()

        self.active_seg: Segment | None = None
        self.gc_seg: Segment | None = None

        self._seq = itertools.count(1)
        self._gc_id = itertools.count(1)
        self._current_gc_id = 0
        self.gc_errors: list[str] = []

        self.event_sink: Callable[[dict], None] | None = None
        # Called as on_commit(bid, version, data) in commit order while the
        # bid lock is held; used by tests to build an exact linearization
        # oracle for concurrent write/GC runs.
        self.on_commit: Callable[[int, int, bytes], None] | None = None

    # ============================================================ lifecycle
    @classmethod
    def create(cls, root: str | Path, config: VolumeConfig | None = None,
               metrics: Metrics | None = None,
               event_sink: Callable[[dict], None] | None = None) -> "BlockVolume":
        root = Path(root)
        root.mkdir(parents=True, exist_ok=True)
        config = config or VolumeConfig()
        (root / "segments").mkdir(exist_ok=True)
        (root / "meta").mkdir(exist_ok=True)
        config.write_meta(root)
        vol = cls(root, config, metrics=metrics)
        vol.event_sink = event_sink
        vol._bootstrap_reserve()
        # Fresh volume: open the first foreground segment from the general pool.
        seg = vol.alloc_segment("fg")
        seg.role = "active"
        vol.active_seg = seg
        vol._persist_state()
        return vol

    @classmethod
    def open(cls, root: str | Path, metrics: Metrics | None = None,
             recover: bool = True,
             event_sink: Callable[[dict], None] | None = None) -> "BlockVolume":
        root = Path(root)
        config = VolumeConfig.read_meta(root)
        vol = cls(root, config, metrics=metrics)
        vol.event_sink = event_sink
        if recover and config.recover_on_open:
            vol._recover()
        else:
            vol._scan_existing()
            vol._rebuild_free_list()
            vol._bootstrap_reserve()
        return vol

    def close(self, checkpoint_mapping: bool = True) -> None:
        self.stop_gc()
        try:
            self.mapping.close(do_checkpoint=checkpoint_mapping)
        finally:
            self.gc_journal.close()
            with self._reg_lock:
                for seg in self.registry.values():
                    seg.close_fd()

    def _seg_path(self, idx: int) -> Path:
        return self.seg_dir / f"seg-{idx:04d}.blk"

    def _bid_lock(self, bid: int) -> threading.Lock:
        return self._bid_locks[bid % self.config.bid_lock_stripes]

    def _emit(self, event: dict) -> None:
        if self.event_sink is not None:
            try:
                self.event_sink(event)
            except Exception:
                pass

    # ============================================================ state file
    def _state_path(self) -> Path:
        return self.meta_dir / "state.json"

    def _load_seg_epochs(self) -> dict[int, int]:
        try:
            raw = json.loads(self._epochs_path.read_text())
            return {int(k): int(v) for k, v in raw.items()}
        except (OSError, ValueError, TypeError):
            return {}

    def _atomic_write_json(self, path: Path, payload: str, tag: str) -> None:
        """Atomically publish JSON via unique tmp + rename with retries.

        Real network/drvfs mounts (the 9p mount used by this workspace) can
        return transient ``EACCES``/``EIO`` from tmp creation or rename under
        heavy metadata churn.  A publish failure must not kill an allocation
        after its index was claimed, so the metadata write is retried with a
        short exponential backoff; the caller still rolls the claim back if
        every attempt fails.
        """
        tmp = path.parent / (
            f"{path.name}.tmp.{os.getpid()}.{threading.get_ident()}.{tag}"
        )
        delays = (0.02, 0.05, 0.1, 0.2, 0.4)
        last_exc: OSError | None = None
        for attempt in range(len(delays) + 1):
            try:
                with self._state_lock:
                    try:
                        tmp.write_text(payload)
                        os.replace(tmp, path)
                    finally:
                        try:
                            tmp.unlink()
                        except OSError:
                            pass
                return
            except OSError as exc:  # transient metadata failure -> retry
                last_exc = exc
                if attempt < len(delays):
                    time.sleep(delays[attempt])
        assert last_exc is not None
        raise last_exc

    def _persist_seg_epochs(self) -> None:
        self._atomic_write_json(
            self._epochs_path, json.dumps(self._seg_epochs, sort_keys=True),
            "epochs",
        )

    def _persist_state(self) -> None:
        state = {
            "active": self.active_seg.idx if self.active_seg else None,
            "gc": self.gc_seg.idx if self.gc_seg else None,
        }
        self._atomic_write_json(
            self._state_path(), json.dumps(state), "state",
        )

    def _load_state(self) -> dict:
        p = self._state_path()
        if not p.exists():
            return {}
        try:
            return json.loads(p.read_text())
        except (json.JSONDecodeError, OSError):
            return {}

    # ============================================================ allocation
    def _bootstrap_reserve(self) -> None:
        """Pull ``reserve_free`` indices aside as the GC write headroom."""
        with self._space_cond:
            take = min(self.config.reserve_free, max(0, len(self.free_indices) - 1))
            for _ in range(take):
                self._reserve.append(self.free_indices.pop())

    # Construction attempts for the post-claim window (epoch persist, file
    # create/open).  Every step touches the real segment directory and can
    # hit a transient metadata error on a slow/network filesystem.
    _ALLOC_CONSTRUCT_DELAYS = (0.02, 0.05, 0.1, 0.2, 0.4)

    def alloc_segment(self, purpose: str) -> Segment:
        """Allocate a segment index from the fixed budget.

        ``purpose='fg'`` draws only from the general free pool (the protected
        reserve is never consumed by foreground writes); when the pool is
        empty the caller blocks and the wait is counted as a stall while GC
        is kicked.  ``purpose='gc'`` draws from the reserve first (so
        reclamation always has a relocation target under low space) and then
        from the general pool; it never blocks silently for long.

        Accounting invariant: every budget index is always in exactly one of
        registry / free pool / reserve / in-flight claim.  A failure after a
        pool pop is retried in place; if construction ultimately fails the
        claimed index is returned to its source pool, so a storage hiccup can
        never leak an index and wedge the volume with zero free slots.
        """
        t0 = now_ns()
        with self._space_cond:
            idx, source, waited_ns = self._claim_index_locked(purpose)
        if waited_ns > 0 and purpose == "fg":
            self.metrics.record_stall(waited_ns)

        seg: Segment | None = None
        last_exc: OSError | None = None
        for attempt in range(len(self._ALLOC_CONSTRUCT_DELAYS) + 1):
            try:
                epoch = self._seg_epochs.get(idx, 0) + 1
                self._seg_epochs[idx] = epoch
                self._persist_seg_epochs()
                seg = Segment(
                    idx, self._seg_path(idx), self.config.seg_records,
                    role="active" if purpose == "fg" else "gc",
                    kind="fg" if purpose == "fg" else "gc", epoch=epoch,
                )
                seg.open_fd()
                with self._reg_lock:
                    self.registry[idx] = seg
                with self._space_cond:
                    self._claims.discard(idx)
                return seg
            except OSError as exc:
                # Transient metadata/IO failure: discard the half-built
                # segment and retry construction while keeping the claim.
                last_exc = exc
                if seg is not None:
                    seg.close_fd()
                    try:
                        seg.path.unlink()
                    except OSError:
                        pass
                    seg = None
                if attempt < len(self._ALLOC_CONSTRUCT_DELAYS):
                    time.sleep(self._ALLOC_CONSTRUCT_DELAYS[attempt])
            except BaseException:  # programming/unexpected: never leak the idx
                self._rollback_claim(idx, source, seg)
                raise
        # All construction attempts failed: return the index and surface the
        # error to the caller (GC round / writer), which retries.
        self._rollback_claim(idx, source, None)
        assert last_exc is not None
        raise last_exc

    def _claim_index_locked(self, purpose: str) -> tuple[int, str, int]:
        """Pop an index from a pool. Caller holds ``_space_cond``."""
        waited_ns = 0
        if purpose == "fg":
            self._fg_waiters += 1
            try:
                while not self.free_indices:
                    w0 = now_ns()
                    self._kick_gc()
                    self._space_cond.wait(timeout=5.0)
                    waited_ns += now_ns() - w0
                idx = self.free_indices.pop()
                source = "general"
            finally:
                self._fg_waiters -= 1
        else:
            deadline = time.monotonic() + 30.0
            idx = -1
            source = ""
            while idx < 0:
                if self._reserve:
                    idx = self._reserve.pop()
                    source = "reserve"
                    break
                if self.free_indices:
                    idx = self.free_indices.pop()
                    source = "general"
                    break
                self._kick_gc()
                w0 = now_ns()
                self._space_cond.wait(timeout=1.0)
                waited_ns += now_ns() - w0
                if time.monotonic() > deadline:
                    # Safety valve: heal any accounting drift (e.g. an index
                    # lost to a post-pop failure in an older process state)
                    # instead of livelocking on the same victim forever.
                    recon = self._reconcile_locked()
                    if recon["returned"]:
                        self._emit({"event": "accounting_reconcile",
                                    "reason": "gc_starvation", **recon})
                        deadline = time.monotonic() + 15.0
                        continue
                    raise VolumeError(
                        "GC allocator starved: no free segment index "
                        f"(registry={len(self.registry)}/"
                        f"{self.config.num_segments}, claims={len(self._claims)}, "
                        f"reconcile={recon})"
                    )
        self._claims.add(idx)
        return idx, source, waited_ns

    def _rollback_claim(self, idx: int, source: str,
                        seg: Segment | None) -> None:
        """Return a claimed index to its source pool after a failed alloc."""
        if seg is not None:
            seg.close_fd()
            try:
                seg.path.unlink()
            except OSError:
                pass
        with self._space_cond:
            self._claims.discard(idx)
            pools = self._reserve if source == "reserve" else self.free_indices
            other = self.free_indices if source == "reserve" else self._reserve
            if idx not in pools and idx not in other:
                pools.append(idx)
            self._space_cond.notify_all()

    def _disk_indices(self) -> set[int]:
        out: set[int] = set()
        for p in self.seg_dir.glob("seg-*.blk"):
            try:
                out.add(int(p.stem.split("-")[1]))
            except (IndexError, ValueError):
                continue
        return out

    def _route_index_locked(self, idx: int) -> None:
        """Route a recovered index using the reserve-first headroom rule.

        Caller holds ``_space_cond``.
        """
        if len(self._reserve) < self.config.reserve_free:
            self._reserve.append(idx)
        elif self._fg_waiters > 0:
            self.free_indices.append(idx)
        else:
            self.free_indices.append(idx)

    def _reconcile_locked(self) -> dict:
        """Repair drift between the index budget, registry, pools and disk.

        Caller holds ``_space_cond``.  The runtime invariant is that every
        budget index is accounted for by registry / pools / in-flight claims;
        additionally every on-disk ``seg-XXXX.blk`` belongs to the registry or
        to an in-flight claim.  Orphan files (failed-allocation remnants) are
        removed and their indices recycled; budget indices missing from all
        ledgers (the historical pop->register leak) are returned to the pools.
        """
        with self._reg_lock:
            reg = set(self.registry)
        pools = set(self.free_indices) | set(self._reserve)
        claimed = set(self._claims)
        disk = self._disk_indices()
        result: dict = {
            "registry": sorted(reg), "disk": sorted(disk),
            "returned": [], "orphans_unlinked": [], "unlink_failed": [],
        }
        for idx in sorted(disk - reg - claimed):
            try:
                self._seg_path(idx).unlink()
            except FileNotFoundError:
                pass
            except OSError as exc:
                result["unlink_failed"].append({"idx": idx, "error": repr(exc)})
                continue
            result["orphans_unlinked"].append(idx)
            if idx not in pools:
                self._route_index_locked(idx)
                result["returned"].append(idx)
        accounted = reg | pools | claimed | set(result["orphans_unlinked"])
        for idx in sorted(set(range(self.config.num_segments)) - accounted):
            self._route_index_locked(idx)
            result["returned"].append(idx)
        if result["returned"]:
            self._space_cond.notify_all()
        return result

    def reconcile_accounting(self) -> dict:
        """Public safety valve: sweep and repair segment-index accounting."""
        with self._space_cond:
            return self._reconcile_locked()

    def _free_segment(self, seg: Segment) -> None:
        seg.close_fd()
        try:
            os.unlink(seg.path)
        except FileNotFoundError:
            pass
        # Registry removal and pool routing happen under one _space_cond
        # critical section (with _reg_lock nested in the established order
        # cond -> reg) so the accounting union
        # registry | pools | claims always covers the full index budget.
        with self._space_cond:
            with self._reg_lock:
                self.registry.pop(seg.idx, None)
            # Headroom protocol: the protected GC reserve is replenished
            # BEFORE any other routing.  GC target rotations consume reserve
            # indices between rounds, and every completed round returns one
            # victim index; refilling the reserve first guarantees a
            # relocation target is always available so a GC round can never
            # wait on the very victim it is about to reclaim.  Only once the
            # reserve is full do returned indices feed blocked foreground
            # allocations (measured stalls) or the general pool.
            self._route_index_locked(seg.idx)
            self._space_cond.notify_all()

    def free_count(self) -> int:
        """Total number of unallocated segment slots (both pools)."""
        with self._space_cond:
            return len(self.free_indices) + len(self._reserve)

    def general_free_count(self) -> int:
        with self._space_cond:
            return len(self.free_indices)

    def used_segment_count(self) -> int:
        with self._reg_lock:
            return len(self.registry)

    def _kick_gc(self) -> None:
        with self._gc_cond:
            self._gc_wake = True
            self._gc_cond.notify_all()

    # ============================================================ foreground
    def _claim_fg_slot(self) -> tuple[Segment, int]:
        while True:
            seg = self.active_seg
            if seg is None:
                raise VolumeError("no active foreground segment")
            slot = seg.claim()
            if slot is not None:
                return seg, slot
            with self._active_lock:
                if self.active_seg is seg and seg.claim() is None:
                    self._rotate_active()

    def _rotate_active(self) -> None:
        with self._active_lock:
            old = self.active_seg
            if old is not None and old.reserved >= old.cap and old.role == "active":
                old.role = "sealed"
                old.sealed_at_ns = monotonic_ns()
            new = self.alloc_segment("fg")
            new.role = "active"
            self.active_seg = new
            self._persist_state()
            self._kick_gc()

    def write(self, bid: int, data: bytes) -> None:
        """Append a new version of logical block ``bid``."""
        bs = self.config.block_size
        if len(data) != bs:
            raise ValueError(f"block {bid}: {len(data)} bytes != {bs}")
        t0 = now_ns()
        seg, slot = self._claim_fg_slot()
        with self._bid_lock(bid):
            cur = self.mapping.get(bid)
            version = cur.version + 1 if cur else 1
            seq = next(self._seq)
            rec = codec.build_record(
                bid, version, seq, data, flags=0, block_size=bs
            )
            if seg.fd is None:
                raise VolumeError("segment fd closed")
            codec.write_all(seg.fd, rec, slot * REC_SIZE)
            self.mapping.commit(bid, seg.idx, slot, version)
            if self.on_commit is not None:
                self.on_commit(bid, version, data)
            committed = seg.note_commit()
            if committed >= seg.cap:
                self._kick_gc()
        self.metrics.record_fg_write(REC_SIZE, bs, now_ns() - t0)

    def read(self, bid: int) -> bytes:
        """Read the current value of ``bid`` (CRC-verified)."""
        bs = self.config.block_size
        with self._bid_lock(bid):
            entry = self.mapping.get(bid)
            if entry is None:
                raise KeyError(f"block {bid} not written")
            seg = self.registry.get(entry.seg)
            if seg is None or seg.fd is None:
                raise VolumeError(
                    f"mapping points to missing segment {entry.seg} for bid {bid}"
                )
            buf = codec.read_exact(seg.fd, REC_SIZE, entry.slot * REC_SIZE)
            if buf is None:
                raise VolumeError(f"short read for bid {bid}")
            hdr = codec.parse_record(buf, bs)
            if hdr.bid != bid or hdr.version != entry.version:
                raise VolumeError(
                    f"mapping/record mismatch for bid {bid}: "
                    f"map={entry} rec=({hdr.bid},{hdr.version})"
                )
            return codec.record_data(buf)

    # ============================================================ GC targets
    def _ensure_gc_room(self) -> None:
        """Make sure the current GC target has one free slot.

        Called per moved block BEFORE taking the bid lock, so the allocator
        wait never happens while a bid lock is held.  Slots are packed
        tightly: the target is rotated only when it is actually full.
        """
        g = self.gc_seg
        if g is None or g.used >= g.cap:
            self._rotate_gc_target()

    def _rotate_gc_target(self) -> None:
        with self._gc_target_lock:
            old = self.gc_seg
            if old is not None and old.role == "gc":
                old.role = "sealed"
                old.sealed_at_ns = monotonic_ns()
            new = self.alloc_segment("gc")
            new.role = "gc"
            self.gc_seg = new
            self._persist_state()

    def _candidates(self, loc_counts: dict[int, int]) -> list[Candidate]:
        now = monotonic_ns()
        out: list[Candidate] = []
        with self._reg_lock:
            segs = list(self.registry.values())
        for s in segs:
            if s.role != "sealed" or not s.gc_ready():
                continue
            live = loc_counts.get(s.idx, 0)
            util = live / s.cap if s.cap else 0.0
            # Segments that are almost entirely live contain no meaningful
            # garbage; cleaning them only copies live data in a loop.
            if util > self.config.max_victim_util:
                continue
            out.append(Candidate(
                idx=s.idx,
                live=live,
                cap=s.cap,
                sealed_at_ns=s.sealed_at_ns or now,
            ))
        return out

    def _loc_counts(self, entries: list[tuple[int, object]]) -> dict[int, int]:
        counts: dict[int, int] = {}
        for _bid, e in entries:
            counts[e.seg] = counts.get(e.seg, 0) + 1
        return counts

    def _gc_move_block(self, bid: int, expected_seg: int,
                       expected_slot: int) -> tuple[str, GcMove | None, int]:
        """Move one live block from a victim into the GC target.

        The destination slot is reserved before taking the bid lock (so the
        allocator can never wait while a bid lock is held); the recheck,
        copy, journal and mapping commit all happen under the bid lock.
        Returns (status, GcMove, moved_bytes). status is 'moved' or 'skipped'.
        """
        self._ensure_gc_room()
        with self._bid_lock(bid):
            cur = self.mapping.get(bid)
            if (cur is None or cur.seg != expected_seg
                    or cur.slot != expected_slot):
                return "skipped", None, 0
            victim = self.registry.get(expected_seg)
            if victim is None or victim.fd is None:
                return "skipped", None, 0
            buf = codec.read_exact(victim.fd, REC_SIZE, expected_slot * REC_SIZE)
            if buf is None:
                raise VolumeError(f"GC: missing record bid={bid}")
            hdr = codec.parse_record(buf, self.config.block_size)
            data = codec.record_data(buf)
            if hdr.bid != bid:
                raise VolumeError(f"GC: bid mismatch {hdr.bid} != {bid}")

            g = self.gc_seg
            assert g is not None and g.fd is not None
            slot = g.used
            g.used += 1
            out = codec.build_record(
                bid, cur.version, next(self._seq), data,
                flags=FLAG_GC_COPY, block_size=self.config.block_size,
            )
            codec.write_all(g.fd, out, slot * REC_SIZE)
            mv = GcMove(
                bid=bid, old_seg=expected_seg, old_slot=expected_slot,
                new_seg=g.idx, new_slot=slot, version=cur.version,
            )
            self.gc_journal.move(self._current_gc_id, mv)
            self.mapping.commit(bid, g.idx, slot, cur.version)
            return "moved", mv, REC_SIZE

    # ============================================================ GC rounds
    def gc_round(self) -> bool:
        """Run one victim reclamation round. Returns False if no candidate."""
        if not self._gc_run_lock.acquire(blocking=False):
            return False
        t_start = now_ns()
        gc_id = next(self._gc_id)
        self._current_gc_id = gc_id
        try:
            entries = self.mapping.items()
            loc_counts = self._loc_counts(entries)
            candidates = self._candidates(loc_counts)
            if not candidates:
                return False
            chosen = self.policy.choose(candidates, monotonic_ns())
            assert chosen is not None
            victim = self.registry.get(chosen.idx)
            if victim is None:
                return False

            self.gc_journal.begin(gc_id, victim.idx, self.policy.name,
                                  epoch=victim.epoch)
            self._emit({
                "event": "gc_begin", "ts_ns": t_start, "gc_id": gc_id,
                "seg": victim.idx, "policy": self.policy.name,
                "live": chosen.live, "cap": chosen.cap, "util": chosen.util,
                "free_before": self.free_count(),
            })

            live_blocks = [(b, e) for b, e in entries if e.seg == victim.idx]
            moved = 0
            skips = 0
            bad = 0
            bytes_moved = 0
            for bid, entry in live_blocks:
                status, mv, nbytes = self._gc_move_block(bid, victim.idx, entry.slot)
                if status == "moved" and mv is not None:
                    moved += 1
                    bytes_moved += nbytes
                else:
                    skips += 1

            self.gc_journal.done(gc_id, victim.idx)
            dur = now_ns() - t_start
            self.metrics.record_gc_moves(moved, bytes_moved)
            self.metrics.record_gc_round(
                duration_ns=dur,
                victim_live=chosen.live, victim_cap=chosen.cap,
                moved=moved, race_skips=skips, bad=bad,
                reclaimed_slots=victim.cap,
            )
            self._emit({
                "event": "gc_done", "ts_ns": now_ns(), "gc_id": gc_id,
                "seg": victim.idx, "policy": self.policy.name,
                "live": chosen.live, "cap": chosen.cap, "util": chosen.util,
                "moved": moved, "race_skips": skips, "bad": bad,
                "duration_ns": dur, "bytes_moved": bytes_moved,
                "free_after_pending": self.free_count(),
            })
            self._free_segment(victim)
            self._emit({
                "event": "gc_freed", "gc_id": gc_id, "seg": victim.idx,
                "free_after": self.free_count(),
            })
            return True
        except Exception as exc:  # surface in the run, never kill the thread silently
            self.gc_errors.append(repr(exc))
            self._emit({
                "event": "gc_error", "error": repr(exc),
                "traceback": traceback.format_exc(limit=6),
            })
            raise
        finally:
            self._gc_run_lock.release()

    # ------------------------------------------------------- background thread
    def start_gc(self) -> None:
        if self._gc_thread is not None and self._gc_thread.is_alive():
            return
        self._gc_stop.clear()
        self._gc_thread = threading.Thread(
            target=self._gc_main, name="blockvolume-gc", daemon=True
        )
        self._gc_thread.start()

    def stop_gc(self, timeout: float = 30.0) -> None:
        self._gc_stop.set()
        self._kick_gc()
        t = self._gc_thread
        if t is not None:
            t.join(timeout=timeout)
        self._gc_thread = None

    def _gc_main(self) -> None:
        while not self._gc_stop.is_set():
            with self._gc_cond:
                if not self._gc_wake and not self._gc_stop.is_set():
                    self._gc_cond.wait(timeout=0.05)
                self._gc_wake = False
            while not self._gc_stop.is_set():
                try:
                    progressed = self.gc_round()
                except Exception:
                    # gc_round already recorded/emitted; pause to avoid a hot loop
                    time.sleep(0.05)
                    break
                if not progressed:
                    break

    def has_candidate(self) -> bool:
        entries = self.mapping.items()
        return bool(self._candidates(self._loc_counts(entries)))

    def wait_gc_idle(self, timeout: float = 180.0) -> bool:
        """Wait until no GC candidate remains and no round is running."""
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if not self._gc_run_lock.locked() and not self.has_candidate():
                return True
            time.sleep(0.01)
        return False

    def gc_drain(self, max_rounds: int | None = None) -> dict:
        """Synchronously reclaim all segments passing the utilization filter.

        Call with the background GC stopped (or from the GC thread itself is
        not needed).  Terminates because every rotation produces a *full* GC
        segment whose records are all live at sealing time (util=1 >
        ``max_victim_util``), so no self-sustaining copy cycle is possible.
        """
        limit = max_rounds or self.config.gc_drain_round_limit
        rounds = 0
        t0 = now_ns()
        while rounds < limit:
            if not self.gc_round():
                break
            rounds += 1
        return {
            "rounds": rounds,
            "duration_ns": now_ns() - t0,
            "limited": rounds >= limit,
        }

    # ============================================================ recovery
    def _scan_existing(self) -> None:
        for p in sorted(self.seg_dir.glob("seg-*.blk")):
            try:
                idx = int(p.stem.split("-")[1])
            except (IndexError, ValueError):
                continue
            seg = Segment(idx, p, self.config.seg_records, role="sealed",
                          kind="fg", epoch=self._seg_epochs.get(idx, 0))
            seg.open_fd(existing=True)
            # On recovery the mapping directory is authoritative; every
            # existing segment is eligible for reclamation and GC moves only
            # entries the map still points at.
            seg.committed = seg.cap
            self.registry[idx] = seg

    def _rebuild_free_list(self) -> None:
        present = set(self.registry)
        self.free_indices = [
            i for i in range(self.config.num_segments) if i not in present
        ]

    def _recover(self) -> None:
        self._scan_existing()
        # Pools are derived from files that survived; absent indices are free.
        self._rebuild_free_list()
        self._bootstrap_reserve()
        rounds = self.gc_journal.replay_rounds()
        state = self._load_state()

        # Resume the GC target FIRST (repair a torn tail from a killed write)
        # so reconciliation sweeps can append into it instead of allocating.
        gc_idx = state.get("gc")
        self.gc_seg = None
        if gc_idx is not None and gc_idx in self.registry:
            g = self.registry[gc_idx]
            g.kind = "gc"
            size = g.path.stat().st_size
            rem = size % REC_SIZE
            if rem:
                os.ftruncate(g.fd, size - rem)
            g.used = (size - rem) // REC_SIZE
            if g.used < g.cap:
                g.role = "gc"
                self.gc_seg = g
            else:
                g.role = "sealed"
                g.sealed_at_ns = monotonic_ns()

        # Pass 1: rounds that reached GC_DONE but whose victim file may still
        # linger (kill between log-done and unlink).  These need no destination.
        for rnd in rounds:
            if rnd.done:
                victim = self.registry.get(rnd.seg_id)
                if victim is None:
                    continue
                if rnd.epoch and victim.epoch != rnd.epoch:
                    # The index was recycled into a newer segment generation
                    # after this round finished; its logged victim is gone.
                    continue
                if any(e.seg == rnd.seg_id for _b, e in self.mapping.items()):
                    self._sweep_and_finish(rnd.seg_id, gc_id=next(self._gc_id),
                                           policy="recover")
                else:
                    self._free_segment(victim)

        # Pass 2: unfinished rounds -> break-point reconcile + full sweep.
        for rnd in rounds:
            if not rnd.done:
                self._recover_unfinished_round(rnd)

        # The crashed foreground active segment is sealed (its in-memory
        # reservation counter is gone); allocate a fresh active segment.
        active_idx = state.get("active")
        if active_idx is not None and active_idx in self.registry:
            a = self.registry[active_idx]
            a.role = "sealed"
            a.sealed_at_ns = monotonic_ns()

        if not self.free_indices:
            # General pool empty (all surviving slots are occupied): run one
            # recovery sweep; GC allocation can draw from the reserve.
            self._recovery_free_one()
        self.active_seg = self.alloc_segment("fg")
        self.active_seg.role = "active"
        self._persist_state()
        self._emit({"event": "recovery_complete",
                    "segments_present": len(self.registry),
                    "free_total": self.free_count(),
                    "reserve": len(self._reserve),
                    "rounds_replayed": len(rounds),
                    "rounds_unfinished": sum(1 for r in rounds if not r.done)})

    def _recovery_free_one(self) -> None:
        entries = self.mapping.items()
        counts = self._loc_counts(entries)
        cands = self._candidates(counts)
        if not cands:
            raise VolumeError("recovery: no free segment and no GC candidate")
        chosen = min(cands, key=lambda c: (c.live, c.idx))
        self._sweep_and_finish(chosen.idx, gc_id=next(self._gc_id),
                               policy="recover")

    def _recover_unfinished_round(self, rnd: GcRoundRecord) -> None:
        victim = self.registry.get(rnd.seg_id)
        if victim is None:
            # Already reclaimed; make sure the round is closed in the log.
            self.gc_journal.done(rnd.gc_id, rnd.seg_id)
            return
        if rnd.epoch and victim.epoch != rnd.epoch:
            # The logged round belongs to a recycled generation; its moves
            # refer to a segment that no longer exists. Close the stale round.
            self.gc_journal.done(rnd.gc_id, rnd.seg_id)
            return
        # 1) Break-point resume: committed logged moves are skipped by the
        #    mapping recheck inside _gc_move_block; for moves whose mapping
        #    still points old but whose copied record is durable at the
        #    logged destination, commit the mapping directly.
        for mv in rnd.moves:
            cur = self.mapping.get(mv.bid)
            if cur is not None and cur.seg == mv.new_seg and cur.slot == mv.new_slot:
                continue
            if cur is not None and cur.seg == mv.old_seg:
                self._try_commit_logged_copy(mv)
        # 2) Sweep every block still live in the victim (covers moves not
        #    logged / not committed before the crash).
        self._sweep_and_finish(rnd.seg_id, gc_id=rnd.gc_id, policy=rnd.policy,
                               log_begin=False)

    def _try_commit_logged_copy(self, mv: GcMove) -> None:
        new_seg = self.registry.get(mv.new_seg)
        if new_seg is None or new_seg.fd is None:
            return  # destination gone -> full sweep will redo the move
        try:
            buf = codec.read_exact(
                new_seg.fd, REC_SIZE, mv.new_slot * REC_SIZE
            )
            if buf is None:
                return
            hdr = codec.parse_record(buf, self.config.block_size)
            if hdr.bid != mv.bid or hdr.version != mv.version:
                return
        except (ValueError, EOFError, OSError):
            return
        # Durable copy verified: finish the break-point commit.
        with self._bid_lock(mv.bid):
            cur = self.mapping.get(mv.bid)
            if cur is not None and cur.seg == mv.old_seg and cur.slot == mv.old_slot:
                self.mapping.commit(mv.bid, mv.new_seg, mv.new_slot, mv.version)

    def _sweep_and_finish(self, seg_id: int, gc_id: int, policy: str,
                          log_begin: bool = True) -> None:
        victim = self.registry.get(seg_id)
        if victim is None:
            return
        if self.gc_seg is victim:
            # The destination accumulator is the segment being swept (a
            # recovered state pointer can alias a round victim); relocate to
            # a fresh GC target before moving anything.
            self._rotate_gc_target()
        if log_begin:
            self.gc_journal.begin(gc_id, seg_id, policy, epoch=victim.epoch)
        entries = self.mapping.items()
        live_blocks = [(b, e) for b, e in entries if e.seg == seg_id]
        self._current_gc_id = gc_id
        for bid, entry in live_blocks:
            self._gc_move_block(bid, seg_id, entry.slot)
        self.gc_journal.done(gc_id, seg_id)
        self._free_segment(victim)

    # ============================================================ inspection
    def utilization_table(self) -> list[dict]:
        entries = self.mapping.items()
        counts = self._loc_counts(entries)
        table = []
        with self._reg_lock:
            segs = list(self.registry.values())
        for s in sorted(segs, key=lambda x: x.idx):
            live = counts.get(s.idx, 0)
            table.append({
                "seg": s.idx, "role": s.role,
                "live": live, "cap": s.cap,
                "util": round(live / s.cap, 4),
                "reserved": s.reserved, "committed": s.committed,
                "used": s.used,
                "bytes_on_disk": s.file_size(),
            })
        return table

    def verify_all(self, expected: Callable[[int], bytes] | None = None) -> dict:
        """Read every mapped block; optionally compare against expected(bid)."""
        bad = 0
        checked = 0
        with self.mapping._lock:  # stable snapshot of map
            bids = list(self.mapping.map.keys())
        for bid in bids:
            try:
                data = self.read(bid)
                checked += 1
                if expected is not None and data != expected(bid):
                    bad += 1
            except Exception as exc:  # noqa: BLE001
                bad += 1
                if bad <= 5:
                    self.gc_errors.append(f"verify bid {bid}: {exc!r}")
        return {"checked": checked, "mismatches": bad, "mapped_blocks": len(bids)}
