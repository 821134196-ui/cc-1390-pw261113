"""End-to-end and unit tests for the append-only block volume.

Run from the repo root::

    PYTHONPATH=/workspace python3 -m unittest discover -s tests -v
    # or simply: python3 tests/test_engine.py

The concurrency tests build an exact linearization oracle from the volume's
``on_commit`` hook (fired in commit order under the per-bid lock), so a stale
or missing value after concurrent writers + background GC is a real failure.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

from blockvolume import codec  # noqa: E402
from blockvolume.config import VolumeConfig  # noqa: E402
from blockvolume.metrics import Metrics  # noqa: E402
from blockvolume.policy import (  # noqa: E402
    BenefitPolicy,
    Candidate,
    LowUtilPolicy,
    monotonic_ns,
)
from blockvolume.volume import BlockVolume  # noqa: E402
from blockvolume.workload import (  # noqa: E402
    WorkloadSpec,
    expected_from_commit_observer,
    latest_done_per_bid,
    make_payload,
    payload_op_index,
    run_overwrite,
    run_populate,
    verify_payloads,
)


def tiny_config(**overrides) -> VolumeConfig:
    base = dict(
        block_size=4096,
        seg_records=8,
        num_segments=12,
        reserve_free=2,
        fsync_commit=False,
        wal_checkpoint_bytes=65536,
        gc_policy="lowutil",
        max_victim_util=0.95,
        bid_lock_stripes=64,
    )
    base.update(overrides)
    return VolumeConfig(**base)


def merge_done_logs(*paths: Path) -> dict[int, int]:
    latest: dict[int, int] = {}
    for p in paths:
        if p and Path(p).exists():
            for bid, op in latest_done_per_bid(p).items():
                if bid not in latest or op > latest[bid]:
                    latest[bid] = op
    return latest


class CodecTests(unittest.TestCase):
    def test_record_roundtrip_and_crc(self):
        data = bytes((i * 7 + 3) & 0xFF for i in range(4096))
        rec = codec.build_record(42, 3, 99, data, flags=codec.FLAG_GC_COPY)
        self.assertEqual(len(rec), codec.REC_SIZE)
        hdr = codec.parse_record(rec)
        self.assertEqual((hdr.bid, hdr.version, hdr.seq, hdr.flags),
                         (42, 3, 99, codec.FLAG_GC_COPY))
        self.assertEqual(codec.record_data(rec), data)

        bad = bytearray(rec)
        bad[60] ^= 0xFF  # flip a data byte
        with self.assertRaises(ValueError):
            codec.parse_record(bytes(bad))

        bad_hdr = bytearray(rec)
        bad_hdr[8] ^= 0x01  # flip bid byte (header crc covers it)
        with self.assertRaises(ValueError):
            codec.parse_record(bytes(bad_hdr))

    def test_frame_roundtrip(self):
        payload = b"\x01\x02" * 30
        frame = codec.encode_frame(codec.GC_MOVE, payload)
        kind, length, fcrc, hsize = codec.decode_frame_header(frame[:16])
        self.assertEqual((kind, length, hsize), (codec.GC_MOVE, len(payload), 16))
        self.assertEqual(codec.crc32(frame[:12] + payload), fcrc)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-life-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_create_write_read_reopen(self):
        root = self.tmp / "vol"
        cfg = tiny_config(wal_checkpoint_bytes=4096)
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        payloads = {b: make_payload(b, b) for b in range(24)}
        for bid, p in payloads.items():
            vol.write(bid, p)
        for bid, p in payloads.items():
            self.assertEqual(vol.read(bid), p)
        rep = vol.verify_all()
        self.assertEqual(rep["mismatches"], 0, rep)
        self.assertEqual(rep["checked"], 24)
        vol.close()

        v2 = BlockVolume.open(root, metrics=Metrics())
        try:
            for bid, p in payloads.items():
                self.assertEqual(v2.read(bid), p, f"bid {bid} after reopen")
            rep2 = v2.verify_all()
            self.assertEqual(rep2["mismatches"], 0, rep2)
            # Real block files and mapping directory exist on disk.
            self.assertTrue((root / "segments").is_dir())
            self.assertTrue(list((root / "segments").glob("seg-*.blk")))
            self.assertTrue((root / "mapping" / "snapshot.bin").exists()
                            or (root / "mapping" / "wal.log").exists())
            self.assertTrue((root / "gc" / "gc-checkpoint.log").exists())
            self.assertTrue((root / "meta" / "volume.json").exists())
        finally:
            v2.close()


class WorkloadCorrectnessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-work-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _run_scenario(self, shard: str, workers: int, overwrite_ops: int,
                       num_blocks: int, policy: str, seed: int,
                       expect_races: bool):
        root = self.tmp / f"vol-{shard}"
        init_log = self.tmp / f"init-{shard}.log"
        ow_log = self.tmp / f"ow-{shard}.log"
        cfg = tiny_config(gc_policy=policy)
        metrics = Metrics()
        vol = BlockVolume.create(root, cfg, metrics=metrics)
        latest_payload, on_commit = expected_from_commit_observer()
        vol.on_commit = on_commit

        spec = WorkloadSpec(
            seed=seed, num_blocks=num_blocks, overwrite_ops=overwrite_ops,
            workers=workers, distribution="uniform", shard=shard,
        )
        with open(init_log, "w") as fh:
            run_populate(vol, spec, done_log=fh)
        metrics.reset_phase()  # measure only the overwrite window

        events = []
        vol.event_sink = events.append
        vol.start_gc()
        try:
            run_overwrite(vol, spec, done_log_path=ow_log)
            vol.stop_gc()
            drain = vol.gc_drain()
        finally:
            vol.stop_gc()

        self.assertEqual(vol.gc_errors, [], f"GC errors: {vol.gc_errors[:3]}")
        self.assertFalse(drain["limited"], f"drain hit safety cap: {drain}")

        # Exact oracle 1: commit-order observer (valid for any sharding; it
        # records the payload of the last foreground commit under the bid
        # lock, i.e. the linearization point the engine must serve).
        oracle_bad = [b for b in range(num_blocks)
                      if b in latest_payload and vol.read(b) != latest_payload[b]]
        self.assertEqual(oracle_bad, [], f"observer oracle mismatches: {oracle_bad[:10]}")
        self.assertEqual(len(latest_payload), num_blocks)

        # Exact oracle 2: deterministic done log.  This is a valid per-bid
        # ordering only with affinity sharding (one worker owns each bid and
        # applies its ops in stream order).  Under index striping the same bid
        # is updated by different threads and commit order can invert op
        # index, so the max-op log is intentionally NOT used there.
        expected_op = merge_done_logs(init_log, ow_log)
        if shard == "affinity":
            self.assertEqual(set(expected_op), set(range(num_blocks)))
            bad = verify_payloads(vol, expected_op)
            self.assertEqual(bad, [], f"done-log payload mismatches: {bad[:10]}")

        rep = vol.verify_all()
        self.assertEqual(rep["mismatches"], 0, rep)
        snap = metrics.snapshot()
        if expect_races:
            self.assertGreater(
                snap["gc_race_skips"], 0,
                "expected GC-vs-rewrite recheck skips under index sharding",
            )
        # Converged: no candidate survives the drain.
        self.assertFalse(vol.has_candidate())

        # Persistence: reopen and re-check against the commit-order oracle.
        vol.close()
        m2 = Metrics()
        v2 = BlockVolume.open(root, metrics=m2)
        try:
            for b in range(num_blocks):
                self.assertEqual(v2.read(b), latest_payload[b],
                                 f"reopen observer mismatch bid {b}")
            if shard == "affinity":
                bad2 = verify_payloads(v2, expected_op)
                self.assertEqual(bad2, [], f"reopen done-log mismatches: {bad2[:10]}")
            self.assertEqual(v2.verify_all()["mismatches"], 0)
        finally:
            v2.close()
        return snap, drain, events

    def test_affinity_sharding_multithreaded(self):
        snap, drain, _ = self._run_scenario(
            shard="affinity", workers=4, overwrite_ops=1200,
            num_blocks=64, policy="lowutil", seed=20261126,
            expect_races=False,
        )
        self.assertGreater(snap["fg_writes"], 0)
        self.assertGreater(snap["gc_moved_records"], 0)
        self.assertLess(snap["write_amplification_data"], 6.0)

    def test_index_sharding_cross_thread_same_bid_race(self):
        # Maximal same-bid cross-thread interleaving + aggressive GC: the
        # bid-lock recheck protocol must never lose or stale-commit a update.
        snap, drain, _ = self._run_scenario(
            shard="index", workers=6, overwrite_ops=3000,
            num_blocks=48, policy="benefit", seed=424242,
            expect_races=True,
        )
        self.assertGreater(snap["gc_rounds"], 10)


class HeadroomTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-space-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_reserve_protects_gc_and_fg_waits_measure_stall(self):
        root = self.tmp / "vol"
        cfg = tiny_config(seg_records=8, num_segments=8, reserve_free=2)
        metrics = Metrics()
        vol = BlockVolume.create(root, cfg, metrics=metrics)
        try:
            # General foreground pool exhaustion (create already consumed one).
            extra = []
            while vol.general_free_count() > 0:
                extra.append(vol.alloc_segment("fg"))
            self.assertEqual(vol.general_free_count(), 0)
            self.assertEqual(len(vol._reserve), 2)  # headroom untouched by fg

            # GC destination allocation draws the protected reserve first,
            # never blocking on the exhausted general pool.
            g1 = vol.alloc_segment("gc")
            g2 = vol.alloc_segment("gc")
            self.assertEqual(len(vol._reserve), 0)
            self.assertIn(g1.idx, {6, 7})

            outcome: dict = {}

            def fg_waiter():
                try:
                    outcome["seg"] = vol.alloc_segment("fg")
                except Exception as exc:  # noqa: BLE001
                    outcome["err"] = repr(exc)

            t = threading.Thread(target=fg_waiter, name="fg-waiter")
            t.start()
            time.sleep(0.3)
            self.assertTrue(t.is_alive(), "fg alloc should block with empty pool")
            self.assertEqual(metrics.snapshot()["stall_events"], 0)

            # Returned indices refill the protected GC reserve first (the
            # liveness-critical path); two frees restore it to target.
            r1 = extra.pop()
            vol._free_segment(r1)
            self.assertEqual(len(vol._reserve), 1)
            r2 = extra.pop()
            vol._free_segment(r2)
            self.assertEqual(len(vol._reserve), 2)

            # The next returned index finds the reserve full and is routed to
            # the blocked foreground waiter (waiter-priority general pool).
            wake_victim = extra.pop()
            wake_idx = wake_victim.idx
            vol._free_segment(wake_victim)
            t.join(timeout=5)
            self.assertFalse(t.is_alive(), "fg waiter did not wake after free")
            self.assertNotIn("err", outcome, outcome.get("err"))
            self.assertEqual(outcome["seg"].idx, wake_idx)

            snap = metrics.snapshot()
            self.assertGreaterEqual(snap["stall_events"], 1)
            self.assertGreater(snap["stall_ns"], 0)

            # Foreground allocation never consumed the protected reserve.
            self.assertEqual(len(vol._reserve), 2)
        finally:
            vol.close()


class PolicyTests(unittest.TestCase):
    def test_lowutil_picks_min_live(self):
        now = monotonic_ns()
        cands = [
            Candidate(idx=3, live=20, cap=64, sealed_at_ns=now),
            Candidate(idx=1, live=4, cap=64, sealed_at_ns=now),
            Candidate(idx=9, live=4, cap=64, sealed_at_ns=now),
        ]
        self.assertEqual(LowUtilPolicy().choose(cands, now).idx, 1)  # tie -> idx

    def test_benefit_can_prefer_older_higher_live_segment(self):
        now = monotonic_ns()
        old = now - 120 * 10**9  # 120 s old -> age weight capped at 4
        # A: few live but brand new (yield 7, weight ~1) -> score ~7
        a = Candidate(idx=0, live=8, cap=64, sealed_at_ns=now)
        # B: more live but very old (yield 13/3≈4.33, weight 4) -> ~17.3
        b = Candidate(idx=1, live=12, cap=64, sealed_at_ns=old)
        pol = BenefitPolicy()
        self.assertGreater(pol.score(b, now), pol.score(a, now))
        chosen = pol.choose([a, b], now)
        self.assertEqual(chosen.idx, 1)
        # The fixed low-util rule would instead pick A (live 8 < 12):
        self.assertEqual(LowUtilPolicy().choose([a, b], now).idx, 0)

    def test_benefit_picks_high_yield_when_ages_equal(self):
        now = monotonic_ns()
        cands = [
            Candidate(idx=0, live=30, cap=64, sealed_at_ns=now - 10**9),
            Candidate(idx=1, live=5, cap=64, sealed_at_ns=now - 10**9),
        ]
        self.assertEqual(BenefitPolicy().choose(cands, now).idx, 1)


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-rec-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _populated_partial(self, root: Path, k: int = 36):
        cfg = tiny_config()
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        for bid in range(k):
            vol.write(bid, make_payload(bid, bid))
        return vol, cfg

    def test_unfinished_round_sweep_resumes(self):
        root = self.tmp / "vol"
        vol, _cfg = self._populated_partial(root)
        try:
            entries = vol.mapping.items()
            counts = vol._loc_counts(entries)
            cands = vol._candidates(counts)
            # Sequential 36-block populate leaves seg 9 fully live & sealed
            # (util 1.0, filtered) -- craft an interrupted round directly on
            # the known full segment seg-0009.
            victim = vol.registry[9]
            self.assertEqual(victim.role, "sealed")
            gid = next(vol._gc_id)
            vol._current_gc_id = gid
            vol._rotate_gc_target()  # draws the protected reserve (idx 10)
            gc_idx = vol.gc_seg.idx
            vol.gc_journal.begin(gid, victim.idx, "lowutil")
            # One logged+committed move before the simulated crash.
            status, mv, _n = vol._gc_move_block(0, victim.idx, 0)
            self.assertEqual(status, "moved")
            self.assertIsNotNone(mv)
            # No GC_DONE, victim file left in place -> crash here.
        finally:
            vol.close()

        events = []
        v2 = BlockVolume.open(root, metrics=Metrics(), event_sink=events.append)
        try:
            rec = [e for e in events if e.get("event") == "recovery_complete"]
            self.assertEqual(len(rec), 1, events)
            self.assertEqual(rec[0]["rounds_unfinished"], 1)
            self.assertEqual(v2.verify_all()["mismatches"], 0)
            for bid in range(36):
                self.assertEqual(v2.read(bid), make_payload(bid, bid),
                                 f"bid {bid} after recovery")
            # Victim index is reclaimed and immediately recycled as the new
            # active segment at the same path; no mapping may reference it.
            table = {t["seg"]: t for t in v2.utilization_table()}
            self.assertEqual(table[9]["role"], "active")
            self.assertEqual(table[9]["live"], 0)
            self.assertFalse(any(e.seg == 9 for _b, e in v2.mapping.items()))
            # The original round is now closed in the checkpoint log.
            rounds = v2.gc_journal.replay_rounds()
            mine = [r for r in rounds if r.gc_id == gid]
            self.assertTrue(mine and mine[0].done)
        finally:
            v2.close()

    def test_breakpoint_logged_copy_without_mapping_commit(self):
        root = self.tmp / "vol"
        vol, _cfg = self._populated_partial(root)
        try:
            victim = vol.registry[9]
            gid = next(vol._gc_id)
            vol._current_gc_id = gid
            vol._rotate_gc_target()
            g = vol.gc_seg
            gc_idx = g.idx
            self.assertIn(gc_idx, (10, 11))
            vol.gc_journal.begin(gid, victim.idx, "benefit")

            # Simulate a move whose copied record is durable at the logged
            # destination but whose mapping commit never happened (kill
            # between pwrite/journal-move and mapping.commit).
            entry = vol.mapping.get(0)
            self.assertEqual((entry.seg, entry.slot), (9, 0))
            src = codec.read_exact(victim.fd, codec.REC_SIZE, 0)
            hdr = codec.parse_record(src)
            data = codec.record_data(src)
            copy = codec.build_record(0, hdr.version, 777, data,
                                      flags=codec.FLAG_GC_COPY)
            codec.write_all(g.fd, copy, 0)
            from blockvolume.gcjournal import GcMove
            mv = GcMove(bid=0, old_seg=9, old_slot=0,
                        new_seg=gc_idx, new_slot=0, version=hdr.version)
            vol.gc_journal.move(gid, mv)
            # mapping deliberately left pointing at the old location
        finally:
            vol.close()

        events = []
        v2 = BlockVolume.open(root, metrics=Metrics(), event_sink=events.append)
        try:
            rec = [e for e in events if e.get("event") == "recovery_complete"]
            self.assertEqual(len(rec), 1, events)
            self.assertEqual(rec[0]["rounds_unfinished"], 1)
            # Break-point commit reconciles bid 0 to the durable copy.
            e0 = v2.mapping.get(0)
            self.assertEqual((e0.seg, e0.slot), (gc_idx, 0))
            self.assertEqual(v2.read(0), make_payload(0, 0))
            self.assertEqual(v2.verify_all()["mismatches"], 0)
            for bid in range(36):
                self.assertEqual(v2.read(bid), make_payload(bid, bid))
            self.assertFalse(any(e.seg == 9 for _b, e in v2.mapping.items()))
        finally:
            v2.close()


class AllocationResilienceTests(unittest.TestCase):
    """Regression for the tight-scenario wedge found in the full matrix:
    a transient PermissionError from the 9p metadata layer after a pool pop
    but before registry insertion used to leak the index forever."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-alloc-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def _assert_budget_closed(self, vol: BlockVolume):
        with vol._space_cond:
            owned = (set(vol.free_indices) | set(vol._reserve)
                     | set(vol._claims))
            with vol._reg_lock:
                owned |= set(vol.registry)
        self.assertEqual(owned, set(range(vol.config.num_segments)),
                         f"index budget drift: missing="
                         f"{sorted(set(range(vol.config.num_segments)) - owned)} "
                         f"extra={sorted(owned - set(range(vol.config.num_segments)))}")

    def test_post_pop_failure_rolls_index_back_to_source_pool(self):
        root = self.tmp / "vol"
        cfg = tiny_config(seg_records=8, num_segments=8, reserve_free=2)
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        try:
            # Fresh layout: reserve=[7,6] (LIFO), active idx=5, general=[0..4].
            g_ok = vol.alloc_segment("gc")  # pops reserve tail -> 6
            self.assertEqual(g_ok.idx, 6)
            self.assertEqual(vol._reserve, [7])
            self._assert_budget_closed(vol)

            def boom():
                raise PermissionError(13, "simulated 9p EACCES")

            vol._persist_seg_epochs = boom  # instance attr: called with no self
            vol._ALLOC_CONSTRUCT_DELAYS = (0.0,)  # one fast retry then give up

            # GC claim pops reserve tail -> 7; every construction attempt
            # fails; the index must be returned to the protected reserve.
            with self.assertRaises(PermissionError):
                vol.alloc_segment("gc")
            self.assertEqual(vol._reserve, [7])
            self.assertEqual(vol._claims, set())
            self.assertFalse((root / "segments" / "seg-0007.blk").exists())
            self._assert_budget_closed(vol)

            # FG claim comes from the general pool tail (idx 4) and rolls back.
            with self.assertRaises(PermissionError):
                vol.alloc_segment("fg")
            self.assertIn(4, vol.free_indices)
            self.assertEqual(vol._claims, set())
            self._assert_budget_closed(vol)

            # Restore the class method; rolled-back indices are reusable and
            # the volume is fully functional.
            del vol._persist_seg_epochs
            g7 = vol.alloc_segment("gc")
            self.assertEqual(g7.idx, 7)
            f4 = vol.alloc_segment("fg")
            self.assertEqual(f4.idx, 4)
            self._assert_budget_closed(vol)
            self.assertEqual(vol.verify_all()["mismatches"], 0)
        finally:
            vol.close()

    def test_transient_persist_error_is_retried_in_place(self):
        root = self.tmp / "vol"
        cfg = tiny_config(num_segments=8, reserve_free=2)
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        try:
            orig_persist = vol._persist_seg_epochs
            state = {"calls": 0}

            def flaky():
                state["calls"] += 1
                if state["calls"] == 1:
                    raise PermissionError(13, "transient metadata hiccup")
                return orig_persist()

            vol._persist_seg_epochs = flaky
            vol._ALLOC_CONSTRUCT_DELAYS = (0.0,)
            seg = vol.alloc_segment("gc")  # first attempt faults, retry wins
            self.assertGreaterEqual(state["calls"], 2)
            self.assertIn(seg.idx, vol.registry)
            self.assertEqual(vol._claims, set())
            self._assert_budget_closed(vol)
        finally:
            vol.close()

    def test_reconcile_recovers_lost_index_and_orphan_files(self):
        root = self.tmp / "vol"
        cfg = tiny_config(num_segments=12, reserve_free=2)
        vol = BlockVolume.create(root, cfg, metrics=Metrics())
        try:
            # 1) A leaked budget index with no segment file (the wedge bug).
            with vol._space_cond:
                lost = vol.free_indices.pop()
            self.assertNotIn(lost, vol.registry)
            rec = vol.reconcile_accounting()
            self.assertIn(lost, rec["returned"])
            self._assert_budget_closed(vol)

            # 2) An orphan file for an index that is still pooled: file is
            #    removed but the pool entry is not duplicated.
            with vol._space_cond:
                pooled = vol.free_indices[-1]
            orphan = vol._seg_path(pooled)
            orphan.touch()
            rec = vol.reconcile_accounting()
            self.assertIn(pooled, rec["orphans_unlinked"])
            self.assertFalse(orphan.exists())
            self.assertIn(pooled, vol.free_indices)
            self._assert_budget_closed(vol)

            # 3) An orphan file for a fully lost index: unlink AND recycle.
            with vol._space_cond:
                lost2 = vol.free_indices.pop()
            vol._seg_path(lost2).write_bytes(b"orphan" * 20)
            rec = vol.reconcile_accounting()
            self.assertIn(lost2, rec["orphans_unlinked"])
            self.assertIn(lost2, rec["returned"])
            self.assertFalse(vol._seg_path(lost2).exists())
            self._assert_budget_closed(vol)
        finally:
            vol.close()


class TightGeometryRegressionTests(unittest.TestCase):
    """Same slot/live ratio as the benchmark 'tight' scenario (1.25x), at
    small scale: sustained 4-worker overwrite + background GC must complete,
    converge and verify, with the index-budget union closed at all times."""

    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="bv-test-tight-"))

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_tight_ratio_sustained_overwrite_completes(self):
        root = self.tmp / "vol"
        cfg = tiny_config(
            seg_records=16, num_segments=20, reserve_free=2,
            wal_checkpoint_bytes=16384, gc_policy="lowutil",
            max_victim_util=0.90, bid_lock_stripes=64,
        )
        metrics = Metrics()
        vol = BlockVolume.create(root, cfg, metrics=metrics)
        violations: list = []
        stop_watch = threading.Event()

        def watch_accounting() -> None:
            while not stop_watch.is_set():
                try:
                    with vol._space_cond:
                        owned = (set(vol.free_indices) | set(vol._reserve)
                                 | set(vol._claims))
                        with vol._reg_lock:
                            owned |= set(vol.registry)
                    if owned != set(range(cfg.num_segments)):
                        missing = sorted(set(range(cfg.num_segments)) - owned)
                        extra = sorted(owned - set(range(cfg.num_segments)))
                        violations.append((missing, extra))
                except Exception:  # noqa: BLE001
                    pass
                stop_watch.wait(0.02)

        watcher = threading.Thread(target=watch_accounting, name="budget-watch",
                                   daemon=True)
        watcher.start()
        init_log = self.tmp / "init.log"
        ow_log = self.tmp / "ow.log"
        try:
            spec = WorkloadSpec(
                seed=20261127, num_blocks=256, overwrite_ops=3000,
                workers=4, distribution="uniform", shard="affinity",
            )
            with open(init_log, "w") as fh:
                run_populate(vol, spec, done_log=fh)
            metrics.reset_phase()
            vol.start_gc()
            try:
                run_overwrite(vol, spec, done_log_path=ow_log)
                vol.stop_gc(timeout=60)
            finally:
                vol.stop_gc(timeout=30)
            drain = vol.gc_drain()
            snap = metrics.snapshot()

            self.assertEqual(vol.gc_errors, [], f"GC errors: {vol.gc_errors[:3]}")
            self.assertFalse(drain["limited"], f"drain capped: {drain}")
            self.assertGreater(snap["gc_rounds"], 10)
            with vol._space_cond:
                self.assertEqual(vol._claims, set())
            self.assertEqual(vol.free_count() + vol.used_segment_count(),
                             cfg.num_segments)

            expected = merge_done_logs(init_log, ow_log)
            bad = verify_payloads(vol, expected, cfg.block_size)
            self.assertEqual(bad, [], f"done-log mismatches: {bad[:10]}")
            self.assertEqual(vol.verify_all()["mismatches"], 0)
            vol.close()

            v2 = BlockVolume.open(root, metrics=Metrics())
            try:
                bad2 = verify_payloads(v2, expected, cfg.block_size)
                self.assertEqual(bad2, [], f"reopen mismatches: {bad2[:10]}")
                self.assertEqual(v2.verify_all()["mismatches"], 0)
            finally:
                v2.close()
        finally:
            stop_watch.set()
            watcher.join(timeout=2)
        self.assertEqual(violations, [],
                         f"accounting invariant violations: {violations[:5]}")


class CrashScriptIntegrationTests(unittest.TestCase):
    """Runs scripts/crash_test.py --quick as a real SIGKILL/recover demo."""

    def test_crash_test_script_passes(self):
        out = Path(tempfile.mkdtemp(prefix="bv-test-crash-")) / "crash.json"
        script = REPO_ROOT / "scripts" / "crash_test.py"
        if not script.exists():
            self.skipTest("scripts/crash_test.py not present yet")
        proc = subprocess.run(
            [sys.executable, str(script), "--quick", "--out", str(out)],
            cwd=str(REPO_ROOT),
            capture_output=True, text=True, timeout=300,
            env={**os.environ, "PYTHONPATH": str(REPO_ROOT)},
        )
        self.assertEqual(proc.returncode, 0,
                         f"crash_test failed:\nSTDOUT:\n{proc.stdout[-3000:]}\n"
                         f"STDERR:\n{proc.stderr[-3000:]}")
        result = json.loads(out.read_text())
        self.assertTrue(result["pass"], json.dumps(result, indent=2)[:2000])
        self.assertGreaterEqual(result["cycles"], 1)
        for cyc in result["cycles_detail"]:
            self.assertEqual(cyc["verify_mismatches_after_reopen"], 0)
            self.assertEqual(cyc["verify_mismatches_final"], 0)
            self.assertEqual(cyc["gc_errors"], [])


if __name__ == "__main__":
    unittest.main(verbosity=2)
