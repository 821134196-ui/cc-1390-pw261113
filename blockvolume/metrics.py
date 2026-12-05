"""Thread-safe metrics collection for a benchmark run."""

from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field


def percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    k = (len(sorted_values) - 1) * (pct / 100.0)
    lo = int(k)
    hi = min(lo + 1, len(sorted_values) - 1)
    frac = k - lo
    return sorted_values[lo] * (1 - frac) + sorted_values[hi] * frac


@dataclass
class Metrics:
    # Foreground writes
    fg_writes: int = 0
    fg_record_bytes: int = 0
    fg_user_bytes: int = 0
    write_latency_ns: list[int] = field(default_factory=list)

    # GC
    gc_rounds: int = 0
    gc_victims: int = 0
    gc_moved_records: int = 0
    gc_record_bytes: int = 0
    gc_race_skips: int = 0          # GC found mapping moved by foreground
    gc_bad_records: int = 0
    gc_duration_ns: int = 0
    gc_round_durations_ns: list[int] = field(default_factory=list)
    gc_victim_live: list[int] = field(default_factory=list)
    gc_victim_cap: list[int] = field(default_factory=list)
    gc_reclaimed_slots: int = 0     # slots returned to free list

    # Headroom stalls (foreground blocked in segment allocation)
    stall_events: int = 0
    stall_ns: int = 0
    stall_durations_ns: list[int] = field(default_factory=list)

    # Metadata
    mapping_wal_bytes: int = 0
    gc_log_bytes: int = 0
    checkpoints: int = 0

    _lock: threading.Lock = field(default_factory=threading.Lock, repr=False)

    def reset_phase(self) -> None:
        with self._lock:
            self.fg_writes = 0
            self.fg_record_bytes = 0
            self.fg_user_bytes = 0
            self.write_latency_ns.clear()
            self.gc_rounds = 0
            self.gc_victims = 0
            self.gc_moved_records = 0
            self.gc_record_bytes = 0
            self.gc_race_skips = 0
            self.gc_bad_records = 0
            self.gc_duration_ns = 0
            self.gc_round_durations_ns.clear()
            self.gc_victim_live.clear()
            self.gc_victim_cap.clear()
            self.gc_reclaimed_slots = 0
            self.stall_events = 0
            self.stall_ns = 0
            self.stall_durations_ns.clear()
            self.mapping_wal_bytes = 0
            self.gc_log_bytes = 0
            self.checkpoints = 0

    # ---- recorders (each takes the lock; lists are bounded in practice) ----
    def record_fg_write(self, record_bytes: int, user_bytes: int, lat_ns: int) -> None:
        with self._lock:
            self.fg_writes += 1
            self.fg_record_bytes += record_bytes
            self.fg_user_bytes += user_bytes
            self.write_latency_ns.append(lat_ns)

    def record_stall(self, ns: int) -> None:
        with self._lock:
            self.stall_events += 1
            self.stall_ns += ns
            self.stall_durations_ns.append(ns)

    def record_gc_round(
        self,
        duration_ns: int,
        victim_live: int,
        victim_cap: int,
        moved: int,
        race_skips: int,
        bad: int,
        reclaimed_slots: int,
    ) -> None:
        with self._lock:
            self.gc_rounds += 1
            self.gc_victims += 1
            self.gc_duration_ns += duration_ns
            self.gc_round_durations_ns.append(duration_ns)
            self.gc_victim_live.append(victim_live)
            self.gc_victim_cap.append(victim_cap)
            # moved record/byte totals are accumulated via record_gc_moves
            self.gc_race_skips += race_skips
            self.gc_bad_records += bad
            self.gc_reclaimed_slots += reclaimed_slots

    def record_gc_moves(self, records: int, record_bytes: int) -> None:
        with self._lock:
            self.gc_moved_records += records
            self.gc_record_bytes += record_bytes

    def record_meta_bytes(self, wal: int = 0, gc_log: int = 0) -> None:
        with self._lock:
            self.mapping_wal_bytes += wal
            self.gc_log_bytes += gc_log

    def record_checkpoint(self) -> None:
        with self._lock:
            self.checkpoints += 1

    def snapshot(self) -> dict:
        with self._lock:
            wl = sorted(self.write_latency_ns)
            sl = sorted(self.stall_durations_ns)
            gl = sorted(self.gc_round_durations_ns)
            out = {
                "fg_writes": self.fg_writes,
                "fg_record_bytes": self.fg_record_bytes,
                "fg_user_bytes": self.fg_user_bytes,
                "write_latency_ns": {
                    "p50": percentile(wl, 50),
                    "p95": percentile(wl, 95),
                    "p99": percentile(wl, 99),
                    "max": wl[-1] if wl else 0,
                    "mean": (sum(wl) / len(wl)) if wl else 0,
                },
                "gc_rounds": self.gc_rounds,
                "gc_victims": self.gc_victims,
                "gc_moved_records": self.gc_moved_records,
                "gc_record_bytes": self.gc_record_bytes,
                "gc_race_skips": self.gc_race_skips,
                "gc_bad_records": self.gc_bad_records,
                "gc_duration_ns": self.gc_duration_ns,
                "gc_round_latency_ns": {
                    "p50": percentile(gl, 50),
                    "p95": percentile(gl, 95),
                    "p99": percentile(gl, 99),
                    "max": gl[-1] if gl else 0,
                    "mean": (sum(gl) / len(gl)) if gl else 0,
                },
                "gc_victim_util_mean": (
                    sum(l / c for l, c in zip(self.gc_victim_live, self.gc_victim_cap))
                    / len(self.gc_victim_live)
                    if self.gc_victim_live
                    else 0.0
                ),
                "gc_victim_live_mean": (
                    sum(self.gc_victim_live) / len(self.gc_victim_live)
                    if self.gc_victim_live
                    else 0
                ),
                "gc_reclaimed_slots": self.gc_reclaimed_slots,
                "stall_events": self.stall_events,
                "stall_ns": self.stall_ns,
                "stall_ms": self.stall_ns / 1e6,
                "stall_latency_ns": {
                    "p50": percentile(sl, 50),
                    "p95": percentile(sl, 95),
                    "p99": percentile(sl, 99),
                    "max": sl[-1] if sl else 0,
                    "mean": (sum(sl) / len(sl)) if sl else 0,
                },
                "mapping_wal_bytes": self.mapping_wal_bytes,
                "gc_log_bytes": self.gc_log_bytes,
                "checkpoints": self.checkpoints,
            }
            # Derived amplification (data path only, record-header included).
            user = self.fg_user_bytes or 1
            out["write_amplification_data"] = (
                self.fg_record_bytes + self.gc_record_bytes
            ) / user
            out["write_amplification_records"] = (
                self.fg_writes + self.gc_moved_records
            ) / max(self.fg_writes, 1)
            out["gc_overhead_ratio"] = (
                self.gc_record_bytes / self.fg_record_bytes
                if self.fg_record_bytes
                else 0.0
            )
            out["meta_bytes_total"] = self.mapping_wal_bytes + self.gc_log_bytes
            out["write_amplification_total_incl_meta"] = (
                self.fg_record_bytes
                + self.gc_record_bytes
                + self.mapping_wal_bytes
                + self.gc_log_bytes
            ) / user
            return out


def now_ns() -> int:
    return time.perf_counter_ns()
