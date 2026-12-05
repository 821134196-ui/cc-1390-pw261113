"""Configuration for a block volume.

All physical layout parameters live here so that benchmark runs of different
policies are byte-for-byte comparable.
"""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path


@dataclasses.dataclass(frozen=True)
class VolumeConfig:
    # Logical block geometry
    block_size: int = 4096          # user-visible logical block size
    seg_records: int = 64           # fixed-size records per segment
    num_segments: int = 48          # fixed segment slots (physical budget)
    reserve_free: int = 2           # write headroom: fg alloc keeps >= this free

    # Durability / logging
    fsync_commit: bool = False       # fsync mapping WAL + gc log per commit
    wal_checkpoint_bytes: int = 262_144  # compact mapping snapshot at this WAL size

    # GC scheduling
    gc_policy: str = "lowutil"       # "lowutil" | "benefit"
    gc_kick_watermark: int = 10     # run background GC while free slots <= this
    max_victim_util: float = 0.92  # do not clean segments fuller than this (no garbage)
    gc_drain_round_limit: int = 50000  # safety cap for post-workload drain

    # Concurrency
    bid_lock_stripes: int = 256

    # Recovery
    recover_on_open: bool = True

    def __post_init__(self) -> None:
        if self.block_size <= 0:
            raise ValueError("block_size must be positive")
        if self.seg_records <= 0:
            raise ValueError("seg_records must be positive")
        if self.num_segments <= self.reserve_free + 1:
            raise ValueError(
                "num_segments must leave room for the reserve and one allocation"
            )
        if self.gc_policy not in ("lowutil", "benefit"):
            raise ValueError(f"unknown gc_policy {self.gc_policy!r}")

    @property
    def record_size(self) -> int:
        """Physical record size: header + one logical block."""
        from .codec import REC_SIZE
        return REC_SIZE

    @property
    def segment_bytes(self) -> int:
        return self.seg_records * self.record_size

    def to_dict(self) -> dict:
        return dataclasses.asdict(self)

    @classmethod
    def from_dict(cls, d: dict) -> "VolumeConfig":
        fields = {f.name for f in dataclasses.fields(cls)}
        return cls(**{k: v for k, v in d.items() if k in fields})

    def write_meta(self, root: Path) -> None:
        meta = root / "meta"
        meta.mkdir(parents=True, exist_ok=True)
        tmp = meta / "volume.json.tmp"
        tmp.write_text(json.dumps(self.to_dict(), indent=2, sort_keys=True))
        tmp.replace(meta / "volume.json")

    @classmethod
    def read_meta(cls, root: Path) -> "VolumeConfig":
        return cls.from_dict(json.loads((root / "meta" / "volume.json").read_text()))
