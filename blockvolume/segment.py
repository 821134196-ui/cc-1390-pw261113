"""A fixed-slot segment backed by a real block file.

A segment is ``seg_records`` fixed-size records.  Foreground segments use
slot reservation (threads claim slots up front, then write at their offset
under the per-bid lock); GC target segments are written sequentially by the
single GC thread.  A segment becomes GC-eligible only once every reserved
slot has been committed to the mapping (``committed == cap``), so GC never
observes a half-written record of a live mapping entry.
"""

from __future__ import annotations

import os
import threading
from pathlib import Path

from .codec import REC_SIZE


class Segment:
    __slots__ = (
        "idx", "path", "cap", "role", "kind", "fd", "lock",
        "reserved", "committed", "used", "sealed_at_ns", "epoch",
    )

    def __init__(self, idx: int, path: Path | str, cap: int, role: str,
                 kind: str = "fg", epoch: int = 0):
        self.idx = idx
        self.path = Path(path)
        self.cap = cap
        self.role = role              # 'active' | 'gc' | 'sealed'
        self.kind = kind              # 'fg' (foreground) | 'gc' (reclamation)
        self.epoch = epoch            # generation token: bumps per alloc of idx
        self.fd: int | None = None
        self.lock = threading.Lock()
        self.reserved = 0             # fg: slots claimed
        self.committed = 0            # fg: mapping commits landing here
        self.used = 0                # gc: sequential records written
        self.sealed_at_ns: int | None = None

    def gc_ready(self) -> bool:
        """A sealed segment may be selected as a GC victim.

        GC-origin segments are written sequentially and every record is
        mapping-committed before the next one is written, so sealing (or a
        full target) is sufficient.  Foreground segments use slot reservation
        with out-of-order completion: wait until every claimed slot has been
        committed to the mapping.
        """
        if self.kind == "gc":
            return True
        return self.committed >= self.cap

    @property
    def capacity_bytes(self) -> int:
        return self.cap * REC_SIZE

    def open_fd(self, existing: bool = False) -> None:
        flags = os.O_RDWR | os.O_CREAT
        if not existing:
            # Fresh allocation from the free list: the path must not linger.
            flags |= os.O_EXCL if not self.path.exists() else 0
        self.fd = os.open(str(self.path), flags, 0o644)

    def claim(self) -> int | None:
        """Claim the next foreground slot; None when the segment is full."""
        with self.lock:
            if self.reserved >= self.cap:
                return None
            slot = self.reserved
            self.reserved += 1
            return slot

    def note_commit(self) -> int:
        with self.lock:
            self.committed += 1
            return self.committed

    def close_fd(self) -> None:
        if self.fd is not None:
            try:
                os.close(self.fd)
            except OSError:
                pass
            self.fd = None

    def file_size(self) -> int:
        return self.path.stat().st_size if self.path.exists() else 0
