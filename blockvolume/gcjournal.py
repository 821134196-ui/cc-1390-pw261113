"""Checkpoint / break-point reclamation log.

File: ``gc/gc-checkpoint.log`` (append-only frames).

Protocol for one GC round on victim segment ``S`` with id ``gc_id``::

    GC_BEGIN(gc_id, S, policy)
    GC_MOVE (gc_id, bid, old=(S,slot), new=(G,slot'), version)   # per block
    ...
    GC_DONE (gc_id, S)

The log is the break-point record: after a crash, :meth:`replay_rounds`
returns every round and its recorded moves.  Recovery reconciles each
unfinished round against the authoritative mapping directory:

  * mapping already points at the recorded new location -> move committed;
  * mapping still points at the old location -> the move is redone
    (idempotent; the GC_MOVE frames tell us exactly which break-points exist).

Rounds are grouped by ``gc_id``; a ``GC_DONE`` frame closes the round.
"""

from __future__ import annotations

import os
import struct
import threading
from dataclasses import dataclass, field
from pathlib import Path

from . import codec

_BEGIN_NEW = struct.Struct("<QIQ")  # gc_id Q, seg_id I, epoch Q
_BEGIN_OLD = struct.Struct("<QI")  # legacy: gc_id Q, seg_id I
_KNOWN_POLICIES = {"lowutil", "benefit", "recover", "unknown"}


def _parse_begin(payload: bytes) -> tuple[int, int, int, str]:
    """Decode a GC_BEGIN payload, tolerating the pre-epoch layout."""
    if len(payload) >= _BEGIN_NEW.size:
        gc_id, seg_id, epoch = _BEGIN_NEW.unpack_from(payload, 0)
        name = payload[_BEGIN_NEW.size:].split(b"\x00", 1)[0].decode(
            "utf-8", "replace")
        if name in _KNOWN_POLICIES:
            return gc_id, seg_id, epoch, name
    gc_id, seg_id = _BEGIN_OLD.unpack_from(payload, 0)
    name = payload[_BEGIN_OLD.size:].split(b"\x00", 1)[0].decode(
        "utf-8", "replace")
    return gc_id, seg_id, 0, name


@dataclass
class GcMove:
    bid: int
    old_seg: int
    old_slot: int
    new_seg: int
    new_slot: int
    version: int


@dataclass
class GcRoundRecord:
    gc_id: int
    seg_id: int
    policy: str
    moves: list[GcMove] = field(default_factory=list)
    done: bool = False
    epoch: int = 0  # victim segment generation at BEGIN time


class GcJournal:
    def __init__(self, root: Path | str, fsync: bool = False, metrics=None):
        self.dir = Path(root) / "gc"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / "gc-checkpoint.log"
        self.fsync = fsync
        self.metrics = metrics
        self._lock = threading.Lock()
        self._fd = os.open(self.path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644)
        self._bytes = self.path.stat().st_size

    # ------------------------------------------------------------- append
    def _append(self, kind: int, payload: bytes) -> None:
        frame = codec.encode_frame(kind, payload)
        with self._lock:
            codec.write_all(self._fd, frame)
            if self.fsync:
                os.fsync(self._fd)
            self._bytes += len(frame)
            if self.metrics is not None:
                self.metrics.record_meta_bytes(gc_log=len(frame))

    def begin(self, gc_id: int, seg_id: int, policy: str, epoch: int = 0) -> None:
        # Payload: gc_id Q, seg_id I, victim epoch Q, policy name bytes.
        name = policy.encode("utf-8")[:64]
        payload = struct.pack("<QIQ", gc_id, seg_id, epoch) + name
        self._append(codec.GC_BEGIN, payload)

    def move(self, gc_id: int, m: GcMove) -> None:
        import struct
        payload = struct.pack(
            "<QQIIIIQ",
            gc_id, m.bid, m.old_seg, m.old_slot,
            m.new_seg, m.new_slot, m.version,
        )
        self._append(codec.GC_MOVE, payload)

    def done(self, gc_id: int, seg_id: int) -> None:
        import struct
        self._append(codec.GC_DONE, struct.pack("<QI", gc_id, seg_id))

    def resume_marker(self, gc_id: int, seg_id: int) -> None:
        import struct
        self._append(codec.GC_RESUME, struct.pack("<QI", gc_id, seg_id))

    # ------------------------------------------------------------- replay
    def replay_rounds(self) -> list[GcRoundRecord]:
        """Parse the log, repairing a torn tail."""
        rounds: dict[int, GcRoundRecord] = {}
        order: list[int] = []
        if not self.path.exists() or self.path.stat().st_size == 0:
            return []
        fd = os.open(self.path, os.O_RDONLY)
        try:
            size = self.path.stat().st_size
            pos = 0
            good_end = 0
            while pos < size:
                head = codec.read_exact(fd, codec.FRAME_HDR_SIZE, pos)
                if head is None:
                    break
                try:
                    kind, length, fcrc, _ = codec.decode_frame_header(head)
                except ValueError:
                    break
                if length > 1 << 20:
                    break
                payload = codec.read_exact(fd, length, pos + codec.FRAME_HDR_SIZE)
                if payload is None or len(payload) != length:
                    break
                if codec.crc32(head[:12] + payload) != fcrc:
                    break
                self._apply_frame(kind, payload, rounds, order)
                good_end = pos + codec.FRAME_HDR_SIZE + length
                pos = good_end
            if good_end < size:
                # Repair torn tail on a separate writable handle.
                wfd = os.open(self.path, os.O_RDWR)
                try:
                    os.ftruncate(wfd, good_end)
                    os.fsync(wfd)
                finally:
                    os.close(wfd)
        finally:
            os.close(fd)
        return [rounds[g] for g in order]

    @staticmethod
    def _apply_frame(kind, payload, rounds: dict[int, GcRoundRecord], order: list[int]) -> None:
        import struct
        if kind == codec.GC_BEGIN:
            gc_id, seg_id, epoch, name = _parse_begin(payload)
            if gc_id not in rounds:
                rounds[gc_id] = GcRoundRecord(gc_id, seg_id, name, epoch=epoch)
                order.append(gc_id)
            else:
                rounds[gc_id].seg_id = seg_id
                rounds[gc_id].policy = name
                rounds[gc_id].epoch = epoch
        elif kind == codec.GC_MOVE:
            (gc_id, bid, old_seg, old_slot, new_seg, new_slot,
             version) = struct.unpack_from("<QQIIIIQ", payload, 0)
            rec = rounds.get(gc_id)
            if rec is None:
                # Move frame without begin (torn begin impossible after crc);
                # create a placeholder so reconciliation still sees it.
                rec = GcRoundRecord(gc_id, old_seg, "unknown")
                rounds[gc_id] = rec
                order.append(gc_id)
            rec.moves.append(GcMove(
                bid=bid, old_seg=old_seg, old_slot=old_slot,
                new_seg=new_seg, new_slot=new_slot, version=version,
            ))
        elif kind in (codec.GC_DONE, codec.GC_RESUME):
            gc_id, seg_id = struct.unpack_from("<QI", payload, 0)
            rec = rounds.get(gc_id)
            if rec is not None and kind == codec.GC_DONE:
                rec.done = True

    def close(self) -> None:
        with self._lock:
            if self._fd is not None:
                try:
                    os.close(self._fd)
                except OSError:
                    pass
                self._fd = None


def struct_pack_begin(gc_id: int, seg_id: int, name: bytes) -> bytes:
    import struct
    return struct.pack("<QI", gc_id, seg_id) + name
