"""Mapping directory: authoritative bid -> physical location map.

The directory ``mapping/`` contains:
  * ``snapshot.bin``  -- atomic full snapshot (tmp file + replace + dir fsync)
  * ``wal.log``       -- append-only absolute-location commit frames

Recovery loads the snapshot (if any) and replays WAL frames in order; a torn
tail (process killed mid-frame) is truncated.  Checkpointing writes a fresh
snapshot and truncates the WAL while holding the commit lock, so the
snapshot+WAL pair is always recoverable.
"""

from __future__ import annotations

import os
import struct
import threading
from dataclasses import dataclass
from pathlib import Path

from . import codec

SNAP_NAME = "snapshot.bin"
WAL_NAME = "wal.log"
SNAP_TMP = "snapshot.bin.tmp"
SNAP_MAGIC = b"BVMAP001"
SNAP_HEADER = struct.Struct("<8sIIQ")  # magic, version, count, wal_seq(reserved)
SNAP_ENTRY = struct.Struct("<QIIQ")    # bid, seg_id, slot, version


@dataclass(frozen=True)
class MapEntry:
    seg: int
    slot: int
    version: int

    def as_tuple(self) -> tuple[int, int, int]:
        return (self.seg, self.slot, self.version)


class MappingStore:
    def __init__(self, root: Path | str, fsync: bool = False,
                 checkpoint_bytes: int = 1 << 20, metrics=None):
        self.dir = Path(root) / "mapping"
        self.dir.mkdir(parents=True, exist_ok=True)
        self.snap_path = self.dir / SNAP_NAME
        self.wal_path = self.dir / WAL_NAME
        self.tmp_path = self.dir / SNAP_TMP
        self.fsync = fsync
        self.checkpoint_bytes = checkpoint_bytes
        self.metrics = metrics

        self._lock = threading.RLock()  # serializes WAL append + map mutation
        self.map: dict[int, MapEntry] = {}
        self._wal_bytes = 0
        self._wal_fd: int | None = None

        self._load()
        self._wal_fd = os.open(
            self.wal_path, os.O_RDWR | os.O_CREAT | os.O_APPEND, 0o644
        )
        self._wal_bytes = self.wal_path.stat().st_size

    # ------------------------------------------------------------------ load
    def _load(self) -> None:
        if self.snap_path.exists():
            self._load_snapshot()
        if self.wal_path.exists():
            self._replay_wal()

    def _load_snapshot(self) -> None:
        fd = os.open(self.snap_path, os.O_RDONLY)
        try:
            head = codec.read_exact(fd, SNAP_HEADER.size)
            assert head is not None
            magic, version, count, _reserved = SNAP_HEADER.unpack(head)
            if magic != SNAP_MAGIC or version != 1:
                raise ValueError(f"bad mapping snapshot header {magic!r} v{version}")
            for _ in range(count):
                raw = codec.read_exact(fd, SNAP_ENTRY.size)
                assert raw is not None
                bid, seg, slot, ver = SNAP_ENTRY.unpack(raw)
                self.map[bid] = MapEntry(seg, slot, ver)
        finally:
            os.close(fd)

    def _replay_wal(self) -> None:
        if not self.wal_path.exists() or self.wal_path.stat().st_size == 0:
            return
        fd = os.open(self.wal_path, os.O_RDONLY)
        try:
            pos = 0
            good_end = 0
            size = self.wal_path.stat().st_size
            while pos < size:
                head = codec.read_exact(fd, codec.FRAME_HDR_SIZE, pos)
                if head is None:
                    break
                try:
                    kind, length, fcrc, _ = codec.decode_frame_header(head)
                except ValueError:
                    break  # torn/garbage header -> truncate at good_end
                if length > 1 << 20:  # sanity: no frame is that big
                    break
                payload = codec.read_exact(fd, length, pos + codec.FRAME_HDR_SIZE)
                if payload is None or len(payload) != length:
                    break  # torn payload
                full_crc = codec.crc32(head[:12] + payload)
                if full_crc != fcrc:
                    break
                if kind == codec.MAP_COMMIT and length == codec.MAP_PAYLOAD_SIZE:
                    bid, version, seg, slot = codec.MAP_PAYLOAD.unpack(payload)
                    self.map[bid] = MapEntry(seg, slot, version)
                good_end = pos + codec.FRAME_HDR_SIZE + length
                pos = good_end
            if good_end < size:
                # Torn tail from a killed process: repair by truncation.
                os.ftruncate(fd, good_end)
                os.fsync(fd)
        finally:
            os.close(fd)

    # -------------------------------------------------------------- commit
    def commit(self, bid: int, seg: int, slot: int, version: int) -> MapEntry:
        payload = codec.MAP_PAYLOAD.pack(bid, version, seg, slot)
        frame = codec.encode_frame(codec.MAP_COMMIT, payload)
        entry = MapEntry(seg, slot, version)
        with self._lock:
            assert self._wal_fd is not None
            codec.write_all(self._wal_fd, frame)
            if self.fsync:
                os.fsync(self._wal_fd)
            self._wal_bytes += len(frame)
            self.map[bid] = entry
            if self.metrics is not None:
                self.metrics.record_meta_bytes(wal=len(frame))
            if self._wal_bytes >= self.checkpoint_bytes:
                self._checkpoint_locked()
        return entry

    def get(self, bid: int) -> MapEntry | None:
        return self.map.get(bid)

    def items(self) -> list[tuple[int, MapEntry]]:
        with self._lock:
            return list(self.map.items())

    def __len__(self) -> int:
        return len(self.map)

    # ----------------------------------------------------------- checkpoint
    def _checkpoint_locked(self) -> None:
        """Write snapshot of the current map and reset the WAL.

        Caller holds ``self._lock``.  The snapshot is fully written and
        atomically renamed before the WAL is truncated, so a crash at any
        point leaves a recoverable pair (replay is idempotent because every
        WAL frame carries an absolute location/version).
        """
        tmp_fd = os.open(self.tmp_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o644)
        try:
            out = bytearray()
            out += SNAP_HEADER.pack(SNAP_MAGIC, 1, len(self.map), 0)
            for bid in sorted(self.map):
                e = self.map[bid]
                out += SNAP_ENTRY.pack(bid, e.seg, e.slot, e.version)
            codec.write_all(tmp_fd, bytes(out))
            os.fsync(tmp_fd)
        finally:
            os.close(tmp_fd)
        os.replace(self.tmp_path, self.snap_path)
        codec.fsync_dir(self.dir)
        # Reset WAL.
        assert self._wal_fd is not None
        os.ftruncate(self._wal_fd, 0)
        if self.fsync:
            os.fsync(self._wal_fd)
        self._wal_bytes = 0
        if self.metrics is not None:
            self.metrics.record_checkpoint()

    def checkpoint(self) -> None:
        with self._lock:
            self._checkpoint_locked()

    def close(self, do_checkpoint: bool = True) -> None:
        with self._lock:
            if do_checkpoint and self.map:
                try:
                    self._checkpoint_locked()
                except OSError:
                    pass
            if self._wal_fd is not None:
                try:
                    os.close(self._wal_fd)
                except OSError:
                    pass
                self._wal_fd = None
