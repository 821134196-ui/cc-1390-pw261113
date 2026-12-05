"""On-disk codecs and low-level IO helpers.

Physical record layout (fixed size, one logical block per record)::

    offset  size  field
    0       4     magic            0x42564C31 ("BVL1")
    4       4     flags            bit0: GC copy
    8       8     bid              logical block id
    16      8     version          per-bid monotonic version
    24      8     seq              global append sequence
    32      4     data_len         logical block length
    36      4     data_crc32       CRC of the data payload
    40      4     hdr_crc32        CRC of the 48-byte header with hdr_crc=0
    44      4     reserved
    48      N     data             N = block_size (4096)

Log frames (mapping WAL and GC checkpoint log)::

    0   4   frame magic 0x46524D31 ("FRM1")
    4   4   payload length
    8   1   kind
    9   3   reserved (zero)
    12  4   frame_crc32 over bytes [0:12] + payload
    16  ..  payload
"""

from __future__ import annotations

import os
import struct
import zlib
from dataclasses import dataclass

REC_MAGIC = 0x42564C31
FRAME_MAGIC = 0x46524D31

FLAG_GC_COPY = 1

# Record header: <II QQQ I I I I>  -> 48 bytes (little-endian, no padding)
REC_HDR = struct.Struct("<IIQQQIIII")  # 9 fields -> 48 bytes
REC_HDR_SIZE = REC_HDR.size  # 48
BLOCK_SIZE_DEFAULT = 4096
REC_SIZE = REC_HDR_SIZE + BLOCK_SIZE_DEFAULT  # 4144

# Log frame header: magic(u32), length(u32), kind(u8)+3 reserved, crc(u32)
FRAME_HDR = struct.Struct("<IIB3sI")
FRAME_HDR_SIZE = FRAME_HDR.size  # 16

# Mapping WAL payload: bid, version, seg_id, slot
MAP_COMMIT = 1
MAP_PAYLOAD = struct.Struct("<QQII")
MAP_PAYLOAD_SIZE = MAP_PAYLOAD.size  # 24

# GC journal payloads
GC_BEGIN = 2   # gc_id Q, seg_id I, then policy name bytes
GC_MOVE = 3    # gc_id Q, bid Q, old_seg I, old_slot I, new_seg I, new_slot I, version Q
GC_DONE = 4    # gc_id Q, seg_id I
GC_RESUME = 5  # gc_id Q, seg_id I


def crc32(data: bytes) -> int:
    return zlib.crc32(data) & 0xFFFFFFFF


@dataclass(frozen=True)
class RecordHeader:
    bid: int
    version: int
    seq: int
    flags: int
    data_len: int
    data_crc: int


def build_record(
    bid: int,
    version: int,
    seq: int,
    data: bytes,
    flags: int = 0,
    block_size: int = BLOCK_SIZE_DEFAULT,
) -> bytes:
    if len(data) != block_size:
        raise ValueError(f"data length {len(data)} != block size {block_size}")
    data_crc = crc32(data)
    hdr_zero = REC_HDR.pack(
        REC_MAGIC, flags, bid, version, seq, len(data), data_crc, 0, 0
    )
    hcrc = crc32(hdr_zero)
    hdr = REC_HDR.pack(
        REC_MAGIC, flags, bid, version, seq, len(data), data_crc, hcrc, 0
    )
    return hdr + data


def parse_record(buf: bytes, block_size: int = BLOCK_SIZE_DEFAULT) -> RecordHeader:
    if len(buf) < REC_HDR_SIZE + block_size:
        raise ValueError("record buffer too short")
    (
        magic,
        flags,
        bid,
        version,
        seq,
        data_len,
        data_crc,
        hcrc,
        _reserved,
    ) = REC_HDR.unpack_from(buf, 0)
    if magic != REC_MAGIC:
        raise ValueError(f"bad record magic 0x{magic:08x}")
    if data_len != block_size:
        raise ValueError(f"bad data_len {data_len}")
    hdr_zero = REC_HDR.pack(
        REC_MAGIC, flags, bid, version, seq, data_len, data_crc, 0, 0
    )
    if crc32(hdr_zero) != hcrc:
        raise ValueError("header crc mismatch")
    data = buf[REC_HDR_SIZE : REC_HDR_SIZE + data_len]
    if crc32(data) != data_crc:
        raise ValueError("data crc mismatch")
    return RecordHeader(bid, version, seq, flags, data_len, data_crc)


def record_data(buf: bytes) -> bytes:
    return buf[REC_HDR_SIZE : REC_HDR_SIZE + BLOCK_SIZE_DEFAULT]


def encode_frame(kind: int, payload: bytes) -> bytes:
    head_no_crc = struct.pack("<IIB3s", FRAME_MAGIC, len(payload), kind, b"\x00\x00\x00")
    fcrc = crc32(head_no_crc + payload)
    return head_no_crc + struct.pack("<I", fcrc) + payload


def decode_frame_header(buf16: bytes) -> tuple[int, int, int, int]:
    magic, length, kind, _res, fcrc = FRAME_HDR.unpack(buf16)
    if magic != FRAME_MAGIC:
        raise ValueError(f"bad frame magic 0x{magic:08x}")
    return kind, length, fcrc, FRAME_HDR_SIZE


def write_all(fd: int, data: bytes, offset: int | None = None) -> None:
    """Write all of data to fd, optionally at an absolute offset (pwrite)."""
    view = memoryview(data)
    written = 0
    while written < len(data):
        if offset is None:
            n = os.write(fd, view[written:])
        else:
            n = os.pwrite(fd, view[written:], offset + written)
        if n <= 0:
            raise OSError("short write")
        written += n


def read_exact(fd: int, size: int, offset: int | None = None) -> bytes | None:
    """Read exactly size bytes; return None on clean EOF at start."""
    chunks: list[bytes] = []
    got = 0
    while got < size:
        if offset is None:
            chunk = os.read(fd, size - got)
        else:
            chunk = os.pread(fd, size - got, offset + got)
        if not chunk:
            if got == 0:
                return None
            raise EOFError(f"short read: wanted {size}, got {got}")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)


def fsync_dir(path: str | os.PathLike[str]) -> None:
    """Best-effort fsync of a directory (not all filesystems support it)."""
    try:
        fd = os.open(str(path), os.O_RDONLY | os.O_DIRECTORY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)
