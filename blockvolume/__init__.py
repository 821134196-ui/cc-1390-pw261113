"""Append-only block volume with segment reclamation.

Public entry points:
    BlockVolume.create(...)  / BlockVolume.open(...)
    BlockVolume.write(bid, data)
    BlockVolume.read(bid) -> bytes
    BlockVolume.start_gc() / stop_gc() / gc_round() / wait_gc_idle()
"""

from .config import VolumeConfig
from .volume import BlockVolume
from .metrics import Metrics

__all__ = ["BlockVolume", "VolumeConfig", "Metrics"]
__version__ = "1.0.0"
