import faulthandler, sys, threading, time, tempfile, shutil
from pathlib import Path
faulthandler.dump_traceback_later(25, exit=True)
sys.path.insert(0, "/workspace")
from blockvolume.config import VolumeConfig
from blockvolume.metrics import Metrics
from blockvolume.volume import BlockVolume
from blockvolume.workload import WorkloadSpec, run_populate, run_overwrite, expected_from_commit_observer

tmp = Path(tempfile.mkdtemp(prefix="bv-hang-", dir="/workspace/runs/diag"))
root = tmp / "vol"
cfg = VolumeConfig(block_size=4096, seg_records=8, num_segments=12, reserve_free=2,
                   wal_checkpoint_bytes=65536, gc_policy="lowutil",
                   max_victim_util=0.95, bid_lock_stripes=64)
m = Metrics()
print("create...", flush=True)
vol = BlockVolume.create(root, cfg, metrics=m)
latest, on_commit = expected_from_commit_observer()
vol.on_commit = on_commit
spec = WorkloadSpec(seed=20261126, num_blocks=64, overwrite_ops=1200, workers=4, shard="affinity")
print("populate...", flush=True)
with open(tmp/"init.log","w") as fh:
    run_populate(vol, spec, done_log=fh)
m.reset_phase()
events=[]
vol.event_sink = events.append
print("start gc...", flush=True)
vol.start_gc()
t0=time.time()
print("overwrite...", flush=True)
n = run_overwrite(vol, spec, done_log_path=tmp/"ow.log")
print(f"overwrite done n={n} wall={time.time()-t0:.2f}s", flush=True)
vol.stop_gc(timeout=10)
print("gc stopped; drain...", flush=True)
d = vol.gc_drain()
print("drain", d, "gc_errors", vol.gc_errors[:2], flush=True)
snap = m.snapshot()
print("snap rounds", snap["gc_rounds"], "moved", snap["gc_moved_records"],
      "skips", snap["gc_race_skips"], "stalls", snap["stall_events"],
      "stall_ms", round(snap["stall_ms"],1), flush=True)
print("free", vol.free_count(), "general", vol.general_free_count(),
      "reserve", len(vol._reserve), "registry", len(vol.registry), flush=True)
bad = [b for b in range(64) if vol.read(b) != latest[b]]
print("oracle bad", bad[:10], flush=True)
vol.close()
shutil.rmtree(tmp, ignore_errors=True)
print("DONE", flush=True)
