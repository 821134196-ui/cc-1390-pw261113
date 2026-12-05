# 追加写块卷（BlockVolume）与 GC 调度对比

一个用 **Python 3.11 标准库从零实现**的日志结构（LFS 风格）追加写块卷，配套
真实磁盘块文件、映射目录（快照 + WAL）、断点回收日志、SIGKILL 崩溃恢复演示，
以及两种段回收调度策略在确定性持续覆盖负载下的**写放大 / 停顿**配对基准。

任务对应：

> 做一个追加写的块卷，随机更新后旧记录留在不同利用率的段里；回收移动活跃块时
> 前台可能重写同一块；低空间条件下也得留出写入余量。用真实块文件、映射目录和
> 断点回收日志跑持续覆盖，比较固定低利用率优先与按预计回收收益调度的放大与停顿。

**完整中文报告（含 5 张 SVG 图表与事故复盘）：[`results/REPORT.md`](results/REPORT.md)**
**自包含仪表盘（内联图表）：[`results/dashboard.html`](results/dashboard.html)**

---

## 一分钟复现

```bash
bash run_all.sh
```

流水线五个阶段（全部仅依赖 Python 3.11 标准库，无需 pip 安装任何包）：

| 阶段 | 命令 | 产物 |
|---|---|---|
| 1 编译检查 | `python3 -m py_compile blockvolume/*.py scripts/*.py tests/*.py` | — |
| 2 测试 | `python3 -m unittest discover -s tests -v` | 16 个用例 |
| 3 崩溃演示 | `python3 scripts/crash_test.py --out results/crash_test.json` | 2 周期真实 `SIGKILL(-9)` + 恢复 |
| 4 基准矩阵 | `python3 scripts/run_bench.py --reps 3 --job-timeout 600` | `results/bench.json` + 18 份逐作业记录 |
| 5 报告 | `python3 scripts/make_report.py` | `results/REPORT.md`、`dashboard.html`、`charts/*.svg` |

矩阵支持断点续跑：已存在且 `verification_ok=true` 的作业自动跳过；每个作业在
独立子进程中运行，父进程用 600 s 看门狗 + 进程组 `SIGKILL` 隔离超时，失败写
标记并继续其余作业。快速自检：

```bash
python3 scripts/run_bench.py --smoke      # 96 块 / 600 操作的小子矩阵
python3 scripts/crash_test.py --quick      # 单周期崩溃契约演示
```

---

## 目录结构

```
blockvolume/             # 块卷引擎（纯 stdlib）
  codec.py               # 48B 记录头 <IIQQQIIII> + CRC32；16B 日志帧 + 帧 CRC
  config.py              # VolumeConfig（块大小、段容量、段数、储备数、阈值、WAL 阈值…）
  segment.py             # Segment：seg-XXXX.blk 定长记录读写、open/close/unlink
  mapping.py             # 映射目录：snapshot.bin（BVMAP001）+ wal.log，幂等重放/截断/checkpoint
  gcjournal.py           # gc/gc-checkpoint.log：BEGIN/MOVE/DONE（+RESUME），按 gc_id 分组重放
  policy.py              # LowUtilPolicy 与 BenefitPolicy（cost-benefit + 年龄权重）
  metrics.py             # 延迟直方图、停顿计量、GC/竞态计数、采样
  volume.py              # BlockVolume：写路径、GC 轮、空间预算/储备/claim 台账/和解、恢复
  workload.py            # 确定性随机覆盖负载（均匀 / Zipf）、affinity 分片、双预言机
scripts/
  crash_worker.py        # 被 SIGKILL 的独立 worker 进程（有序覆盖 + 进程内 GC）
  crash_test.py          # 崩溃演示驱动：kill、恢复、预言机校验、续跑、二次 reopen
  run_bench.py           # 基准矩阵（--one 子进程模式 / 父进程看门狗 / 聚合 / 续跑）
  make_report.py         # 从实测 JSON 生成中文报告 + 5 张零依赖 SVG + HTML 仪表盘
tests/test_engine.py     # 16 个 unittest（含真实 SIGKILL 子进程集成与韧性注入）
run_all.sh               # 一键复现
results/                 # 所有测量与报告产物
  REPORT.md  dashboard.html  bench.json  crash_test.json
  charts/                # 5 张 SVG（写放大/停顿总量/写 p99/受害段利用率/紧几何时间线）
  bench/runs/*.json      # 18 份逐作业结果记录（指标、分布、校验、路径）
  bench/logs/*.job.log   # 每个子作业的日志
  diag/wedge-evidence/   # 低空间楔死事故的现场证据（事件/采样/目录 listing/笔记）
runs/                    # 真实运行态（159 MB）
  bench/<场景>/<策略>/rep<k>/vol/   # 每个 run 的真实 .blk、mapping/、gc/、meta/
  crash/                 # 崩溃演示的卷与 init/done/cont/recovery 日志
  diag/                  # 矩阵/测试/崩溃/run_all 的完整控制台日志
```

---

## 系统设计要点

### 1. 真实块文件与定长记录

- 每个段对应一个真实文件 `segments/seg-XXXX.blk`，段内固定 `seg_records` 条记录。
- 记录 = 48 B 头（magic `WOLR`、`bid`、`version`、`seq`、`data_len`、双 CRC 等）
  + 4096 B 负载，`REC_SIZE = 4144`；记录级 CRC32 校验，损坏可被发现。
- 追加写、永不原地覆盖：每次更新追加新版本，旧记录立即成为垃圾。随机更新后
  不同段自然累积出从约 0.3 到 0.9+ 的多样利用率——这正是调度器的选择空间。

### 2. 映射目录（快照 + WAL）

- `mapping/snapshot.bin`：魔数 `BVMAP001` + 头 + 每条 `<QIIQ>`（bid, seg, slot,
  version），原子 tmp+`os.replace` 发布。
- `mapping/wal.log`：MAP_COMMIT 帧（16 B 帧头 + payload + 帧 CRC），每次映射
  提交追加；重放幂等，崩溃撕裂尾按 CRC 截断；WAL 超过 `wal_checkpoint_bytes`
  自动做快照并重置。

### 3. 断点回收日志与段代际

- `gc/gc-checkpoint.log` 记录 `GC_BEGIN`（gc_id, seg_id, epoch, policy）、
  `GC_MOVE`（bid/旧位置/新位置/version）、`GC_DONE`；恢复时按 gc_id 分组、
  修复撕裂尾。
- `meta/seg_epochs.json` 为每个段索引维护单调递增 **generation epoch**：索引
  删除回收后，旧 GC 轮的日志/回调不会误匹配到复用同一索引的新段。

### 4. GC × 前台重写同一柜台的竞态

- 256 条 striped per-bid 锁；锁序恒为 **bid 锁 → 映射 WAL / GC 日志锁**，
  空间分配（可能阻塞）绝不持有 bid 锁；目标槽位在取 bid 锁之前预留。
- GC 轮首取映射快照确定受害段的 live 块；搬移每个块时在 bid 锁内**重查
  `(seg, slot, version)`**：若前台已把该 bid 重写到别处，候选安全跳过并计入
  `gc_race_skips`（本矩阵 18 个 run 累计 5,845 次，全部竞态下预言机零不一致）。
- 正确性双预言机：affinity 分片（`bid % workers` 固定 owner、单 bid 严格有序）
  产出精确的 done 完成日志；另有 `on_commit` 观察者在 bid 锁内映射提交后触发，
  覆盖任意分片模式的线性化点。每个 run 在进程内与再次 reopen 后各校验一次
  done 日志、提交观察者与 `verify_all()`（1536 块全量 CRC/映射核对）。

### 5. 低空间写入余量（含分配记账不变量）

- 段索引是固定预算 `num_segments`；其中 `reserve_free=2` 个索引为**受保护储备**，
  GC 目标段分配优先消耗储备，段释放时先补储备、再路由通用池/等待中的前台。
- 前台通用池为空时在 `_space_cond` 上以 5 s 切片等待（同时踢 GC），等待时间
  计入 `stall_events/stall_ns` 与写延迟分位——停顿是显式测量项而非静默失败。
- 每个从池中弹出的索引进入 **claim 台账**；epoch 持久化/段文件创建等后段步骤
  遇到瞬时 `EACCES/EIO` 带退避原地重试；最终失败把索引**精确退回来源池**。
- `reconcile_accounting()` 以
  `registry ∪ free_indices ∪ _reserve ∪ _claims == set(range(num_segments))`
  为不变量，清理孤儿 `.blk`、回收丢失索引；GC 饥饿 30 s 自动触发并发
  `accounting_reconcile` 事件。`_free_segment()` 的注册表摘除与池路由在同一
  条件临界区完成（统一锁序 cond→reg）。

> 这套机制是被一次真实楔死事故逼出来的：修复前 tight 场景在 9p 挂载上因两次
> 瞬时 `PermissionError` 落在“弹池→登记”窗口而泄漏两个索引（12、29），GC
> 饥饿 livelock、4 个 writer 阻塞约 39 分钟。完整根因链、四层修复与同场景
> 复测见报告第六节及 `results/diag/wedge-evidence/`。

### 6. 崩溃恢复（真实 SIGKILL）

`scripts/crash_test.py` 启动独立 `crash_worker.py` 进程（单线程有序覆盖 +
进程内 GC），驱动轮询完成日志/心跳/只读扫描 GC 日志，在观测到开放的
`GC_BEGIN…GC_MOVE` 轮后 `os.kill(pid, SIGKILL)`（实测返回码 `-9`），随后：

1. 重开卷：扫描块文件 → 重放映射 WAL 与 GC 日志（截断撕裂尾）；
2. 按 gc_id/epoch 恢复：已 DONE 轮用代际守卫处理残留 victim；未完成轮先提交
   已 durable 的断点拷贝再全扫收尾；
3. 用建模了“一次在途未记录迭代”的崩溃安全预言机逐块校验；
4. 驱动进程内续跑（全量有序 pass + 覆盖流，GC 在线）→ drain 收敛 →
   严格 max-op 预言机 → 关闭 → **第二次 reopen** 再校验。

交付运行（由 `run_all.sh` 第 3 阶段新鲜生成）`results/crash_test.json`：
`pass=true`，2 个周期均在观测到开放 GC 轮后被 `SIGKILL -9` 杀死
（触发 `threshold_wait_open_timeout`）；两个周期各恢复 1 个未完成 GC 轮
（合计 2），分别重放 994 / 1237 轮、完成日志 17056 / 21039 行；
续跑各 6512 ops、drain 19 / 20 轮（`limited=false`）；重开后与最终逐块
校验不一致均为 0，`gc_errors=[]`。

### 7. 两个调度策略

候选集相同：`role=="sealed"`、`gc_ready()`、`util = live/cap ≤ max_victim_util`
（standard/skew 为 0.92，tight 为 0.90）；封盘时近乎全 live（util≈1）的
累加段被过滤以保证 GC 终止。

- **lowutil（固定最低利用率优先）**：`choose = min(candidates, key=(live, idx))`。
- **benefit（预计回收收益，cost-benefit + 年龄加权）**：
  `score = (dead / max(live, 1)) * age_weight`，
  `age_weight = clamp(1 + log1p(age_s / 2.0), 0.5, 4)`，取 `max(score, -idx)`。

---

## 测量结果（3 次配对重复，均值）

场景配置：K=1536 个 4096 B 块、cap=64 条/段、4 worker、确定性种子
`base + rep·7919`（两策略同操作流、顺序执行）。

| 场景（槽位/活块，分布） | 策略 | WA_data (×) | WA_rec (×) | 停顿事件 | 停顿总量 ms | 写 p99 ms | GC 搬移记录 | 竞态跳过 |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| standard（2.00，均匀，24000 ops） | lowutil | 1.478±0.005 | 1.461 | 0 | 0 | 23.13 | 11,059 | 159 |
| standard | benefit | **1.474±0.004** | **1.456** | 0 | 0 | **20.20** | **10,954** | 157 |
| tight（1.25，均匀，18000 ops） | lowutil | **4.117±0.019** | **4.069** | 278 | **34,774** | **155.94** | **55,240** | 453 |
| tight | benefit | 4.121±0.010 | 4.073 | 278 | 35,152 | 163.18 | 55,320 | 472 |
| skew（2.00，Zipf α=1.15，24000 ops） | lowutil | 1.620±0.038 | 1.601 | 85 | 736.0 | 23.14 | 14,430 | 437 |
| skew | benefit | **1.578±0.044** | **1.560** | **22** | **222.9** | **21.38** | **13,433** | **272** |

结论（效应量与机制分布，详见报告第四、五节）：

- **倾斜访问是收益调度的目标区间**：benefit 在 skew 下 WA 降 2.6%、GC 搬移量
  降 6.9%、竞态跳过降 38%、累计停顿降 69.7%、写 p99 降 7.6%；三个配对重复
  方向全部一致。异构死比例下，年龄加权的收益排序比“只挑最空段”选得更准。
- **均匀负载 + 充裕几何**：各段死比例同质，两策略几乎打平（WA 差 0.3%，
  两策略停顿均为 0），benefit 仅在写 p99 上有约 13% 的改善。
- **1.25× 紧几何**：空间是硬约束，两策略 WA 都高达约 4.12、每个 run 约 278 次
  阻塞（≈ 全部 ~281 次活跃段轮换）；调度选择退居次要，lowutil 的写 p99 反而
  略好。储备/claim/和解机制保证这些等待**有界、可恢复、最终收敛**——修复前
  同场景曾楔死，修复后 6/6 紧几何作业全部验证通过、`gc_errors=[]`。
- 18/18 作业 `verification_ok=true`、`bench.json failures=[]`；全套 16 个
  unittest 通过。

---

## 测试

```bash
PYTHONPATH=/workspace python3 -m unittest discover -s tests -v
```

16 个用例覆盖：记录/帧 CRC 编解码；建卷-写-读-重开与真实产物存在性；
affinity 四线程有序负载双预言机；6 线程同 bid 交叉竞态（断言观测到
`gc_race_skips>0` 且提交观察者零不一致）；储备池分流与停顿计量；三个策略
选择分叉用例；两类 crafted 崩溃恢复（未完成轮 sweep、durable 断点拷贝但映射
未提交）；`crash_test.py --quick` 子进程契约（真实 SIGKILL）；三个分配韧性
注入/和解用例（无条件 `PermissionError` 精确回滚、瞬时错误原地重试、三类
账目漂移和解）；以及 1.25× 紧几何 3000 操作 + 20 ms 记账并集 watcher 的
持续覆盖回归（全程 `violations==[]`）。

## 口径与局限

- 交付运行环境为 WSL2 下的 `/workspace`（9p/drvfs 挂载，元数据延迟与偶发
  `EACCES` 高于原生 ext4，盘容量约 89% 满）；绝对延迟/吞吐受文件系统影响，
  但两策略在同一挂载、同一顺序矩阵、配对种子下比较，相对差异可信。
- 基准配置 `fsync_commit=False`：SIGKILL 不丢失内核页缓存中的已完成写，
  验证的是进程崩溃 + 日志/映射/GC 协议一致性；掉电级持久性需开启 fsync
  （`VolumeConfig` 已提供开关）。
- 每格 3 次重复，报告给出均值 ± 标准差与逐次点（SVG 空心圆点），未做显著性
  检验；skew 的配对方向在 3 个重复上全部一致。
- 引擎为教学/验证用途的单进程 Python 实现，未做批量组提交、多卷并发与压缩；
  策略参数（年龄尺度 2 s、权重夹 [0.5, 4]）在 `blockvolume/policy.py` 可调。
