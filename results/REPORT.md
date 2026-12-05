# 追加写块卷：调度策略的放大与停顿对比报告

生成时间：2026-12-06 02:36:11  
系统：Python 3.11 标准库实现的日志结构块卷（LFS），真实磁盘块文件、映射目录（快照 + WAL）与断点回收日志；负载为确定性种子的持续随机覆盖。

## 一、结论摘要

- **标准容量（`standard`）**：写放大 lowutil 1.478× → benefit 1.474×（-0.3%）；累计停顿 0.0 ms → 0.0 ms（两策略均为 0）；前台写 p99 23.13 → 20.20 ms（-12.7%）。
- **低空间（`tight`）**：写放大 lowutil 4.117× → benefit 4.121×（+0.1%）；累计停顿 34773.9 ms → 35151.8 ms（+1.1%）；前台写 p99 155.94 → 163.18 ms（+4.6%）。
- **倾斜访问（`skew`）**：写放大 lowutil 1.620× → benefit 1.578×（-2.6%）；累计停顿 736.0 ms → 222.9 ms（-69.7%）；前台写 p99 23.14 → 21.38 ms（-7.6%）。

机制上，两个策略都只在同一候选集（sealed、就绪、`util ≤ max_victim_util`）内选择：lowutil 直接取 live 最少的段；benefit 取 `(dead/live) × 年龄权重` 最大者，而 `dead/live = cap/live − 1` 对利用率单调递减，所以两者都偏好低利用率段，差别在排序的精细度——benefit 用垃圾年龄做加权，优先清理“死比例高且垃圾已稳定较久”的段。实测受害段平均利用率（图 3）：标准容量 受害段平均利用率 0.320（lowutil） vs 0.318（benefit）；低空间 受害段平均利用率 0.761（lowutil） vs 0.761（benefit）；倾斜访问 受害段平均利用率 0.387（lowutil） vs 0.366（benefit）。均匀访问下各段死比例同质，两策略几乎重合（标准场景均值差仅 0.002），所以放大与停顿都打平；倾斜访问下 benefit 的选择更准，量化差异见第四、五节。

崩溃恢复演示通过：对工作进程执行真实 `SIGKILL` 2 个周期，恢复阶段共 reconciled 2 个未完成 GC 轮，重开后逐块校验不一致数为 0、`gc_errors=[]`（详见第七节与 `results/crash_test.json`）。

## 二、系统与协议

### 2.1 物理产物（全部为真实文件）

| 产物 | 路径 | 内容 |
|---|---|---|
| 块文件 | `runs/bench/<场景>/<策略>/rep<k>/vol/segments/seg-XXXX.blk` | 每段固定 `seg_records` 条定长记录；每条 = 48B 记录头（magic/bid/version/seq/data_len/双 CRC）+ 4096B 负载，`REC_SIZE=4144`，记录内 CRC32 校验 |
| 映射目录 | `vol/mapping/snapshot.bin` + `wal.log` | bid→(seg,slot,version)；原子快照 + 追加 WAL，帧带 CRC，重放幂等、截断撕裂尾、按 WAL 字节数自动 checkpoint |
| 断点回收日志 | `vol/gc/gc-checkpoint.log` | `GC_BEGIN/GC_MOVE/GC_DONE` 帧；BEGIN 携带段代际 epoch；恢复按 gc_id 分组，先提交已 durable 的断点拷贝，再全扫收尾 |
| 元数据 | `vol/meta/volume.json`、`state.json`、`seg_epochs.json` | 配置、崩溃时 active/gc 段指针、每索引单调代际（防止索引回收后误匹配旧轮次） |
| 运行证据 | `events.jsonl`、`samples.jsonl`、`run.json` | GC 事件流、0.25s 空间/停顿采样、完整指标与校验结果 |

### 2.2 并发与正确性协议

- **追加写、永不原地覆盖**：每次更新追加新版本记录，映射在 bid 锁内提交；旧记录成为垃圾，随机更新后不同段自然累积出 0~0.92 的多样利用率。
- **GC × 前台重写同一块的竞态**：256 条 striped bid 锁；GC 对每个块在 bid 锁内重查映射（location+version），若前台已把该 bid 写到别处则跳过并计 `gc_race_skips`；锁序恒为 bid 锁 → 映射 WAL / GC 日志锁，空间分配绝不持 bid 锁。
- **低空间写入余量**：段索引固定预算 `num_segments`，其中 `reserve_free=2` 个索引为受保护储备，GC 目标段分配优先消耗储备；段释放时**先补储备、再喂通用池/等待中的前台**。前台通用池为空时在条件变量上等待（5s 切片、踢 GC），等待时间计入 `stall_events/stall_ns`，保证不发生 ENOSPC/死锁。
- **分配异常安全（本轮修复的关键）**：每个从池中弹出的索引先进入 claim 台账；epoch 持久化与段文件创建/打开等后段步骤遇到瞬时 `EACCES/EIO` 时带退避原地重试，最终失败则把索引**精确退回来源池**；`reconcile_accounting()` 安全阀门以「registry ∪ 两个池 ∪ claims = 全部索引预算」为不变量，清理孤儿段文件并回收丢失索引，GC 饥饿 30s 时自动触发。`_free_segment` 的注册表摘除与池路由在同一条件临界区完成（锁序 cond→reg），记账并集在任意时刻闭合。详见第六节的真实楔死案例。
- **GC 终止性**：候选只含 `sealed` 且就绪的段，且 `util ≤ max_victim_util`；GC 累加段封盘时近乎全 live（util≈1）会被过滤，杜绝自复制循环；收尾 `gc_drain` 有轮数上限并断言 `limited=false`。
- **崩溃一致性**：SIGKILL 后重开执行 `_recover`：扫描块文件 → 重放回收日志（修复撕裂尾）→ 恢复 GC 目标段 → 已 DONE 轮按代际守卫处理残留 victim → 未完成轮做断点提交 + 全扫 → 封死旧前台段、分配新活跃段。

## 三、实验设计

| 场景 | K 块 | 覆盖操作 | 线程 | 访问分布 | 段容量 cap | 段数 N | 槽位/活块 | 种子 |
|---|---:|---:|---:|---|---:|---:|---:|---:|
| 标准容量 `standard` | 1536 | 24000 | 4 | 均匀 | 64 | 48 | 2.00 | 20261126 |
| 低空间 `tight` | 1536 | 18000 | 4 | 均匀 | 64 | 30 | 1.25 | 20261127 |
| 倾斜访问 `skew` | 1536 | 24000 | 4 | Zipf α=1.15 | 64 | 48 | 2.00 | 20261126 |

每个场景 × 每个策略跑 **3 次配对重复**（rep r 使用同一种子偏移 `seed_base + r·7919`，两策略完全一致的操作流），共 18 个 run，全部顺序执行以避免 IO/CPU 互相污染计时。负载为 affinity 分片（每个 bid 固定归一个 worker，单 bid 更新严格按序），因此完成日志是精确预言机；另有 `on_commit` 提交序观察者（在 bid 锁内、映射提交后触发）作为任意分片模式下的线性化点预言机。

**指标定义**

- 写放大 `WA_data = (前台记录字节 + GC 搬移记录字节) / 前台用户字节`（每条记录按 4144B 计，含头部与对齐）；`WA_records = (fg_writes + gc_moved) / fg_writes`。测量窗口在 populate 后 `reset_phase`，覆盖并发覆盖阶段与停止写入后的 `gc_drain` 收敛。
- 停顿：前台 `write()` 中申请段槽位/轮换段时在空间条件变量上的等待，累计 `stall_ms`、事件数与 p50/p95/p99；另报前台写总延迟 p50/p95/p99。
- 调度行为：GC 轮数、搬移记录数、竞态跳过数、每轮 victim 的 live/cap 利用率（events.jsonl 全量）、drain 轮数与耗时。
- 正确性门禁：观察者预言机 0 不一致、done 日志负载校验 0 不一致（进程内与再次 reopen 后各一次）、`verify_all()` 0 CRC/映射错误、`gc_errors=[]`、drain 未触顶。18/18 run 全部通过才汇总。

## 四、对比结果：放大与停顿

### 4.1 总表（3 次重复的均值 ± 标准差；括号内为各次值）

本次矩阵共 18 个作业、完成并通过校验 18 个；看门狗失败标记 0 个；因校验未过/记录损坏被图表与表格排除的作业 0 个。全部作业 `verification_ok=true`、`gc_errors=[]`。

| 场景 | 策略 | WA_data (×) | WA_rec (×) | 停顿事件 | 停顿总量 ms | 停顿 p99 ms | 写 p99 ms | 吞吐 ops/s | GC 轮 | 搬移记录 | 竞态跳过 | 全部校验 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|:--:|
| 标准容量 | 固定最低利用率优先 | 1.478±0.005 | 1.461±0.005 | 0 | 0.0±0.0 | 0.00 | 23.13 | 1,610 | 548 | 11,059 | 159 | ✅ |
| 标准容量 | 预计回收收益调度 | 1.474±0.004 | 1.456±0.004 | 0 | 0.0±0.0 | 0.00 | 20.20 | 1,816 | 546 | 10,954 | 157 | ✅ |
| 低空间 | 固定最低利用率优先 | 4.117±0.019 | 4.069±0.019 | 278 | 34773.9±428.3 | 180.22 | 155.94 | 398 | 1,144 | 55,240 | 453 | ✅ |
| 低空间 | 预计回收收益调度 | 4.121±0.010 | 4.073±0.010 | 278 | 35151.8±456.6 | 190.44 | 163.18 | 394 | 1,145 | 55,320 | 472 | ✅ |
| 倾斜访问 | 固定最低利用率优先 | 1.620±0.038 | 1.601±0.038 | 85 | 736.0±74.4 | 19.70 | 23.14 | 1,566 | 600 | 14,430 | 437 | ✅ |
| 倾斜访问 | 预计回收收益调度 | 1.578±0.044 | 1.560±0.044 | 22 | 222.9±45.3 | 40.58 | 21.38 | 1,471 | 584 | 13,433 | 272 | ✅ |

### 4.2 写放大

![写放大对比](charts/chart_wa_data.svg)

### 4.3 停顿与尾延迟

![停顿总量](charts/chart_stall_ms.svg)

![前台写 p99](charts/chart_write_p99.svg)

### 4.4 政策差异（benefit 相对 lowutil）

| 场景 | WA_data 变化 | 停顿总量变化 | 写 p99 变化 | GC 搬移量变化 | 受害段均利用 |
|---|---:|---:|---:|---:|---:|
| 标准容量 | -0.3% | 均为 0 | -12.7% | -0.9% | 0.320 → 0.318 |
| 低空间 | +0.1% | +1.1% | +4.6% | +0.1% | 0.761 → 0.761 |
| 倾斜访问 | -2.6% | -69.7% | -7.6% | -6.9% | 0.387 → 0.366 |

读数注意：skew 下 benefit 把停顿**事件数**从均值 85 次降到 22 次、累计停顿从 736 ms 降到 223 ms（-69.7%），但单次停顿的 p99 反而较高（40.6 vs 19.7 ms）——它的等待集中在池短暂见底的少数时刻；包含全部写路径的前台写 p99 仍从 23.14 改善到 21.38 ms。tight 场景两策略的停顿事件数都稳定在 278（≈18000 操作 / 64 条每段 ≈ 281 次活跃段轮换中的阻塞次数），说明此时瓶颈是几何预算而非调度选择。

## 五、调度行为机制

![受害段利用率分布](charts/chart_victim_util.svg)

图 3 把每次 GC 轮的 `live/cap` 汇总为分布（每场景两策略叠绘）。所有受害段都落在阈值 0.92/0.90 以下的中低利用率区，均值随几何变化：标准场景约 0.32、tight 约 0.76（预算紧，段封盘时天然更满）、skew 约 0.37–0.39。均匀负载下两策略分布几乎重合，对应 WA/停顿持平；skew 下 benefit 分布略向更低利用率/高死比侧集中（均值 0.387→0.366），每轮平均搬移活块约 24.1→23.0 条、总轮次 600→584、竞态跳过 437→272。需要强调 `gc_race_skips` 的口径：GC 在轮首取映射快照确定受害段内的 live 块，逐个搬移时在 bid 锁内重查location+version；若前台恰在快照与搬移之间重写了同一 bid（映射已指向新段），该候选安全跳过并计数——它是“GC 移动活跃块时前台重写同一块”这一竞态的实测发生次数，不是错误；本报告 18 个 run 累计 5,845 次跳过，所有预言机零不一致。skew 中 lowutil 的跳过率（占候选约 2.9%）高于 benefit（约 2.0%），与它更多的无效搬移和更长的前台等待同源；benefit 的年龄/收益排序在异构死比例下选得更准，这是其放大与停顿同时改善的机制来源。

![低空间时间线](charts/chart_timeline_tight.svg)

图 4 取低空间场景 rep0 的采样时间线：上图累计 GC 搬移、下图累计前台停顿。低空间几何下通用池经常见底，前台经条件等待把压力传给 GC；储备优先回收协议保证 GC 始终有目标段，曲线单调推进至收敛而无死锁（所有 run `drain.limited=false`、`gc_errors=[]`）。

## 六、真实事故复盘：低空间楔死与分配记账修复

任务要求“低空间条件下也得留出写入余量”。本轮开发中该不变量曾在真实 9p 挂载上被一次瞬时元数据错误打破，并以可复现的楔死形式暴露；本节用保留的现场证据完整记录根因、修复与修复后的同场景复测。证据目录：`results/diag/wedge-evidence/`（`WEDGE_NOTES.txt`、`segment_files.txt`、`tight_lowutil_rep0.events.jsonl`、`tight_lowutil_rep0.samples.jsonl`、`tight_lowutil_rep0.ow.log`）。

### 6.1 事故现象（修复前，`tight_lowutil_rep0`）

事故场景即第四章的 tight 几何（K=1536、cap=64、N=30，槽位/活块=1.25，max_util=0.90，lowutil，种子 20261127 rep0），运行环境为 WSL2 的 `/workspace`（9p/drvfs 挂载，元数据操作在 churn 下偶发 `PermissionError(13)`，且盘容量约 89% 满）。采样流显示指标在 **t=32.519 s 永久冻结**：

| 时刻 t (s) | gc_rounds | gc_moved | free/general/reserve | used | stall 事件 | 说明 |
|---:|---:|---:|---:|---:|---:|---|
| 32.01 | 647 | 31134 | 1 / 0 / 1 | 28 | 160 | 池已接近见底 |
| 32.27 | 649 | 31232 | 2 / 0 / 2 | 28 | 160 | 最后一轮完成，记账尚闭合（28+2=30） |
| 32.4248 | — | — | — | — | — | 事件流写入第 1 个 `gc_error`：`PermissionError(13)` |
| 32.4817 | — | — | — | — | — | 第 2 个 `PermissionError(13)` |
| 34.03 起 | 649 | 31232 | **0 / 0 / 0** | 28 | 161 | 两个索引从记账并集中消失 |
| 2352.99（被杀） | 649 | 31232 | 0 / 0 / 0 | 28 | 161 | 采样线程仍在写，指标冻结约 39 分钟 |

目录 listing 证实 30 个段索引中只有 **28 个 `seg-XXXX.blk`**，缺失 `seg-0012.blk` 与 `seg-0029.blk`（见 `segment_files.txt`）。事件流中共有 **79 条 `gc_error`**：2 条上述 `PermissionError` 与 **77 条 `GC allocator starved: no free segment index (registry=28/30)`**——GC 每 30 s 饥饿 deadline 重试一次，4 个前台 writer 全部阻塞在空间条件变量上（冻结时累计 161 次停顿、24.58 s）。当时矩阵作业没有子进程看门狗，整个矩阵在该作业上挂起约 39 分钟后被人工终止；修复前的部分结果已归档至 `results/bench.partial-prefix/`，不与最终数据混用。

### 6.2 根因链

1. `alloc_segment()` 先在条件锁内从 `_reserve` 弹出索引（事故中连续弹出 29、12），随后才做 epoch 持久化、`Segment` 构造与 `open_fd()`，最后在 `_reg_lock` 内登记 `registry[idx]`。
2. 9p 上两次瞬时 `EACCES` 恰好落在 **pop 之后、registry 登记之前**的窗口；异常沿 GC 轮向上抛出，弹出的索引既不在任何池中、也不在 registry——“弹池→登记”窗口没有所有权台账，失败路径不归还索引。
3. 两个索引永久泄漏，可用预算从 30 退化为 28；而 tight 几何下 28 个段无法同时容纳 1536 个活块所需的轮换节奏，GC 目标段分配永远失败 → GC  livelock → 储备与通用池同时归零 → 前台全部阻塞。这正是“低空间”条件把一次性 IO 抖动放大成永久楔死的失效模式。

### 6.3 四层修复（`blockvolume/volume.py`）

- **所有权台账 + 精确回滚**：新增 `self._claims: set[int]`。索引一旦从池弹出立即进入 claims；构造/登记成功后移出。任何后段步骤失败都经 `_rollback_claim()` 关闭并删除半成品段文件，把索引**原样退回来源池**（GC  claim 来自 `_reserve` 退储备、FG claim 来自 `free_indices` 退通用池），并 `notify_all`。不变量：`registry ∪ free_indices ∪ _reserve ∪ _claims == set(range(num_segments))`。
- **瞬时错误退避重试**：JSON 原子发布 `_atomic_write_json()` 对 `OSError` 按 0.02/0.05/0.1/0.2/0.4 s 退避重试 6 次（tmp 名带 pid+tid+tag，状态锁内 replace 且 finally 清理 tmp）；段构造循环对 epoch 持久化/打开失败同样原地重试 6 次，重试期间关闭并删除失败的半成品段。
- **记账和解安全阀门**：`reconcile_accounting()` 在 `_space_cond` 内计算磁盘 `seg-*.blk`、registry、两个池与 claims 的并集：磁盘有而记账无的孤儿文件删除（失败计入 `unlink_failed` 并跳过回收）或路由回池；记账中缺失的索引按预算找回并路由。GC 分配饥饿 30 s deadline 时自动调用；若有索引被归还则发出 `accounting_reconcile` 事件并延长 deadline 15 s 继续，否则才抛`VolumeError`。
- **临界区原子化 + 测试/ harness 加固**：`_free_segment()` 先 `close_fd` + unlink，再在**同一个 `_space_cond` 临界区**内摘除 registry 并路由索引、`notify_all`（统一锁序 cond→reg，避免与分配路径死锁）；`workload.run_overwrite` 现在捕获并上抛 worker 线程异常（不再静默产出“短而通过”的 run）；`run_bench.py` 每个作业独立子进程 + 600 s 看门狗，超时 `killpg(SIGKILL)`、写失败标记、父进程继续矩阵并在 `bench.json` 汇总 `failures`，断点续跑只跳过 `verification_ok && complete` 的记录。

### 6.4 验证：确定性注入、并发不变量与同场景复测

- **确定性单测（`tests/test_engine.py::AllocationResilienceTests`）**：注入无条件 `PermissionError` 到 `_persist_seg_epochs`（延迟置 0），断言 GC claim 的索引 7 精确回到 `_reserve==[7]`、FG claim 的索引 4 精确回到 `free_indices`、无 `seg-0007.blk` 残留、claims 清空、解除注入后该索引可正常复用；一次性 flaky 包装验证瞬时错误被原地重试吸收；`test_reconcile_...` 覆盖孤儿文件、丢失索引等三类漂移。
- ** tight 比例持续覆盖回归**：`TightGeometryRegressionTests.test_tight_ratio_sustained_overwrite_completes` 用 K=256、cap=16、N=20（与 bench tight 相同的 1.25× 槽位/活块比）跑 3000 操作、4 worker；后台 watcher 每 20 ms 采样记账并集，全程 `violations==[]`；结束时 GC 零错误、drain 未触顶、轮数 >10，done 日志与 reopen 后 `verify_all` 均 0 不一致。
- **原事故场景同机同挂载同种子复测**（最终矩阵 `tight_lowutil_rep0`，记录 `results/bench/runs/tight_lowutil_rep0.json`）：越过旧冻结点 t≈32.5 s 时采样为 t=33.25 s、gc_rounds=799（旧进程永久停在 649）、moved=38490、`free=2/reserve=2/used=28`；全程事件流 1136 个 `gc_begin/gc_done/gc_freed` 严格配对、**`gc_error=0`、`accounting_reconcile=0`**（瞬时抖动被重试层吸收）。作业完整完成：wall 60.2 s，WA_data=4.089，停顿 278 次/累计 34.53 s，写 p99=153.6 ms，GC 1136 轮、搬移 54754 条、竞态跳过 444；六组正确性校验（提交序观察者、done 日志负载预言机、`verify_all`，各含进程内与 reopen 后两次）不一致数全部为 0，`gc_errors=[]`，drain `limited=false`。
- **全矩阵确认**：修复后 18/18 作业 `verification_ok=true`、`bench.json` `completed_runs=18, failures=[]`，全部 18 份记录 `gc_errors=[]`；全套 16 个 unittest 用例通过（约 19 s，含真实 SIGKILL 脚本集成用例）。

需要如实说明：tight 几何下停顿仍然很重（每重复约 278 次阻塞、累计约 35 s，几乎对应全部 ~281 次活跃段轮换）——这是 1.25× 超卖几何下“把空间压力显式计入前台延迟”的预期代价，也是本报告测量的一部分；修复保证的是这些等待**有界、可恢复、最终收敛**，而不是消除低空间压力本身。

## 七、真实 SIGKILL / 断点回收验证

结果文件：`results/crash_test.json` （完整 2 周期产物）；总体 `pass=True`，计划周期 2，实际周期 2，恢复未完成轮合计 2。

| 周期 | kill 返回码 | 触发方式 | 完成日志行数 | 重放轮数 | 未完成轮 | 重开后不一致 | 最终不一致 | gc_errors | 续跑 ops | drain 轮 |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | -9 | `threshold_wait_open_timeout` | 17056 | 994 | 1 | 0 | 0 | 0 | 6512 | 19 |
| 2 | -9 | `threshold_wait_open_timeout` | 21039 | 1237 | 1 | 0 | 0 | 0 | 6512 | 20 |

每个周期的操作序列：建卷并写入 K 块 → 启动独立 worker 进程（单线程有序覆盖 + 进程内 GC 线程）→ 驱动轮询完成日志/心跳/只读扫描 GC 日志，在观测到开放的 `GC_BEGIN…GC_MOVE` 轮（或阈值+等待超时）后 `os.kill(SIGKILL)` → 驱动重开卷触发恢复 → 用带“单次在途写”建模的崩溃安全预言机逐块校验 → 驱动进程内续跑（全量有序 pass + 覆盖流，GC 在线）→ drain、严格 max-op 预言机、关闭、再次 reopen 校验。崩溃中若撕裂日志/记录尾，恢复按 CRC 截断并由断点帧 + 全扫收敛；本报告对应运行中所有校验均为 0。

## 八、测试与复现

### 8.1 自动化测试（16 个用例，stdlib unittest，实测约 19 s 全绿）

```bash
PYTHONPATH=/workspace python3 -m unittest discover -s tests -v
```

覆盖：记录/帧 CRC 编解码（2）；建卷-写-读-重开与产物存在性（1）；affinity 四线程有序负载的双预言机精确校验（1）；index 分片 6 线程同 bid 交叉竞态（断言观测到 `gc_race_skips>0` 且提交序观察者零不一致）（1）；储备池分配/补充分流与停顿计量（1）；两策略选择分叉单元测试（3）；两类 crafted 崩溃恢复（未完成轮 sweep、已 durable 断点拷贝但映射未提交）（2）；`scripts/crash_test.py --quick` 子进程契约（1，真实 SIGKILL）；以及本轮新增的分配韧性四件套（4）：

- `AllocationResilienceTests.test_post_pop_failure_rolls_index_back_to_source_pool`——注入无条件 `PermissionError`，断言 GC/FG 两条 claim 路径都把索引精确退回来源池、无孤儿文件、claims 闭合、解除注入后可复用；
- `AllocationResilienceTests.test_transient_persist_error_is_retried_in_place`——一次性 flaky 错误被退避重试吸收，分配成功且索引只登记一次；
- `AllocationResilienceTests.test_reconcile_recovers_lost_index_and_orphan_files`——孤儿 `.blk`、丢失索引、池漂移三类账目不闭合均可由和解修复；
- `TightGeometryRegressionTests.test_tight_ratio_sustained_overwrite_completes`——1.25× 紧几何 3000 操作 + 20 ms 粒度记账并集 watcher，全程零违例、双阶段校验零不一致。

### 8.2 一键复现

```bash
bash run_all.sh
# 或分步：
python3 -m py_compile blockvolume/*.py scripts/*.py tests/*.py
PYTHONPATH=/workspace python3 -m unittest discover -s tests
PYTHONPATH=/workspace python3 scripts/crash_test.py            # 完整 2 周期 SIGKILL 演示
PYTHONPATH=/workspace python3 scripts/run_bench.py --reps 3     # 18 run 矩阵
PYTHONPATH=/workspace python3 scripts/make_report.py           # 生成本报告与图表
```

单次快速自检：`python3 scripts/run_bench.py --smoke`；崩溃演示快速版：`python3 scripts/crash_test.py --quick`。

### 8.3 产物清单

- 基准 run 记录：`results/bench/runs/`（18 份），聚合 `results/bench.json`；
- 图表：`results/charts/chart_wa_data.svg`、`chart_stall_ms.svg`、`chart_write_p99.svg`、`chart_victim_util.svg`、`chart_timeline_tight.svg`；
- 崩溃证据：`results/crash_test.json` 与 `runs/crash/`（vol 真实块文件、init/done/cont 日志、worker 日志、recovery 事件转储）；
- 每个基准 run 的原始事件与采样：`runs/bench/<场景>/<策略>/rep<k>/events.jsonl`、`samples.jsonl`、`init.log`、`ow.log`、`vol/`。

## 九、局限与口径说明

- 运行环境为 WSL2 下的 `/workspace`（9p/drvfs 挂载，元数据与小写延迟高于原生 ext4），绝对延迟/吞吐受文件系统影响；两策略在同一文件系统、同一顺序矩阵下配对比较，相对差异可信。
- `fsync_commit=False`：SIGKILL 不丢失内核页缓存中的已完成写，验证的是进程崩溃 + 日志/映射/GC 协议的一致性；掉电级持久性需开启 fsync（配置项已提供）。
- 每格 3 次重复，报告给出均值与标准差/逐次点；未做显著性检验，结论以效应量与机制分布为准。
- 引擎为教学/验证用途的单进程实现（Python stdlib），未做批量组提交、多卷并发与压缩；策略实现了 lowutil 与 cost-benefit 家族的年龄加权变体，参数（age_scale=2s、权重夹在 [0.5,4]）在 `blockvolume/policy.py` 可调。

---
*本报告由 `scripts/make_report.py` 从实测 JSON 生成；所有数字均可在对应 `results/bench/runs/*.json` 与 `results/crash_test.json` 中追溯。*
