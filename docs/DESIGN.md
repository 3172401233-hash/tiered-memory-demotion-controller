# 分层内存降级控制器设计（tiered-memory-demotion-controller）

## 1. 问题与根因

热层（高速内存）容量耗尽后，控制器把“冷却”页面迁往低速层（~8× 延迟），
但业务同时访问这些页面。题述三个故障现象对应三个根因：

| 现象 | 根因 |
| --- | --- |
| 页面刚迁走就被提升回来，持续抖动 | 反应式单页迁移、访问一次即提升；没有滞回水位、驻留时间与持续访问确认；迁移与回收按单页即时触发 |
| 旧进程持有迁移前映射，读到旧数据 | 映射是被信任的直接位置；迁移只改中心元数据，不校验 epoch、不吊销旧映射、不 fence/失效旧副本 |
| 中断恢复后同一页面在两层都被视为权威 | 迁移不是原子提交；在拷贝/切换/清理之间崩溃后，没有唯一提交点和 WAL 重放对账，两个副本都可能被当作权威 |

量化约束：每个页面任意时刻只有一个权威位置；已提交写不丢失；迁移前后读不到
旧副本；低价值页面在维护窗口内移出热层；吞吐 ≥ 基线 85%、P99 增幅 ≤ 15%；
迁移带宽与元数据内存不超过固定预算。

根因归结为一句话：**权威归属不唯一，且状态变迁缺少单调代际（fencing）与
可重放的提交日志。** 本设计把权威收敛到单一注册表 + 持久化 WAL，用 epoch
围栏贯穿数据面，并用带滞回/驻留/确认的批量调度消除抖动。

## 2. 架构

```text
 business clients (Client)
   缓存 Mapping(page, epoch, tier)；陈旧读→刷新重定向；陈旧写→fence 后重试
        │  read / write(mapping)
        ▼
 DemotionController（数据面 + 调度 tick）
   ├── UtilityTracker   每页面固定大小 EWMA 效用 + 有界近期访问队列
   ├── PlacementPolicy  SmartPolicy（本方案）/ LRUBaselinePolicy（基线）
   ├── MigrationManager 迁移状态机 + 崩溃注入点 + 完成回调
   ├── AuthorityRegistry  每页面唯一权威记录（tier/epoch/version/digest）
   ├── Journal(WAL)      page_registered / write_committed /
   │                      migration_begin|copy|commit|finalize|abort
   ├── TierStore HOT / COLD  数据副本 + epoch 标签 + fence 水位
   └── Budget            BandwidthBudget（每 tick 速率 + 窗口配额）
                         MetadataAccountant（硬内存上限）

 Simulation / Workload / Client   确定性 tick 仿真、worker 池延迟、崩溃恢复
 run_validator.py / tests/         34 项端到端检查 + 32 个 unittest
```

生产环境中 `AuthorityRegistry + Journal` 应构建在共识组（Raft/etcd）之上，
本仓库用单进程确定性模拟其线性化语义；WAL 支持 JSONL 文件持久化，测试中
验证了“新进程重开 WAL + 全新存储对象”的纯日志恢复。

## 3. 关键机制

### 3.1 单一权威与 WAL 提交点

每个页面在注册表中有且仅有一条 `Authority(page, tier, epoch, version, digest)`。
`migration_commit` 记录是迁移的**线性化点**：提交之前权威始终在源层（epoch
不变，旧映射继续有效且读到最新已提交数据）；提交之后权威切到目标层并
`epoch + 1`，所有旧映射立即变为陈旧代际。

写路径：校验映射 epoch → 写入当前权威层 → 追加 `write_committed`（含版本、
摘要与载荷）→ 更新注册表 → 才向客户端确认。因此已确认写一定可从 WAL 重建；
崩溃在 WAL 追加前时客户端尚未收到成功，可安全重试。

### 3.2 迁移状态机与崩溃恢复矩阵

迁移方向对称（降级 HOT→COLD / 提升 COLD→HOT），阶段为
`begin → 分块 copy（按带宽预算，1 KiB/块）→ copy 持久化 → switch 屏障 →
增量追平 → commit → 注册表投影 → 失效源副本并安装 fence → done`。

| 崩溃点 | 崩溃时 WAL 状态 | 恢复动作（`recover_system`） |
| --- | --- | --- |
| `after_begin` | 仅 BEGIN | 追加 `recovery_abort`；权威仍在源层；删除目标层半成品 |
| `during_copy` | BEGIN（分块未完成） | 同上；分块只记账、不落地完整副本 |
| `after_copy_record` | BEGIN+COPY，无 COMMIT | 中止；删除目标副本；源层保持权威 |
| `after_commit_journal` | COMMIT 已持久化，投影/清理未做 | 重放得到新权威；按 WAL 补全目标数据；对旧层 `invalidate(fence=epoch_new)` |
| `after_registry_update` | 同上（新进程从 WAL 重建投影） | 同上，幂等对账 |
| `after_invalidate` | 全部完成 | 重放后状态已一致，对账为空操作 |

恢复后由新控制器继续运行；业务客户端仍持有崩溃前的旧映射，下一次访问自然
走进 3.3 的围栏路径。验收器对六个崩溃点分别跑完整维护场景，并在同一运行中
依次触发全部六个点：全部场景 `integrity_errors=[]`、`invariant_violations=[]`、
维护截止时间满足、恢复次数与崩溃点数一致。

### 3.3 旧映射、陈旧读与陈旧写

`Mapping(page, epoch, tier)` 是**围栏令牌而非可信位置**：

- **读**：映射 epoch 与注册表不一致时，不访问映射所指旧层，直接从当前权威
  层读取最新已提交版本，返回刷新后的映射（透明重定向，计 `stale_refreshes`）。
- **写**：携带旧 epoch 的写在数据面前被 `StaleMappingError` 拒绝并计数；
  `Client` 刷新映射后恰好重试一次，保证旧进程不会把旧版本写回新权威。
- **副本围栏**：权威切换完成时源层副本被删除并安装 `fence_epoch=epoch_new`；
  任何携带更旧 token 的直接存储访问抛 `FencedAccessError`，等价于映射吊销 +
  TLB shootdown 后旧页表项无法再解引用旧帧。

这样“迁移前后不能读到旧副本”由两条独立路径保证：正确客户端经控制器永远读
当前权威；绕过控制器的旧令牌在存储层被围栏拒绝。朴素对照系统则刻意不做
这些机制，验收器复现了它读到 `committed-v0` 而新提交已是 `committed-v1`。

### 3.4 抗抖动调度（SmartPolicy）

- **效用评分**：每页面一个固定大小状态，每 tick 分数按 `0.965` 衰减；读 +0.18、
  写 +0.45（`write_score_weight=2.5`），截断到 [0,1]；近期访问时间戳保存在
  有界 `deque(maxlen=64)` 中，不产生逐事件无界增长。
- **双阈值滞回**：降级阈值 `0.16`、提升阈值 `0.55`（间隙 0.39）；热层水位
  92% 触发回收、降到 78% 才退出回收模式，避免在同一容量边界反复触发。
- **驻留与观察期**：候选页距最后访问 ≥ 6 tick 才可降级；注册后需观察 12 tick，
  防止冷启动时把“尚未被随机流量命中的活跃页”误判为低价值。
- **提升三重确认**：分数 ≥ 0.55 且 12 tick 窗口内 ≥ 3 次访问且在冷层驻留
  ≥ 8 tick；稀疏的一次性拍打访问永远不满足。
- **自适应冷却**：若观测到一次降级→提升循环，该页再次降级的冷却按
  `12 × 2^cycle` 增长（上限 64 tick），振荡自我抑制。
- **批量与预算调度**：每 tick 最多启动 4 个迁移、并发 ≤ 8；候选按
  （分数升序、最久未访问）排序；所有迁移共享带宽预算。
- **维护窗口**：窗口开始时由分类结果给出显式 `drain_set`（本仓库场景为
  40 个低价值页），窗口内优先排空且抑制这些页面的提升；窗口截止 tick 85
  断言全部 drain 页权威位于冷层。

### 3.5 固定预算

- **迁移带宽**：`BandwidthBudget` 同时强制每 tick 速率上限（默认 8192 B =
  2 页）与可选窗口总配额；拷贝按 1024 B 分块计费，`charge` 失败则本 tick
  暂停。验收断言 `peak_tick_bandwidth <= cap`，且无崩溃维护运行的总传输量
  恰好 `40 × 4096 = 163840 B`。
- **元数据内存**：`MetadataAccountant` 按固定估算计费（权威记录 96 B/页、
  效用状态 128 B/页、活动迁移 256 B/个），超过 `metadata_budget_bytes`
  （默认 512 KiB）立即抛 `BudgetExceeded`。实测 200 页场景峰值约 46.8 KiB；
  2000 页线性测试 ≈ 448 KiB，证明足迹有界且上限可执行。

### 3.6 性能模型与 SLA 度量

仿真使用抽象时间单位：热层读/写 = 1.0/1.2，低速层 = 8.0/9.0；元数据校验
0.05、映射刷新 0.15、切换屏障 0.5。业务操作经 32 个 worker 的池调度，响应
时间包含服务成本与排队等待，据此计算 P50/P99/P999 与吞吐
`operations / makespan`。SLA 对比在**同一份确定性工作负载**上运行两套控制器：
`SmartPolicy`（本方案）与 `LRUBaselinePolicy`（严格 LRU + 访问即提升的传统
基线，复用完全相同的安全协议，使差异只来自放置策略）。

最近一次 `artifacts/validation-report.json` 实测（种子 76305）：

| 指标 | Smart | LRU 基线 | 契约 |
| --- | --- | --- | --- |
| 吞吐比 smart/baseline | **1.000** | — | ≥ 0.85 ✅ |
| P99 比 smart/baseline | **1.006**（9.17 vs 9.12） | — | ≤ 1.15 ✅ |
| 迁移字节数（2400 ops 正常负载） | **241,664** | 2,031,616 | 预算内；smart 省 ~8.4× |
| 降级/提升次数 | 33 / 23 | 243 / 236 | 抖动显著收敛 |
| 陈旧映射刷新 / 陈旧写拒绝 | 52 / 10 | 217 / 50 | 映射变动更少 |
| 维护窗口（40 低价值页） | 40 降级、0 提升、截止前全冷 | — | 窗口契约 ✅ |
| 六崩溃点 + 全点混沌 + 24 组随机崩溃子集 | 数据零误差、单权威、截止满足 | — | 恢复契约 ✅ |

## 4. 不变量 ↔ 机制 ↔ 验证

| 任务要求 | 保障机制 | 自动化验证 |
| --- | --- | --- |
| 每页唯一权威位置 | 注册表唯一投影 + WAL commit 线性化 + 恢复对账 | `invariant_violations()`、崩溃矩阵、混沌测试 |
| 已提交修改不丢失 | 写先落权威层并写 WAL（含载荷）再确认；恢复重放补全 | 全场景 `expected_final` 逐页比对、WAL 重启测试 |
| 迁移前后不读旧副本 | epoch 校验 + 读重定向 + 陈旧写围栏 + 副本 fence/删除 | `test_stale_mappings.py`、验收 mapping/fence 检查 |
| 中断后不得双权威 | 提交点 + 六崩溃点恢复矩阵 + 旧副本失效 | `test_protocol_and_recovery.py`、随机混沌 |
| 低价值页窗口内移出热层 | 显式 drain_set + 优先级批量调度 + 带宽余量设计 | `test_maintenance_and_budgets.py`、验收 deadline |
| 消除抖动 | 双阈值滞回 + 驻留/观察期 + 提升三确认 + 自适应冷却 | `test_anti_thrash.py`（smart 0 循环；naive 26 循环） |
| 吞吐 ≥ 85% 基线 | 低开销 O(1) 元数据路径 + 高价值集稳定驻留 + 批量迁移 | `test_sla_contracts.py`、验收 SLA 检查 |
| P99 增幅 ≤ 15% | 冷访问比例受控；刷新/屏障成本显式建模且很小 | 同上（实测比 1.006） |
| 迁移带宽固定预算 | 每 tick 速率 cap + 窗口配额 + 分块计费 | 预算断言、1024 B/tick 长窗口测试 |
| 元数据内存固定预算 | 按页固定计费 + 硬上限抛错 + 无逐事件无界结构 | `test_metadata_*`、2000 页线性测试 |

## 5. 模块与运行

- `tiered_memory_demotion_controller/config.py`：全部常量与预算（单一事实源）。
- `model.py`：Tier/Direction/Phase、Mapping、Operation、Metrics、百分位。
- `journal.py`：追加式 WAL（内存或 JSONL 文件 + fsync 模拟）。
- `budget.py`：`BandwidthBudget`、`MetadataAccountant`。
- `tiers.py`：热/冷存储、副本标签、fence 水位与计数。
- `registry.py`：权威注册表、epoch 校验、WAL 重放投影。
- `protocol.py`：迁移状态机、`CrashHook`、`recover_system` 对账。
- `policy.py`：`UtilityTracker`、`SmartPolicy`、`LRUBaselinePolicy`。
- `controller.py`：数据面读写围栏、tick 调度、维护窗口、不变量 oracle。
- `workload.py`：normal/thrash/maintenance 确定性负载与 `Client`。
- `naive.py`：无防护朴素系统（故障复现对照）。
- `simulator.py`：tick + worker 池仿真、崩溃恢复衔接、完整性校验。
- `benchmark.py`：34 项验收检查与 JSON 报告、CLI。
- `tests/`：32 个 stdlib `unittest` 测试（pytest 亦可收集）。

```bash
python3 run_validator.py                 # 34 项端到端检查，写 artifacts/validation-report.json
python3 -m unittest discover -s tests    # 全部单元/不变量/混沌/SLA 测试
./run_checks.sh                          # 编译 + 测试 + 验收，一条命令全绿
python3 -m tiered_memory_demotion_controller --help
```

仅依赖 Python 3.10+ 标准库；无需安装第三方包。
