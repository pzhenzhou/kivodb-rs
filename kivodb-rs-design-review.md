# kivodb-rs 整体设计 Review（正确性与性能）

评审对象：分支 `kivo-write-api`（HEAD `7b2257b`，加上工作区中未提交的设计文档）。
评审方式：只做静态评审。阅读了代码、设计文档和 `tmp/` 下已有的测量报告。没有修改代码或其他文档，没有运行构建或测试，也没有做新的测量。

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1 | 2026-10-17 | 首版 |
| v2 | 2026-10-17 | 每个问题补充“触发场景”；按验证程度重新组织；修正 runtime 结论：按 `table + PK` 分 shard 与现有合同兼容，WAL 按表并行已经满足批次原子性；TPC 的收益来源和上限单独说明；把 `SchemaLimits` 一项降级为配置规范问题 |
| v3 | 2026-10-17 | 按用户澄清的 workload 修订：面向分析，以 key 上的聚合为主，时间范围过滤是优势场景，get by PK 是可选能力。I-04 降为 P2；I-01 补充 append-only 模式和 get by PK 的说明；R-02/R-03 补充 workload 依据；W-03/W-11 补充紧迫性；新增 D-01（AGENTS.md 与索引设计 D01 中的 workload 描述和新定义不一致） |

---

## 0. 问题分解

本次需要回答三个问题：

1. **已实现的 write path 是否匹配目标 workload？** 核心组件是 WAL、checkpoint 和 index，从正确性和性能两方面看。
2. **`index-read-write-design.md` 的索引重构方向是否正确，有哪些风险？**
3. **`kivodb-rs-runtime-selection-design.md` 中的 A（Tokio 每核运行时）和 B（Compio）应该怎么选？是否应该采用 thread-per-core（TPC）？**

判断依据是下面的目标 workload。v3 起以用户的澄清为准，它与 AGENTS.md 的描述不同，见 D-01：

- schema-first 的结构化记录和事件存储。Put 是**有序批次 upsert**，一个批次原子提交。数据以只插入的事件为主。
- **整体面向分析**。主负载是**在 key 上做聚合分析**；过滤条件中如果带有时间范围，这类查询是系统的**优势场景**，布局和剪枝应该首先为它优化。
- **get by PK 是可选能力**：能同时支持更好，但它不是高 QPS 的点查负载，不能为了它牺牲分析路径。
- 用户 timeline（单个用户、时间窗口、有序返回）不再作为必须优化的主负载，但结果仍然必须完整、排序明确。
- 嵌入式部署，单 writer。持久化权威在 S3（Vortex 文件加 manifest），本地 WAL 负责恢复。
- 正确性合同：每个 table/history 只有一个提交序列；`C <= Q <= I`；原操作结果可以解析；Unknown 和 Rejected 可以区分。

---

## 1. 验证程度分级

本文按“结论有多可靠”组织问题。级别只描述证据强度，和问题的严重程度无关。严重程度用 P0、P1、P2 单独标注。

| 级别 | 名称 | 含义 | 本文怎样得到 | 提升到更高可信度需要什么 |
| --- | --- | --- | --- | --- |
| **L1** | 直接确认 | 机制和触发条件可以从代码、默认配置或文档原文直接读出，不依赖时序或负载假设 | 引用文件和行号，按默认值计算 | 不需要；只需要回归测试锁定修复 |
| **L2** | 测量佐证 | 仓库里已有测量报告给出数据 | 引用 `tmp/` 下的报告 | 在目标环境和默认配置下重新测量 |
| **L3** | 推断待复现 | 代码中存在这个机制，但实际触发依赖运行时时序或特定负载组合，本次没有复现 | 静态推理调用路径 | 按文中给出的复现步骤编写测试 |
| **L4** | 设计估算 | 针对尚未实现的设计，基于假设参数做量级估算 | 公式加假设参数 | 原型或基准测试 |
| **L5** | 设计判断 | 取舍、一致性或选型判断，没有单一的测试能“验证”，需要决策 | 对照 workload 和合同 | 写成 ADR 记录决策和前提 |

---

## 2. 问题总览

| ID | 问题 | 严重度 | 验证程度 | 典型触发场景 |
| --- | --- | --- | --- | --- |
| W-01 | 每个 Put 至少预留约 80 MiB，全实例最多 3 个 accepted Put | P0 | L1 | 任意时刻出现第 4 个尚未完成的 Put |
| W-02 | 每个 WAL group 预留 96 MiB，全实例最多 2 个 group 在途；第 3 个在 accepted 之后被直接拒绝 | P0 | L1 | 3 张表的提交在时间上重叠 |
| W-03 | 容量硬上限：单表 32,768 个 live PK；生命周期约 65,536 个 revision | P0（已知） | L1 | 每秒 1 个 Put，约 18 小时；或 live PK 超过 32,768 |
| W-04 | 内存中的原结果表永不裁剪，重启时全量加载 | P1（已知） | L1 | 长期运行、写入频繁的表 |
| W-05 | index 资源错误被写成永久 failure，checkpoint 受阻时整张表锁死 | P1 | L3（“没有清除路径”这一部分是 L1） | S3 故障期间持续写入 |
| W-06 | 安装 survivor 时的预算（≤16 MiB）小于 Q 构建预算（64 MiB） | P1 | L3 | base 接近 16 MiB，checkpoint 期间持续写入 |
| W-07 | prepared 队列满时，已经完成 prepare 的 Put 被拒绝 | P2 | L3 | 修复 W-01 之后，单表突发超过 128 个 Put |
| W-08 | 提交顺序等于 prepare 完成顺序，不等于提交调用顺序 | P2 | L1 | 流水线式写入同一个 PK |
| W-09 | 每个 history 一个 raft-engine 实例，`max_open_logs = 32` | P2 | L1 | 一个租户一张表，表数超过 32 |
| W-10 | `SchemaLimits` 没有由 `common::config` 派生 | P2 | L1 | 新格式沿用 1 MiB 的 key 上限 |
| W-11 | checkpoint 全量重写放大 | P0（已知） | L2 | 每次 checkpoint 都触发 |
| I-01 | PK 目录用 S3 上的 COW B+tree，随机 PK 时元数据写放大和读放大；只插入的事件也要为证明 PK 不存在付出查找成本 | P0 | L4 | 只插入的事件流；PK=(user_id, event_id) 的大表，频繁 checkpoint |
| I-02 | operation 目录的键是随机 ID，每次 checkpoint 随机触及很多叶页 | P1 | L4 | 小批次、高频 Put |
| I-03 | 任务计划中没有真实 reader，W 完成后系统不可运行 | P1 | L1（文档原文） | 第一次 checkpoint 之后更新 base 中已有的 PK |
| I-04 | 时间优先的默认聚簇下，只按 key 过滤、不带时间范围的查询无法剪枝 | P2（v3 由 P1 下调） | L4 | `WHERE key = X` 但没有时间条件 |
| I-05 | Q 依赖 S3 读取，S3 读故障会关闭写准入 | P2 | L5 | S3 读取故障 |
| I-06 | 设计复杂度、完整性校验算法、上传方式 | P2 | L5 | — |
| I-07 | 两份文档对同批重复 PK 的规定冲突 | P2 | L1（文档原文） | 按 runtime 文档实现时 |
| R-01 | runtime 文档的协议与现有合同冲突（不是分 shard 本身冲突） | P1 | L1（文档原文） | 按 runtime 文档 §10–§12 实现时 |
| R-02 | Compio（B）在本 workload 下没有收益来源 | — | L5 | — |
| R-03 | TPC 现阶段收益不高；收益来源和上限 | — | L5（部分依据为 L1/L2） | — |
| D-01 | AGENTS.md 和索引设计 D01 中的 workload 描述与 v3 定义不一致 | P1 | L1（文档原文） | 后续设计以 timeline 为主负载做取舍 |

---

## 3. L1：直接确认

### W-01 每个 Put 至少预留约 80 MiB，全实例最多 3 个 accepted Put（P0）

- **机制**：Put 准入时的预留量在 `src/engine/write/mod.rs:523-536` 计算：
  `2 × input + dynamic.max_output_bytes(64 MiB) + 2 × wal.max_record_bytes(2 × 8 MiB) + 128 × rows + 1 KiB` ≥ **约 80 MiB**。这个值与输入大小无关，也与 schema 是否包含 Dynamic 列无关。
  `write.accepted_bytes` 的默认值是 256 MiB（`kivo_config.rs:589`），检查位置在 `mod.rs:544`。
- **触发场景**：
  - 一个采集服务对任意表（同一张或不同表都一样）同时提交 4 个 1 行的 Put。第 4 个立即返回 `ResourceExhausted("accepted bytes")`。
  - 单张表持续写入时，一个 WAL group 里最多只有约 3 条记录，所以 `max_group_records = 64` 和 `queue_capacity = 1024` 在默认配置下永远达不到。
- **后果**：group commit 实际上不起作用，单表吞吐约为 `3 / (prepare + fsync)`。客户端并发数超过 3 时，会持续收到资源拒绝。
- **证据缺口**：`tmp/stage9-performance.md` 把 Dynamic 输出上限设成了 8 MiB，并且只用了一个 WAL 槽位。这次测量**没有覆盖默认配置**。
- **建议**：按实际尺寸预留。accept 时按 `input × 系数` 预留，prepare 完成后按 `size_hint` 收紧或补齐。只在 schema 包含 Dynamic 列时计入 Dynamic 膨胀上限。在 `common::config` 校验中推导 `accepted_bytes ≥ N × 单 Put 最小预留`，配置不满足时启动失败。

### W-02 每个 WAL group 预留 96 MiB，第 3 个 group 在 accepted 之后被拒绝（P0）

- **机制**：`src/engine/wal/executor.rs:229` 对每个 group 按 `6 × max_group_bytes = 96 MiB` 计费。`wal.max_buffer_bytes` 默认是 256 MiB（`kivo_config.rs:491`），所以最多 2 个 group 同时在途。超过时 `enqueue` 立即返回 capacity 错误（`executor.rs:263`），不会排队。这个错误经 `worker.rs:320-325` 和 `wal_rejected` 返回给**整个 group 里的所有 Put**，而这些 Put 已经完成了 prepare 的 CPU 工作。
- **触发场景**：3 张表各有一个 Put 在同一时间进入 WAL 阶段。fsync 是毫秒级的，所以多表并发写入时时间重叠很常见。第三张表的这个 group 会被整组拒绝，返回 `ResourceExhausted("WAL preparation/dispatch")`。在 W-01 的限制下，全实例本来就最多只有 3 个 Put，所以只要 3 个 Put 分属 3 张表并且同时在途，就会触发。
- **后果**：多表负载下，客户端周期性地收到虚假的资源拒绝。合同允许确定性拒绝，所以这不是正确性缺陷；但它违背了“为已 accepted 的工作预留完成容量”的资源原则。另外 `sync_concurrency = 4` 提供的 3 个前台物理槽位最多只能用上 2 个。
- **建议**：WAL executor 对已经 accepted 的 Engine 工作改为**有界等待**。每张表最多只有一个 decided group，所以等待者的数量本身是有界的。拒绝只发生在 Put 准入点。group 的预留改为按实际编码尺寸计算。

### W-03 容量硬上限：单表 live PK 和生命周期 revision 数都有限（P0，已知）

- **机制**：
  - `max_rows = 32768`（`kivo_config.rs:382`）限制 base 中可见的 live PK 数。
  - `max_result_records = 65_536`（`kivo_config.rs:389`）限制完整结果历史的条数。`format.rs:271-279` 要求结果记录数等于 `through`，所以这实际上就是**每张表生命周期内的 revision 上限**。
  - backlog 默认关闭（`backlog.rs:38` 在 `!enabled` 时直接放行），所以 `backlog.rs:63` 的提前拒绝不会生效，最先失败的是 checkpoint 本身。
- **触发场景**：
  1. 一张事件表平均每秒 1 个 Put。大约 18 小时后达到 65,536 个 revision，下一次 checkpoint 因 `result records` 超限而失败。
  2. 一张用户表的 live PK 超过 32,768，checkpoint 因 `winner entries` 或 `visible rows` 超限而失败。
- **后果**：checkpoint 失败后 C 不再推进，WAL 无法回收，tail 持续增长，最终引出 W-05。当前实现**不能**被描述为可以承载持续的事件写入。面向分析的负载数据量更大、写入更持续，会比 timeline 类负载更早撞上这两个上限。
- **建议**：由索引重构（增量 checkpoint、原结果持久化）解决。在重构完成之前，建议默认启用 backlog，让超限表现为 Put 准入时的明确拒绝，而不是 checkpoint 失败后连锁影响整张表。

### W-04 内存中的原结果表永不裁剪（P1，已知）

- **机制**：`runs.rs:194` 把每个操作的结果插入 `results`，每条按约 256 B 加 ID 长度计入 `retained_bytes`。`trim`（`runs.rs:119-132`）只移除 runs，不移除结果。重启时 `restore_results`（`runs.rs:79-116`）会把 base 中的全部结果加载回内存。
- **触发场景**：一张长期运行、写入频繁的表。即使没有达到 W-03 的上限，结果表占用的内存也随累计操作数单调增长，重启时间随之变长。
- **建议**：由索引设计 D05.4（原结果持久化、按需读取）解决。

### W-08 提交顺序等于 prepare 完成顺序（P2）

- **机制**：`write/mod.rs:158` 和 `docs/put-ingestion.md:55` 明确规定：commit 顺序由 prepare 完成的先后决定；需要因果顺序时，必须先等待 A 成功再提交 B。
- **触发场景**：设备状态流水线先提交 A（`status=online`，较大的批次），紧接着在没有等待 A 的情况下提交 B（`status=offline`，较小的批次）。B 的 prepare 先完成，于是先提交，最终可见值变成 `online`。
- **后果**：符合合同，但事件管道通常是流水线式提交，这条合同很容易被误用。
- **建议**：提供可选的按 handle FIFO：accept 时分配序号，commit owner 按序号重排后再提交。或者在 API 文档中醒目说明这一点。

### W-09 每个 history 一个 raft-engine 实例，`max_open_logs = 32`（P2）

- **机制**：`src/engine/wal/history.rs:408-419` 为每个 history 打开一个独立的 raft-engine 实例。每个实例各自有 fsync 流、metrics 线程（上游提供）、read/purge 线程（`backend.rs:49-66`）和 segment 文件。`store.rs:325-329` 和 `lifecycle.rs:65` 用 `max_open_logs`（默认 32）限制同时打开的 history 数。
- **触发场景**：多租户场景下每个租户一张表。第 33 张同时打开的表在 CREATE 时返回 `histories` 容量错误。表数较多时，fsync 次数和线程数随表数线性增长。
- **评价**：对于“少量大表”是合理的取舍，换来的是物理写并行和按表独立回收。如果需要支持数百张表，就要在 workload 定义中写明，并重新评估日志布局。

### W-10 `SchemaLimits` 没有由配置派生（P2）

- **机制**：Put 校验（`input.rs:113`）、index（`snapshot.rs:247`）、checkpoint（`build.rs:483`、`:771`、`:819`）和 resident（`resident.rs:105`）都使用 `KeyCodec::new(&SchemaLimits::default())`，而 `SchemaLimits` 不在 `KivoConfig` 中。**目前所有路径用的是同一组默认值，彼此一致**；问题在于不符合 AGENTS.md 中“限制由 `common::config` 集中派生”的规则。
- **触发场景**：实现新格式时，如果沿用默认的 `max_key_bytes = 1 MiB`，Put 会接受一个装不进 256 KiB 目录页的 key。这违反索引设计 D08.1“超限必须在 durable decision 之前拒绝”的要求。
- **建议**：在新格式实现的 P0 阶段，把 key 上限改为由页面上限推导，并通过 `common::config` 下发给所有调用点。

### I-03 任务计划中没有真实 reader，W 完成后系统不可运行（P1）

- **依据（文档原文）**：D01 规定 Range、元数据和冷读取在本轮只提供骨架，调用时返回 `Unsupported`。D08.3 规定 Q 遇到 reader 未就绪时停止，并关闭写准入。`index-read-write-tasks.md` 的 P0–P6 中没有任何阶段实现真实 reader。
- **触发场景**：
  1. 第一次 checkpoint 之后，Put 更新一个已经在 base 中的 PK。Q 需要调用 `PkSnapshot::lookup_batch` 读取已上传的目录页，骨架返回 `Unsupported`，Q 停止，写准入关闭。
  2. 进程重启后的冷恢复需要读取 manifest 和覆盖描述符（D12）。
  3. compaction 需要 `CompactionInput` 输入流（D10）。
- **后果**：现在“容量小但可以完整运行”的系统，会被替换为“只能在 fixture 下通过测试”的系统。D16.1 第 1、3、4 项无法在真实路径上验证。
- **建议**：把**最小真实 reader** 纳入 W 的范围：在现有 S3 adapter 的整对象 GET 和 SHA-256 校验之上加一个有界 LRU。或者让本进程写出的页面在本地临时空间写穿保留，作为可丢弃的缓存。Range、分块校验和 segment cache 留给 R 阶段。

### I-07 两份文档对同批重复 PK 的规定冲突（P2）

- **依据（文档原文）**：索引设计 D08.1 允许同一批次内出现重复 PK，最后一个 mutation 生效；runtime 文档 §10 规定“同一批中的重复 PK 初版拒绝”。
- **触发场景**：如果按 runtime 文档实现，就会改变现有 Put 的语义。
- **建议**：以索引设计和现有实现为准，修订 runtime 文档。

### D-01 workload 描述在多处文档中不一致（P1）

- **依据（文档原文）**：AGENTS.md 写的是 “An ordered user timeline over a time window is a main workload”；索引设计 D01 写的是“分析聚合优先，用户 timeline 仍保证完整结果和明确排序”。v3 的定义是：面向分析，以 key 上的聚合为主，时间范围过滤是优势场景，get by PK 是可选能力。
- **触发场景**：后续的设计和评审如果仍然按 AGENTS.md 把 timeline 当成主负载做取舍，就可能在布局、索引或缓存上为次要负载付出成本。例如按 v2 的 I-04 去提高 timeline 的优先级。
- **建议**：由用户统一修订 AGENTS.md 中的 workload 描述和索引设计 D01，写明三点：主负载、优势场景、get by PK 的定位（可选，不是高 QPS）。按照 AGENTS.md 的规则，这类修订由用户决定，本次评审没有修改这些文件。

### R-01 runtime 文档的协议与现有合同冲突（P1）

v1 中“按 PK hash 分 shard 与现有合同冲突”的说法过于笼统，这里修正。**按 `table + PK` 分 shard 本身与现有合同兼容**：同一个 PK 的所有版本都落在同一个 shard，Q 屏蔽 base 的工作在 shard 内即可完成；批次只跨同一张表的 shard、不跨表，所以**按表并行的 WAL 已经能保证批次原子持久化**，不需要全局共享 WAL。

真正冲突的是 runtime 文档中的具体协议：

| runtime 文档的规定 | 与之冲突的现有合同 | 不使用 2PC 的替代做法 |
| --- | --- | --- |
| 每个 shard 有独立的 ShardSeq（§4、§11） | 每张表只有一个提交序列 | 由每表的 WAL 定序器统一分配 revision |
| 跨 shard 批次走 2PC 加 gate（§12.2） | Put 原子批次是常规路径，不是慢路径 | 一个批次写成一条 WAL 记录；可见性通过水位控制（`I_table`、`Q_table = min_s Q_s`） |
| 单 key CAS 和条件写（§3、§10） | 没有条件写（D01） | 不需要。校验都在定序之前完成，定序之后不会失败 |
| durable ack 时同步安装索引（§10 第 6 步） | Put 成功只要求 I；Q 在后台推进 | 每个 shard 在后台独立推进 Q |
| 同批重复 PK 拒绝（§10） | 有序 upsert | 见 I-07 |

不需要 2PC 的原因是：2PC 只在参与者可能投反对票时才需要。Kivo 的所有可能失败的校验都发生在定序之前，只要 shard 在定序前预留好容量，提交就是确定性的。

- **触发场景**：如果按 runtime 文档 §10–§12 实现，revision token、`await_queryable` 和原结果合同都需要重新定义，而且几乎每个多行 Put 都会落入慢路径。
- **建议**：在任何实现开始之前，按右列的方式重写 runtime 文档的 §10–§12。

---

## 4. L2：测量佐证

### W-11 checkpoint 全量重写放大（P0，已知）

- **机制**：`checkpoint/build.rs:1` 的模块说明就是 “Fixed-prefix full rewrite”。`resident.rs:24-33` 的 `BaseState` 常驻全部数据批次和 `BTreeMap<PK, FileRow>`。每次 checkpoint 都重写全部 base 和全部结果历史（`build.rs:476`）。
- **测量**（`tmp/stage9-performance.md`）：
  - 重写放大 5.68–8.26 倍。
  - small 场景下 16 个单行 Put 进程累计分配约 6.1 GB。
  - 吞吐 15.7–334.6 rows/s。

  这些数据包含了每一轮都等待 checkpoint 完成的时间；测量环境是 Darwin arm64、内存中的对象存储 adapter、非默认配置。
- **触发场景**：每次 checkpoint 都会发生，成本随表大小线性增长。分析型的大表会让这一项最先成为瓶颈。
- **建议**：由索引重构解决（见第 6 节）。重构完成后，在默认配置和目标环境下重新测量。

---

## 5. L3：推断待复现

### W-05 index 资源错误变成永久失败（P1）

- **已确认的部分（L1）**：
  - index 构建从整个 tail 的 `estimated_bytes` 开始计费（`snapshot.rs:244`），上限是 `index_workspace_bytes = 64 MiB`。每个 tail 版本的估算成本是 `512 + 8 × PK + Σ(8 × key + 256)`（`snapshot.rs:332-343`）。如果有几个命名 key 和字段，每行大约 2–4 KB。
  - 超限时返回 `ResourceExhausted`，`indexing.rs:347-355` 把它包装成 `ComponentFailed` 写入 `failure`。代码库中**没有清除这个字段的路径**。
  - `check_available`（`mod.rs:425-433`）在 `failure` 存在时拒绝所有新 Put。
  - checkpoint 安装后 survivor 重建会重置 `estimated_bytes`（`publication.rs:517-527`），但不会清除 `failure`。
- **推断的触发场景**：
  1. S3 暂时不可用，或者 publication 进入 Unknown，或者 checkpoint 因 W-03 失败。这些情况都会让 C 停止推进。
  2. backlog 默认关闭，所以写入照常被接受，tail 持续增长。
  3. 按每行 2–4 KB 估算，大约 2 万到 3 万行之后 tail 的估算成本超过 64 MiB，index 构建失败并被永久标记。
  4. 之后即使 S3 恢复，这张表在重启之前也一直不可写。
- **复现方法**：
  1. 用内存对象 adapter，并 hold 住 checkpoint 的 PUT（publication 测试中已有这类 hook）。
  2. 持续写入单行 Put，直到 `progress().health.index` 出现错误。
  3. 释放 PUT，等待 checkpoint 完成。
  4. 断言新 Put 仍然被拒绝。如果断言成立，问题就从 L3 升为 L1。
- **建议**：资源类失败应该进入可恢复的 Stopped 状态，容量释放后显式 resume（与索引设计 D08.3 的方向一致，可以提前修到当前实现中）。同时默认启用 backlog，或者让 index 的 tail 预算参与 Put 准入。

### W-06 survivor 重建预算小于 Q 构建预算（P1）

- **已确认的部分（L1）**：checkpoint 安装时，survivor 重建的预算是 `checkpoint.memory_bytes − base.bytes`（`publication.rs:508-513`），最多 16 MiB；而 Q 构建的预算是 `index_workspace_bytes`，即 64 MiB。
- **推断的触发场景**：
  1. base 已经接近 16 MiB。
  2. checkpoint 上传期间写入继续，`(T, Q]` 区间内的 survivor 在 64 MiB 的预算下构建成功。
  3. 安装时重建 survivor 只能用不到 16 MiB，返回 `ResourceExhausted`，安装失败。
  4. 重试期间 tail 继续增长，安装不再收敛，最后可能连锁触发 W-05。
- **复现方法**：
  1. 配置使 base 接近 `memory_bytes`。
  2. 在 checkpoint 上传被 hold 的期间写入足够多的 survivor。
  3. 释放上传，观察安装失败和重试的行为。
- **建议**：Q 构建和 survivor 重建使用同一个预算来源，并在配置校验中保证安装 handoff 的预算不小于 Q 允许的 tail 上界（与索引设计 D09.2 中的 R 一致）。

### W-07 prepared 队列满时拒绝已完成 prepare 的 Put（P2）

- **已确认的部分（L1）**：`worker.rs:83-87` 用 `try_send` 把 prepare 完成的 Put 交给表 worker，队列满时返回 `ResourceExhausted("table prepared queue")`。队列容量是 `pending_capacity = 128`。
- **推断的触发场景**：在默认配置下，W-01 把全实例限制在 3 个 accepted Put，所以**这个问题现在不会触发**。修复 W-01，或者调大 `accepted_bytes` 之后，单张表在一次 fsync 期间如果收到超过 128 个 Put，超出的部分会在 CPU 工作已经完成之后被拒绝。
- **复现方法**：
  1. 调大 `accepted_bytes`。
  2. 用 `sync_fault` hold 住该表的 fsync。
  3. 突发提交 200 个 Put，统计拒绝数。
- **建议**：和 W-01 一起修。在 accept 时预留 prepared 队列的槽位，或者让 commit owner 的接收端成为有界等待。

---

## 6. L4：设计估算

### I-01 PK 目录用 S3 上的 COW B+tree（P0）

- **设计依据**：Q 对 tail 中首次出现的 PK 批量查询持久化的 PK 目录（D08.2 第 3 步）；checkpoint 对变化的 PK 做路径复制更新（D09.1 第 7 步）；页面使用 JSON 加 hex 编码，上限 256 KiB（D05.2）。
- **估算（假设参数，不是测量值）**：
  - 假设 PK 为 32 B，hex 编码后 64 B，加上 stamp、kind、location 和 file-ref，每个条目约 130 B，每个叶页约 2,000 个条目。
  - 1 亿个 live PK 大约对应 5 万个叶页。
  - 一次 checkpoint 中有 3.2 万个**均匀随机**的变化 PK 时，预期触及的叶页数为 `L·(1 − e^{−k/L}) ≈ 2.4 万`，约 **6 GiB 的元数据重写**，而增量数据本身只有几 MB。
  - Q 端对称：同样数量的 PK 查找需要读取约 2.4 万个叶页，而 64 MiB 的元数据缓存只能容纳 256 页。
- **触发场景**：
  1. 事件表的 PK 是 `(user_id, event_id)` 这类“key 加事件 ID”的组合，新事件分散在所有 key 上，所以对按 PK 排序的目录来说，写入天然是随机的。
  2. 只插入、不更新的事件流：每个新 PK 都要读取目录页，才能证明它不存在。设计中的 Bloom 只针对数据文件的 `bloom_keys`，没有覆盖 Q 的不存在查找。
  3. 反例：如果 PK 有时间局部性（例如以 UUIDv7 开头），新 PK 集中在最右侧的叶页，路径复制的成本很低。设计中没有声明这个前提。
- **与 workload 的关系（v3）**：PK 目录不只服务 get by PK。Q 在 upsert 时要用它找到 base 中的旧行并加以屏蔽（D08.2 第 3–4 步），所以**即使不提供 get by PK，这个成本也存在**。分析型数据以只插入的事件为主，对这类数据来说，每次“证明 PK 不存在”的目录查找都是纯开销，所以这一项在 v3 的 workload 下保持 P0，而且更重要。
- **建议**（可以组合使用）：
  1. **表级 append-only / insert-only 模式**（v3 新增，优先级最高）：在 Catalog 中声明这张表的 PK 不会重复，或者遇到重复时拒绝。这类表的 Q 不需要查 base，也不需要维护 base overlay，对主负载来说 I-01 的成本直接消失。重复检测有两种办法：一是在 Put 时只检查 tail 内部；二是声明“重复 PK 是调用方错误”，后台抽检时报告 Corruption。必须在 D01 中明确选哪一种，不能静默接受重复的 PK。
  2. PK 索引改用 LSM：每次 checkpoint 写一个按 PK 排序的不可变 run，大小为 O(delta)，每个 run 带 Bloom 或 ribbon 过滤器，后台分层合并。run 可以用 Vortex 或 Arrow 存储。PK 索引只服务于 Q 和点查，不参与数据扫描，所以“不形成版本链”这个目标不受影响。
  3. 如果保留 B+tree，就在内部页为每个 child 保存过滤器，让不存在的查找在内部页就结束。
  4. 在 D16 的验收负载中加入“随机 PK 的 upsert”和“只插入”两种场景。
- **get by PK**：建议 2 和 3 都能支持点查。从 S3 冷读的延迟大约是几十毫秒，作为可选能力可以接受。不要为了点查延迟扩大元数据缓存，或者把 PK 目录常驻内存，否则会挤占分析路径的缓存预算。
- **验证方法**：用 1,000 万个 PK 做原型，测量随机分布和时间有序分布两种情况下，每次 checkpoint 的页面写入量和 Q 的页面读取量；再对比开启 append-only 模式后 Q 的读取量（预期为 0）。

### I-02 operation 目录的键是随机 ID（P1）

- **依据**：OperationId 由 `fresh_id()` 生成，是随机值。operation 目录是按键排序的 COW B+tree（D05.2、D05.4）。
- **估算和触发场景**：一个 checkpoint 周期内有 k 个小批次 Put 时，每次 checkpoint 大约触及 min(k, 叶页数) 个叶页。高频小批次写入会接近于每次重写整个 operation 目录。
- **建议**：OperationId 改为时间有序的 ID（UUIDv7 风格），或者经由 revision 目录定位结果，让 operation 目录变成追加型结构。

### I-04 时间优先的默认聚簇对“只按 key 过滤”的查询剪枝不足（P2，v3 由 P1 下调）

- **依据**：D04.1 规定 `cluster_by` 默认为 sort、partition、PK，首轮禁止表达式和时间桶。稀疏边界只对聚簇的前导列有效。
- **v3 判断**：在 v3 的 workload 下，带时间范围的分析是优势场景，时间优先的默认聚簇**正好服务它**，所以默认顺序是合适的。用户 timeline 不再是主负载，v2 中“timeline 退化”的结论不再构成必须修改的设计问题。
- **剩余的触发场景**：
  1. 只按 key 过滤、不带时间范围的查询，例如 `WHERE key = X GROUP BY ...`。每个文件都覆盖全部 key，key 的 min/max 无法剪枝，只能依靠可选的 key Bloom 或扫描本身。
  2. 带时间范围、同时按 key 过滤的查询，例如 `key = X AND time ∈ 最近 7 天`。时间维度可以剪枝，但在窗口内仍然要扫描所有 key 的数据。
- **估算**：场景 2 的读取量约等于“时间窗口内的全表数据量”，而不是“该 key 在窗口内的数据量”。在只按 key 聚合、不按 key 过滤的主负载下，这一点不影响结果。
- **建议（可选优化）**：
  - 如果按 key 过滤的查询占比较高，可以支持受限的时间桶变换，例如聚簇顺序 `(day(time), key, time, PK)`。时间范围仍然按桶剪枝，桶内可以按 key 定位，对 `GROUP BY key` 也可能带来局部有序的好处。
  - 首轮可以只依靠 `bloom_keys`。
  - D16.3 的对照负载中报告“带时间、只带 key、两者都带”三类查询的读取字节数，再决定是否需要这项优化。

---

## 7. L5：设计判断与取舍

### I-05 Q 依赖 S3 读取（P2）

- **依据**：重构之后，Q 的推进需要读取 PK 目录；D08.3 规定 reader 出错时关闭写准入。
- **触发场景**：S3 读取故障期间，WAL 本来还能接受写入，但 Q 停止推进，写准入随之关闭。
- **判断**：依赖 S3 的组件从“只有 C”扩大到“Q 和 C”，这是可用性上的变化。应该在 D03 中写明，并做出选择：Q 停止后写入是继续在有界范围内积压，还是立即关闭准入。

### I-06 复杂度与实现细节（P2）

- **复杂度**：四个 COW 目录、分页的 selection B+tree、自底向上的 DAG 上传 journal、survivor rebase、GC registry 叠加在一起，状态空间很大。建议首轮把 selection 简化为**每个文件一个整体删除向量对象**，在文件替换时整体 COW；只有在单个文件的删除集合确实需要分页时才引入分页。数据文件上限是 256 MiB，所以删除向量的大小本身是有界的。
- **完整性块**：威胁模型是数据损坏，不是对抗性篡改。256 KiB 的块可以用 CRC32C（项目已经依赖 `crc32c`）或 xxh3 校验，对象身份仍然用整对象 SHA-256。
- **上传**：可以从临时文件做 multipart 流式上传，避免上传缓冲的大小与最大文件大小绑定。首轮保持整对象上传也可以接受。
- **保留的部分**：去掉 resident base 和全量重写、使用删除集合、后台 Q、首轮去掉字段倒排、`RowSelection` 使用 u64 域、原结果持久化、统计信息只用于保守剪枝。这些方向都正确，建议保留。

### R-02 Compio（B）在本 workload 下没有收益来源

- 本地文件 I/O 只有 WAL 的顺序追加加 fsync，以及 checkpoint 的临时文件。fsync 的延迟由设备决定，io_uring 不能缩短它。读取路径的数据来自 S3 和内存，而不是本地随机读。
- 关键依赖都绑定 Tokio：`object_store` 0.13、Vortex 当前使用的 `TokioRuntime`（`build.rs:92`），以及未来的 DataFusion。
- 开发环境是 Darwin，没有 io_uring。
- **workload 依据（v3）**：在分析型负载下，CPU 主要花在 DataFusion 和 Vortex 的扫描、解码与聚合上。这些工作在 Tokio 生态中运行，与本地文件 I/O 无关，所以 B 的完成式 I/O 优势用不上。
- **结论**：不采用 B。

### R-03 TPC 在现阶段收益不高

**结论**：在当前的瓶颈下，切换到 TPC 收益不高。只有当负载是“单张热表，写入和 Q 都受 CPU 限制”时，TPC 才有明确收益，而且这部分收益主要来自**表内的数据分区**，而不是 thread-per-core 运行时本身。

| 原因 | 依据 | 验证程度 |
| --- | --- | --- |
| 现在的主要成本不是调度和锁 | 全量重写和内存分配是主要成本（W-11）；W-01 把并发限制在 3 | L1/L2 |
| TPC 最核心的好处已经按表获得 | 每张表只有一个 commit owner 和一个 Q owner；发布的状态是不可变的（`imbl` 加 `Arc`）；WAL 按表并行，多表负载已经能利用多核 | L1 |
| 单张热表的串行点不在 runtime | 每张表同时只允许一个 decided group 在途（`docs/wal-execution.md`），吞吐上限约为 group 大小除以（finalize + 写入 + fsync）。换成 TPC 不改变这一点 | L1 |
| 扩展能力来自数据分区 | 表内按 PK 分区并行构建 Q，在 multi-thread Tokio 上用 actor 也能实现 | L5 |
| 重的工作不应该放在核上 | 排序和编码、compaction、S3、DataFusion 查询都是长任务，或者依赖 Tokio 生态 | L5 |
| 分析负载的 CPU 主要在查询（v3） | key 上的聚合和时间范围扫描需要 DataFusion 的 multi-thread 分区并行，这正是不应该放到 TPC 核上的部分；写侧在核上能节省的 CPU 只占总 CPU 的一小部分 | L5 |
| get by PK 不是高 QPS 点查（v3） | “微秒级点查 SLA 需要 TPC”这条理由不成立；点查的延迟主要取决于 S3 冷读，而不是调度 | L5 |
| TPC 能直接改善的部分 | 每个 Put 有 5–6 次跨线程交接（spawn → spawn_blocking → mpsc → spawn_blocking → WAL executor → watch）。只有在“极小的 Put、极高频率、fsync 已经被大 group 摊薄”时，这部分开销才明显；不用 TPC 也可以通过内联和合并来降低 | L3 |

**如果将来采用 TPC，建议的结构**：
- 只把有状态的热路径放在固定的核上：apply、tail、locator、Q。
- 每张表一个 WAL 定序器，沿用现有按表并行的 WAL。
- 另外配置一个 CPU 池（prepare、编码、compaction、DataFusion）和一个 multi-thread I/O runtime（S3）。
- 跨 shard 的合同用水位和视图向量实现（见 R-01）。
- shard 状态保持 `Send`、不使用 `Rc`，这样同一份代码可以先作为 actor 运行在 multi-thread Tokio 上验证协议，再迁移到绑核的 current_thread 运行时上测量扩展效率 `E(N) = T(N) / (N · T(1))`。

**比切换 TPC 收益更高的改动**：修复 W-01 和 W-02；实现增量 checkpoint；每张表的 WAL 允许多个 group 流水线在途（提交顺序不变）；表内按 PK 分区并行构建 Q；减少内存分配和线程交接。

---

## 8. 正面结论（保留）

- **提交主路径**（`worker.rs:237-395`）：先私有地构造下一份 `RunStore`，等 WAL receipt 的各项字段全部比对通过后，在短临界区内替换。失败路径区分 Rejected 和 OutcomeUnknown，遇到 Unknown 时 fail-stop。
- **Q 发布**（`indexing.rs:285-339`）：在锁外构建，发布时复核 `same_input`，过期的构建直接丢弃，旧 root 在 blocking lane 上释放。
- **ReadView**：固定的快照不受 Close 影响，已发布的 root 不可变。
- **Accepted 的 Drop 守卫**（`mod.rs:477-505`）：未完成的工作不会被静默丢失。
- **WAL**：同步写入；fsync 失败时 fail-stop；恢复时容忍尾部损坏。
- **测试**：覆盖子进程崩溃、代理丢失响应、取消和 Close 排空。之前 review 中的 WP-R1 到 WP-R5 已经修复。

---

## 9. 行动顺序与验证计划

| 顺序 | 事项 | 涉及 ID | 完成后的验证 |
| --- | --- | --- | --- |
| 1 | 按实际尺寸预留；已 accepted 的 WAL 工作改为有界等待；配置校验推导不变量 | W-01、W-02、W-07 | 默认配置下，单表和多表并发的吞吐与拒绝率；同时补上 W-07 的复现测试 |
| 2 | index 资源失败改为可恢复；统一预算；默认启用 backlog | W-05、W-06、W-03 | W-05 和 W-06 的复现测试转为回归测试 |
| 3 | 统一 workload 描述（由用户修订 AGENTS.md 和索引设计 D01） | D-01 | 文档评审 |
| 4 | 修订索引设计：append-only 模式、PK 目录和 operation 目录的结构、最小真实 reader；聚簇时间桶作为可选项 | I-01、I-02、I-03、I-04 | I-01 原型测量（包括 append-only 对照）；D16 中增加随机 PK upsert、只插入、带时间/只带 key/两者都带三类查询 |
| 5 | 重写 runtime 文档 §10–§12，与 AGENTS.md 中的合同保持一致 | R-01、I-07 | 文档评审 |
| 6 | 完成上述改动之后，再评估表内分区和 TPC | R-03 | 单热表的 `E(N)`，批次行数取 1/8/64/4096，PK 分为均匀和偏斜两种分布 |

---

## 10. 评审证据与局限

- **阅读的代码**：`src/engine/write/{mod,worker,runs,indexing,backlog,publication,input}.rs`、`src/engine/index/snapshot.rs`、`src/engine/wal/{backend,history,executor,store}.rs`、`src/engine/checkpoint/{build,resident,format}.rs`、`src/engine/lifecycle.rs`、`src/catalog/spec.rs`、`src/common/config/{kivo_config,dynamic,backlog,schema}.rs`。
- **阅读的文档**：`index-read-write-design.md`（全文）、`index-read-write-tasks.md`（阶段结构）、`kivodb-rs-runtime-selection-design.md`（全文）、`docs/write-path-review.md`、`docs/wal-execution.md`、`docs/wal-log-design.md`（摘要）、`docs/put-ingestion.md`（相关段落）、`tmp/stage9-performance.md`。
- **没有做的事**：没有运行任何测试或基准；没有核对 Go 参考仓库；没有核对 Vortex、DataFusion、Compio 当前版本的 API 细节。L3 和 L4 的结论需要按文中给出的方法复现或测量之后，才能升级为 L1 或 L2。
