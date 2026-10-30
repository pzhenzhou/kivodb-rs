# KivoDB compaction 重构任务

日期：2026-10-22。状态：任务清单，尚未开始执行。所有任务的状态都是"未开始"。

主设计：[KivoDB 统一 compaction 设计](compaction-design.md)。任务按设计 §9 的四个阶段拆分，每个阶段有独立的退出 gate。一个阶段通过 gate 之后，系统处于可构建、可测试、可运行的状态，不依赖后续阶段。

## 1 范围、编号与执行规则

### 1.1 范围

重构现有的 analytics compaction 写侧实现，使它符合 `compaction-design.md`。范围包括选择器、输出规则、失败状态、构建与提交协议、配置、调度接入、manifest 退休列表和测量。

不在范围内：真实 Vortex 输入 reader（仍由 B 类接口和受控 fixture 提供）、SQL 读取、PK 间接层、run 或 `level` 分组、远程 compaction 服务。GC 的 F3、F4 修复有独立的设计任务（CP-C-02），本清单只列它与 compaction 的集成边界和启用前置条件。

### 1.2 编号

任务编号为 `CP-<阶段>-<序号>`。阶段是 A、B、C、D。每个任务记录：状态、阶段、前置依赖、设计依据、工作、交付物、范围、验收、不做。

### 1.3 执行规则

- 每个任务开始前重新检查工作树，保留用户未提交的修改。当前工作树有大量未提交改动（见 `git status`），任务只触碰"范围"列出的文件。
- 每个任务在 `tmp/compaction/phase-<阶段小写>/cp-<阶段小写>-<序号>-progress.md` 记录任务契约、基线、改动边界、实际运行的检查命令和输出、失败用例、未解决问题。
- 每个代码任务至少运行 `cargo build --locked`、`cargo fmt --check` 和任务列出的焦点测试。阶段 gate 运行 `cargo test --locked` 和 `cargo clippy --locked --all-targets -- -D warnings`。
- 守护修复的测试必须先在修复前失败，再在修复后通过，两次结果都记录。
- 不削弱验收条件、不跳过测试、不放宽容差来换取通过。
- 设计文档只在对应任务要求时修改。进度和证据写在 `tmp/`，不写进设计文档。
- 测试使用受控 fixture。受控 fixture 通过不等于真实冷读、真实 S3 读取或生产性能可用。
- 任务完成的描述只能使用实际运行的检查结果。没有运行的检查不写成已通过。

### 1.4 阶段关系

```mermaid
flowchart LR
    A[CP-A 策略与选择器] --> B[CP-B 构建与提交协议]
    B --> C[CP-C GC 集成]
    A --> D[CP-D 测量与校准]
    B --> D
    C -.-> G[生产启用 gate]
    D -.-> G
```

阶段 A 使用现有的提交路径（共用 `checkpointing::State`，安装时全量 rebase）。它的验收只覆盖选择、输出和停止条件。阶段 B 替换提交路径。阶段 C 提供 GC 集成输入。阶段 D 的测量在 A 完成后就可以开始，B 完成后补充提交窗口和前台影响的测量。

### 1.5 模块布局（提议）

现有 `src/engine/checkpoint/compaction.rs` 拆成目录模块，`src/engine/write/` 新增调度状态模块：

| 路径 | 职责 |
|---|---|
| `src/engine/checkpoint/compaction/mod.rs` | 公共类型、`Readers`、`CompactionSource`、`Cursor`（保留现有合同） |
| `src/engine/checkpoint/compaction/catalog.rs` | 内存 compaction catalog（§5.3） |
| `src/engine/checkpoint/compaction/fanout.rs` | 扇出扫描、段权重、空隙分类（§3.1、§3.2、§3.5） |
| `src/engine/checkpoint/compaction/select.rs` | 候选枚举、准入、规模比例、参考范围、打分、调度顺序（§3.3、§3.4） |
| `src/engine/checkpoint/compaction/plan.rs` | 切分计划、`outputs_est`、发布门槛（§3.5） |
| `src/engine/checkpoint/compaction/build.rs` | 归并、切分、证据、位置映射、输出复核（§4.1） |
| `src/engine/checkpoint/compaction/tests.rs` | 确定性测试（§8.1） |
| `src/engine/write/compaction.rs` | `compaction::State`、失败状态、预算、health、resume、调度接入（§3.6.2、§5） |

拆分在 CP-A-04 开始时一次完成，之后的任务只在各自文件内修改。

## 2 CP-A：策略与选择器

退出 gate：§8.1 的全部场景作为测试通过；F1、F2、F7 的回归测试在修复前失败、修复后通过；`cargo test --locked` 和 clippy 通过；`tmp/compaction/phase-a/cp-a-gate-progress.md` 记录全部命令和输出。阶段 A 不宣称提交协议、GC 或在线延迟问题已解决。

### CP-A-01 — 配置、输出容量与能力报告

- 状态：未开始。
- 阶段：A。
- 前置依赖：无。
- 设计依据：§3.5 规则 1、§3.5.1、§5.2、§6 调整 5 和 6。
- 工作：重写 `CompactionConfig`。删除 `target_file_bytes`、`file_debt_limit`。新增 `target_rows`、`target_bytes`、`merge_base`、`fan_in`、`min_read_gain`、`reference_ranges`、`max_boundaries`、`quiet_after`、`quiet_fan_in`、`catalog_bytes`、`no_benefit_entries`、`no_benefit_bytes`、`max_attempts`、`min_budget_bytes`、`io_budget_bytes_per_window`、`io_budget_window`、`commit_window_target`、`warn_fanout`。保留 `deleted_percent`。校验：`target_bytes ≤ 0.9 × 编码硬上限`，`target_rows ≤ 编码器 max_rows`，`2 ≤ merge_base ≤ max_inputs`，`fan_in ≤ max_inputs`，`min_budget_bytes ≤ input_bytes`。为 compaction 派生独立的 `StorageLimits`，不再从 `checkpoint.max_object_bytes` 取上限。计算 §3.5.1 的容量能力（是否满足 `target_rows ≥ 2 × rows_per_file` 且 `target_bytes ≥ 2 × max_object_bytes`），把结果放进 `MaintenanceLimits` 供 health 报告。更新 `config/kivodb.toml` 的 `[compaction]` 段，每个键给出默认值和含义。
- 交付物：`src/common/config/compaction.rs`、`src/common/config/maintenance.rs` 的派生与校验、`config/kivodb.toml`。
- 范围：`src/common/config/compaction.rs`、`src/common/config/maintenance.rs`、`src/common/config/kivo_config.rs`、`src/common/config/mod.rs`、`config/kivodb.toml`，以及引用被删除字段的编译点。
- 验收：
  - `cargo test --locked --lib common::config::` 通过，新增测试覆盖：超出硬上限的目标被拒绝；`merge_base`、`fan_in`、`min_budget_bytes` 的边界；等容量配置合法但能力标志为"不能清理夹心小文件"；两倍配置能力标志为真。
  - `cargo build --locked` 通过，`grep -rn "target_file_bytes\|file_debt_limit" src/` 没有结果。
  - `tmp/compaction/phase-a/cp-a-01-progress.md` 记录每个新键的默认值和校验条件。
- 不做：不改变 flush 的 `rows_per_file`、`max_object_bytes`；不实现选择逻辑。

### CP-A-02 — 删除文件数准入（F2）

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-01（字段删除）。
- 设计依据：§5.7、§7 F2。
- 工作：删除 `write/backlog.rs::admit` 中对 `file_count` 的检查。删除 `write/maintenance.rs` 中以 `file_debt_limit` 作为 compaction 触发条件的分支（触发逻辑在 CP-A-08 重建）。`file_count` 保留为 metric。
- 交付物：`src/engine/write/backlog.rs`、`src/engine/write/maintenance.rs`。
- 范围：上述两个文件及其测试文件。
- 验收：
  - 回归测试：目录中有大量互不重叠的文件（通过受控 fixture 构造的 `DirectorySnapshot`，`SubtreeSummary::Files.count` 超过原 65536 上限），compaction 关闭，Put 被接受。该测试在修复前返回 `ResourceExhausted`，修复后通过。
  - `cargo test --locked --lib write::backlog` 通过，`cargo test --locked --lib write::maintenance` 通过。
- 不做：不新增任何基于布局的准入。

### CP-A-03 — 内存 compaction catalog

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-01。
- 设计依据：§3.2、§5.3。
- 工作：实现每 history 的 `Catalog`：条目为 `FileKey`、`rows`、`deleted`、`bytes`、`cluster_min`、`cluster_max`。启动时通过 `DescriptorSource` 分批遍历文件目录构建，遍历受 `catalog_bytes` 和 deadline 限制。每次安装后按 `file_changes`（新增、删除、selection 替换）增量更新，记录对应的 `generation`。超过 `catalog_bytes` 时返回 `ResourceExhausted` 并把该 history 标为不可调度。提供只读快照给选择器。
- 交付物：`src/engine/checkpoint/compaction/catalog.rs`，在 `write/publication.rs` 的安装路径和 `write/analytics.rs` 的绑定路径接入更新。
- 范围：新文件；`src/engine/write/publication.rs` 的 `install` 增加一次回调；`src/engine/write/analytics.rs`。
- 验收：
  - 单元测试：从 fixture 目录构建 catalog 与叶子内容一致；安装 `file_changes` 后 catalog 等于重新构建的结果；`generation` 与安装后的 head 一致；超过 `catalog_bytes` 时返回 `ResourceExhausted` 且不部分可用。
  - `cargo test --locked --lib checkpoint::compaction::catalog` 通过。
  - 现有测试 `analytics_compaction_fixed_c_rebases_tail_and_preserves_results` 继续通过。
- 不做：不持久化 catalog；不在 Put 路径上访问它。

### CP-A-04 — 扇出扫描、空隙分类与候选枚举

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-03。
- 设计依据：§3.1、§3.2、§3.3、§3.5 规则 2 至 4、§1.3 术语。
- 工作：先把 `compaction.rs` 拆成 §1.5 的目录模块。实现：事件排序与扫描得到扇出分布和 `max_fanout`；段权重 `w_j`；输入空隙的计算（排除全删文件）；受保护与可跨越空隙的判定，使用 `live_rows(N) > 0 && n_min < b && n_max > a`，端点接触不算相交；候选枚举（按 `cluster_min` 扩展窗口到 `max_inputs`，每个窗口考察全部与去掉最大文件两个子集）；每个子集的两个切分计划（必要边界、必要边界加有预算的非输入边界）；按组的 `outputs_est`；规模比例（行数与字节）；准入原因 `open_files` 初筛（`fanout_S ≥ T` 或 `outputs_est ≤ |S| − 1`）和 `dead_rows`。枚举受 `max_boundaries` 和整轮时间预算限制。
- 交付物：`fanout.rs`、`select.rs` 的枚举部分、`plan.rs` 的 `outputs_est`、`tests.rs`。
- 范围：`src/engine/checkpoint/compaction/`。
- 验收：
  - §3.1 的四文件例子得到表中的扇出分布。
  - §8.1 场景：8 个满文件返回 `None`；4 个接近字节上限的小行数文件 `outputs_est == 4`；A、C 之间被非全删 B 相交时 A、C 不是多文件候选；N `[90,150]` 与空隙 `(100,201)` 部分相交即保护；N 只接触端点不保护；全删 N 不保护；两个各 100 行且中间无文件时属于同一组；1000 行加 2 行被规模比例拒绝；全删输入的宽边界不消除受保护空隙。
  - §3.7 的 8 个文件：`{F1, F3, F5, F7}` 通过初筛和规模比例，`{F4, F8}` 被规模比例拒绝。
  - 枚举次数测试：`F` 个文件、`max_inputs = K` 时候选数不超过 `F × (4K + 1)`。
  - `cargo test --locked --lib checkpoint::compaction::` 通过。
- 不做：不打分；不执行构建。

### CP-A-05 — 参考范围、收益打分与调度顺序

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-04。
- 设计依据：§3.4。
- 工作：实现 `Q_ref` 生成（无查询统计时从有序文件端点的秩选择，包含窄、大、全 history 三类，全 history 权重为正，数量受 `reference_ranges` 限制，权重和为 1）；`C(X, R)`、`ΔC`、`cost`（读写字节、`c_pk × pages_est`、`c_obj × requests_est`）、`score`；`min_read_gain` 门槛；`dead_rows` 候选按可清除字节与成本之比排序，并有饥饿上界（有界等待轮数后必须服务）；调度顺序（`max_fanout ≥ T` 处的候选优先，否则最高分 `open_files`，否则最大 `dead_rows`）。每个 job 固定 `Q_ref` 和权重。
- 交付物：`select.rs` 的打分与排序部分，`tests.rs`。
- 范围：`src/engine/checkpoint/compaction/`。
- 验收：
  - 测试：同一输入在固定 `Q_ref` 下打分可重复；跨越空隙的输出使空范围的 `C` 从 0 变 1 并计入损失；§3.7 固定输入的必要边界计划 `ΔC > 0`；附录 A.2 的九输出计划被 `|O| ≤ |S|` 拒绝，必要边界计划可被评估。
  - 饥饿测试：持续存在 `open_files` 候选时，`dead_rows` 候选在有界轮数内被选中。
  - `cargo test --locked --lib checkpoint::compaction::select` 通过。
- 不做：不接入查询统计；不校准 `c_pk`、`c_obj`。

### CP-A-06 — 输出切分、证据与发布门槛

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-05。
- 设计依据：§3.5、§3.6.1、§4.1 步骤 5、6、8。
- 工作：改造 `build`：按选定计划在容量、受保护空隙、选定非输入边界处切分；不跨越受保护空隙；全删输入输出零文件并保留 EOF 覆盖证明；记录严格进度证据（清除的死行数、输入与实际输出文件数、至少一个 live 行原先被至少两个输入覆盖的 ordinal 证据，证据流落盘计入 temp 预算）；构建后用实际输出重算 `ΔC`、文件数、规模比例；不满足时放弃，清理本地产物，返回带计划身份的失败原因。`LocalReady` 和 `Proposal` 携带实际输出边界和证据摘要，供提交阶段复核。单文件 purge 输出超过一个文件时不发布并报告容量冲突。
- 交付物：`build.rs`、`plan.rs` 的发布门槛，`runtime.rs` 中 compaction 分支的输出复核接入。
- 范围：`src/engine/checkpoint/compaction/`、`src/engine/checkpoint/analytics/runtime.rs`、`src/engine/write/analytics_checkpoint_tests.rs`。
- 验收：
  - 受控 fixture（扩展现有 `RowsStreamFixture`）测试：§3.7 固定输入的必要边界计划输出两个文件，`Φ` 从 `(2, 8, 77)` 变为 `(0, 6, 49)`；估计能减少文件但实际不能且无其他进度时不发布；只有死边界造成的重叠不构成 live 证据；50 live 加 50 dead、目标 10 行时不发布并报告容量冲突；目标足够时允许 purge 且 `D` 下降；全删文件在 EOF 证明后输出零文件；输出不跨越受保护空隙。
  - 小规模穷举测试：固定 base、策略和容量，遍历小规模行集合与删除组合，每次获准发布满足空隙检查、`|O| ≤ |S|` 和 `Φ` 严格下降。
  - 现有 `analytics_compaction_full_delete_requires_exact_eof` 继续通过。
  - `cargo test --locked --lib write::analytics_checkpoint_tests::analytics_compaction` 通过。
- 不做：不改提交路径。阶段 A 的提交仍要求 capture 的 parent 等于 head，并发 flush 使 job 在发布时失败，因此 `D_new` 为空；证据排除 `D_new` 的逻辑在 CP-B-04 补上。

### CP-A-07 — 失败状态、预算与恢复

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-06。
- 设计依据：§3.6.2、§5.2、§5.4。
- 工作：实现 `no_benefit` 记录（file_id 列表、selection 身份、切分计划、相邻布局指纹、策略身份），失效检查（包络内文件新增、退休、边界或删除状态变化，直接邻居变化），条目与字节容量，`PausedNoBenefitCapacity` 状态与持续 health 报告（原因、条目数、字节、容量、暂停时间、恢复方式），普通 `resume` 与显式 `reset_no_benefit`；`capacity_failed` 的有限尝试次数与退避；AIMD 预算 `B_table`；滚动 I/O 预算；最小候选达到尝试上限后停止该 history 直到 resume。所有状态放在 `write/compaction.rs`，计入维护内存预算。
- 交付物：`src/engine/write/compaction.rs`（状态与 API），`MaintenanceSample` 新字段。
- 范围：`src/engine/write/compaction.rs`、`src/engine/write/mod.rs`（挂接状态）、`src/engine/write/maintenance.rs`（sample）。
- 验收：
  - 测试：无收益候选不循环构建；容量用尽进入 `PausedNoBenefitCapacity` 并持续上报；只追加负载下相邻布局变化释放记录；普通 resume 容量不足时返回容量错误并保留状态；`reset_no_benefit` 只重置目标 history 且新轮次仍受限制；同进程关闭再开启保留有效记录；最小候选达到尝试上限后停止并可 resume；`B_table` 在超时后减半、成功后线性增加；滚动预算用尽后等待补充。
  - `cargo test --locked --lib write::compaction::` 通过。
- 不做：不持久化失败记录。

### CP-A-08 — 静默规则与调度接入

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-07。
- 设计依据：§5.1、§5.6、§5.7、§6 调整 4。
- 工作：`maintenance::turn` 改为只触发"检查候选"，删除按 `interval` 直接请求构建的分支；按 history 记录最后一次影响 base 的 flush 安装时间，`quiet_after` 到期后用 `T_quiet`；静默不豁免规模比例、收益和输出门槛；多 history 按最高分数分配 worker slot；选择结果为 `None` 时不进入 Build；`max_fanout ≥ warn_fanout` 上报 health 警告；开关关闭时正在构建的 job 在检查点放弃。开启时无法恢复最后活动时间的 history 从开启时刻起等待。
- 交付物：`src/engine/write/maintenance.rs`、`src/engine/write/compaction.rs`、`src/engine/write/checkpointing.rs::request_compaction` 的入口改造。
- 范围：上述文件及测试。
- 验收：
  - 测试：计时器到期但没有合格候选时不构建；附录 A.4 的候选在静默前就可通过初筛，静默后 `T_quiet = 2` 可再次评估；静默不豁免规模比例；迟到写入结束静默；两个 history 竞争一个 slot 时高分者先得；关闭开关后正在构建的 job 放弃并清理。
  - `cargo test --locked --lib write::maintenance` 和 `cargo test --locked --lib write::compaction::` 通过。
- 不做：不实现每 partition 静默；不实现持久化的每 table 开关。

### CP-A-09 — 同步 D10.2 设计文档

- 状态：未开始。
- 阶段：A。
- 前置依赖：CP-A-08。
- 设计依据：§6 调整 1。
- 工作：把 `index-read-write-design.md` D10.2 的候选规则替换为对 `compaction-design.md` §3.3、§3.4、§3.5 的引用和摘要。保持 D10.2 中 CompactionInput 合同不变。
- 交付物：`index-read-write-design.md`。
- 范围：仅该文件的 D10.2。
- 验收：D10.2 与 `compaction-design.md` 没有冲突的规则；文中引用的章节号存在。只做引用和术语检查，不运行代码检查。
- 不做：不改 D10.3（属于 CP-B-06）。

## 3 CP-B：构建与提交协议

退出 gate：§8.2 的全部场景作为测试通过；构建期间 flush 不返回 `Conflict`；`cargo test --locked` 和 clippy 通过；`tmp/compaction/phase-b/cp-b-gate-progress.md` 记录。阶段 B 完成后提交仍有已定义的等待和资源影响，不宣称零影响。

### CP-B-01 — 独立 compaction 状态

- 状态：未开始。
- 阶段：B。
- 前置依赖：CP-A gate。
- 设计依据：§4.1 步骤 1、§4.4、§6 调整 3、§7 F5。
- 工作：把 `checkpointing::State` 的 `compacting`、`compaction_readers` 和 compaction 的 `active`、`phase`、completion 移到 `write/compaction.rs` 的 `State`。`request_checkpoint` 在 compaction 构建期间正常接受。compaction 只在没有 flush proposal 处于 LocalReady 或发布中时进入提交；flush 长期占用时 compaction 推迟并上报积压。`bind_analytics_compaction`、`maintenance_sample`、`close`、DROP 的 join 路径改为检查新状态。
- 交付物：`src/engine/write/compaction.rs`、`src/engine/write/checkpointing.rs`、`src/engine/write/analytics.rs`、`src/engine/write/maintenance.rs`。
- 范围：上述文件及 `src/engine/database.rs`、`src/engine/lifecycle.rs` 中的 close/drop join。
- 验收：
  - 回归测试：compaction 构建期间 `request_checkpoint` 不返回 `Conflict` 且 flush 正常发布。该测试在修复前失败。
  - close 和 DROP 在 compaction 构建中时 join 实际 owner，不提前返回。
  - `cargo test --locked --lib write::` 通过。
- 不做：不改提交内容。

### CP-B-02 — tree 条件 apply

- 状态：未开始。
- 阶段：B。
- 前置依赖：无（可与 CP-B-01 并行）。
- 设计依据：§4.2、§6 调整 9。
- 工作：`Mutation` 增加 `expected: Expectation`，明确区分"不检查"、"要求不存在"、"要求等于给定 `LeafValue`"。比较包含 file、ordinal 和 stamp，在修改叶页时进行。修改按 key 排序、按触及页批处理。不匹配时返回带 key 的结构化结果，由调用方决定跳过或 corrupt。
- 交付物：`src/engine/storage/analytics/tree/` 的 apply 路径与测试。
- 范围：`src/engine/storage/analytics/tree/`。
- 验收：
  - 测试：三种期望各自的匹配与不匹配；一批中部分不匹配时其余照常应用并返回不匹配列表；每个触及叶页在一次 apply 中只读一次（用 fixture 的页读取计数断言）。
  - `cargo test --locked --lib storage::analytics::tree::` 通过。
  - 现有 F3 directory profile 不回归：`F3_ROWS=1000000 cargo test --release --locked --lib f3_directory_cost -- --ignored --nocapture` 的页计数与基线一致，基线和结果都记录。
- 不做：不改页格式。

### CP-B-03 — 构建阶段：预取、映射与并发上传

- 状态：未开始。
- 阶段：B。
- 前置依赖：CP-B-01。
- 设计依据：§4.1 步骤 3 至 7、§6 调整 8 和 11。
- 工作：删除 `Cursor::next` 中的逐 batch `lookup_batch`；每个 Cursor 独立预取，最多 2 个 batch 在途，内存计入 workspace lease；归并时写出位置映射 `M_f`（按 `old_ordinal` 有序，每行固定长度，写入临时目录并计入 temp 预算）；数据与附属对象最多 `N_u` 个在途上传；放弃时安全结束上传、释放 `Output` 保护，远程对象交 GC。
- 交付物：`build.rs`、`mod.rs` 的 Cursor，`runtime.rs` 的上传路径。
- 范围：`src/engine/checkpoint/compaction/`、`src/engine/checkpoint/analytics/runtime.rs`、`src/engine/storage/analytics/file_write.rs`（并发上传接口）。
- 验收：
  - 测试：构建期间没有 PK 读取（fixture 的 PkSnapshot 计数为 0）；在途 batch 和映射文件的用量不超过 lease；K 个输入的读取有重叠（用 fixture 的时间序或信号量断言）；放弃后 workspace 和 temp 用量回到 0，`Output` 保护释放。
  - `cargo test --locked --lib write::analytics_checkpoint_tests::analytics_compaction` 通过。
- 不做：不改提交。

### CP-B-04 — 基于 head 的提交

- 状态：未开始。
- 阶段：B。
- 前置依赖：CP-B-02、CP-B-03。
- 设计依据：§4.2、§4.4、§3.6.1 的 `D_new` 排除、§5.2 的提交预算。
- 工作：提交以 head 为基础：检查输入身份和 history 生命周期；`D_new` 计算；输入并集、输出并集和非输入检查都排除 head 中全删的文件；新增覆盖只能位于不与剩余非输入文件相交的空隙，catalog generation 必须等于 head 的 generation；PK 条件 apply，跳过集合必须等于 `M(D_new)`，跳过的行写入输出 selection；复核死行变化、实际文件数、剩余 live 证据、规模比例、读取收益和资源限制；`file_changes`；进入提交前预留搬迁行数、目录页工作量、上传字节；CAS 前预算或期限耗尽时中止并释放 owner；CAS 后按已知成功、失败或 Unknown 处理；`commit_window` 和 Unknown 解析等待分别记录；超过 `commit_window_target` 时缩小下一轮预算。`start_analytics` 不再要求 capture 的 parent 等于 head。
- 交付物：`runtime.rs` 的 freeze 与提交分支、`publication.rs` 的 compaction 入口、`write/compaction.rs` 的预算。
- 范围：`src/engine/checkpoint/analytics/runtime.rs`、`src/engine/write/publication.rs`、`src/engine/write/compaction.rs`、`src/engine/checkpoint/compaction/`。
- 验收（§8.2）：
  - capture 后 flush 在拟跨越空隙中发布文件时，head 检查拒绝旧计划；无关范围的 flush 不使候选失效。
  - capture 后 flush 删除输入中的行时，跳过集合等于 `M(D_new)`，输出 selection 包含这些行。
  - `D_new` 使全部扇出证据失效时，没有其他进度则放弃。
  - PK 改到非 `D_new` 位置时返回 corrupt。
  - 并发 DROP 时不发布。
  - CAS 前耗尽预算时不发送 CAS，在途工作按协议结束。
  - CAS 后 Unknown 时保留原身份解析，不因缩小预算而丢弃。
  - 现有 `analytics_compaction_fixed_c_rebases_tail_and_preserves_results` 的 Unknown 原身份部分继续通过。
  - `cargo test --locked --lib write::analytics_checkpoint_tests::analytics_compaction` 和 `cargo test --locked --lib write::publication` 通过。
- 不做：不改 overlay rebase（CP-B-05）。

### CP-B-05 — 增量 overlay rebase

- 状态：未开始。
- 阶段：B。
- 前置依赖：CP-B-04。
- 设计依据：§4.3、§6 调整 2。
- 工作：安装时对每个输入文件取 `base_overlay[f]`，用 `M_f` 把被隐藏的 `old_ordinal` 映射到输出文件的 overlay，其他 tail 条目复用。映射读取和 overlay 写入计入提交预算。映射缺失或可见性校验失败时返回错误，自动路径不调用全量 `prepare_analytics`。全量重建保留为单独的诊断入口，不在自动路径上。Q pause 只覆盖受影响的 overlay。
- 交付物：`src/engine/write/publication.rs` 的 compaction 安装路径、`src/engine/index/snapshot.rs` 的 overlay 重映射接口。
- 范围：上述文件。
- 验收：
  - 测试：安装后 tail 对输入行的隐藏在输出文件上仍然成立（`analytics_compaction_fixed_c_rebases_tail_and_preserves_results` 改为断言重映射路径被使用且全量重建未被调用）；overlay 映射缺失时返回错误；Q pause 时长与受影响 overlay 数量成正比（用 fixture 计数断言，不用墙钟）。
  - `cargo test --locked --lib write::analytics_checkpoint_tests` 和 `cargo test --locked --lib index::` 通过。
- 不做：不改 flush 的安装路径。

### CP-B-06 — 同步 D10.3 设计文档

- 状态：未开始。
- 阶段：B。
- 前置依赖：CP-B-05。
- 设计依据：§6 调整 2。
- 工作：把 `index-read-write-design.md` D10.3 的"安装时所有 `(C,Q]` 重新生成 overlay"改为引用 `compaction-design.md` §4.2、§4.3 的 head 提交与增量重映射。更新"进入 CAS 前发现 parent 改变时放弃"为"按 head 重验，受保护空隙或身份失效时放弃"。
- 交付物：`index-read-write-design.md`。
- 范围：仅该文件的 D10.3。
- 验收：引用和术语检查；与 `docs/checkpoint-design.md` §10 的 compaction 与 publication coordination 两行不冲突。

## 4 CP-C：GC 集成

退出 gate：§7.1 的六项验收条件全部有测试证据；`make e2e` 通过；`tmp/compaction/phase-c/cp-c-gate-progress.md` 记录。F3、F4 只在本阶段 gate 通过后关闭。

### CP-C-01 — manifest 退休候选列表

- 状态：未开始。
- 阶段：C。
- 前置依赖：CP-B gate。
- 设计依据：§6 调整 10、§7.1 第一段。
- 工作：manifest 新增 `retired: Vec<ObjectIdentity>`，记录该 generation 退休的输入数据文件、integrity、metadata、statistics、sparse、Bloom 对象和被替换的 selection 页对象。列表受 manifest 大小限制，超过时发布失败并报告。共享目录 pack 不列入。解码时该字段缺省为空。更新 `docs/index-persistence-format.md` §6。
- 交付物：`src/engine/checkpoint/analytics/runtime.rs` 的 Manifest 编码、`src/engine/write/recovery.rs` 的 manifest 解码、`docs/index-persistence-format.md`。
- 范围：上述文件。
- 验收：
  - 测试：compaction 发布的 manifest 列出全部输入对象及其附属对象；flush 发布的 manifest 只列被替换的 selection 页；超过大小限制时发布失败且不留下部分状态；旧 manifest 没有该字段时解码成功。
  - `cargo test --locked --lib write::analytics_checkpoint_tests` 通过。
  - `docs/index-persistence-format.md` 用英文描述字段、大小限制和"候选不授权删除"的语义。
- 不做：不让 GC 直接按该列表删除。

### CP-C-02 — GC 设计（F3、F4）

- 状态：未开始。
- 阶段：C。
- 前置依赖：CP-C-01 的字段定义。
- 设计依据：§7.1 的六项要求；`compaction-discussion-summary.md` §4 F3、F4 和 §5.3。
- 工作：写 `docs/gc-design.md`（英文）。内容至少包括：持久化退休记录与完成位置；对象确认不存在后释放处理记录与 lease 的协议，包括防止迟到 pin 和身份复用；增量轮次只处理新增退休对象和未完成对象；读图和删除的有界并发、批量删除逐项错误处理；低频兜底扫描的分轮进度；Unknown 删除结果、重启、迟到上传、长时间 reader 的用例；状态机和每个状态的容量上界。
- 交付物：`docs/gc-design.md`。
- 范围：新文件。
- 验收：设计评审逐条对照 §7.1 的六行给出对应章节；每个状态有明确的进入、退出和容量；引用的论文或实现按 CLAUDE.md 的要求核实。
- 不做：不实现。

### CP-C-03 — GC 实现与长期运行验收

- 状态：未开始。
- 阶段：C。
- 前置依赖：CP-C-02 评审通过。
- 设计依据：`docs/gc-design.md`，§7.1。
- 工作：按设计实现 `src/engine/gc.rs` 和 `src/engine/write/garbage.rs` 的重构；对象层如需批量删除接口，在 `src/object_store/` 增加并在 S3 adapter 实现。
- 交付物：上述文件及测试，`test/e2e/s3_catalog.rs` 的 GC 用例。
- 范围：`src/engine/gc.rs`、`src/engine/write/garbage.rs`、`src/object_store/`。
- 验收：
  - 引用安全：head、旧 ReadView、恢复状态、在途输出保护的对象不被删除。
  - 完成状态释放：累计删除超过 `max_objects` 后轮次仍成功；静止表的状态不依赖新 generation 释放。该测试在修复前失败。
  - 持久化进度：重启后继续未完成对象；Unknown 删除结果保留解析责任。
  - 增量处理：常规轮次的远程请求数与新增退休对象数成正比，不随对象总数增长（用 fixture 计数断言）。
  - 远程并发：读图与删除的在途数不超过配置；批量删除中单个失败不影响其他项。
  - 兜底发现：分轮进度可恢复；迟到上传和 Unknown 发布的对象不被误删。
  - `cargo test --locked --lib gc::` 和 `cargo test --locked --lib write::garbage` 通过；`make e2e` 通过。
- 不做：不把 GC 作为 compaction 发布或 checkpoint 推进的条件。

## 5 CP-D：测量与校准

退出 gate：§8.3 的指标在固定环境下有一份基线报告；报告区分测量值、模型估计和未覆盖项；默认值的选择有测量依据；`tmp/cp-d-gate-progress.md` 记录。

### CP-D-01 — 确定性模拟与停止条件矩阵

- 状态：未开始。
- 阶段：D。
- 前置依赖：CP-A gate。
- 设计依据：§8.1 最后几行、§3.6.3、§3.6.4。
- 工作：在 `tests.rs` 中实现只用文件元数据和行集合的模拟器：按负载（有序追加、乱序追加、随机 upsert、删除密集、小时范围内乱序、间歇写入）生成 flush 序列，每步调用真实的选择器和计划逻辑，用模型更新元数据。记录每行重写次数、`max_fanout`、文件数、`no_benefit` 次数。矩阵以 `#[ignore]` 测试提供，参数从环境变量读取。
- 交付物：`src/engine/checkpoint/compaction/tests.rs` 的模拟器，`tmp/cp-d-01-matrix-*.log`。
- 范围：`src/engine/checkpoint/compaction/tests.rs`。
- 验收：
  - 每种负载停止写入后在有限步内返回 `None`，且每步 `Φ` 严格下降。
  - 随机 upsert 负载下，报告每个 live 行的累计重写次数随表规模的变化曲线。该结果决定是否需要分组属性，报告只给数字，不下结论。
  - `CP_SIM_ROWS=... cargo test --release --locked --lib compaction_simulation -- --ignored --nocapture` 的输出保存到 `tmp/`。
- 不做：不访问 S3。

### CP-D-02 — 负载测量与前台影响

- 状态：未开始。
- 阶段：D。
- 前置依赖：CP-B gate，CP-D-01。
- 设计依据：§8.3。
- 工作：使用 `.agents/skills/kivodb-performance-design/` 的测量方法，在受控 fixture 和 SeaweedFS fixture 上测量 §8.3 列出的指标：参考模型预计收益与实际候选文件数、读取字节、对象请求的差异；每个 live 字节的累计重写量；单点扇出与范围候选文件数；PK 读写页数与目录上传字节；`commit_window`、Unknown 解析等待、flush 等待、Q pause；可选边界的小文件数；失败记录容量与滚动预算消耗。先记录基线（改动前的 S7 实现），再记录新实现，使用同一评估器。
- 交付物：`tmp/cp-d-02-*.log`，`tmp/cp-d-02-report.md`。
- 范围：测量脚本和 `#[ignore]` 测试；不改生产代码。
- 验收：报告包含 workload、环境、版本、冷热状态、并发和配置；每个指标给出基线和新值；回归单独列出并给出原因；没有测量的项标为未测量。
- 不做：不把组件扫描结果表述为 SQL 性能。

### CP-D-03 — 默认值校准与后续决策

- 状态：未开始。
- 阶段：D。
- 前置依赖：CP-D-02。
- 设计依据：§10。
- 工作：根据 CP-D-01、CP-D-02 的结果确定 `T`、`θ_d`、`merge_base`、`min_read_gain`、参考范围数量与权重、输出容量、滚动预算、尝试次数、`quiet_after`、`commit_window_target` 的默认值，更新 `config/compaction.rs` 和 `config/kivodb.toml`；在 `compaction-design.md` §10 记录每个值的依据。给出是否需要分组属性和 PK 间接层的判断，附测量数据。
- 交付物：配置默认值、`compaction-design.md` §10 的更新、`tmp/cp-d-03-decision.md`。
- 范围：`src/common/config/compaction.rs`、`config/kivodb.toml`、`compaction-design.md` §10。
- 验收：每个默认值能追溯到一条测量记录；`cargo test --locked --lib common::config::` 通过。

## 6 生产启用 gate

compaction 的 `enabled` 默认值从 `false` 改为 `true` 之前，必须满足：

1. CP-A、CP-B、CP-C 三个阶段的 gate 都已通过并有记录。
2. CP-D-02 的报告没有未解释的回归，CP-D-03 的默认值已落地。
3. `make e2e` 在 SeaweedFS fixture 上通过，包含 compaction 发布、Unknown 解析和 GC 回收的用例。
4. 真实 Vortex 输入 reader 已集成并通过 `index-read-write-tasks.md` 中对应的读侧验收。受控 fixture 通过不满足此项。

在此之前，compaction 和 GC 保持默认关闭。
