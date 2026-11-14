# Plan：实时可见（增量解析）

状态：已批准，2026 年 11 月 8 日。批准后冻结：只有预检或实现的证据推翻了某个前提，或者用户做出新的决定时才修改，并在这里记录原因。批准前的修订：D1 改为不修改 index 代码（6.2）；用户确认 D8；增加预检 P4；删除 D9，改为一个阶段推进（第 8 节）。批准后的修订：2026 年 11 月 9 日，用户决定修改 T5。原因：解析在 `prepare` 中执行（6.3），这时还没有 `QueryCursor`，所以取消由 `query().await` 返回，不由 `next()` 返回（`src/engine/query/mod.rs:153-154`、`:258-263`）。实现任务在预检之前发现了这个矛盾并停止（`tmp/realtime-visibility/progress.md`）。T5 的反向检查 (a) 同时改为精确断言 `query().await` 的结果。批准后的修订：2026 年 11 月 14 日，预检 P2 失败。原因是恢复时，没有 payload 的 Data 记录（只包含 Delete）一律预留 4,096 字节，与 Delete 的数量无关；16 个 Delete 使私有快照的 `estimated_bytes` 增加 9,472 字节。这是写路径预留模型的缺陷，index 的记账也受影响，D3 的公式本身成立。提交 `120287b` 修复了它：恢复时按 mutation 的数量和 PK 字节数调用 `index_revision_cost`，workspace 包括每个 Delete 复制一个旧 live 页的计费；Put 的预留不变。代码基线因此从 `4f23551` 改为 `120287b`，P1–P4 全部重新运行。第 4 节和 P3 引用的 `write/table.rs:541-545` 现在是 `:556-560`。批准后的修订：2026 年 11 月 14 日，预检 P4 失败。原因是 `pk_columns::decode` 不传 Arrow 目标类型，Vortex 把 UTF-8 和 Binary 的 PK 列导出为 view 类型，`bind_projected_primary` 只接受规范类型；写路径的 Q lookup 也因此返回 `Corruption`。提交 `46eadd6` 修复了它：`decode` 用私有函数 `arrow_target` 建立目标类型（PK 叶子取 `storage::relation::arrow_type`）。D7、6.4 第 2–3 步和"`pk_columns` 的修改"相应修订：`projection` 同时给出投影表达式和 Arrow 目标类型，查询路径用同一个目标类型导出。代码基线因此改为 `46eadd6`，P1–P4 全部重新运行。批准后的修订：2026 年 11 月 14 日，用户批准修改 6.4 中 `projection` 的返回类型。P1–P4 在 `46eadd6` 上全部通过；实现时，签名中的 `Expression` 与 Vortex 不一致：`with_projection` 接受绑定后的 `BoundExpression`，返回值和调用点各报一个 E0308（`tmp/realtime-visibility/run-2026-11-14-interface/projection-interface-diagnostic.log`）。返回类型改为 `(BoundExpression, Field)`；`projection` 的职责、投影内容、目标类型和错误分类不变，代码基线不变。原基线是提交 `4f23551`（读路径扫描 plan 的阶段 A、B1、W、B2、C 和 HLD 修订都已提交）。

依据：`kivodb-read-path-hld.md` 的 3.3–3.5（V1–V10）、4.3（M2、M5）、4.3.3、7.5、7.6、K6、K9、R2a、R8。本 plan 是 HLD 第 3 部分的详细设计，只替换 HLD 中已经规定的叶子和算法，不修改 HLD 的原则。

## 0 结论

- **问题：** 默认的可见模式是实时可见（V1）。现在只要还有没完成索引的写入（Q < I），实时可见的查询就返回 `Unsupported("real-time increment resolution")`（`src/engine/query/snapshot.rs:108`）。用户 Put 成功后立即查询，就会遇到这个错误。
- **做法：**
  1. 查询准入之后，在读 runtime 的 blocking 线程上，调用 index 现有的 `build`，传入一份放宽了分批上限的配置副本，把整个 (Q, I] 的增量解析成一个私有的 `IndexSnapshot`（V4）。index 的代码不修改。这个私有快照修正了 Tail 的可见行（V6），也给出增量中每个 PK 的最新版本。
  2. 把 Tail 的 `RunPin` 和增量的 `RunPin` 拼接成 (C, I]，让增量的行作为普通的 Tail 页参与扫描。
  3. base 扫描在计算每个文件的可见行时，读取这个文件的 PK 列，去掉 PK 出现在增量中的行（V5、M5）。
- **代价：** 增量为空时没有额外工作（V7）。增量不为空时，查询要多做两件事：开始时解析增量（只用内存，内存计入授予）；每个 base 文件多读一次 PK 列（之后由缓存命中）。
- **推进：** 一个阶段：预检 P1–P4 成立后，实现增量解析和隐藏 base 中被覆盖的行，测试和检查各一轮，一次提交（第 8 节）。

## 1 需求背景

| 需求 | 内容 | 来源 |
| --- | --- | --- |
| V1 | 每个查询选择一种可见模式，默认是实时可见。Put 成功表示数据已经提交，调用方不需要等待就能读到自己的写入 | HLD 3.3 |
| F5 | 查询以 Q 为边界时，调用方要等待 I 到 Q 的延迟。测量中位数是 0.62–0.81 s（64 行 upsert） | HLD 3.2 |
| R2a | 获取 ReadView 只使用本地内存，不访问 S3 | 可靠性需求 |
| 1.3 不重叠条件 | base、Tail 和增量三部分合并时，同一个 PK 只出现一次，所以合并时不需要再去重 | HLD 1.3、3.3 |

实时可见的关系（HLD 3.3）：已索引可见的关系，去掉 PK 出现在增量中的行，再加上增量中每个 PK 的最新 Put。

## 2 要解决的问题

| # | 问题 | 触发条件 | 后果 | 证据 |
| --- | --- | --- | --- | --- |
| G1 | 实时可见在 Q < I 时失败 | 写入之后、index 追上之前开始的实时可见查询 | 返回 `Unsupported` | `query/snapshot.rs:104-110`；`query/mod.rs:258-260`；现有测试 `write/query_tests.rs:228` 断言这个错误 |
| G2 | 增量中同一个 PK 可以重复出现，也可以覆盖 Tail 和 base 中的行 | 增量包含重复的 PK，或者更新、删除旧的 PK | 直接读取原始记录会得到重复行，或者看到已经删除的行（F6） | HLD 3.2 F6；`domain/record.rs` 允许重复 PK |
| G3 | 查询开始时按位置隐藏 base 行，需要 `resolve_base` 那样的位置查找 | 采用位置查找 | 可能访问 S3，违背 R2a；开销与 Q 的推进相同（F7） | HLD 3.2 F7 |
| G4 | index 的 `build_mode` 有 revision 数、输入字节和 CPU 的预算，达到预算时提前结束 | 直接复用 `build` 解析增量 | 只解析了 (Q, I] 的一部分，结果缺少数据 | `index/snapshot.rs:382-394`；HLD 3.8 第 1 项 |

## 3 架构依据

| HLD | 规定 | 本 plan 中的实现 |
| --- | --- | --- |
| V3 | 实时可见在同一次 publication 锁内复制 ReadView，并固定 (Q, I] 的 `RunPin` | 已实现：`write/table.rs:361-400`（`pin`）。本 plan 不修改 |
| V4 | 增量的解析在锁外、在读线程池中执行，只使用内存；复用 index 建立 `primary` 和 `live` 的步骤，得到私有的 `IndexSnapshot`；跳过 `resolve_base` | 决定 D1、D2、D4；第 6.2 节 |
| V5 | base 按 PK 隐藏：增量的 PK 集合不为空时，base 扫描另外读取 PK 列，去掉 PK 在集合中的行 | 决定 D5、D6；第 6.4 节 |
| V6 | Tail (C, Q] 中被增量覆盖的行，由 V4 的私有 `live` 去掉 | `build_mode` 的 `memberships(old, false)` 已经做这件事（`index/snapshot.rs:481`） |
| V7 | 增量为空时，实时可见的计划与已索引可见相同，不读取额外的 PK 列 | 已实现：Q == I 时 `pin` 不固定增量（`write/table.rs:385`）。本 plan 保证增量为空时不读 PK 列（测试 T6） |
| V8 | 增量中的 schema 记录与 ReadView 的 schema 不同时，查询返回错误 | 复用 `build_mode` 的检查（`index/snapshot.rs:373`、`:400-404`） |
| V9 | 实时可见且增量不为空时，base 的行数统计只能作为上界 | 已满足：`ScanExec::statistics` 返回 Absent |
| V10 | 实时可见的 PK 查询先查增量 | 不在本 plan 中（PK plan） |
| M2 | 可见行选择只有一个建立者 | 被覆盖的行并入 `FileVisibility::selection` 的同一次合并（决定 D6） |
| M5 | base 扫描先读候选文件的 PK 列，找出被增量覆盖的行，并入这个文件的可见行选择，再执行正式扫描 | 决定 D5、D6 |
| 4.3.3 | 用 zonemap 中 PK 字段的范围，跳过不可能包含增量 PK 的文件（只用于 PK 列读取） | 本 plan 不实现，移到剪枝 plan（决定 D8，用户 2026-11-08 确认） |
| 7.5 | 增量解析的内存计入查询类内存，包含在 K9 的授予中；不使用 `write.index_workspace_bytes`；复用 `build_mode` 时，预算参数取这个查询的授予 | 决定 D3 |
| 7.6 | 增量 PK 集合的表示在详细设计中确定 | 决定 D5：不建立单独的集合，使用私有 `primary` |
| 3.4 第 6 步 | 实时可见在读线程池中解析增量；解析失败时，查询在执行前返回错误 | `QueryService::prepare` 在计划之前解析 |
| 3.5 | 实时可见另外持有私有的 `IndexSnapshot`；大结构在 blocking 线程上释放 | 私有快照放在 `QuerySnapshot` 中，`QuerySnapshot::drop` 已经在 blocking 线程上释放（`query/snapshot.rs:69-81`） |
| K6、工程契约 74 行 | 长时间的 CPU 工作不放在 async worker 上 | 决定 D4：解析在读 runtime 的 `spawn_blocking` 中执行 |

## 4 现状（代码事实）

| 事实 | 位置 |
| --- | --- |
| `QuerySnapshot { view: Arc<ReadView>, increment: Option<Increment> }`；`Increment { delta: RunPin }`；`resolve()` 返回 `Unsupported` | `query/snapshot.rs:31-110` |
| 准入的授予 = `increment.bytes()`（增量记录的逻辑字节）+ `operator_min_bytes` | `query/memory.rs:54-57` |
| `prepare` 在准入之后调用 `increment.resolve()?`，然后计划 | `query/mod.rs:233-270` |
| `ReadView.tail` 是 (C, Q] 的 `RunPin`；`ReadView.roots` 是 Q 处的 `IndexSnapshot` | `visibility/mod.rs:12-23` |
| `RunPin { after, through, root: OrdMap<u64, Arc<RawRecord>> }`；`record(revision)` 只返回 (after, through] 中的记录 | `storage/runs.rs:25-38` |
| Tail 扫描按 `MemPageId.revision` 在 `view.tail()` 中找原始记录，找不到时返回 `Corruption` | `query/tail.rs:121-128` |
| `VisibleRows::tail()` 列出 `view.roots.live()` 中非空的页；`VisibleRows::file()` 取 `view.roots.base_overlay()` | `query/snapshot.rs:128-156` |
| `build_mode(previous, def, pin, config, stopped, reduce)`：逐个 revision 应用 mutation，按 stamp 决定胜出版本，清除旧版本的 live 位，设置新版本的 live 位；按 `config` 的 revision 数、输入字节、CPU 时间和 workspace 分批；把每条记录的 `q_lease` 放入 `charges` | `index/snapshot.rs:332-528` |
| `build_mode` 的 workspace 计费：每条记录 `logical_bytes`，每个 mutation `primary_key.len()`，每个新修改的页 `LivePage::allocation_bytes + 256`；超过 `limit` 时返回 `ResourceExhausted("index workspace")` | `index/snapshot.rs:271-305`、`:395`、`:476` |
| 每条 `RawRecord` 都带写入时预留的 `q_workspace`（index 处理它需要的 workspace 上界）和 `q_lease`（其中 "Q retained" 是持久结构增长的上界）。正常写入和恢复两条路径都设置它们 | `write/worker.rs:95-121`、`:256-260`；`write/table.rs:541-545`；`write/runs.rs:189-208` |
| 数据文件的 PK 列按 `PhysicalLayout::primary_fields()` 的路径存放；`pk_columns::decode` 用 Vortex 表达式投影这些叶子列；`KeyCodec::bind_projected_primary` + `primary_at(row)` 得到每行的 `EncodedKey` | `storage/pk_columns.rs:22-98`；`domain/key.rs:75-104`、`:421-427`；用法见 `index/pk_files.rs:175-193` |
| base 扫描：每个文件一个 `FileScan`，可见行选择和 footer 各用一个 `OnceCell` 在文件的所有行范围任务之间共享 | `query/source.rs:57-140` |
| 可见行选择：`FileVisibility::selection` 合并持久 deletion 页和 overlay 页（`walk_deleted`），按数量取较小的一方生成 Include 或 Exclude | `query/snapshot.rs:179-370` |
| 测试可以用 `publication.index.pause` 暂停 index，制造 Q < I | `write/query_tests.rs:234` |

## 5 技术决策

| # | 决定 | 原因 | 不采用的方案 |
| --- | --- | --- | --- |
| D1 | 不修改 index 的代码。查询调用现有的 `index::snapshot::build`，传入 `config.write` 的副本，其中 `index_max_revisions = usize::MAX`、`index_max_input_bytes = u64::MAX`、`index_cpu_budget = Duration::MAX`、`index_workspace_bytes = Σ q_workspace`。调用后检查 `Built.through == I`，不相等时返回 `Corruption` | 版本胜出规则只有一份实现（V4）。`build` 的分批只由这 4 个配置字段控制（`index/snapshot.rs:377-394`），放宽它们就能处理完整个 (Q, I]，写路径和 index 的代码都不受影响。`q_workspace` 的单条和累计检查在上限为 Σ `q_workspace` 时自然成立。`build` 把每条记录的 `q_lease` 放入私有快照，但增量 pin 持有的 `RawRecord` 本来就持有这些租约，两者在查询结束时一起释放，不会延迟写入一侧 | 给 `build_mode` 增加"查询模式"：修改写路径和 index 共用的代码，侵入更大。在查询模块中另写一份应用 mutation 的代码：违反"一个规则一个实现"。循环调用默认配置的 `build` 直到覆盖 I：多次复制 dirty 页，workspace 不可预测 |
| D2 | 解析的结果是一个私有的 `ReadView`：在 Q 处的 ReadView 上替换 `roots`（私有 `IndexSnapshot`）和 `tail`（(C, Q] 与 (Q, I] 拼接成的 (C, I] `RunPin`），`queryable` 设为 I。之后的 Tail 扫描、`VisibleRows` 都使用它，不需要知道增量的存在 | 增量的行在私有 `live` 中，本来就是 Tail 页的形式；Tail 扫描只需要能找到这些页的原始记录。HLD 7.5 要求"base 文件、Tail 页和增量都成为同一个任务队列中的任务"，这样做满足它，而且不增加新的任务类型 | 增加 `ScanTask::Increment`：与 Tail 任务完全相同，重复代码 |
| D3 | 授予中增量的部分 = Σ（每条增量记录的 `q_workspace` + `q_lease` 的 "Q retained"）。解析的 workspace 上限取 Σ `q_workspace`。授予在准入时计算，只遍历增量记录，不解码 | 这两个值是写入时为 index 处理这条记录预留的上界，index 依赖它们不超出 `index_workspace_bytes`。复用它们，记账规则只有一份（7.5）。预检 P2 核对这个上界在用 `resolution_budget` 解析时成立 | 用逻辑字节（现有骨架）：`build_mode` 对每条记录先计费它的逻辑字节，再计费 PK 和页，所以只用逻辑字节一定不够 |
| D4 | 解析在读 runtime 的 `spawn_blocking` 中执行。取消标记通过 `stopped` 闭包传入；`build` 每 256 个 mutation 和每条记录检查一次，返回 `Closed`，调用方把它转换为 `Cancelled` | 解析是 CPU 工作，大小与增量成正比（最大到 `write.retained_bytes`），不能放在 async worker 上（工程契约 74 行）。读 runtime 的 blocking 线程数受 `query.cache.disk_io_threads` 限制 | 在查询 task 中直接执行：会长时间占住读 runtime 的 worker |
| D5 | 增量 PK 集合不单独建立。一个 base 行被覆盖，当且仅当私有 `primary` 中它的 PK 有版本，并且这个版本的 revision > Q | 解析后，`primary[k]` 是 k 的最新版本（包括 Delete）。k 在 (Q, I] 中出现过，当且仅当最新版本的 revision > Q。这样不需要额外的内存和记账（回答 7.6） | `HashSet<EncodedKey>`：多一份内存和记账，内容与 `primary` 重复 |
| D6 | 被覆盖的行并入可见行选择：`FileScan` 的可见行选择在第一次计算时，如果快照有增量，先读这个文件的 PK 列，得到被覆盖行的有序行号，再交给 `FileVisibility::selection`，与持久 deletion 页、overlay 页一起合并 | M2：只有一个建立者；被覆盖的行与被删除的行使用同一种机制，在 projection、filter 和 LIMIT 之前去掉（M5 的理由）。`FileScan` 的 `OnceCell` 保证每个文件只读一次 PK 列 | 把 PK 条件作为 filter 与用户 filter 合并：Vortex 会重排 AND 的各项，不可见的行可能先被用户表达式求值（HLD M5） |
| D7 | PK 列读取复用 `pk_columns` 的投影：把 `pk_columns::decode` 中建立 PK 投影表达式和 Arrow 目标类型的部分抽成 `pk_columns::projection`，查询和写路径共用。查询通过本查询打开的 `VortexFile`（`FileReader` + 缓存的 footer + `FileSegments`）执行 `scan().with_projection(...)`，按批读取，每批用同一个目标类型导出 Arrow | 只有一个模块知道 PK 在文件中的物理路径和导出类型。不传目标类型时，Vortex 把 UTF-8 和 Binary 导出为 view 类型，键编码拒绝它们（P4，2026-11-14）。走查询自己的读取路径，所以有重试、E7 校验、缓存和内存记账 | 调用 `pk_columns::decode`：它读取整个对象到内存，不经过缓存（HLD 5.1 禁止查询使用 `PkFiles` 的这种读法） |
| D8 | 4.3.3 的"用 zonemap 的 PK 范围跳过文件"不在本 plan 中实现，移到剪枝 plan | 它需要读取 zonemap 的统计列，并把增量 PK 拆成各个字段的值（Delete 只有编码后的复合 PK）。这些工作与剪枝 plan 建立的统计读取是同一套能力。不跳过时结果仍然正确，代价是增量不为空时每个文件多读一次 PK 列；PK 列的 segment 会进入缓存，重复查询命中缓存 | 在本 plan 中实现：与剪枝 plan 重复建立统计读取。用户 2026-11-08 确认推迟 |

## 6 详细设计

### 6.1 调用链（实时可见，增量不为空）

```text
调用方线程
  Reader::query(QueryRequest { visibility: RealTime })
读 runtime 上的查询 task（K6）
  QueryService::prepare
    1 Admission::admit
        capture(RealTime) → (Q 处的 ReadView, (Q, I] 的 Increment)     ← V3，已有
        grant = Increment::grant_bytes() + operator_min_bytes           ← D3（修改）
    2 resolve：spawn_blocking 到读 runtime 的 blocking 线程                ← D4（新增）
        index::snapshot::build(view.roots, def, delta, 查询的配置副本, stopped)
          → 私有 IndexSnapshot（primary、live；overlay 不变）；检查 through == I   ← D1、V4、V6
        view.tail.extend(delta) → (C, I] 的 RunPin                        ← D2
        QuerySnapshot { view: 私有 ReadView, delta: Resolved { after: Q } }
    3 QuerySession：SQL → LogicalPlan → 物理计划 → KivoTable::scan          ← 已有，不修改
  ScanExec 的任务队列
    Tail 任务：VisibleRows::tail() 来自私有 live；read_page 在 (C, I] pin 中找记录   ← D2
    Base 任务：FileScan.visible 第一次计算时：
        有增量 → BaseScan::covered(file)：读 PK 列 → EncodedKey → 私有 primary 中 revision > Q？ ← D5–D7
        FileVisibility::selection(deletions, covered, ...)：deletion ∪ overlay ∪ covered → Selection   ← D6
      然后按 B2 的流程读取可见行
```

索引结构的使用：

| 结构 | 实时可见中的作用 | 本 plan |
| --- | --- | --- |
| Tail `primary`（Q 处） | 解析的起点 | 只读，私有快照复制它的根 |
| Tail `live`（Q 处） | 解析的起点；被覆盖的 Tail 行在私有副本中清除 | 只读 |
| `FileOverlay`（Q 处） | base 在 Q 处的隐藏行，原样使用 | 不修改 |
| 持久 deletion selection | base 的删除行，原样使用 | 不修改 |
| zonemap | 候选文件（仍然是全部文件）；PK 范围跳过移到剪枝 plan（D8） | 不使用 |
| exact PK directory | 不使用（HLD 4.3.3 第 1 项：不采用） | 不使用 |

### 6.2 增量解析（query/snapshot.rs，调用 index 现有的 `build`）

index 的代码不修改。查询在 `query/snapshot.rs` 中建立预算配置，然后调用 `crate::index::snapshot::build`（`index/snapshot.rs:332`）：

```rust
/// The write configuration with the index batching bounds lifted, so one
/// build covers the complete (Q, I] (HLD V4). `workspace` is the sum of the
/// records' write-time Q workspace (D3).
fn resolution_budget(write: &WriteConfig, workspace: u64) -> WriteConfig {
    WriteConfig {
        index_max_revisions: usize::MAX,
        index_max_input_bytes: u64::MAX,
        index_cpu_budget: Duration::MAX,
        index_workspace_bytes: workspace,
        ..write.clone()
    }
}
```

`build` 在这份配置下的行为（`index/snapshot.rs:350-528`）：

1. 分批条件（`:382-394`）：`revisions >= usize::MAX`、`bytes > u64::MAX`、`elapsed >= Duration::MAX` 都不会成立；`reserved_workspace + q_workspace > Σ q_workspace` 也不会成立。所以一次调用处理完整个 pin。
2. 单条检查（`:377`）：每条记录的 `q_workspace` ≤ Σ `q_workspace`，不会失败。
3. `Builder.limit = Σ q_workspace`：workspace 计费超过它时返回 `ResourceExhausted("index workspace")`。预检 P2 核对正常情况下不会超过。
4. 记录的 `q_lease` 进入私有快照的 `charges`。增量 pin 中的 `RawRecord` 已经持有它们，所以这不改变释放的时间。
5. `stopped()` 返回 true 时返回 `EngineError::Closed`（现有行为），调用方把它转换为 `Cancelled`（6.3）。
6. 调用方检查 `built.through == pin.interval().1`；不相等时返回 `Corruption("increment resolution did not reach I")`。这一项检查防止以后 index 增加新的分批条件时，查询只解析了一部分增量（测试 T2 也覆盖它）。

其余步骤与 index 完全相同：revision 连续性和 schema 检查（V8）、版本胜出规则、`memberships` 的清除和设置（V6）、workspace 计费。

### 6.3 查询中的解析（query/snapshot.rs、query/mod.rs、query/memory.rs、storage/runs.rs）

**状态：** `QuerySnapshot` 中的 `increment: Option<Increment>` 改为一个枚举，表示一个状态（module-design §2）：

```rust
enum Delta {
    /// Indexed visibility, or real-time with Q == I (V7).
    None,
    /// Captured (Q, I], not yet resolved. Only admission reads it.
    Pinned(Increment),
    /// The view already holds the private roots and the (C, I] tail.
    /// A base row is hidden when its PK has a version newer than `after` (D5).
    Resolved { after: u64 },
}
```

**接口：**

```rust
impl Increment {
    /// Grant part of this increment: write-time Q workspace plus Q retained
    /// bounds of every record (D3). Memory-only; no decoding.
    pub(crate) fn grant_bytes(&self) -> Result<u64, EngineError>;
}

impl QuerySnapshot {
    /// Resolve the pinned increment on a blocking thread of `read` (D4).
    /// Returns the snapshot unchanged when there is no increment.
    pub(crate) async fn resolve(
        self,
        read: &Handle,
        write: &WriteConfig,
        cancelled: impl Fn() -> bool + Send + 'static,
    ) -> Result<QuerySnapshot, EngineError>;
}

impl RunPin {
    /// Join (after, through] with the adjacent (through, next.through] of the
    /// same history. Only the records' Arc roots are copied.
    pub(crate) fn extend(&self, next: &RunPin) -> Result<RunPin, EngineError>;
}
```

**`grant_bytes`：** 对增量中每条记录累加 `q_workspace` 和 `q_lease.amount("Q retained")`。某条记录没有 `q_lease` 时返回 `Corruption("increment record without Q reservation")`：两条生产路径都设置它（第 4 节），缺失说明状态损坏。

**`resolve` 的步骤：**

1. 取出 `Delta::Pinned(increment)`；没有增量时原样返回。
2. 计算 `workspace = Σ q_workspace`。
3. 在 `read.spawn_blocking` 中调用 `index::snapshot::build(&view.roots, view.schema(), &increment.delta, &resolution_budget(&config.write, workspace), stopped)`，然后执行 6.2 第 6 步的检查。`stopped` 在取消标记设置后返回 true。
4. `spawn_blocking` 的 `JoinError` → `ComponentFailed { component: "increment resolution" }`。`build` 返回 `Closed` 且已取消 → `Cancelled`；其他错误原样返回（`ResourceExhausted`、`Corruption`、`Unsupported`）。
5. `tail = view.tail.extend(&increment.delta)?`。
6. 新的 `ReadView` = 原 view 的克隆，替换 `roots = Arc::new(私有快照)`、`tail`，`queryable = I`。`reader` 租约和其他字段不变。
7. 返回 `QuerySnapshot { view: 新 view, delta: Resolved { after: Q } }`。原来的 Q 处 view 和 delta pin 在这里释放；私有 view 仍然通过 `tail` 和 `reader` 持有记录和读者租约（HLD 3.5）。

**`RunPin::extend` 的检查：** `next.identity == self.identity`、`next.after == self.through`，否则返回 `Corruption("non-adjacent run pins")`。实现：`root = self.root.clone().union(next.root.clone())`，`reader` 取 `self.reader`（两者是同一个租约，`write/table.rs:394-397`）。

**`prepare` 的修改（`query/mod.rs:258-260`）：** 把 `increment.resolve()?` 改为 `let snapshot = snapshot.resolve(&self.read, cancel_probe).await?;`，位置仍然在准入之后、计划之前（HLD 3.4 第 6 步）。

**准入（`query/memory.rs:54-57`）：** `increment.bytes()` 改为 `increment.grant_bytes()?`。`Increment::bytes` 没有其他调用者时删除。

### 6.4 隐藏 base 中被覆盖的行（query/covered.rs、query/source.rs、query/snapshot.rs、storage/pk_columns.rs）

**`VisibleRows` 和 `FileVisibility`：** `VisibleRows::file` 在 `Delta::Resolved { after }` 时，给 `FileVisibility` 增加 `hidden: Option<Hidden>`：

```rust
/// Base rows whose PK has a version newer than Q are covered by the increment (V5, D5).
#[derive(Clone)]
pub(crate) struct Hidden {
    roots: Arc<IndexSnapshot>,
    after: u64,
}

impl Hidden {
    pub(crate) fn covers(&self, key: &EncodedKey) -> bool {
        self.roots.primary().get(key).is_some_and(|version| version.stamp.revision > self.after)
    }
}
```

**读取 PK 列（新文件 `query/covered.rs`，`impl BaseScan`）：**

```rust
/// Ordinals of rows whose PK the increment covers, ascending (M5).
pub(super) async fn covered(
    &self,
    file: &FileScan,
    hidden: &Hidden,
    charge: &MemoryReservation,
) -> Result<Vec<u64>, EngineError>;
```

步骤：

1. 用 `FileScan.footer` 的 `OnceCell` 取得 footer（与正式扫描共享，B2 已有的 `open_footer` 流程），打开本任务的 `VortexFile`，segment 源是 `FileSegments`（缓存、E7、记账，同 B2）。
2. `(expr, target) = pk_columns::projection(file.dtype(), definition, layout, false)?`：从 `pk_columns::decode` 中抽出的函数，只投影 PK 叶子列，不投影两个 stamp 列；`target` 是这些列的 Arrow 目标类型。
3. `vortex_file.scan()?.with_projection(expr).into_array_stream()?`，逐批读取。每批：
   - 用 `execute_arrow(batch, Some(&target), ...)` 转换为 Arrow 的 `StructArray`，检查没有 null；批的内存先 `charge.try_grow`，处理完再 `shrink`；
   - `codec.bind_projected_primary(def, layout, columns, rows)`，对每一行 `primary_at(row)`；
   - `hidden.covers(&key)` 为 true 时，记录 `offset + row`。
4. 所有批的行数之和必须等于文件的 `row_count`，否则返回 `Corruption("PK pre-read row domain")`。结果的有序行号 `Vec<u64>` 计入 `charge`，直到可见行选择建立完成。
5. 每处理 256 行检查一次取消标记。

**合并（`query/snapshot.rs`）：** `FileVisibility::selection` 增加参数 `covered: &[u64]`。`walk_deleted` 在处理每个页时，把落在这个页范围内的 covered 行号也设置到 `words` 中（与 deletion、overlay 取并集）。`(SelectionMode::None, None)` 的快速路径改为同时要求 `covered` 为空。

**`FileScan` 的修改（`query/source.rs:97`）：** `visible` 的初始化闭包在调用 `selection` 之前：`hidden` 存在时调用 `self.covered(file, hidden, &charge).await?`，否则使用空的行号列表。增量为空（`Delta::None`）时不读 PK 列（V7）。

**`pk_columns` 的修改：** 把 `decode` 中第 45–70 行建立 `fields` 和 `projection` 的部分，以及私有函数 `arrow_target`（第 105–121 行），合并抽成 `pub(crate) fn projection(dtype, definition, layout, stamps: bool) -> Result<(BoundExpression, Field), EngineError>`。`projection` 负责对 `dtype` 执行 `bind` 和 `optimize_recursive`，返回值直接交给 `scan().with_projection(...)`。`stamps` 同时决定表达式和目标类型是否包括两个 stamp 列。`decode` 用 `stamps = true` 调用它，行为不变（`analytics_checkpoint_tests/pk_types.rs` 的测试覆盖）。

### 6.5 错误和资源

| 情况 | 结果 |
| --- | --- |
| 授予超过 M_q 或池中内存不足 | 准入返回 `ResourceExhausted`，在解析之前释放快照（K9，已有） |
| 解析的 workspace 超过 Σ `q_workspace` | `ResourceExhausted("index workspace")`。预检 P2 证明正常情况下不会发生 |
| 增量中有不支持的 schema 记录 | 与 index 相同：`Corruption("unsupported index schema transition")`（V8） |
| 解析期间取消 | `Cancelled`；查询登记项删除，授予和快照释放 |
| blocking 任务 panic | `ComponentFailed("increment resolution")` |
| PK 预读的 S3 和缓存错误 | 与 B2 的 base 读取相同（重试、E7、`Corruption`、不可用），不会变成空结果 |
| PK 预读的行数与文件不一致 | `Corruption` |

内存：私有快照的增长和解析 workspace 计入授予（D3）；PK 预读的批和 covered 行号计入文件可见行选择的预留（与 B2 的 5.8 相同）；Tail 扫描的输出按 B2 的规则不记账。

## 7 修改的文件范围

| 文件 | 修改 |
| --- | --- |
| `src/engine/storage/runs.rs` | `RunPin::extend` |
| `src/engine/query/snapshot.rs` | `resolution_budget`；`Delta` 枚举；`Increment::grant_bytes`；`QuerySnapshot::resolve`；`Hidden`；`VisibleRows::file` 传入 `hidden`；`selection`、`merge`、`walk_deleted` 接收 covered 行号 |
| `src/engine/query/memory.rs` | 授予改用 `grant_bytes` |
| `src/engine/query/mod.rs` | `prepare` 调用 `resolve` |
| `src/engine/query/covered.rs`（新） | `BaseScan::covered` |
| `src/engine/query/source.rs` | `FileScan.visible` 初始化时计算 covered |
| `src/engine/storage/pk_columns.rs` | 抽出 `projection` |
| `src/engine/query/scan.rs` | 更新 `ScanTask` 的文档注释（增量的行作为 Tail 任务） |
| 测试 | 新文件 `src/engine/query/increment_tests.rs`（T2、T3）；扩展 `src/engine/query/snapshot_tests.rs`（T7）；新文件 `src/engine/write/realtime_query_tests.rs`（T1、T4、T5、T6）；修改 `src/engine/write/query_tests.rs:228` 的现有测试（T8，它现在断言 `Unsupported`） |

不修改：HLD、`docs/`、index 和写路径的生产代码（`index/snapshot.rs` 不修改，D1）、依赖。query 模块以外只有两处修改，都不改变已有行为：`RunPin::extend` 是新增的方法；`pk_columns::projection` 是从 `decode` 中抽出的函数，`decode` 的结果不变。所有 cargo 命令都加 `--locked`。每个 Rust 文件约 1000 行以内，新测试放在新文件中。

## 8 推进方式

一个阶段，一次提交。plan 只规定完成条件和停止条件；执行细节（会话、prompt、进度）写在 `tmp/realtime-visibility/` 的任务记录中。

| 步骤 | 内容 | 完成条件 | 停止条件 |
| --- | --- | --- | --- |
| 1 预检 | 第 10 节 P1–P4。临时测试完成后删除，用 SHA-256 确认源文件恢复 | 四项都成立，证据保存在任务记录中 | 任何一项不成立：停止，报告证据，由用户决定是否修改 plan |
| 2 实现 | 先实现增量解析（6.2、6.3），再实现隐藏 base 中被覆盖的行（6.4）。两者是同一个任务中的两个步骤 | 代码完成，符合第 7 节的范围 | plan 的前提不成立，或者缺少接口：停止并报告 |
| 3 测试 | 第 9 节 T1–T8 和反向检查 | 全部通过；每个反向检查在去掉机制时失败，恢复后 SHA-256 一致 | — |
| 4 检查 | 仓库检查和 `make e2e` 各一轮；按清单清理构建产物和 Docker 资源 | 全部通过；需求复核表每一行都有可执行的证据 | 检查失败：修正后重跑，不放宽检查 |
| 5 提交 | 用户确认后一次提交 | — | — |

## 9 测试和验证

测试范围按用户的规则（2026-11-08）：只为新增或修改的机制，以及与它们有调用关系的代码写测试和反向检查。已有的机制（Tail 扫描、base 扫描、缓存、E7）只通过完整的 `cargo test` 回归。

| # | 测试 | 方法 | 反向检查（去掉机制时必须失败） |
| --- | --- | --- | --- |
| T1 | 实时可见的结果等于"按 PK 保留最后一次 Put"的模型 | 用 `publication.index.pause` 暂停 index。增量包括：新 PK、更新 Tail 中的 PK、删除 Tail 中的 PK、同一个 revision 内重复的 PK、Put 之后 Delete。期望结果由测试中的模型计算。同时查询 `SELECT *`、单列和 `COUNT(*)`；已索引可见的结果等于 Q 处的模型。场景包括有 base 文件的表：先 checkpoint 产生 base 文件，再在增量中更新、删除 base 中的 PK | (a) 私有快照改用 Q 处的 roots：Tail 中被覆盖的行出现；(b) 不拼接 tail pin：返回 `Corruption`；(c) covered 为空：base 中被覆盖的行出现 |
| T2 | 解析处理完整个增量，结果与 index 一致 | 单元测试：对同一个随机增量，用 `resolution_budget` 调用 `build` 得到的 `primary` 和 `live`，等于 index 用很小的 `index_max_revisions` 分批调用 `build` 直到 I 的结果；`through == I` | `resolution_budget` 不放宽 `index_max_revisions`：结果缺少后面的 revision，6.2 第 6 步的检查返回 `Corruption`，测试失败 |
| T3 | `RunPin::extend` | 相邻区间拼接后，`record` 能找到两边的记录；不相邻或 identity 不同时返回 `Corruption` | — 纯函数，不做反向检查 |
| T4 | 授予包括解析的上界 | M_q 小于 `grant_bytes() + operator_min_bytes` 时，查询在准入时返回 `ResourceExhausted`，读者计数回到查询前的值 | 授予不包括增量部分：查询通过准入，测试失败 |
| T5 | 解析可以取消，并且不在 async worker 上执行 | 测试钩子让解析停在第一条记录之后；在 `query()` 返回之前，用登记的 `QueryId` 调用 `cancel_query`，然后 `query().await` 返回 `Err(Cancelled)`（解析在 `prepare` 中执行，这时还没有 `QueryCursor`；写法同 `write/query_tests.rs:85-117`）；登记项删除，读者计数回到查询前的值；钩子中记录线程，必须是读 runtime 的 blocking 线程（不是 `kivodb-read` 的 worker 线程） | (a) `stopped` 总是返回 false：解析完成，计划成功，`query().await` 返回 `Ok`，测试在 `Err(Cancelled)` 的断言处失败。断言必须是 `query().await` 的精确结果，不能是"查询最终以 `Cancelled` 结束"，否则 `next()` 之后报告的取消也会让测试通过；(b) 不用 `spawn_blocking`：线程检查失败 |
| T6 | 增量为空时不读 PK 列（V7） | Q == I 时，实时可见和已索引可见对同一张有 base 的表执行同一个查询，store 的读取请求完全相同 | 无论有没有增量都读 PK 列：读取次数增加，测试失败 |
| T7 | 被覆盖行的合并 | 扩展 `snapshot_tests` 的选择模型：随机的 deletion 页、overlay 页和 covered 行号（包括跨 65,536 行的页边界、与 deletion 重叠的行），`merge` 的结果等于模型 | covered 不参与合并：模型不一致 |
| T8 | 现有测试 `real_time_capture_pins_the_unindexed_delta_and_releases_it` | 改为断言实时可见返回这次 Put 的数据（不再断言 `Unsupported`），读者计数仍然回到查询前的值 | — 已有测试的修改 |

仓库检查（第 8 节第 4 步）：`cargo build --locked`、`cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings`、`cargo test --locked`（B1-4 的测试要在沙箱外运行）、`make e2e`（运行后删除这次创建的 Docker 资源）。

benchmark：本 plan 不运行 `wal_prepare`，也不新增 benchmark。实时可见的场景 benchmark（例如增量大小对查询开始时间和 base 扫描读取量的影响，HLD 10.2）由用户设计。第 4 步用 `git diff --stat` 确认没有修改 `src/engine/wal/`、`src/engine/domain/record.rs`、`test/bench/`。

## 10 预检项（只核对能力，不测量性能）

| # | 问题 | 方法 | 结果不符时 |
| --- | --- | --- | --- |
| P1 | 通过查询路径打开的 `VortexFile`（`FileReader` + footer + `FileSegments`）执行 `scan().with_projection(PK 投影)`，是否按文件行号的顺序返回全部行；有多个 chunk 的文件（行数大于 8,192）是否也如此 | 临时测试：写入一个有多个 chunk 的文件，比较 PK 预读的结果和 `pk_columns::decode` 的结果（写路径已经依赖 `decode` 的行号顺序，`index/pk_files.rs:208`） | 顺序不能保证时停止，报告证据。备选方案：在投影中加入行号表达式 |
| P2 | 用 `resolution_budget` 调用 `build` 时，workspace 计费 ≤ Σ `q_workspace`，私有快照 `estimated_bytes` 的增长 ≤ Σ "Q retained" | 临时测试：多种增量（大量小 revision、少量大 revision、全部更新旧 PK、全部 Delete），记录计费和增长，与两个和比较 | 不成立时停止，报告实测的比例，由用户决定授予的公式 |
| P3 | 正常写入和恢复产生的每条 `RawRecord` 都有 `q_lease` 和非零的 `q_workspace` | 代码核对 `write/worker.rs:256-260`、`write/table.rs:541-545`；临时测试：重启恢复后暂停 index，检查增量记录 | 有缺失的路径时停止，报告这条路径 |
| P4 | 从数据文件读出的 PK，经过 `bind_projected_primary` 和 `primary_at` 编码后，与写入记录中 mutation 的 PK（`EncodedKey::from_record`）逐字节相同。D5 依赖这一点；不相同时，被覆盖的 base 行不会被隐藏，查询静默地返回重复或已删除的行。现有测试只覆盖写入记录一侧的编码（`index/tests.rs:47`）和一种表结构的文件读取（`write/analytics_checkpoint_tests/pk_files.rs:32`） | 临时测试：对每一种 PK 类型（bool、int32、int64、uint64、utf8、binary、timestamp_us_utc、decimal）和一个嵌套在 struct 中的 PK 字段，Put 包含边界值的数据（空字符串、`\0`、最小值、最大值），checkpoint，用 P1 的查询路径读出 PK 列并编码，与记录中的 PK 逐行比较 | 不成立时停止，报告是哪一种类型不一致。写路径的 `resolve_base` 依赖同样的编码，需要单独决定处理方式 |

## 11 风险

| 风险 | 触发条件 | 后果 | 处理 |
| --- | --- | --- | --- |
| 增量很大 | index 长时间失败，增量增长到 `write.retained_bytes`（默认 512 MiB）（F8） | 每个实时查询都要解析很大的增量，授予也很大；M_q 不够时查询返回 `ResourceExhausted` | 这是 HLD 3.4 已经接受的行为。已索引可见不受影响 |
| 每个 base 文件多读一次 PK 列 | 增量不为空 | 读取量增加；第一次查询之后由缓存命中 | D8：剪枝 plan 用 zonemap 的 PK 范围跳过文件 |
| 解析占用读 runtime 的 blocking 线程 | 多个实时查询同时解析 | 与 Psync 磁盘缓存的读写共用 `disk_io_threads` 个线程，磁盘缓存的读写可能排队 | 线程数有上限，排队只影响延迟。如果场景 benchmark 显示需要，再把解析放到单独的线程组（需要设计决定） |

## 12 不在本 plan 中

- 4.3.3 的 PK 范围跳过（D8，移到剪枝 plan）。
- 实时可见的 PK 点查（V10，PK plan）。
- K9 的排队等待（授予不够时仍然立即返回 `ResourceExhausted`）。
- 实时可见的场景 benchmark（由用户设计）。

## 13 HLD 来源对照

| plan 中的项 | HLD 来源 | 性质 |
| --- | --- | --- |
| D1 用放宽上限的配置调用现有的 `build` | V4；3.8 第 1 项 | 严格；不修改 index 代码 |
| D2 私有 ReadView 和 (C, I] pin | V4、V6；7.5（增量成为同一个任务队列中的任务） | 严格；表示方式是详细设计决定 |
| D3 授予 | 7.5；K9 | 详细设计决定（公式），预检 P2 核对 |
| D4 blocking 线程 | 3.4 第 6 步；工程契约 74 行 | 严格 |
| D5 PK 集合的表示 | 7.6 | 详细设计决定 |
| D6 并入可见行选择 | M2、M5 | 严格 |
| D7 复用 PK 投影 | M5；5.1（查询不使用 `PkFiles` 的整对象读取） | 严格 |
| D8 PK 范围跳过 | 4.3.3 | 偏离：推迟到剪枝 plan，用户 2026-11-08 确认 |
| T1–T8 | V3–V8、M5、K9、R8 | 验收 |
