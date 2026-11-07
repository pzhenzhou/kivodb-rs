# Plan：读路径的核心抽象和骨架调用链

状态：2026 年 11 月 6 日批准。阶段 1（基线）、阶段 2（读 runtime 和读 S3 sibling）、阶段 3（入口、登记、准入、快照、运维和指标）、阶段 4（DataFusion 会话、表、访问路径、数据源、对象读取、缓存和执行器）和阶段 5（评审和清理）已完成。2026 年 11 月 7 日关闭：验收 1–13 全部通过，每一项都有测试和反向检查。按用户的决定，独立评审在本 plan 之外进行。进度和证据记录在 `tmp/read-path/abstractions/read-path-abstractions-progress.md`。

## 背景

- **依据：** `kivodb-read-path-hld.md` 已经完成，它的决定是已确认的原则。`kivodb-execution-model-plan.md` 已经完成，它的第 12 项偏离（读 runtime 没有建立）留给读路径处理。
- **目标：** 在实现具体功能之前，先确立读路径的必要抽象（trait、struct、enum、newtype），以及它们的归属、所有权和边界。本 plan 不实现读路径的功能。
- **为什么先做抽象：** 有些 HLD 决定规定了所有权或执行顺序：K9 规定先固定 ReadView 再计算授予；K5 规定任务登记和 drain；M2 规定可见行选择只有一个建立者；K6 规定执行 task 的归属。这些决定以后再补，入口和读取链就要返工。
- **完成条件：** 一条骨架调用链从 `Reader::query` 经过全部抽象，到达 `RecordCursor`。所有检查通过。每个新接口项都有调用者。

## 什么是骨架调用链

骨架调用链是一条真实存在、可以编译和运行的调用路径。它把全部抽象按 HLD 1.3 的数据流连接起来。链上每一层只做三件事：

1. 定义自己的类型。
2. 调用下一层。
3. 持有和释放自己负责的资源。

调用链只到达最底层的功能，不实现这个功能。最底层的功能有两类：读取 S3、解码数据（叶子）；计算可见性、解析增量、剪枝（算法）。最底层返回明确的 `Unsupported` 或 `Unavailable`。仓库已经用这种方式保留能力边界，例如 `UnavailableRangeSource`（`src/engine/storage/analytics/read.rs:104`）和 `UnavailableDeletionSource`（`src/engine/index/base.rs:111`）。

```text
调用方线程
  Reader::query(QueryRequest)                               ← A：KivoDB 入口
    → QueryService::register      登记，创建取消标记          ← B：KivoDB
    → 把 job 提交到读 runtime，用 oneshot 等待"计划完成"或错误
读 runtime 上的查询 task（K6）
    → Admission::admit            固定 QuerySnapshot，预留 MemoryGrant   ← C、D：KivoDB
    → QuerySession::new           SessionConfig、RuntimeEnv、注册 KivoTable  ← E：KivoDB 配置 DataFusion
    ┌──────────────── DataFusion ─────────────────────────────────────────┐
    │ ① SessionContext::sql_with_options(sql, SQLOptions)                 │
    │    SQL 解析 → LogicalPlan → verify_plan（D1）→ analyzer、optimizer  │
    │ ② DataFrame::create_physical_plan                                   │
    │    物理计划；对表引用调用 KivoTable::scan ─────────┐                 │
    │ ③ execute_stream(plan, TaskContext)                │                 │
    │    聚合、排序等算子从 ScanExec 拉取 batch          │                 │
    └────────────────────────────────────────────────────┼────────────────┘
                                                         ▼
       KivoTable::scan                                          ← E：KivoDB 扩展
         → PkKeys::recognize(filters)：完整 PK 条件？（L1）       ← H：索引访问路径
         ├ 是 → PkLookupExec → KeyLookup（L2 顺序）
         │        ├ Tail primary（IndexSnapshot::primary）
         │        ├ exact PK directory（ExactDirectory::lookup_batch，本地）
         │        └ 未覆盖文件 →【叶子：Unsupported】
         │      → VisibleRows 检查（L3）→ RowFetch →【叶子：Unsupported】
         └ 否 → Candidates::select（zonemap，P2）→ ScanExec（T_q 个 partition，共用一个 ScanTask 队列）
                  ├ Base 任务 → 打开文件：ReadCache::footer → FileReader（VortexReadAt）→【叶子：Unavailable】  ← F、I
                  │            → VisibleFileSource::scan → VisibleRows::file
                  │              （FileOverlay + DeletionSource → ReadCache::object）  ← D、F、I
                  │            Vortex 读取 segment 时：VerifyingSource → SegmentCacheSourceAdapter
                  │              → FileSegmentCache（ReadCache）→ FileReader  ← I
                  └ Tail 任务（live）→【叶子：Unsupported】
    → 查询 task 把 batch 或错误送入 channel（错误经过 G 的映射）
调用方线程
  ← QueryCursor::next()           失败返回 Err，不返回 None    ← A
结束：task 结束 → QueryTasks 计数归零 → 登记项删除 → QuerySnapshot 和授予释放
```

## SQL 和 DataFusion 的位置

HLD 1.1 规定：DataFusion 负责 SQL 解析、计划、优化、算子和 spill；KivoDB 负责准入、快照、可见关系和数据源。DataFusion 只在一个固定的可见关系上执行。所以 SQL 只在 `QuerySession` 中进入 DataFusion，KivoDB 不解析 SQL。

**一个查询的 SQL 处理步骤：**

| 步骤 | 执行者 | 调用 | 位置 | 骨架中的行为 |
| --- | --- | --- | --- | --- |
| 1 构造会话 | KivoDB | `SessionConfig::with_target_partitions(T_q)`；`RuntimeEnvBuilder::with_memory_pool(QueryMemoryView)`，`DiskManager` 设为 Disabled；`SessionStateBuilder` 使用默认的函数，然后 `SessionContext::new_with_state`；`register_table(表名, KivoTable)` | `query/session.rs` | 全部实现。spill 阶段之前，DataFusion 不能使用默认的临时目录（K7），所以关闭 spill。算子需要 spill 时，返回资源耗尽 |
| 2 SQL → LogicalPlan | DataFusion | `sql_with_options(sql, SQLOptions)`，三个开关都为 false。它内部调用 `verify_plan` | `query/session.rs` | 全部实现。语法错误和 DDL、DML、`SET` 返回 `InvalidInput` 或 `Unsupported` |
| 3 KivoDB 计划检查 | KivoDB | `DynamicCheck` 遍历 `LogicalPlan`，检查 Dynamic 的使用位置（2.5、F1、F3） | `query/session.rs` | 全部实现（第 31 项） |
| 4 物理计划 | DataFusion | `DataFrame::create_physical_plan`。DataFusion 对表引用调用 `KivoTable::scan(state, projection, filters, limit)`。`supports_filters_pushdown` 返回 Unsupported，所以 DataFusion 保留全部过滤条件 | `query/table.rs` | 返回 `ScanExec`。`statistics()` 返回 Absent（T3） |
| 5 执行 | DataFusion | `execute_stream(plan, task_ctx)`。DataFusion 内部的 `tokio::spawn`（例如 repartition）继承读 runtime，因为查询 task 在读 runtime 上 poll 这个流 | `query/cursor.rs` | 全部实现 |
| 6 输出 | KivoDB | 查询 task 把每个 batch 送入 bounded channel；把 `DataFusionError` 映射为 `EngineError`（G） | `query/cursor.rs`、`query/error.rs` | 全部实现 |

**DataFusion 的扩展点和 KivoDB 的实现：**

| DataFusion 接口 | KivoDB 类型 | 本 plan |
| --- | --- | --- |
| `TableProvider` | `KivoTable` | 定义并接入 |
| `ExecutionPlan` | `ScanExec` | 定义并接入，输出流用 `make_cooperative` 包装 |
| `MemoryPool` | `QueryMemoryView`（包装共享的 `FairSpillPool`） | 定义并接入 |
| `SQLOptions`、`SessionConfig` | `QuerySession` 中的设置 | 接入 |
| `DiskManager` | spill 子目录（K7） | spill 阶段。现在设为 Disabled |
| `ScalarUDF`（`variant_get`、`try_variant_get`、`variant_to_json`） | 3 个 UDF | 定义并注册。求值是叶子 |
| `PruningStatistics` | `ZonemapStatistics` | 定义并接入。统计返回未知值 |

**DataFusion 和 Vortex 的边界：** `ScanExec` 的 Base 任务通过 `VisibleFileSource` 调用 Vortex 扫描。vortex-datafusion v2 的 `VortexDataSource` 在这一层复用（HLD 1.5）。DataFusion 不知道 Q、deletion selection 和 PK 的语义。

**`query()` 的返回时机（详细设计决定）：** 第 1–4 步的错误（准入、SQL、计划）由 `query()` 返回。第 5 步之后的错误由 `next()` 返回。查询 task 用一个 oneshot 返回"计划完成"和 channel 的接收端。这满足 §3.6 规则 2：每个 job 只交互一次。之后的 batch 是这个 job 的结果流。

骨架调用链的价值：

- **接口有调用者：** 每个 trait 和方法都有代码中的调用者，满足 module-design §1.3。
- **所有权可以测试：** 登记、drain、取消、"失败不是 EOF"、线程归属，现在就可以用结构测试检查。
- **功能阶段只替换叶子：** 以后的功能阶段替换叶子和算法，不再修改调用链和所有权。

对外行为：

| 情况 | 结果 |
| --- | --- |
| 表中有 base 文件或 Tail 数据 | 查询返回 `Unsupported` 或 `Unavailable` 错误，和现在一样不返回数据 |
| 空表 | 没有任务，返回空结果，这个结果是正确的 |
| 实时可见（V1 规定它是默认模式） | 快照（包括 (Q, I] 的增量）固定之后，增量解析返回 `Unsupported`，然后释放快照 |

不会出现错误的结果。

## 索引的位置

读路径只读取已发布的索引版本，不修改索引。write 和 index 发布索引；`QuerySnapshot` 固定一个版本；读路径的抽象从这个版本读取。以下各项都已经在代码中存在，读路径消费它们。

| 索引结构 | 位置 | 读路径的使用者（HLD） | 本 plan 中的抽象 | 本 plan 的状态 |
| --- | --- | --- | --- | --- |
| Tail `primary`（PK → 最新的 `TailVersion`） | `IndexSnapshot::primary`（`index/snapshot.rs:78`） | PK 查找的第一层（L2） | `KeyLookup` | 接入。查找使用现有的 `OrdMap::get` |
| Tail `live` bitmap | `IndexSnapshot::live`（`:259`） | Tail 的可见行（M2） | `VisibleRows` 的 Tail 部分 | 接入。Tail 扫描是叶子 |
| `FileOverlay`（C 之后被隐藏的 base 行） | `IndexSnapshot::base_overlay`（`:82`） | base 的可见行（M2）；PK 结果的检查（L3） | `VisibleRows::file` | 接入。计算可见行是算法，在功能阶段实现 |
| 持久的 deletion selection | `SelectionRoot`、`DeletionSource`（`index/base.rs:102`） | base 的可见行（M2） | `ObjectDeletionSource` | 接入。叶子返回 `Unavailable` |
| zonemap（每个文件一行：cluster 范围、min/max/null、deletions 计数） | `DirectorySnapshot.files`（`directory/snapshot.rs:19`） | 候选文件（P2 第 1、2 步）；行数统计（T2） | `Candidates::select` | 接入。骨架中返回 manifest 中的全部文件：剪枝只能去掉文件，全部文件是正确的基线。剪枝在剪枝阶段实现 |
| bloom 对象 | zonemap 中的 `ObjectRef` | P2 第 3 步 | — | 剪枝阶段 |
| exact PK directory（内存层和本地 shard） | `DirectorySnapshot.exact`，`ExactDirectory::lookup_batch`（`directory/contract.rs:43-54`） | PK 查找的第二层（L2），不访问 S3 | `KeyLookup` | 接入。使用现有实现 |
| 未覆盖文件的 PK 列 | zonemap 的 `pk_covered` | PK 查找的第三层（L2、L5、5.3 方案 B） | `KeyLookup` 的叶子 | PK 阶段。L6 对写路径的修改也在 PK 阶段 |

**不复用 `PkSnapshot` 和 `PkFiles`：** 现有的 `PkSnapshot::lookup_batch`（`index/base.rs:32`）是写路径 `resolve_base` 的输入，它的实现 `PkFiles` 下载整个对象，不经过缓存。HLD 5.1 规定查询路径不能使用它。查询的 `KeyLookup` 直接调用 `ExactDirectory`，并按 L2 的顺序查找。

**完整 PK 的识别：** `PkKeys::recognize` 在骨架中总是返回 `None`，所以查询总是走扫描。这个结果是正确的：L1 规定两条路径的结果语义相同。识别规则在 PK 阶段实现。`PkLookupExec` 的分支在代码中存在，并由验收测试 8 直接构造和检查。

## 缓存的位置

HLD 第 6 部分规定：缓存的粒度是 Vortex segment；缓存对 DataFusion 透明；分为内存层和磁盘层；后端是 foyer，淘汰算法是 S3-FIFO；所有对象共用一个按字节计权的容量。本 plan 定义缓存的类型、位置和所有权。骨架中缓存不存储条目：每次查找都未命中，然后从对象读取取得字节。这个行为是正确的，因为缓存不是权威数据（6.5）。foyer 存储、single-flight 和容量配置在缓存阶段实现。引入 foyer 依赖需要你单独批准。

**调用链中的位置（HLD 6.2）：**

```text
Vortex LayoutReader
  → VerifyingSource（kivodb.crc32c，现有代码：storage/segment_checksum.rs:258）
  → SegmentCacheSourceAdapter（Vortex 现有代码）
      → FileSegmentCache（KivoDB，实现 Vortex SegmentCache）→ ReadCache
  → FileSegmentSource → FileReader（VortexReadAt）→ S3
```

| 缓存的对象（HLD 6.3） | 键 | 调用者 | 本 plan 中的接口 |
| --- | --- | --- | --- |
| 数据 segment | 文件身份 + `SegmentId` | Vortex 通过 `with_segment_cache` 调用 | `ReadCache::file(file) -> FileSegmentCache` |
| Vortex footer | 文件身份 | Base 任务打开文件时，通过 `with_footer` 传入 | `ReadCache::footer(file)`、`ReadCache::put_footer(file, footer)` |
| deletion selection 页 | `ObjectRef` | `ObjectDeletionSource` | `ReadCache::object(object, fetch)`：先查缓存，未命中时调用 `fetch` |
| bloom 对象 | `ObjectRef` | 剪枝的第 3 步 | 同一个 `object` 接口。剪枝阶段才有调用者 |

**类型：**

| 类型 | 种类 | 契约 |
| --- | --- | --- |
| `ReadCache` | struct，实例级，归 `Database` 所有，注入 `QueryService` | 一个容量，按字节计权。缓存条目不保护对象（6.5）。条目不需要失效协议：`ObjectRef` 固定内容 |
| `CacheKey { Segment { file, segment }, Footer { file }, Object { object } }` | enum | 所有对象共用一个键空间（6.3） |
| `FileSegmentCache` | struct，实现 Vortex `SegmentCache` | 一个打开的文件一个实例。实现 E7 的规则 |

**E7 的机制（详细设计决定）：** 来源由校验发生的位置决定，不需要额外的来源标记。

- 证据：`SegmentCacheSourceAdapter` 先把从 S3 读到的字节写入缓存，再返回给上层的 `VerifyingSource`（`vortex-layout-0.90.0/src/segments/cache.rs:291-298`）。所以只在 `VerifyingSource` 中校验，损坏的字节会进入缓存，违反 E7。
- 规则 1：`FileSegmentCache::get` 返回缓存中的字节之前校验 CRC32C。校验失败时，删除这个条目，并返回未命中。Vortex 接着从 S3 读取（R3）。
- 规则 2：`FileSegmentCache::put` 写入之前校验 CRC32C。校验失败时不写入。
- 规则 3：`VerifyingSource` 只能看到 S3 的字节，或者已经通过规则 1 的缓存字节。它校验失败时，绕过缓存重读一次；仍然失败时，返回 `Corruption`，带 key 和 segment ID。
- 结果：上一版的"字节来源标记"不再需要。
- 骨架：`FileSegmentCache` 不存储条目，所以 CRC 表参数在缓存阶段加入。骨架中不读取的字段不提前加入，否则 dead_code 检查会拒绝它。

**实施前核对：**

1. 打开文件之前，能否从 footer 取得 `kivodb.crc32c` 布局的 CRC 表。
2. `VerifyingSource` 重读一次的实现位置。
3. 文件身份使用数据对象的 `ObjectRef`，还是使用 `FileKey`。

## 重试、运维、指标和 spill 的位置

| HLD | 抽象 | 位置和调用者 | 骨架中的行为 |
| --- | --- | --- | --- |
| E1、E3 | `ReadRetry`：每次尝试的超时、尝试次数上限、总时间上限、指数退避加 full jitter；退避期间释放请求槽位和字节额度；退避期间检查取消标记 | `query/objects.rs`。`FileReader` 和 `ObjectDeletionSource` 的取数函数调用它。它是唯一的回源重试者 | 重试循环存在。叶子返回 `Unavailable`，这个错误的 `retry_class()` 不是 `Transient`，所以不重试（E2） |
| E4 | `RetryQuota`：每个 store 一个令牌桶，读和写共用；第一次尝试不受限制 | `src/object_store/`，挂在 sibling 共用的状态上，所有 sibling 共用一份。`ReadRetry` 每次重试前从它取令牌 | 接入读路径。写路径接入属于 HLD 8.6 的跟进项，不在本 plan 中 |
| O1 | `QueryInfo`：查询 ID、表、可见性模式、状态、运行时间、内存、spill 字节 | 由 `QueryEntry` 生成。`Database::queries()` 返回列表 | 接入。spill 字节在 spill 阶段之前为 0 |
| O2 | `Database::cancel_query(QueryId)` | 与 `QueryCursor::cancel()` 使用同一个取消标记 | 接入 |
| O4–O7 | `Histogram`（固定的指数分桶）在 `src/common/metrics/`；`ReadSample` 带类型 | `WriteTable::read_sample()`，与现有的 `index_sample()` 相同，采用 pull 模式。查询结束时，`QueryService` 记录指标 | 记录骨架中已有数据的指标：`queries_total`、`query_errors_total{error}`、`query_duration_seconds`、`query_admission_wait_seconds`。其他读指标随各自的功能加入：扫描、缓存、剪枝、PK、增量 |
| O3（需求 M3 校验） | — | 校验是一个特殊的查询，属于功能 | 运维功能阶段 |
| K7、R10 | spill 子目录和启动清理 | — | spill 阶段。在那之前，`DiskManager` 设为 Disabled，所以没有调用者 |

**`Histogram` 的来源（详细设计决定）：** KivoDB 实现固定分桶的直方图，不增加依赖。HLD 9.1 允许两种做法：KivoDB 实现，或者经批准后增加依赖。固定分桶只需要一组原子计数器。

## HLD 组件的覆盖

| HLD 1.2 组件 | 本 plan 中的位置 | 状态 |
| --- | --- | --- |
| 1 查询入口 | A、B：`QueryRequest`、`QueryCursor`、`QueryService` | 接入 |
| 2 快照 | D：`QuerySnapshot`、`Increment`、`VisibleRows` | 接入。增量解析是叶子 |
| 第 2 部分：SQL 和 Dynamic | E：`QuerySession`、`DynamicCheck`、3 个 UDF | 接入。UDF 求值是叶子 |
| 第 4 部分：剪枝、shredding 和统计 | `ZonemapStatistics`、`Candidates`、`FileProjection`、`ScanExec::statistics` | 接入。统计返回未知值或 Absent |
| 3 表提供者 | E：`QuerySession`、`KivoTable`（"SQL 和 DataFusion 的位置"） | 接入 |
| 4 base 扫描 | E、F：`ScanExec`、`VisibleFileSource`、`FileReader`、`Candidates` | 接入。叶子是 S3 读取 |
| 5 Tail 扫描 | E：`ScanTask::Tail` | 接入。叶子是 Tail 解码 |
| 6 PK 路径 | H：`PkKeys`、`PkLookupExec`、`KeyLookup`、`RowFetch`（"索引的位置"） | 接入。叶子是未覆盖文件和取行 |
| 7 缓存 | I：`ReadCache`、`CacheKey`、`FileSegmentCache`（"缓存的位置"） | 接入。骨架中不存储条目；foyer 存储在缓存阶段实现 |
| 8 对象读取 | F：`FileReader`、`ObjectDeletionSource`、`ReadRetry`、`RetryQuota` | 接入 |
| 9 执行资源 | C：读 runtime、`QueryMemory`、`Admission`、`QueryExecutor` | 接入。FIFO 等待和 spill 在后续阶段实现 |
| 第 8 部分：S3 故障处理 | `ReadRetry`、`RetryQuota`、错误映射（G） | 接入 |
| 第 9 部分：运维和指标 | `QueryInfo`、`Database::queries()`、`Database::cancel_query`、`Histogram`、`ReadSample` | 接入。M3 校验在运维功能阶段实现 |

## 与既有设计决定的对应

| # | 工作 | 设计来源 | 性质 |
| --- | --- | --- | --- |
| 1 | `QueryRequest { sql, visibility, threads, memory }`；`Visibility { Indexed, RealTime }`，默认值是 `RealTime` | V1、V2、K8 | 严格 |
| 2 | `Reader::query(&self, QueryRequest)`，`Output = QueryCursor` | 1.1、K6 | 严格（修改预留的 trait 签名） |
| 3 | `QueryCursor` 实现 `RecordCursor`：bounded channel；`cancel()`；drop 只停止观察 | 1.1、3.5、K6、R8c | 严格 |
| 4 | `QueryId`、`QueryService`、`QueryEntry`、`QueryState { Queued, Running, Finishing }`；登记项在 `QueryTasks` 归零后才删除 | K5、O1 | 严格 |
| 5 | Close 先封闭 `QueryService`（新查询返回 `Closed`），再等待登记表变空，然后再关闭 runtime | R8a、R8b、K5 | 严格。核对结果：现在表的 Close 只等待写路径的工作，不等待读者计数（`write/table/lifecycle.rs:28-70`）；只有 DROP 的退役检查读者计数（`:198`）。DROP 的等待由 `QuerySnapshot` 持有的 `ReaderLease` 覆盖 |
| 6 | `QueryTasks` 和 `QueryExecutor`（实现 vortex-io 的 `Executor`，把 spawn 登记到 `QueryTasks`） | K5、10.1 第 11 项 | 严格 |
| 7 | `QueryMemory`：一个 `FairSpillPool`。`QueryMemoryView` 实现 DataFusion 的 `MemoryPool`：先检查 M_q，再转给共享池 | K4 | 严格 |
| 8 | `Admission::admit` → `(QuerySnapshot, MemoryGrant)`：先固定快照，再计算并预留授予；预留失败时释放快照 | K9、3.4 | 骨架：接口和顺序按 K9。FIFO 等待在功能阶段实现，骨架中预留失败立即返回 `ResourceExhausted` |
| 9 | 授予 = 增量解析的内存 + 每个查询一个固定的算子最低内存 | K9、7.6 | **详细设计决定**：授予必须在生成计划之前计算，因为生成计划时要绑定快照（D2），而快照在准入时固定（3.4）。所以授予不按算子个数计算 |
| 10 | `KivoConfig.query { memory_bytes, max_query_memory_bytes, queue_limit, operator_min_bytes }`；T_q 默认等于 `ThreadGroups.read` | K8、K9 | **偏离**：资源文档 4.2 要求查询类额度由总内存按比例推导，这个推导属于还没有开始的内存 plan。在那之前，额度用一个明确的配置项给出；内存 plan 用推导值代替它 |
| 11 | `Executors.read`；`RuntimeSet` 创建 5 个 runtime；`RuntimeObjects.read` sibling | resource §3.6；execution-model plan 第 12 项和第 6 项 | 严格（结束第 12 项偏离） |
| 12 | `QuerySnapshot { view: Arc<ReadView>, increment: Option<Increment> }`，由 `WriteTable::capture(Visibility)` 在 publication 锁内建立。`RealTime` 在同一次加锁中固定 (Q, I] 的 `RunPin`（复用 `pin_ingested` 的固定逻辑，`write/table.rs:308`） | V3、M2；`visibility/mod.rs` 规定"Publication belongs to write" | 严格 |
| 12a | `Increment::resolve`（V4）：在读 runtime 上解析增量，得到私有的 `IndexSnapshot` 和增量 PK 集合；它的内存计入授予 | V4、V5、7.5 | 严格。解析是算法，骨架中返回 `Unsupported`。所以实时可见的查询在快照固定之后、计划之前失败，并释放快照 |
| 13 | `VisibleRows`：base 每个文件的 `FileVisibility`、Tail 的 `live`。只有 `QuerySnapshot` 能建立它 | M2、M5、1.5 | 严格。算法在功能阶段实现 |
| 14 | `ScanExec::statistics` 在骨架中返回 Absent | T1–T3 | 严格。T3 允许 Absent；禁止使用物理行数 |
| 15 | `QuerySession`：每个查询一个 DataFusion `SessionContext`。`SQLOptions` 关闭 DDL、DML 和 statements；`target_partitions = T_q`；会话只注册一张表；`RuntimeEnv` 使用 `QueryMemoryView`；`DiskManager` 设为 Disabled | D1、D2、K1、K4、K7 | 严格。Dynamic 的计划检查见第 31 项。spill 子目录在 spill 阶段实现 |
| 16 | `KivoTable`（实现 `TableProvider`）、`ScanExec`（实现 `ExecutionPlan`，用 `make_cooperative` 包装）、`ScanTask { Base, Tail, Increment }`、`TaskQueue` | 1.5、K2、K6、M4 | 严格。骨架中，一个文件一个任务，一页一个任务；任务的大小在功能阶段确定（7.6） |
| 17 | `VisibleFileSource`：包装单文件的 Vortex 数据源，在 `scan()` 中设置 `ScanRequest.selection` | 1.5、M4 | 严格 |
| 18 | `FileReader`（实现 `VortexReadAt`），绑定一个固定的 `ObjectRef`，使用读 sibling；回源重试只在这里发生 | E1、E6 | 严格。叶子返回 `Unavailable` |
| 19 | `ObjectDeletionSource`：生产用的 `DeletionSource`，通过 F 组的对象读取读 deletion 页 | 1.2a | 严格。叶子返回 `Unavailable` |
| 20 | 错误映射：`EngineError` ↔ `DataFusionError::External`；task panic → `ComponentFailed`；新增 `EngineError::Cancelled` | 1.1、E5、R7、9.5 | 严格 |
| 21 | `ReadCache`、`CacheKey`、`FileSegmentCache`；base 任务通过 `with_segment_cache` 和 `with_footer` 接入；`ObjectDeletionSource` 通过 `ReadCache::object` 读取 | 6.1–6.3、6.5 | 严格。骨架中不存储条目 |
| 21a | E7 的机制：在 `FileSegmentCache` 的 get 和 put 中校验，不使用来源标记 | E7、6.7 | **详细设计决定**（见"缓存的位置"） |
| 22 | `PkKeys::recognize(filters) -> Option<PkKeys>`，`KivoTable::scan` 调用它，选择 PK 查找或扫描 | L1 | 严格。骨架中返回 `None`（见"索引的位置"） |
| 23 | `PkLookupExec`（实现 `ExecutionPlan`）和 `KeyLookup`：按增量（只在实时可见时）→ Tail `primary` → exact PK directory → 未覆盖文件的顺序查找；结果是 `KeyHit { Tail(Arc<TailVersion>), Base(ExactLocation), Absent }`；Delete 版本和墓碑都是 `Absent` | L2、L5、V4 的胜出规则 | 严格。未覆盖文件这一层是叶子：有未覆盖的文件时，返回 `Unsupported`，不返回 `Absent`（L5） |
| 24 | PK 结果经过 `VisibleRows` 检查（base 位置不在 `FileOverlay` 中，也不在 deletion selection 中），然后由 `RowFetch` 取行 | L3、L4 | 严格。`RowFetch` 是叶子 |
| 25 | `Candidates::select(snapshot, filters)`：从 zonemap 得到 base 任务的文件 | P1–P3、4.2 的规则 | 严格。骨架中返回全部文件 |
| 26 | 查询不使用 `PkSnapshot` 和 `PkFiles` | 5.1 | 严格 |
| 27 | `ReadRetry`，以及配置 `query.read_retry { attempts, total, backoff_base, backoff_max }` | E1、E2、E3 | 严格。默认值属于详细设计决定（可靠性需求第 5 节）。暂定为 3 次、30 s、100 ms、5 s，在故障注入测试中核对 |
| 28 | `RetryQuota`：每个 store 一个，所有 sibling 共用 | E4 | 严格（读路径）。写路径接入是 8.6 的跟进项 |
| 29 | `QueryInfo`、`Database::queries()`、`Database::cancel_query` | O1、O2 | 严格 |
| 30 | `Histogram`、`ReadSample`、`WriteTable::read_sample()`；记录 4 个骨架中已有数据的读指标 | O4–O7、9.5 | 严格。`Histogram` 由 KivoDB 实现，属于详细设计决定 |
| 31 | `DynamicCheck`：`QuerySession` 在 `sql_with_options` 之后遍历 `LogicalPlan`。分组、排序、去重、窗口键或不指定类型的聚合引用 Dynamic 时，返回 `Unsupported`；对 `value` 的 `[]` 或点访问返回 `Unsupported` | 2.4、2.5、F1、F3 | 严格。规则直接来自 HLD，一次实现。它防止以后的阶段返回错误的结果 |
| 32 | `variant_get`、`try_variant_get`、`variant_to_json`（实现 DataFusion `ScalarUDFImpl`），注册到会话。计划时，路径必须是常量，并用 `VariantPath::try_from` 解析；不支持的路径写法返回 `InvalidInput` | 2.4、2.6、2.7 | 严格。函数的求值复用 arrow-rs 的 `variant_get`，属于 Dynamic 功能阶段；骨架中求值返回 `Unsupported` |
| 33 | `ZonemapStatistics`（实现 `PruningStatistics`）。`Candidates::select` 用 `PruningPredicateBuilder` 和它过滤文件 | P2、P3、P4 | 严格。骨架中所有统计都返回未知值，所以没有文件被去掉，这是正确的基线。读取 zonemap 统计、虚拟列和 bloom 在剪枝阶段实现 |
| 34 | `FileProjection::for_file`：base 任务按文件的物理 schema 决定读取哪些子列（4.1.4） | 4.1.4、M4 | 严格。现有文件都没有 shredding，骨架中返回普通的列投影，这个结果正确。按路径读取子列在 shredding 阶段实现 |

## 模块和对现有代码的修改

新模块 `src/engine/query/`（`pub(crate)`），每个文件少于 1000 行：

| 文件 | 内容 |
| --- | --- |
| `mod.rs` | `QueryService`：持有登记表、`QueryMemory`、`Admission`、读 `Handle`、读 `objects` 和配置 |
| `request.rs` | `QueryRequest`、`Visibility` |
| `cursor.rs` | `QueryCursor` |
| `registry.rs` | `QueryId`、`QueryEntry`、`QueryState`、取消标记（`watch<bool>`）、`QueryTasks` |
| `memory.rs` | `QueryMemory`、`QueryMemoryView`、`MemoryGrant`、`Admission` |
| `snapshot.rs` | `QuerySnapshot`、`Increment`、`VisibleRows`、`FileVisibility` |
| `session.rs` | `QuerySession`：构造 DataFusion 会话，执行 SQL → LogicalPlan → 物理计划 |
| `table.rs` | `KivoTable` |
| `scan.rs` | `ScanExec`、`ScanTask`、`TaskQueue` |
| `access.rs` | `PkKeys::recognize`、`Candidates::select` |
| `cache.rs` | `ReadCache`、`CacheKey`、`FileSegmentCache` |
| `pk.rs` | `PkLookupExec`、`KeyLookup`、`KeyHit`、`RowFetch` |
| `source.rs` | `VisibleFileSource` |
| `objects.rs` | `FileReader`、`ObjectDeletionSource` |
| `executor.rs` | `QueryExecutor` |
| `error.rs` | 错误映射 |

修改的现有代码：

| 位置 | 修改 |
| --- | --- |
| `src/engine/api/mod.rs` | `Reader::query` 的签名改为接收 `QueryRequest`；导出 `QueryRequest`、`Visibility`、`QueryCursor` |
| `src/engine/write/table/lifecycle.rs:14-20` | `WriteTable::query` 依次调用：`available()`、`register`、`admit`、spawn 到读 runtime，然后返回 cursor |
| `src/engine/write/table.rs` | `WriteService` 增加 `query: Arc<QueryService>`；新增 `WriteTable::capture(Visibility)`，复用 `read_view` 的状态检查和锁 |
| `src/engine/runtime.rs`、`runtime/objects.rs` | `Executors.read`、`contains_current`、`Executors::current()`；`RuntimeSet` 创建读 runtime；`RuntimeObjects.read` |
| `src/engine/database.rs` | 组合 `ReadCache` 和 `QueryService`；`close` 在关闭 runtime 之前封闭并等待 `QueryService` |
| `src/common/config/kivo_config.rs` | 新增 `query` 段和它的校验 |
| `src/engine/domain/error.rs` | 新增 `Cancelled` |
| `src/object_store/s3.rs` | 新增 `RetryQuota`，放在 sibling 共用的状态上 |
| `src/common/metrics/` | 新增 `Histogram` |

复用的现有代码：

- `ReadView`、`Table::read_view` 的状态检查
- `ReaderLease`
- `RowSelection`（`format/row_selection`）、`LivePage`、`FileOverlay`
- `DeletionSource` 和 `DeletionRequest` trait
- `MetadataObjects::sibling`
- `ThreadGroups`

## 阶段（每个阶段构建并通过全部测试后，才开始下一个）

1. **基线：** 运行 `cargo test --locked` 和 `make e2e`，运行一次 `wal_prepare` bench，保存输出。
2. **读 runtime 和读 sibling（第 11 项）：** 扩展现有的线程归属测试，覆盖读组。
3. **入口、登记、准入、快照、运维和指标（第 1–10、12、12a、20、29、30 项）：** 修改 `Reader` 签名，接入 Close。`QueryExecutor`（第 6 项的一部分）和 DataFusion 错误映射（第 20 项的一部分）的调用者在阶段 4 才出现，所以随阶段 4 加入，以免出现没有调用者的代码（§1.3）。
4. **DataFusion 会话、表、两条访问路径、数据源、对象读取、缓存和执行器（第 13–19、21–28、31–34 项）：** 先完成"缓存的位置"中的 3 项核对。每接通一个组件，运行 build、clippy 和相关测试；全量测试和 `make e2e` 在阶段结束时运行。
5. **评审和清理：** 按 kivodb-rust-style 评审，为每个新接口项写一行"调用者"表；运行最终的 `wal_prepare` 对比；按基线清单清理构建产物。

2026 年 11 月 7 日修改：原来的阶段 3–7 合并为现在的阶段 3–5。原因：原阶段 4 的 `KivoTable::scan` 调用原阶段 6 的 `PkKeys` 和 `Candidates`；原阶段 4 的 `FileReader` 调用原阶段 5 的 `ReadRetry`；第 29–30 项只读取原阶段 3 的登记表。工作项、HLD 来源和验收测试不变。

## 验收

结构测试只检查身份、计数和归属，不检查墙钟时间。每个测试都要先确认：去掉对应的机制时，它失败。

| # | 测试 | 契约 |
| --- | --- | --- |
| 1 | 查询 task 和 DataFusion 执行流的线程名是 `kivodb-read`，不是调用方 runtime 的线程 | K6、§3.6 |
| 2 | 有 Tail 数据的表：`next()` 返回 `Err(Unsupported)`，不返回 `Ok(None)`。查询 task panic（测试 hook）时返回 `Err(ComponentFailed)`；同时写入继续完成 | 1.1、R7 |
| 3 | cursor 还没有释放时调用 Close：Close 等待；Close 开始后，新查询返回 `Closed`；释放 cursor 后，Close 完成，登记表为空 | R8a、R8b、K5 |
| 4 | `cancel()` 之后，`next()` 返回 `Cancelled`，登记项被删除，授予被释放 | R6、R8c |
| 5 | `COPY`、`CREATE EXTERNAL TABLE`、`SET`、`INSERT` 都由 `query()` 返回错误，不执行。表名以外的表引用和读取文件的表函数（例如 `read_parquet`）返回计划错误。空表上的 `SELECT` 经过 DataFusion 返回空结果 | D1、HLD 1.1 |
| 6 | `COUNT(*)` 的物理计划包含 `ScanExec`，不是由元数据得到的常量 | T1、T3 |
| 7 | 配置：T_q 大于读线程数，或 M_q 大于池，都被拒绝；授予大于 M_q 时返回 `ResourceExhausted` | K8、K9 |
| 8 | 直接构造 `PkLookupExec`：(a) key 在 Tail 中是 Delete 版本，结果为空；(b) key 在 Tail 和 exact PK directory 中都没有，并且没有未覆盖的文件，结果为空；(c) 同样的条件，但有未覆盖的文件，返回 `Err(Unsupported)`，不返回空结果；(d) key 在 Tail 中是 Put 版本，返回 `RowFetch` 的 `Err(Unsupported)` | L2、L5、1.1 |
| 9 | 查询在排队或执行时，`Database::queries()` 列出它，包括 ID 和状态。`cancel_query(id)` 的效果与 `cursor.cancel()` 相同。登记项删除后，它不再出现在列表中 | O1、O2 |
| 10 | `RetryQuota` 的令牌用完后，`ReadRetry` 不再重试，并返回"不可用"；第一次尝试不受影响。两个 sibling 看到同一个配额 | E4 |
| 11 | 一个失败的查询使 `queries_total` 和 `query_errors_total{error}` 各加 1。`Histogram` 的分桶计数之和等于样本数 | O1、O6 |
| 12 | 实时可见的查询返回增量解析的 `Unsupported`，之后读者计数回到查询开始前的值 | V3、3.5 |
| 13 | `GROUP BY value`、`ORDER BY value`、`value['metadata']`、`variant_get(value, '$.a[*]')` 都由 `query()` 返回指定的错误类别 | 2.4、2.5 |

仓库检查：

```sh
cargo build --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked
make e2e        # RuntimeObjects 增加一个 S3 sibling
```

- **基本性能对比：** 修改前后各运行一次 `wal_prepare`。每一项变化都写明方向和原因。
- **进度和清理：** `tmp/read-path/abstractions/read-path-abstractions-progress.md` 记录任务契约、各阶段结果和偏离。删除临时探针和新增的构建产物。没有要求时不提交，不修改 HLD。

## 不在本 plan 中

本 plan 定义 HLD 中的全部抽象。以下各项是叶子和算法，在后续功能阶段替换骨架中的 `Unsupported`、`Unavailable` 或未知值：

- 可见行计算
- Vortex 读取和 S3 Range 读取
- Tail 解码
- 增量解析（V4）
- 读取 zonemap 统计、虚拟列和 bloom
- 按 Dynamic 路径读取子列（shredding 的读和写）
- 完整 PK 的识别规则、未覆盖文件的查找、取行
- K9 的 FIFO 等待
- Dynamic 函数的求值
- 缓存的存储：foyer 依赖、内存层和磁盘层、S3-FIFO、single-flight、容量配置、CRC 表参数
- 扫描、缓存、剪枝、PK 和增量的指标

以下三项不是读路径抽象的缺口，原因分别写在后面：

- **spill 子目录和启动清理（K7、R10）：** 打开 spill 和启动清理必须一起实现。只打开 spill、不做清理，就违反 R10。所以在 spill 阶段之前，`DiskManager` 保持 Disabled。
- **需求 M3 校验：** 它是一个特殊的查询，由登记、准入、快照和对象读取组成，不需要新的抽象。
- **写路径修改：** L6 对写路径协议的修改，以及写路径接入重试配额（8.6），属于写路径设计。
