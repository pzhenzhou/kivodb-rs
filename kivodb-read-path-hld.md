# kivodb-rs 读路径高层设计

状态：已完成，2026 年 11 月 1 日。第 1–9 部分已完成，10.1 的第 1–13 项已核对。各部分"详细设计中确定的事项"和 10.2 的测量留给详细设计和实现阶段。本文从读路径需求出发，规定读路径由哪些组件组成、组件之间的边界和数据流。本文不规定接口签名和数据结构细节，它们在详细设计中确定。

2026 年 11 月 8 日修订：缓存条目的完整性由缓存后端负责，kivodb 只校验来自 S3 的字节，校验通过后才写入缓存，缓存命中时不另外校验（6.5、6.7、8.4、8.5、8.7、E7）。依据：foyer 从磁盘层读回条目时校验 XxHash64 并比较 key，失败时删除条目并返回未命中；格式层的校验对每次读取都执行。

2026 年 10 月 30 日修正：第 0、1 部分和 2.1 按当前代码修正。读路径的代码还没有开始实现。修正的依据是 write path、index、checkpoint 和 compaction 已经产出的结构，读路径将读取这些结构。

2026 年 10 月 30 日接口决定：采用 KivoDB `TableProvider` 作为表边界，采用 vortex-datafusion v2 作为 base 扫描的集成方向。第 1.5 部分规定这个决定及其验证边界。这个决定不表示生产读路径已经实现。

2026 年 10 月 31 日可见性决定：查询有两种可见性模式，实时可见和已索引可见。第 3 部分规定这两种模式。第 0 部分、1.2 和 1.3 按这个决定修正。

2026 年 10 月 31 日缓存决定：缓存以 Vortex segment 为粒度，使用 foyer，分为内存层和本地磁盘层，淘汰算法为 S3-FIFO。第 6 部分规定这个决定。

2026 年 11 月 1 日 Dynamic 决定：Dynamic 按 Parquet Variant shredding 规范拆分路径，在 Vortex 中存成普通 struct，每个文件单独选路径。4.1 规定这个决定。

2026 年 11 月 1 日剪枝决定：zonemap 也按 cluster key 以外的列剪枝，使用 DataFusion 的 `PruningPredicate`。bloom 对象进入缓存。4.2 规定这个决定。

2026 年 11 月 1 日合并决定：base、Tail 和增量不使用统一的数据结构，用同一种可见行选择表达可见性，直接拼接，不去重。Tail 只过滤，不剪枝。4.3 规定这个决定。

2026 年 11 月 1 日统计决定：KivoDB 根据可见行选择计算统计，不转交 v2 和 Vortex 的统计；只在条件满足时报告精确行数。数据文件恢复写入 Vortex 的默认文件统计。4.4 规定这个决定。

2026 年 11 月 1 日核对修正：按 10.1 的核对结果修正第 1.5、3.5 和第 4 部分。base 扫描使用每个文件一个可见性数据源，用 `UnionExec` 组合（M4）；被增量覆盖的行并入可见行选择（M5）；Dynamic 在 Vortex 中存成不可为 NULL 的 struct，使路径列得到 zone map（S9）；结果流释放后，已接受的读取继续持有资源直到结束（3.5）。

2026 年 11 月 1 日并行和资源决定：一个 KivoDB 扫描算子加共享任务队列，代替每个文件一个 v2 子计划（K2）；每个查询有线程上限和内存上限（K8）；查询开始前申请内存授予，不够时按到达顺序排队（K9）。第 7 部分规定这些决定。

2026 年 11 月 1 日故障处理决定：读和写共用一个重试原则：只重试可恢复的错误，重试不占用大量资源。回源读取只由对象读取组件重试，每个 store 有一个读写共用的重试配额；来自缓存的损坏数据从 S3 重读，来自 S3 的损坏数据重读一次后返回"损坏"。第 8 部分规定这些决定。

2026 年 11 月 1 日 PK 查询决定：完整 PK 条件走 KivoDB PK 查找算子，按增量、Tail、exact PK directory 的顺序查找；compaction 安装时把 relocation 应用到 exact PK directory，不留下未覆盖窗口（L6）。第 5 部分规定这些决定，并给出 PK 查询的成本。

2026 年 11 月 1 日运维和可观测性决定：列出和取消查询都基于查询登记表；数据校验作为特殊的查询运行；读和写的指标按 Prometheus 的类型和命名规范设计，kivodb 用 pull 模式提供。第 9 部分规定这些决定。

需求来源：

- `kivodb-read-path-performance-requirements.md`：场景 S1–S3，目标 G1–G6。
- `kivodb-read-path-reliability-requirements.md`：R1–R10。
- `kivodb-read-path-maintainability-requirements.md`：M1–M3。
- `kivodb-resource-management.md`：线程、内存、spill。

## 0 已确定的前提

| 前提 | 原因 |
| --- | --- |
| 查询有两种可见性模式。已索引可见以 Q 为边界；实时可见以 I 为边界，另外读取内存中 (Q, I] 的增量。两种模式都读取可见的 base 和内存 Tail，都不要求先完成 checkpoint | Q 发布完整的已索引前缀。Put 成功表示数据在 I 已经提交。可见边界由模式决定，不由数据位于内存还是文件决定。见第 3 部分 |
| 暂不支持近似聚合（近似去重计数、近似分位数） | 产品决定 |
| 一个查询只针对一张表，本设计不支持跨表 join | S1–S3 都是单表场景。版本不能跨表比较，所以跨表没有一致的快照 |
| base 只有 analytics 格式，由 `DirectorySnapshot` 描述 | 这是代码中唯一的 base 格式。旧的 resident 格式（`BaseState`）已经在 commit `32a9207` 中删除 |
| 内存表（数据存放在索引中，写入时完成去重）不在本设计中。这里的内存表不指现有的内存 Tail | 内存表是另一种索引或表格式；现有内存 Tail 属于本设计的读取范围 |

## 1 总体结构

### 1.1 职责边界

| 负责方 | 负责的内容 |
| --- | --- |
| kivodb | 查询准入、ReadView、可见关系、剪枝、PK 路径、缓存、S3 回源、资源记账、运行中查询的登记和取消 |
| DataFusion | SQL 解析、计划、优化、算子（聚合、排序）、spill |
| Vortex | 文件解码、projection 和 filter 下推、文件内的剪枝 |

规则：DataFusion 只在一个固定的可见关系上执行。DataFusion 不知道 Q、deletion selection 和 PK 的语义。这条规则来自 AGENTS.md 的 "Correctness contracts"。

规则：查询失败时，结果流返回错误。部分结果不能作为成功返回。这条规则来自 `RecordCursor` 的约定（`src/engine/api/mod.rs:83`）。

### 1.2 组件

| # | 组件 | 作用 | 覆盖的需求 |
| --- | --- | --- | --- |
| 1 | 查询入口 | 检查表的状态，登记查询，创建取消标记，申请内存授予（第 7 部分 K9），把查询放到读线程池中执行 | R8b、R8c、M1、M2 |
| 2 | 快照 | 获取 ReadView。ReadView 包括 schema、`DirectorySnapshot`（C 处安装的 manifest、zonemap 和 exact PK directory）和 `IndexSnapshot`（(C, Q] 的索引）。实时可见另外固定 (Q, I] 的增量，并在内存中解析它。只使用本地已经安装的状态。ReadView 一直保留到结果流被释放 | R2a、R4、R8、R8a、R9 |
| 3 | 表提供者（DataFusion `TableProvider`） | 提供 schema（包括 Dynamic 列），把 ReadView 变为可见关系，接收下推的 projection 和 filter | S3 |
| 4 | base 扫描 | 用 zonemap 的文件统计信息选出候选文件；读取 Vortex 文件；去掉两类被删除的行：文件持久的 deletion selection，以及 C 之后的 `FileOverlay`。实时可见另外去掉 PK 出现在增量中的行 | G1、G2、G4 |
| 5 | Tail 扫描 | 读取 (C, Q] 中的 Arrow 数据，只返回 `live` bitmap 标记为存活的行。实时可见另外返回增量中每个 PK 的最新 Put | 第 3 部分 |
| 6 | PK 路径 | 先查 Tail 的 `primary` 映射，再查 exact PK directory（内存层和本地 SSD 上的 shard）。compaction 安装时更新 exact PK directory，不留下未覆盖的文件（第 5 部分 L6）。这条路径不经过完整的扫描计划 | G3 |
| 7 | 缓存 | 缓存 Vortex footer 和数据段、S3 上的 deletion selection 页、文件的 bloom 对象、未覆盖文件的 PK 列。zonemap 和 exact PK directory 的内存层本来就常驻内存；exact PK directory 的 shard 通过 mmap 读取，由 OS page cache 管理。它们都不进入这个缓存。大扫描不把热数据挤出缓存 | G5、R3 |
| 8 | 对象读取 | 唯一负责回源重试的组件。重试次数和总时间都有上限（第 8 部分） | R1、R2 |
| 9 | 执行资源 | 读线程池；DataFusion `MemoryPool` 使用查询类内存；内存准入队列；spill 目录（第 7 部分） | G6、R5、R6、R7、R10 |

### 1.2a 读路径读取的现有结构

读路径的代码还没有实现。下表中的结构由 write path、index、checkpoint 和 compaction 产出，读路径读取它们。

| 结构 | 内容 | 证据 |
| --- | --- | --- |
| `DirectorySnapshot` | 一次 manifest 安装的固定 capture：`manifest`、`generation`、`checkpoint`（C）、`files`（zonemap）、`exact`（exact PK directory）、`format` | `src/engine/index/base.rs:13-28` |
| zonemap（`zonemap::Snapshot`） | 每个文件一行。数据在内存中是 Arrow shard，在 S3 上是 Arrow IPC 对象。每行包括文件描述（其中有 `cluster_min` 和 `cluster_max`）、`sparse`、`pk_covered`、`bloom_*`，以及每个有类型的标量字段的 `min_*`、`max_*` 和 `nulls_*`。Struct 字段按子字段统计。Dynamic 字段没有统计信息 | `src/engine/format/zonemap/mod.rs:24-110`、`src/engine/checkpoint/analytics/metadata.rs:444-482` |
| 持久的 deletion selection | 每个文件有一个 `SelectionRoot`，mode 是 `All`、`None` 或 `Flat(ObjectRef)`。`Flat` 的页是 S3 对象，通过 `DeletionSource` 读取。生产代码中只有 `UnavailableDeletionSource`，可以读取的实现只在测试中，所以读路径要提供这个实现 | `src/engine/domain/layout/refs.rs:406-419`、`src/engine/index/base.rs:118-160`、`src/engine/write/analytics_checkpoint_tests/reader.rs:333` |
| exact PK directory | 最多 3 个 L0 内存层和 1 个 T 内存层，加上本地 SSD 上的 bbtree shard（通过 mmap 读取）。S3 保存 shard，用于恢复。`lookup_batch` 返回 `None` 时，只证明 exact PK directory 覆盖的文件中没有这个 key | `src/engine/index/exact.rs:43-68`、`docs/index-structure-decision.md` Decision 1–7 |
| `IndexSnapshot` | Q 发布的 (C, Q] 索引：`primary`（PK 到最新 `TailVersion` 的映射；Delete 版本没有行位置）、`live`（每个内存页的存活 bitmap）、`overlay`（C 之后被覆盖的 base 行，按文件存放为 `FileOverlay`） | `src/engine/index/snapshot.rs:41-59`、`src/engine/wal/mod.rs:173-178` |

### 1.3 一个查询的数据流

```
query(sql)
  → 1 查询入口：准入、登记、取消标记
  → 2 快照：ReadView @ Q = schema + DirectorySnapshot + IndexSnapshot（本地，不访问 S3）
       实时可见：+ (Q, I] 增量，在内存中解析
  → 3 表提供者：DataFusion 生成计划，下推 projection 和 filter
       ├─ 4 base 扫描：zonemap 剪枝 → 候选文件 → Vortex 读取 − 持久的 deletion selection − FileOverlay
       │              （实时可见：− PK 在增量中的行）
       └─ 5 Tail 扫描：(C, Q] 的 Arrow 数据，只保留 live bitmap 中的行
                      （实时可见：+ 增量中每个 PK 的最新 Put）
     两部分合并为一个可见关系（两部分不重叠，查询时不去重）
  → DataFusion 算子（聚合 / 排序 / spill）
  → RecordCursor 返回结果；结果流被释放时，释放 ReadView 和资源
     （4、5 的 I/O 经过 7 缓存 → 8 对象读取 → S3）
```

没有 checkpoint 时，base 为空，查询从内存 Tail 返回截至 Q 的可见数据。checkpoint 改变数据的存储位置，不是数据可查询的前提。

查询时不去重的原因：upsert 使用 merge-on-write。代码在三个地方保证 base 和 Tail 中的存活行不重叠：

- Q 发布时，index 为这一批写入的每个 PK 查找它在 base 中的位置，然后调用 `IndexSnapshot::hide_base`，把这一行加入该文件的 `FileOverlay`（`src/engine/write/indexing.rs:415-465`）。
- Tail 中被后来的版本覆盖的行，index 在 `live` bitmap 中清除它。
- checkpoint 把 `FileOverlay` 的页合并进文件持久的 deletion selection（`src/engine/write/checkpoint_build/freeze.rs:386-480`）。compaction 替换文件时，`IndexSnapshot::remap_overlay` 把 overlay 映射到新文件（`src/engine/write/publication/analytics.rs:298-318`）。

实时可见有一个例外：(Q, I] 的增量没有经过 index，所以查询在开始时解析它，并按 PK 隐藏旧行。解析的范围只有增量。见 3.3。

### 1.4 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| ClickHouse（Schulze 等，PVLDB 2024） | 积极使用剪枝，避免计算与查询无关的数据 | 采用这个原则：组件 4 先用 zonemap 剪枝，再读取数据（G1、G2） |
| DataFusion（Lamb 等，SIGMOD 2024） | DataFusion 提供十多个扩展 API。嵌入方通过 `TableProvider` 和 `ExecutionPlan` 提供自己的数据源 | 采用：组件 3、4、5 是 kivodb 的扩展 |
| InfluxDB 3（IOx） | 不同的 Parquet 文件之间、文件与 ingester 中未持久化的数据之间可能有重复。querier 在计划中加入 `DeduplicateExec`，在查询时去重 | 不采用查询时去重。kivodb 在写入时（merge-on-write）去重 |
| Delta Lake deletion vectors | DELETE、UPDATE、MERGE 标记被删除的行，不重写数据文件；读取时过滤这些行 | 采用相同的思路：deletion selection |

### 1.5 表边界和 Vortex 集成路线

KivoDB 的 `TableProvider` 表示一个固定 ReadView 下的逻辑表。KivoDB 负责 schema、访问路径和 base/Tail 的组织。DataFusion 对这个表提供的可见关系执行查询。

base 扫描采用 vortex-datafusion v2 数据源接口。上游 `v2::VortexTable` 是把已有 Vortex `DataSourceRef` 注册为 DataFusion 表的通用 `TableProvider`。KivoDB 需要自己的表逻辑，因此 KivoDB 的 `TableProvider` 复用 `v2::VortexDataSource`，而不是把上游 `VortexTable` 当作 KivoDB 表的完整实现。

```text
KivoDB TableProvider（固定 ReadView）
  └─ KivoDB 扫描算子（T_q 个 partition，共用一个任务队列，第 7 部分 K2）
       ├─ base 任务：一个文件的一个行范围 → KivoDB 可见性数据源 → Vortex 扫描
       ├─ Tail 任务：一组 Arrow 页，只返回 live 行
       └─ 增量任务：查询开始时解析的私有结果（只在实时可见且增量不为空时存在）
→ DataFusion 在合并后的可见关系上执行查询
```

v2 构造扫描请求时，把行选择固定为全部行（`vortex-datafusion-0.90.0/src/v2/source.rs:397-405`）。所以 KivoDB 可见性数据源注入可见行选择：它包装单个文件的 `LayoutReaderDataSource`，在 `scan()` 中设置 `ScanRequest.selection`。Vortex 的多文件数据源 `MultiLayoutDataSource` 把同一个行选择交给所有文件，不能表达每个文件不同的可见行选择（`vortex-layout-0.90.0/src/scan/multi.rs:339-367`）。

KivoDB 可见性数据源必须在扫描中落实持久 deletion selection 和 FileOverlay。KivoDB 必须保持原始文件行号与选择集合的对应关系。扫描不得因为 projection、filter、LIMIT 或 partition 划分而漏用可见性约束。

统计信息必须描述同一个可见关系。KivoDB 不能把文件物理行数作为可见行数提供给 DataFusion。KivoDB 无法证明统计值精确时，适配器必须按接口语义提供估计值或未知值。详细设计必须验证 `COUNT(*)` 等优化不会绕过可见性。

`VortexSource` 是另一条文件扫描路线。它通过 `FileScanConfig`、读取工厂和每文件 `VortexAccessPlan` 接入 DataFusion。本文不选它作为主要集成路线。该路线上的验证结果只能证明对应接口的能力，不能直接证明 v2 已经满足同一条件。

| 已明确的事项 | 依据 | 尚未证明的事项 |
| --- | --- | --- |
| KivoDB 使用自己的 `TableProvider`，base 复用 v2 扫描适配器 | 职责边界决定；上游 v2 将表入口与扫描适配器分开 | KivoDB ReadView、base/Tail 和 v2 的完整组合 |
| v2 可以返回本次夹具中的 Variant 整值 | flat 和默认布局的整值读取均通过，保留扩展元数据和 NULL 区别。夹具只有 8 行 | Dynamic SQL 函数、路径下推和所有类型转换。Dynamic 改为普通 struct 存储（`e286f74`）后，v2 读到的是普通 struct，表提供者要按固定的 schema 加上扩展类型（4.1.1） |
| Vortex 可以组合行选择、非零行范围、投影和过滤 | 直接扫描验证通过；文件适配器的 SQL 对照验证通过。v2 加可见性数据源的 SQL 对照通过：跨行块的删除、filter、LIMIT、`COUNT(*)` 和多文件 `UnionExec`（10.1 第 1 项） | 复合 PK；一个 partition 依次执行多个文件的任务（10.1 第 10 项） |
| 扫描接口可以使用 KivoDB 控制的定位读取 | 文件适配器注入读取器的验证通过；读取错误没有变成 EOF。v2 通过自定义 `VortexReadAt` 读取全部数据，读取错误传给 DataFusion，不是空结果（10.1 第 2 项） | 真实 S3 和重试。结果流释放后，Vortex 已经开始的读取和任务不会停止，取消和等待由 KivoDB 负责（3.5） |

验证版本为 vortex-datafusion 0.88.0、DataFusion 55.2.0 和 Arrow 59.3.0。vortex-datafusion 0.90.0 的 v2 `VortexTable` 在同样的 DataFusion 和 Arrow 版本上通过了 SQL 复核，复核文件使用 `kivodb.crc32c` 根 layout 和分段写入。主项目尚未引入 DataFusion。集成前需要解决主项目 `object_store = 0.13.1` 与 DataFusion 所需 `^0.13.2` 的约束冲突。Variant 文件适配器的 schema 转换失败属于另一条路线的问题，不是 v2 主线的前置修复项。

## 2 SQL 接口和 Dynamic 列

本部分规定查询接受哪些 SQL，以及 Dynamic 列在 SQL 中怎样表达。它覆盖 S3。

### 2.1 现状

| 事实 | 来源 |
| --- | --- |
| 表由有类型的字段和最后一个 `value` 字段组成。`value` 是 Dynamic（Variant），或者是 Nested（Struct）。Dynamic 只能是 `value` 这一个根字段 | `src/common/schema/mod.rs:305-315`、`:396-399` |
| Dynamic 按 unshredded 方式存储：Arrow 扩展类型 `arrow.parquet.variant`，物理上是 `Struct{metadata: Binary, value: Binary}`。Vortex 文件把它存成普通 struct，扩展类型只在固定的 schema 中 | `src/engine/storage/variant.rs:13-47` |
| arrow-rs 59.3 的 `variant_get` 可以指定目标类型，也可以设置转换失败时报错还是返回 NULL。路径已经单独成列时，它直接返回这一列 | `parquet-variant-compute-59.3.0/src/variant_get.rs:383-441` |
| arrow-rs 59.3 的 `VariantPath::try_from` 解析 `a['b.c'].d[2]` 这样的路径 | `parquet-variant-59.3.0/src/path.rs:79-87` |
| 查询入口是预留的 `Reader::query(sql)`（`TableHandle` 包含 `Reader`）。它现在检查表的状态之后返回 Unsupported。它的输出类型要持有快照。`RecordCursor` 规定：失败不能变成成功的结束 | `src/engine/api/mod.rs:75-89` |
| `Cargo.toml` 中还没有 DataFusion 和 vortex-datafusion。本文中的 DataFusion 55.2 和 vortex-datafusion 0.90 是计划使用的版本。vortex 0.90 和 arrow 59.3 已经是依赖 | `Cargo.toml:29-52`、`Cargo.lock` |

### 2.2 分析发现

| # | 触发条件 | 后果 | 证据 |
| --- | --- | --- | --- |
| F1 | Variant 值用于 GROUP BY、ORDER BY、`min`、`max` 或等值比较 | 结果错误。相同的值可以有不同的二进制编码：每行的 metadata 字典不同，整数的宽度也可能不同。DataFusion 按 struct 的字节比较 | Variant 物理上是两个 Binary 字段 |
| F2 | 查询只访问一个 Dynamic 路径 | 每行都要读取并解压整个 `value` 二进制。增加查询不访问的路径，读取字节数和 CPU 都会增长，违背 G1 和 G4。Dynamic 条件没有按路径的统计信息，不能剪枝文件 | unshredded 存储 |
| F3 | SQL 对 `value` 做 `[]` 或点访问，例如 `value['metadata']` | DataFusion 把它当作普通 struct 的字段访问，返回物理子字段，而不是 Variant 中的路径 | Variant 的物理形式是 struct |
| F4 | SQL 中有 `COPY`、`CREATE EXTERNAL TABLE`、`SET` | DataFusion 默认会执行这些语句，可能写本地文件或改变会话设置 | DataFusion 55.2 `SQLOptions` 的三个开关默认都是 `true` |

### 2.3 SQL 范围

| # | 决定 | 原因 |
| --- | --- | --- |
| D1 | 只接受 SELECT 和 EXPLAIN。`SQLOptions` 关闭 DDL、DML 和 statements，`verify_plan` 检查计划。会话中只注册这一张表，不注册访问文件或 URL 的表函数 | F4。写入只通过 Put |
| D2 | 子查询和 CTE 可以多次引用这张表。所有引用使用同一个 ReadView | 一个查询只有一个快照，结果一致 |
| D3 | 支持参数占位符（`$1`） | 第 5 部分的 PK 查询要复用计划。本部分只确定语法 |
| D4 | 不暴露内部列（版本、行号、deletion selection） | 它们是 kivodb 的可见性实现，不是数据 |

### 2.4 Dynamic 的写法

kivodb 采用 Databricks 的函数和 JSON path 写法：

| 写法 | 结果 | 类型不匹配时 |
| --- | --- | --- |
| `variant_get(value, '$.a.b')` | Variant | 不转换类型 |
| `variant_get(value, '$.a.b', 'BIGINT')` | BIGINT | 报错 |
| `try_variant_get(value, '$.a.b', 'BIGINT')` | BIGINT | 返回 NULL |

路径规则：

| 规则 | 原因 |
| --- | --- |
| 路径必须是字符串常量 | 计划时，kivodb 要知道查询访问的路径集合，用于下推和路径检查 |
| 支持 `$`、`.name`、`['name']`（字段名有特殊字符时使用）、`[n]`（n ≥ 0） | 这些写法只返回一个值 |
| 不支持 `*`、`..`、`?()`、切片和负数下标。查询在计划时返回 InvalidInput 错误 | 它们可能返回多个值 |
| kivodb 去掉开头的 `$`，再用 `VariantPath::try_from` 解析 | 复用 arrow-rs 的解析器。引号转义等边界情况在详细设计中核对 |
| 对 `value` 的 `[]` 或点访问在计划时返回 Unsupported 错误 | F3。物理子字段 `metadata` 和 `value` 对 SQL 不可见 |

### 2.5 Dynamic 的使用位置

Dynamic 指 `value`、`variant_get` 和 `try_variant_get`。

| SQL 中的位置 | 是否支持 |
| --- | --- |
| SELECT 中直接返回 | 支持。S2 用它返回整条记录 |
| WHERE | 支持 |
| 聚合函数的参数，例如 `sum(variant_get(value, '$.x', 'DOUBLE'))` | 支持。参数必须用第 3 个参数指定类型；`count` 不要求指定类型（路径不存在时值为 NULL，不计数） |
| 对聚合结果的 HAVING | 支持。它过滤的是聚合结果 |
| GROUP BY、ORDER BY | 不支持 |
| DISTINCT、窗口函数的 PARTITION BY 和 ORDER BY | 不支持。它们等同于分组或排序 |

不支持的位置用 F1 解释。kivodb 在计划时遍历 DataFusion 的 `LogicalPlan`。如果分组、排序、去重、窗口函数或不指定类型的聚合引用了 Dynamic，kivodb 返回 Unsupported 错误。

### 2.6 三种状态的区分

| 状态 | 返回 Variant 时 | 转换为具体类型时 |
| --- | --- | --- |
| 路径不存在 | SQL NULL | SQL NULL |
| 值是 Variant null | 非 NULL 的 Variant null | SQL NULL |
| 值是对象或数组 | 对象或数组 | `variant_get` 报错；`try_variant_get` 返回 NULL |

原因：AGENTS.md 要求区分 NULL、Dynamic 缺失和容器。

### 2.7 结果

- 结果中的 Dynamic 值按 Variant 返回，不丢失类型信息。
- kivodb 提供 `variant_to_json` 函数。需要文本时，宿主应用选择转换。

### 2.8 下推和已知缺口

- SQL 的语义与物理存储无关。一个路径无论是否单独成列，查询结果都相同。
- 表提供者在计划时收集查询访问的路径集合。扫描适配器仅下推已经支持且语义一致的表达式；DataFusion 保留其余表达式的计算和过滤。Dynamic 路径下推是待实现的能力。
- 当前验证配置没有注册 SQL `variant_get`。KivoDB 负责接入第 2.4–2.7 部分规定的函数和计划检查。Arrow 的提取函数可复用，但它不会自动注册 DataFusion SQL 函数。
- v2 的 Variant 整值读取通过，不证明 Variant 比较、路径语义或物理子字段隐藏已经实现。
- 4.1 规定怎样把路径拆成独立的列（shredding）。
- 已知缺口：在实现 shredding 之前，Dynamic 路径不满足 G1 和 G4（F2）。未拆出的路径在实现之后仍然要逐行解码（4.1.4）。

### 2.9 业界做法

| 系统 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| Databricks | `variant_get(v, '$.data[1].a', 'int')`。路径不存在时返回 NULL。类型转换失败时报 `INVALID_VARIANT_CAST` 错误；`try_variant_get` 返回 NULL | 采用相同的函数名、路径格式和错误语义 |
| ClickHouse JSON 类型 | 每个路径存成一个独立的子列，最多 `max_dynamic_paths` 个（默认 1024），超出的放进共享结构。类型提示（`JSON(a.b UInt32)`）固定路径的类型。路径不存在时返回 NULL；`::` 转换失败时抛出异常 | 采用相同的缺失和错误语义。按路径分列采用 Parquet 规范，不采用多类型列，见 4.1 |

### 2.10 设计前要核对的事实

| 事项 | 影响 |
| --- | --- |
| kivodb 的计划检查怎样在 DataFusion 内置的 struct 字段访问之前拒绝对 `value` 的 `[]` 和点访问 | 2.4 |
| `VariantPath::try_from` 对引号转义、空字段名、`$` 单独出现时的行为 | 2.4 |

## 3 快照和可见性

本部分规定查询能看见哪些数据，以及查询怎样固定和释放它读取的状态。它覆盖 R2a、R4、R8 和 R9。

可见性有两种模式：实时可见和已索引可见。两种模式的区别只有一点：ReadView 是否包括内存中 (Q, I] 的增量。

### 3.1 现状

| 事实 | 来源 |
| --- | --- |
| `ReadView` 已经存在。它固定 schema、`DirectorySnapshot`、`IndexSnapshot`（`roots`）、(C, Q] 的 `RunPin`（`tail`）、GC 保护根（`protection`）和读者计数（`ReaderLease`） | `src/engine/visibility/mod.rs:11-24` |
| `Table::read_view` 检查表的状态，在 publication 锁内复制已发布的 ReadView，再附加 `ReaderLease`。它不做 I/O。表不是 active 时，它返回 NotFound | `src/engine/write/table.rs:333-358` |
| (Q, I] 的数据是 `RunStore` 中的 `RawRecord`。每条记录包括按顺序排列的 mutation 和 Arrow payload。同一个 PK 可以重复出现；Delete 没有 payload 行 | `src/engine/storage/runs.rs:9-21`、`src/engine/domain/record.rs:19-33`、`:75-82` |
| `pin_ingested` 可以固定任意 (after, through]。它的注释说明它不是查询能力 | `src/engine/write/table.rs:307-331` |
| `RunPin` 持有自己的根。checkpoint 之后，`RunStore::trim` 删除条目，但不撤销已有的 pin。被 trim、仍被读者持有的字节计入 `retained_view_bytes`；backlog 启用时用它反压写入 | `src/engine/write/runs.rs:26-41`、`src/engine/write/maintenance.rs:828`、`src/engine/write/backlog.rs:52-71` |
| Put 成功表示 WAL 已经持久，并且在 I 发布完成。Put 不等待 Q | `src/engine/api/mod.rs:32-41`、`:61-66` |
| Q 的推进有两步。第一步在内存中建立 `primary` 和 `live`。第二步 `resolve_base` 通过 `pk_source.lookup_batch` 查找每个 PK 在 base 中的位置；它是异步的，可能读取未覆盖文件的 PK 列 | `src/engine/index/snapshot.rs:332-420`、`src/engine/write/indexing.rs:243-260`、`:288-300` |
| 测量中，从 Put 到 queryable 的中位时间是 0.62–0.81 s（64 行 upsert） | 测量（CP-D-02） |
| index 失败时，Q 停止推进，I 继续推进 | `src/engine/write/indexing.rs:487-500` |
| (C, I] 的原始记录总字节数不超过 `write.retained_bytes`（默认 512 MiB）。超过时，Put 返回 ResourceExhausted。backlog 反压默认关闭 | `config/kivodb.toml:81`、`:86-88`、`src/engine/write/runs.rs:155-163` |
| 恢复从 C 开始：它把 I 和 Q 都设为 C，然后重放 WAL。恢复完成之前，表不是 active | `src/engine/write/recovery.rs:51-52`、`:225-260` |
| DROP 的退役等待读者计数变为 0 | `src/engine/write/table/lifecycle.rs:197-199` |

### 3.2 分析发现

| # | 触发条件 | 后果 | 证据 |
| --- | --- | --- | --- |
| F5 | 调用方 Put 成功后立即查询，查询以 Q 为边界 | 查询看不到这次写入。调用方要等待 I 到 Q 的延迟，测量中位数是 0.62–0.81 s | 3.1 |
| F6 | 查询读取 (Q, I] 的原始记录，但不处理覆盖关系 | 同一个 PK 可能在 (Q, I]、(C, Q] 的 Tail 和 base 中都有行。结果出现重复行，或者出现已经删除的行 | `Mutation` 允许重复 PK |
| F7 | 查询开始时，按位置隐藏被 (Q, I] 覆盖的 base 行 | 这一步与 `resolve_base` 相同。它可能访问 S3，违背 R2a；它的开销与 Q 的推进相同 | `resolve_base` |
| F8 | index 失败，Q 停止推进 | 已索引可见的结果停在旧的 Q。实时可见的增量一直增长，直到 `write.retained_bytes`；每个查询解析增量的开销随之增长 | 3.1 |
| F9 | 实时可见，增量不为空，DataFusion 用文件统计信息回答 `COUNT(*)` | 结果包括被增量覆盖的 base 行，结果错误 | 1.5 的统计规则 |

### 3.3 两种可见性模式

| 术语 | 定义 |
| --- | --- |
| 增量 | 一个 ReadView 固定的 (Q, I] 原始记录。增量在内存中，没有经过 index |
| 已索引可见 | 可见边界是 Q。ReadView 不包括增量 |
| 实时可见 | 可见边界是获取 ReadView 时的 I。ReadView 包括增量 |

| | 已索引可见 | 实时可见 |
| --- | --- | --- |
| 可见关系 | base − 持久 deletion selection − FileOverlay，加上 Tail (C, Q] 的 live 行 | 已索引可见的关系，去掉 PK 出现在增量中的行，再加上增量中每个 PK 的最新 Put |
| Put 成功后何时可见 | revision ≤ Q 后可见。调用方用 `QueryableTracker` 等待这个 revision | Put 返回之后开始的查询立即可见 |
| 查询开始时的额外工作 | 无 | 解析增量 |
| 扫描时的额外工作 | 无 | 增量不为空时，base 扫描读取 PK 列并检查 |
| 额外工作的上限 | 无 | 增量不超过 `write.retained_bytes` |
| 适合的场景 | 接受秒级延迟，要求查询开销稳定 | 写入后立即读取 |

| # | 决定 | 原因 |
| --- | --- | --- |
| V1 | 每个查询选择一种模式。默认是实时可见 | Put 成功表示数据已经提交。调用方不需要另外等待，就能读到自己的写入（F5） |
| V2 | 一个查询只有一个 ReadView，只有一种模式。所有表引用使用这个 ReadView（D2） | 结果一致 |
| V3 | 实时可见在同一次 publication 锁内复制已发布的 ReadView，并固定 (Q, I] 的 `RunPin`。增量的下界等于这个 ReadView 的 Q | 两部分来自同一个切点，没有空隙，也没有重叠。锁内只复制 `Arc` 和持久化 map 的根，不做 I/O 和解码（R2a） |
| V4 | 增量的解析在锁外、在读线程池中执行，只使用内存。它复用 index 在内存中建立 `primary` 和 `live` 的步骤，得到一个私有的 `IndexSnapshot`；它跳过 `resolve_base` | 版本胜出的规则（先按 revision，再按 mutation 顺序；Delete 也胜出）只有一份实现。跳过 base 位置查找，避免访问 S3（F7） |
| V5 | base 按 PK 隐藏。增量的 PK 集合不为空时，base 扫描另外读取 PK 列，去掉 PK 在集合中的行 | base 在 C，比 (C, I] 中的每个版本都旧。所以 PK 出现在增量中的 base 行一定不可见。这个检查不需要位置查找；PK 列通过正常的扫描 I/O 读取 |
| V6 | Tail (C, Q] 中被增量覆盖的行，由 V4 的私有 `live` 去掉 | 与 index 的规则相同 |
| V7 | 增量为空时，实时可见的计划与已索引可见的计划相同，不读取额外的 PK 列 | 没有新写入时，实时可见没有额外开销 |
| V8 | 增量中的 schema 记录与 ReadView 的 schema 不同时，查询返回错误 | 与 index 的规则相同（`src/engine/index/snapshot.rs:402`） |
| V9 | 实时可见且增量不为空时，base 的行数统计只能作为上界提供给 DataFusion | F9 |
| V10 | 实时可见的 PK 查询先查增量，再按第 5 部分的顺序查找 | 增量中的版本最新 |

两个模式都满足 1.3 的不重叠条件：增量中出现的 PK，在 base 和 Tail (C, Q] 中都被去掉。所以三部分合并时不需要再去重。

以下优化在 4.3.3 中决定：

- 增量很小时，用 exact PK directory 查找增量 PK 在 base 中的位置，代替 V5 的 PK 列检查：不采用。
- 用 zonemap 中 PK 字段的范围跳过不可能包含增量 PK 的文件：采用，只用于 PK 列读取。

### 3.4 获取 ReadView

1. 查询入口检查表的状态（DROP、Close、active）。
2. 查询进入内存准入队列（7.3）。排队期间，查询不持有 ReadView。
3. 查询到达队头后，查询入口在 publication 锁内复制已发布的 ReadView。实时可见同时固定 (Q, I]。
4. 查询入口附加 `ReaderLease`，然后释放锁。
5. 查询入口按这个 ReadView 计算内存授予，并预留内存。预留成功时，查询离开队列。预留失败时，查询入口释放 ReadView，查询留在队头；下次有内存释放时，从步骤 3 重新开始。
6. 实时可见在读线程池中解析增量（V4）。解析失败时，查询在执行前返回错误。

步骤 1–5 只使用本地内存状态，不访问 S3（R2a）。步骤 6 也只使用内存。排队期间不持有 ReadView，所以等待不会留住旧版本，也不会反压写入（3.5）。增量解析产生的私有结构计入查询类内存，详细规则在 7.5。

恢复完成之前，表不是 active，查询被拒绝（R9）。恢复之后，Q 等于 C，I 等于 WAL 重放的终点。已索引可见在 index 追上之前只能看到 C。实时可见立即看到 I，但前几个查询要解析很大的增量（最大到 `write.retained_bytes`）。

### 3.5 快照的保留和释放

| ReadView 持有的对象 | 保护的内容 | 需求 |
| --- | --- | --- |
| `DirectorySnapshot` 和 GC 保护根 | manifest 引用的 S3 对象不被 GC 删除 | R4 |
| `IndexSnapshot`（实时可见另外持有私有副本） | (C, Q] 的 `primary`、`live` 和 `overlay` | R8 |
| `RunPin` | (C, Q] 的原始记录；实时可见是 (C, I]。checkpoint 的 trim 不撤销它 | R8 |
| `ReaderLease` | 读者计数。DROP 和 Close 等待计数变为 0 | R8a |

规则：

- checkpoint 安装、compaction 和 GC 发布新的 ReadView。它们不修改已有的 ReadView。
- 结果流（`RecordCursor`）持有 ReadView。结果流结束、失败、被取消或被释放后，KivoDB 不再调度新的读取。
- 已接受的任务和 I/O 持有 ReadView、对象保护和资源租约，直到它们实际结束。最后一个持有者结束后，ReadView 被释放。Close 等待这些持有者结束。原因：释放结果流不会停止 Vortex 已经开始的读取和任务。10.1 第 2 项中，释放结果流时还有 4 个读取未完成，之后又产生了新的读取请求。
- 大结构的释放在 blocking 线程上执行，不在 async 线程上执行。现有 index 代码已经这样做。
- 长查询保留的原始记录计入 `retained_view_bytes`。backlog 启用时，这些字节反压写入。

### 3.6 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| ClickHouse `ReplacingMergeTree` 和 `FINAL` | 后台合并之前，同一个排序 key 可能有多行。`FINAL` 在查询时按 key 合并，只保留最新的版本 | 实时可见对增量采用相同的按 key 处理，但范围只有 (Q, I]。已经索引的部分仍然在写入时去重 |

### 3.7 已更新的规则

实时可见与下面两条原有规则冲突。2026 年 10 月 31 日，两条规则已经按本部分修改。

| 原规则 | 位置 | 冲突 | 修改后的规则 |
| --- | --- | --- | --- |
| "Queries pin a coherent ReadView at Q. Data in (Q, I] cannot participate in candidates or hide base rows. Reads requiring a returned revision first await queryability." | `AGENTS.md` "Correctness contracts" | 实时可见让 (Q, I] 的数据进入结果，并隐藏 base 行 | 已索引可见遵守原规则。实时可见从同一次 publication 捕获中固定 Q 处的 ReadView 和 (Q, I] 的增量，在内存中解析增量，并按 PK 替换旧行（V3–V6） |
| R9 的第二句："查询不会看到 (Q, I] 中的数据" | `kivodb-read-path-reliability-requirements.md` 3.5 | 实时可见在恢复后看到 (Q, I] | 已索引可见的查询不会看到 (Q, I]；实时可见的查询看到截至 I 的数据 |

### 3.8 设计前要核对的事实

| 事项 | 影响 |
| --- | --- |
| `build_mode` 有 revision 数、输入字节和 CPU 的预算，达到预算时提前结束。增量解析必须覆盖整个 (Q, I]，需要确定怎样复用它 | V4 |
| 增量解析的内存怎样计入查询类内存，与 `index_workspace_bytes` 是什么关系 | V4；已在 7.5 决定 |
| KivoDB 的 Vortex 数据源怎样在 projection 之外增加 PK 列并做检查，并且保证 LIMIT 和 partition 划分不漏掉检查 | V5、第 4 部分 |
| Close 等待读者计数的位置。代码中只确认了 DROP 的退役等待 | R8a |

## 4 Scan 和剪枝

覆盖的需求：G1、G2、G4。本部分包括 4.1 Dynamic 路径列、4.2 文件剪枝、4.3 base、Tail 和增量的合并，以及 4.4 统计信息。

### 4.1 Dynamic 路径列（shredding）

本节解决 2.2 的 F2：查询只访问一个 Dynamic 路径时，unshredded 存储要读取并解码每行的整个值，也不能按路径剪枝文件。

术语：

- unshredded：每行的 Dynamic 值是一段自描述的 Variant 二进制，字段名和类型都在这段二进制中。对 Dynamic 内部的路径，这相当于行存。
- shredded：选中的路径存成有类型的列，所有行共用这一列；其余的值留在剩余的 Variant 二进制中。对 Dynamic 内部的路径，这相当于列存。
- 两种形式的逻辑值相同。SQL 结果与物理形式无关（2.8）。

#### 4.1.1 现状

| 事实 | 来源 |
| --- | --- |
| 数据文件和 checkpoint 文件把 Dynamic 存成 Vortex 普通 struct（`metadata`、`value` 两个 Binary 列）。Arrow 的 Variant 扩展类型只保存在固定的 schema 中，读回时由 KivoDB 加上 | `src/engine/storage/variant.rs:15-47`；commit `e286f74` |
| Vortex 写文件时只把 struct 和 list 拆成独立的列，其他类型作为一个叶子。Vortex 的 Variant 类型即使带有 `typed_value`，也不会拆成独立的列，没有按路径的 zone map | `vortex-layout-0.90.0/src/layouts/table.rs:293-313`；临时测试 |
| Vortex 0.90 的 Variant 类型超过一个行块（8192 行）就不能导出成 Arrow。这是改用普通 struct 的原因 | `vortex-parquet-variant-0.90.0/src/arrow.rs:124-141` |
| Vortex 不为可为 NULL 的 struct 之下的列写 zone map。原因：这些列按未遮罩的值写入，统计会包括 struct 为 NULL 的行。Dynamic 字段可为 NULL 时，它的 Vortex struct 也可为 NULL，所以 `metadata`、`value` 和拆出的路径列都没有 zone map。arrow-rs 的 shredded 输出中，对象层的 `typed_value` 本身也可为 NULL | `vortex-layout-0.90.0/src/layouts/zoned/writer.rs:112-121`；`src/engine/storage/dynamic.rs:110-114`；10.1 第 4 项 |
| zonemap 统计 struct 的子字段时，把父层为 NULL 的行计为 NULL，不使用未遮罩的值。所以跨文件剪枝不受上一条影响 | `src/engine/checkpoint/analytics/metadata.rs:51-57` |
| arrow-rs 59.3 提供 `shred_variant`、`unshred_variant` 和能识别 shredded 形式的 `variant_get`。`parquet-variant-compute` 现在只是间接依赖 | `parquet-variant-compute-59.3.0/src/shred_variant.rs:70`、`unshred_variant.rs:60`、`variant_get.rs:431` |
| zonemap 的统计 schema 由表定义决定，每张表一个固定 schema。Dynamic 字段没有统计 | `src/engine/checkpoint/analytics/metadata.rs:444-482`、`src/engine/format/zonemap/mod.rs:36-42` |

#### 4.1.2 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| S1 | 物理格式采用 Parquet Variant shredding 规范：`metadata`、`value`、`typed_value`。Vortex 文件把它存成普通 struct，`typed_value` 中的每个路径是 struct 的子列 | 规范已经规定了无损重建的规则。arrow-rs 已经实现拆分、还原和路径读取。Vortex 把 struct 子列拆成独立的列（4.1.1）。Spark、DuckDB、Snowflake 和 Iceberg 都能读这种格式 |
| S2 | 每个数据文件单独决定拆出哪些路径。写文件的 checkpoint 和 compaction 做这个决定。不同文件拆出的路径可以不同 | 规范允许不同文件的 shredding schema 冲突。写文件时整批数据已经在手上，所以按整批数据统计，不抽样 |
| S3 | WAL 和内存 Tail 保持 unshredded。Put 不做 shredding | shredding 的代价只在后台写文件时产生，不增加写入延迟。Tail 的大小由 R 限制 |
| S4 | 一个路径要拆出，必须满足两个条件：它在文件中出现的行数比例达到阈值；文件拆出的字段总数不超过上限。阈值和上限是配置 | 低频路径拆出后几乎全是 NULL，只增加列数和 footer，不减少读取量。默认值由真实数据的分布决定（4.1.6） |
| S5 | 一个路径只拆一种类型：这个路径在文件中出现最多的类型。其他类型的值写入这个路径的 `value` | 这是规范的类型不符规则。KivoDB 不实现 ClickHouse 的多类型列：那需要自己定义格式、拆分和还原，ClickHouse 的对应 C++ 代码约 2 万行，而且结果和 Arrow、Parquet 都不兼容 |
| S6 | 对象字段递归拆分，深度有上限。数组不拆分，整体留在 `value` | 数组的拆分增加 LIST 层级。S1–S3 的过滤和分组针对对象字段。以后需要时再扩展 |
| S7 | 每行保留自己的字段名字典。KivoDB 不建立文件级字典。Vortex 的编码去掉重复的 `metadata` | 字段集合和字段插入顺序都相同的行生成相同的 `metadata` 字节（`src/engine/storage/dynamic.rs:82-91` 每行使用一个新的 `VariantBuilder`）；插入顺序不同时，字节不同。同构数据中，Vortex 把 `metadata` 列编码成常量（临时测试：8192 行 9 字节），字段名只存一次。字段集合有 4–1000 种时，Vortex 用 dict 编码 `metadata`（10.1 第 5 项）。编码由 Vortex 按数据选择，KivoDB 不依赖固定的编码。文件级字典要在写入时按新编号重写每行的 `value`；导出成 Arrow 时，每行都会带上整个文件的字典，内存随字典大小乘以行数增长 |
| S8 | KivoDB 复用 arrow-rs 的 `shred_variant`、`unshred_variant` 和 `variant_get`。把 `parquet-variant-compute` 改为直接依赖，需要单独批准 | 复用已经实现的规范代码，KivoDB 只写选路径、写入、统计和读取组合 |
| S9 | Vortex 中，Dynamic 的 struct 和每个对象层的 `typed_value` struct 都存成不可为 NULL。父层的 NULL 下推到子列。每个对象层增加一个不可为 NULL 的 Boolean 列 `object_present`，保存这一层 `typed_value` 原来的 validity：路径缺失时为 false，对象存在时（包括空对象 `{}`）为 true。读回时，`metadata` 为空字节表示整个值是 SQL NULL；其他行先按 `object_present` 恢复每一层 `typed_value` 的 validity，再交给 `unshred_variant`。读一个对象层的子列时，也读这一层的 `object_present`。这个映射和 `storage_schema` 放在同一处（`src/engine/storage/variant.rs`） | Vortex 不为可为 NULL 的 struct 之下的列写 zone map（4.1.1）。不下推时，拆出的路径在文件内不能按块剪枝。只用 `metadata` 和 `value` 推导 validity 会丢信息：路径缺失和空对象 `{}` 下推后的物理数据相同（10.1 第 9 项）。`object_present` 单独保存这个区别。合法的 Variant `metadata` 至少有 1 个字节，所以空字节可以表示 SQL NULL。规范规定，`typed_value` 是对象时，不为 NULL 的 `value` 也必须是对象；这条约束只用于校验，不能代替 `object_present`。代价：每行每个对象层 1 bit（压缩前）；单独判断整个值是否为 NULL 时，要读 `metadata` |

#### 4.1.3 统计和剪枝

| 规则 | 原因 |
| --- | --- |
| 文件内：S9 使 `typed_value` 的子列没有可为 NULL 的父层，Vortex 为它们建 zone map，按块剪枝。KivoDB 只在这个文件中该路径的 `value` 全部为 NULL 时，才把路径条件交给 Vortex 的过滤 | S1、S9。不下推时，这些子列没有 zone map（10.1 第 4 项）。下推后，`metadata`、`value`、路径列和 `object_present` 都有 zone map（10.1 第 9 项）。统计的种类由类型和数据决定：字符串列的 min 和 max 有长度上限，全部为 NULL 的列只有 null 计数。有 zone map 不证明读取量减少，按块剪枝的收益没有测量 |
| 文件间：zonemap 为每个文件记录拆出路径的 min、max 和 null 计数。这些统计按路径为键保存，不使用表级的固定 schema。剪枝时通过 4.2 P4 的虚拟列使用它们 | 每个文件拆出的路径不同（S2）。Iceberg v3 用相同的方式保存 Variant 的上下界：一个 Variant 对象，键是规范化的 JSON path |
| 只有当这个路径的 `value` 在文件中全部为 NULL 时，统计才能用于剪枝 | 规范的规定。`value` 中有其他类型的值时，min 和 max 不描述这些值。Iceberg 也不为混合类型的路径写上下界 |
| 剪枝只用于与拆出类型相同的比较，以及 IS NULL 和 IS NOT NULL。类型不同的比较不剪枝 | 规范的规定。类型转换由查询引擎决定，剪枝不能替引擎做转换 |
| 路径统计的 null 计数是路径提取表达式（`variant_get`）结果为 SQL NULL 的行数，包括路径缺失、Variant null 和父层为 NULL 的行。统计缺失、条件不满足或无法证明时，返回未知值 | IS NULL 和 IS NOT NULL 的剪枝依据这个计数。只统计 `typed_value` 子列的物理 NULL，会漏掉路径缺失的行（10.1 第 7 项） |

#### 4.1.4 读取

base 扫描为每个文件分别决定读取方式：

| 查询 | 这个文件拆出了路径，类型相同 | 这个文件没有拆出路径 |
| --- | --- | --- |
| `variant_get(value, path, type)` | 只请求这个路径的 `typed_value` 子列和它所在层的子列。这个路径的 `value` 不全为 NULL 时，同时读它 | 读 `metadata` 和剩余的 `value`，用 `variant_get` 逐行解码 |
| 返回整个 `value` | 读全部子列，用 `unshred_variant` 还原成 unshredded 形式 | 读 `metadata` 和 `value` |

规则：

- 扫描的输出 schema 对所有文件相同。整值输出是 unshredded Variant；路径提取输出 `variant_get` 的结果类型。每个文件的扫描任务可以有不同的物理 schema：任务在内部投影，并用 Arrow 计算统一成输出 schema（4.3 M4；第 7 部分 K2；10.1 第 6 项）。各文件的 shredding schema 不出现在表的 schema 中。
- 投影决定请求哪些 segment，但不保证物理读取不越过其他列：打开文件时的 footer 预读和 range 合并可能读入相邻的 segment（10.1 第 3 项）。影响在 10.2 中测量。
- 表提供者在计划时收集路径集合（2.8），base 扫描把它变成每个文件的子列 projection。
- 读取未拆出的路径仍然要逐行解码。这是 Parquet 方式的已知代价，Vortex 的编码不能减少它。

#### 4.1.5 与其他产品的差异

| 系统 | 做法 | KivoDB |
| --- | --- | --- |
| Spark（写 Parquet） | 按文件，从开头的若干行推断。丢弃出现在不到 10% 的行中的字段，最多 300 个字段。类型不一致的字段不拆分 | 用整批数据统计。类型不一致时拆出主导类型，其他值进入 `value` |
| ClickHouse JSON | 按 part，最多 1024 个路径。一个路径的每种类型各存一列（最多 32 种）。shared data 有 bucket 和 advanced 布局，用来加快从剩余区域读单个路径 | 不实现多类型列。剩余区域是每行一个 Variant |
| DuckDB 2.0 | 按 row group 自动拆分，行数达到 30,000 才拆分 | 按文件拆分 |
| LanceDB | 不拆分，每行一个 JSONB。按单个路径建标量索引 | 路径索引不在本节 |

#### 4.1.6 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| S4 的阈值、字段上限和 S6 的深度上限的默认值 | 需要真实数据的分布 |
| 文件写入准入中 shredding 的资源声明：拆分的 scratch 和输出 | `docs/index-flat-write-bound.md` 现在没有这一项 |
| compaction 合并多个文件时，按合并后的整批数据重新选路径 | S2 |
| zonemap 路径统计的编码和大小上限 | 4.1.3 |
| arrow-rs 对 KivoDB 允许的标量类型（decimal、微秒和纳秒 timestamp）的拆分支持 | `docs/write-path-design.md` 中的允许类型 |

### 4.2 文件剪枝

本节规定 base 扫描在读文件之前怎样跳过不可能有结果的文件。每跳过一个文件，就少一次或几次 S3 读取。

#### 4.2.1 现状

| 事实 | 来源 |
| --- | --- |
| zonemap 每行描述一个文件：数据文件描述、`sparse`、`pk_covered`、每个 bloom key 一个 bloom 对象引用，以及表定义决定的 `min_*`、`max_*`、`nulls_*` | `src/engine/format/zonemap/mod.rs:24-28`、`:60-71` |
| `Directory::range` 按 cluster key 的范围选文件：先比较 shard 的范围，再比较 shard 内按 `cluster_min` 排序的行。生产代码没有调用它 | `src/engine/format/zonemap/mod.rs:427` |
| `min_*`、`max_*`、`nulls_*` 和 bloom 已经在写入时生成，生产代码没有读取它们 | `src/engine/checkpoint/analytics/metadata.rs:444-482` |
| bloom 的内容是单独的对象（fastbloom，格式标记 `KIVOBL01`）。zonemap 中只有它的 `ObjectRef` | `src/engine/checkpoint/analytics/metadata.rs:190-220`、`src/engine/format/zonemap/mod.rs:65-66` |
| cluster key 由用户声明，不一定以时间列开头 | `src/common/schema/layout.rs:14` |

#### 4.2.2 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| P1 | zonemap 也按 cluster key 以外的列剪枝。剪枝使用每个文件的 min、max、null 计数和 bloom | 统计已经在写入时生成，读取它们不增加写入代价。zonemap 常驻内存，剪枝只花计划时的 CPU。只按 cluster key 剪枝时，按其他列过滤的查询要打开 cluster 范围内的每个文件 |
| P2 | 剪枝分三步：(1) `Directory::range` 按 cluster key 缩小候选文件；(2) `PruningPredicate` 用 min、max 和 null 计数过滤；(3) 只为剩下的文件读取 bloom，再用 `PruningPredicate` 的值集合接口过滤 | `PruningStatistics::contained` 是同步接口，bloom 的内容是远端对象。先用常驻内存的统计缩小候选，bloom 的读取次数最少 |
| P3 | KivoDB 实现 DataFusion 的 `PruningStatistics`，从 zonemap 提供统计。KivoDB 不自己实现剪枝表达式 | DataFusion 已经支持 AND、OR、NOT、IN、IS NULL 和类型转换，并对所有候选文件向量化计算 |
| P4 | 建立剪枝谓词之前，KivoDB 把 `variant_get(value, path, type)` 条件改写成虚拟列。虚拟列的统计来自 4.1.3 的路径统计 | `PruningStatistics` 只按列名查统计，`variant_get` 不是列 |
| P5 | bloom 对象进入缓存（6.3） | 否则每个查询都要为每个候选文件读一次 bloom |

规则：

- 剪枝只能去掉不可能有结果的文件。统计缺失、不能证明或不满足 4.1.3 的条件时，`PruningStatistics` 返回未知值，DataFusion 保留这个文件。剪错文件会漏掉结果，属于正确性错误。
- 剪枝之后，DataFusion 仍然对读出的行执行完整的过滤条件。剪枝不改变查询结果。
- 查询按固定目录的行顺序读取文件 ID、行数和统计列。Bloom 读取只解码该列对应的对象引用。查询在最后一次剪枝之后才为候选文件构建完整描述符。

#### 4.2.3 验证结果

临时测试（2026 年 11 月 1 日）核对剪枝的正确性和能力：DataFusion 55.2，Arrow 59.3。统计列按 `statistics_schema` 的命名和类型构造，每个文件 256 行。两种数据分布：按时间分布（每个文件覆盖一段连续的时间，相当于 checkpoint 刚写出的文件）和打乱分布（相当于 compaction 按 cluster key 重排之后的文件）。

| 查询条件 | 按时间分布 | 打乱分布 |
| --- | --- | --- |
| `ts` 范围（总时间的 1%） | 只剩有结果的文件（剪掉 99%） | 没有剪枝 |
| 每个文件都含有的字符串等值 | 没有剪枝，结果正确 | 没有剪枝 |
| `IN`（bloom 的替代品） | 只剩有结果的文件 | 只剩有结果的文件 |
| `IS NULL` | 剪掉 90% | 剪掉 90% |

- 30 个场景中，没有一个有结果的文件被剪掉。
- 验证边界：统计数据由测试构造，没有通过 `zonemap::Shard::build` 生成；bloom 用精确的集合代替，不是 fastbloom。
- P4 的改写在 10.1 第 7 项中核对：10 类条件（比较、`BETWEEN`、`IN`、IS NULL、IS NOT NULL、类型不同，以及 AND、OR、NOT 组合）中，没有一个有结果的文件被剪掉；统计有效的文件确实被剪掉；未拆出路径、`value` 不全为 NULL 和类型不同的文件全部保留。

#### 4.2.4 风险

| 风险 | 触发条件 | 后果 | 处理 |
| --- | --- | --- | --- |
| compaction 打乱非 cluster key 列的分布 | compaction 按 cluster key 合并重排文件，cluster key 不以时间开头 | 每个文件的时间范围变宽，按时间剪枝失效。4.2.3 中，按时间分布剪掉 99%，打乱后剪掉 0% | 实现阶段用真实的 compaction 输出测量（10.2）。结果影响 compaction 策略和 cluster key 的建议 |
| bloom 读取增加计划时间 | 候选文件多，bloom 不在缓存中 | 计划时间增加 | P2 的顺序；P5 的缓存；详细设计限制一次计划读取的 bloom 数量 |
| 可为 NULL 的嵌套 Struct 列，子列没有文件内 zone map | 业务列是可为 NULL 的 Struct（4.1.1） | 按子字段过滤时，文件内不能按块剪枝。跨文件剪枝不受影响 | 这种列的 NULL 不能从子列推导，S9 的方法不适用。详细设计决定：接受这个限制、单独保存 validity 列，或者等 Vortex 支持（`zoned/writer.rs` 中有对应的 TODO） |

#### 4.2.5 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| `PruningStatistics` 中列名到字段 ID 的映射，包括 Struct 子字段 | `statistics_schema` 的命名规则 |
| bloom 读取的并发、预算和取消 | 并发、预算和取消已在 7.5 决定；S3 故障处理已在第 8 部分 E9 决定 |
| 虚拟列的命名和类型，以及它和 4.1.3 路径统计的对应 | P4 |
| 使用 `PruningPredicateBuilder`。DataFusion 55 中 `PruningPredicate::try_new` 已经废弃 | `datafusion-pruning-55.2.0/src/pruning_predicate.rs:598` |

### 4.3 base、Tail 和增量的合并

本节规定扫描怎样把三部分组成一个可见关系。三部分是：base（C 处的文件）、Tail（(C, Q] 的内存数据）和增量（(Q, I] 的原始记录，只在实时可见时存在）。

#### 4.3.1 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| M1 | KivoDB 不为三部分建立统一的数据结构。每部分保留自己的数据形式：base 是 Vortex 文件，Tail 是内存中的 Arrow 页，增量是查询开始时解析的私有结果 | 统一形式需要复制或转换数据。三部分已经各有读取路径 |
| M2 | 每部分用一个不可变的"可见行选择"表达哪些行可见。只有 ReadView 建立可见行选择。base 扫描、Tail 扫描、PK 路径和统计信息都使用它 | 可见性只有一种抽象、一个建立者。各消费者不能各自推导可见性 |
| M3 | 三部分直接拼接（UNION ALL），查询时不去重 | merge-on-write 保证三部分的可见行互不重叠（1.3、3.3） |
| M4 | 表提供者返回一个 KivoDB 扫描算子（第 7 部分 K2）。它的任务是：base 文件的行范围，任务之下是注入这个文件可见行选择的 KivoDB 可见性数据源；Tail 页组；增量。增量任务只在实时可见且增量不为空时存在 | v2 把行选择固定为全部行，`MultiLayoutDataSource` 把同一个行选择交给所有文件（1.5）。每个文件一个可见性数据源已通过 SQL 对照（10.1 第 1 项）。任务之间没有重复，可以并行执行。原来的"每个文件一个 v2 子计划加 `UnionExec`"并发数等于文件数，没有上限，被 K2 代替 |
| M5 | 实时可见且增量不为空时，base 扫描先读候选文件的 PK 列，找出被增量覆盖的行，把这些行号并入这个文件的可见行选择，再执行正式扫描（V5）。PK 范围与增量不相交的文件跳过这一步（4.3.3） | 被覆盖的行和被删除的行使用同一种机制（M2），在 projection、filter 和 LIMIT 之前被去掉，不会被用户表达式求值。不采用"把 PK 条件和用户 filter 用 AND 合并"：Vortex 会重排 AND 的各项，被覆盖的行可能先被用户表达式求值。例如 `CAST` 失败时，查询会因为不可见的行报错（10.1 第 1 项） |

各部分的可见行选择：

| 部分 | 可见行选择 | 被覆盖的行由谁去掉 |
| --- | --- | --- |
| base | 文件行号集合：去掉持久的 deletion selection 和 `FileOverlay`。实时可见时，另外去掉被增量覆盖的行号（M5） | Q 发布时，index 写入 `FileOverlay`；checkpoint 把它合并进 deletion selection |
| Tail | `live` bitmap | index 在 `live` 中清除被覆盖的行 |
| 增量 | 每个 PK 的最新 Put（V4）；它覆盖的 Tail 行由私有的 `live` 去掉（V6） | 查询开始时自己解析 |

#### 4.3.2 Tail 只过滤，不剪枝

| 规则 | 原因 |
| --- | --- |
| Tail 扫描不维护统计，不剪枝。过滤条件由 DataFusion 的 filter 算子执行，或者在扫描 Arrow 页时下推 | 剪枝的作用是不读文件，节省 I/O。Tail 在内存中，没有 I/O 可省。Tail 不超过 R（`write.retained_bytes`）。为每个内存页维护统计，会增加写入路径的工作 |

本文中的"剪枝"只指跳过文件（4.2）。

#### 4.3.3 3.3 留下的两项优化

| 优化 | 决定 | 原因 |
| --- | --- | --- |
| 增量很小时，用 exact PK directory 查找增量 PK 在 base 中的位置，代替 M5 的 PK 列读取 | 不采用 | exact PK directory 只覆盖部分文件，未覆盖的文件仍要读 PK 列。查找还可能产生 I/O，不能放进只使用内存的 ReadView 获取（3.4）。M5 是基线。增量大小的影响在 10.2 中测量 |
| 用 zonemap 中 PK 字段的范围，跳过不可能包含增量 PK 的文件 | 采用，只用于 M5 的 PK 列读取 | 某个 PK 字段的 [min, max] 不包含任何增量 PK 在这个字段上的值时，这个文件没有被覆盖的行。统计缺失时照常读取。这个优化不跳过文件的普通扫描 |

#### 4.3.4 待定的事项

partition 数量、base 文件的组合方式和增量 PK 集合的内存记账已在第 7 部分决定（7.5）。增量 PK 集合的表示在详细设计中确定（7.6）。

### 4.4 统计信息

本节规定 KivoDB 交给 DataFusion 的行数和列统计。这不是采样问题：需要的计数都已经在内存中。问题是统计能否标记为精确值（Exact），因为 DataFusion 会直接用精确值回答查询。

#### 4.4.1 现状

| 事实 | 来源 |
| --- | --- |
| DataFusion 拿到 Exact 行数时，直接用它回答 `COUNT(*)`，不扫描数据。Exact 的 min、max 同样会直接回答 `MIN`、`MAX` | `datafusion-functions-aggregate-55.2.0/src/count.rs:403` |
| v2 把 Vortex 报告的文件行数作为 Exact 交给 DataFusion | `vortex-datafusion-0.90.0/src/v2/table.rs:152-157` |
| Vortex 的文件统计（min、max、sum、null 计数、NaN 计数）写在 footer 中，描述文件的物理行，包括后来被 deletion selection 隐藏的行 | `vortex-array-0.90.0/src/stats/mod.rs:38-44`；`docs/index-flat-write-bound.md` |
| zonemap 的 min、max 也来自物理行。zonemap 的 deletions 为每个文件记录 `row_count` 和 `cardinality` | `src/engine/format/zonemap/mod.rs:96-102` |
| v2 原样报告物理 Exact 行数时，DataFusion 对 `COUNT(*)` 返回物理行数（20,000，正确值是 19,944） | 10.1 第 1 项 |
| Iceberg v3 用相同的公式：数据文件的 `record_count` 减去删除向量的基数。规范规定每个数据文件最多一个删除向量，新的删除要合并旧的删除。v2 的 position delete 和 equality delete 存在时，规范要求读数据才能得到总行数。Spark 和 Flink 在有删除文件时不用元数据回答 `COUNT(*)`。Impala 对没有删除的文件使用 `record_count`，只扫描有删除的文件；它曾因两个阶段对删除文件的判断不同，得到两倍的 `COUNT(*)` | Iceberg 规范 `format/spec.md`；Iceberg PR 6622；IMPALA-12894 |

#### 4.4.2 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| T1 | KivoDB 根据 ReadView 的可见行选择计算统计（4.3 M2）。KivoDB 不转交 v2 或 Vortex 报告的统计 | v2 和 Vortex 的统计描述物理行，不描述可见关系 |
| T2 | 已索引可见的行数 = Σ（文件行数 − deletion selection 基数 − `FileOverlay` 行数）+ Tail 的 `live` 行数。所有计数都来自同一个 ReadView | 这些计数都在内存中，不需要扫描，也不需要采样（10.1 第 8 项）。直接相减要求 deletion selection 和 `FileOverlay` 不相交：index 只对 PK 当前存活的位置调用 `hide_base`；compaction remap 拒绝已删除的输出行（`src/engine/index/snapshot.rs:86-145`、`:147-255`）。Iceberg 在写入时把删除合并成一个集合，KivoDB 在 checkpoint 时合并，所以需要这个不变量。计数来自不同快照时，结果会出错（IMPALA-12894） |
| T3 | 只在三个条件同时满足时报告 Exact 行数：已索引可见，或者增量为空；查询没有过滤条件；各部分的计数都精确。其他情况报告 Inexact（上界）或 Absent | 实时可见且增量不为空时，增量会隐藏多少 base 行，不查找就无法知道（V9）。有过滤条件时，行数取决于选择率 |
| T4 | 列的 min、max 和 null 计数只报告为 Inexact | zonemap 和 Vortex 的统计包括已删除的行，只能作为边界 |
| T5 | Vortex 的文件统计只在 Vortex 扫描内部使用：读完 footer 后，可以用它跳过整个文件 | 物理行是可见行的超集，所以用它跳过文件是保守的，不会漏掉结果 |

T3 满足时，`COUNT(*)` 由 DataFusion 直接用元数据回答，不读任何文件。

## 5 PK 查询路径

覆盖的需求：G3（场景 S2）。

本部分规定条件给出完整 PK 时，查询怎样找到行：入口、查找顺序、可见性、取行，以及 compaction 之后未覆盖文件的处理。本部分也给出这条路径的成本。

### 5.1 现状

| 事实 | 位置 | 影响 |
| --- | --- | --- |
| G3：热缓存时不访问 S3；冷缓存时，往返次数最多按数据量的对数增长。计数器统计 S3 请求数和往返次数 | `kivodb-read-path-performance-requirements.md` G3 | 并行发出的请求只算一次往返；请求数单独统计 |
| exact PK directory 的一次查找最多读 4 个内存层（3 个 L0 和 1 个 T）和 1 个本地 SSD shard（mmap），不访问 S3。返回 `None` 只证明它覆盖的文件中没有这个 key | `docs/index-structure-decision.md` Decision 2–3；`src/engine/directory/bbtree/directory.rs:169-198` | 已覆盖文件的定位不需要 S3 |
| exact PK directory 只保存存活的条目。内存层用墓碑压住旧 shard 中的同一个 key。返回的位置落在已删除的行上时，现有 adapter 返回 `Corruption` | `src/engine/directory/bbtree/value.rs:87-88`；`src/engine/index/exact_source.rs:222-245` | 删除检查只是校验，可以和取行并行 |
| compaction 在 CAS 前已经构建包含新位置的 exact 候选目录，并上传 PK delta，需要时上传新 shard 和 snapshot。但输出文件写成未覆盖（`pk_covered = !physical_rewrite()`）。后续某一代发布时，exact PK directory 的 generation 等于上一代，才把上一代仍存活的文件标为已覆盖；这一代可以是 checkpoint，也可以是 compaction | `src/engine/write/checkpoint_build/freeze.rs:285`、`:594-600`；`src/engine/write/checkpoint_build/zonemap.rs:42-78` | 每次 compaction 之后都有一个窗口。代码中没有找到窗口长度或未覆盖文件数的上限 |
| 窗口内，exact PK directory 已经指向新位置，但未覆盖的文件仍按未覆盖文件处理。exact PK directory 返回的文件不在 manifest 中时，adapter 改用未覆盖文件的扫描结果 | `exact_source.rs:146-158` | 窗口内，每次 PK 查找都要处理全部未覆盖文件，这是多余的工作 |
| `PkFiles` 对每个未覆盖文件下载完整对象、解码 PK 列，不经过缓存。设计说明它是写路径的安全网，不是查询扫描 | `src/engine/index/pk_files.rs:119-175`；`docs/index-tree-contract.md:28-32` | 查询路径不能使用它 |
| compaction 生成本地的 relocation 记录（旧行号 → 输出文件和新行号，每条 24 字节），发布时用它重映射 `FileOverlay`。设计规定 compaction 在 manifest CAS 之前发布完整的远端 PK relocation | `src/engine/checkpoint/compaction/mapping.rs`；`src/engine/write/publication/analytics.rs:296-340`；`docs/index-persistence-format.md:143-146` | 方案 A 需要的数据在发布时已经存在（10.1 第 13 项） |
| cluster tuple 可以以非 PK 列开头 | `src/catalog/layout.rs:179-184` | zonemap 的 cluster 范围一般不能按 PK 剪枝；只有 PK bloom 可以 |
| 读路径还没有公开的查询 API。D3 只确定了 `$1` 的语法 | 2.3 | 入口由本部分决定 |

### 5.2 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| L1 | 只有 SQL 一个入口。条件给出完整 PK 时，表提供者返回 KivoDB PK 查找算子，不返回扫描算子（K2）。完整 PK 指：每个 PK 列都是等于常量或参数（`$1`），或者是完整 key 的 IN 列表。其他条件走扫描 | 结果的语义只有一份。计划开销在 10.2 中测量 |
| L2 | 每个 key 按顺序查找：增量（只在实时可见模式下）→ Tail `primary` → exact PK directory → 未覆盖的文件。第一个命中的版本胜出；Delete 版本和墓碑表示这个 key 不存在。版本胜出规则复用 V4 的实现 | 越新的层越先查。胜出规则只有一份实现 |
| L3 | PK 路径的结果也经过可见行选择（M2）：base 位置不能在 `FileOverlay` 中，也不能在 deletion selection 中 | PK 路径和扫描的结果一致 |
| L4 | 取行：base 行用 Vortex 读取行范围 `[ordinal, ordinal+1)`，只读查询投影的列，经过 footer 缓存和 segment 缓存；Tail 行和增量行从内存读取。有多个 key 时按文件分组，每个文件一个任务，任务数不超过 T_q。deletion 页和数据 segment 并行读取 | 冷缓存时，往返次数是常数：footer 一次，segment 一次。热缓存时不访问 S3 |
| L5 | 增量和 Tail 中都没有这个 key，exact PK directory 返回 `None`，而且没有未覆盖的文件时，才判定不存在，不需要 S3。有未覆盖的文件时，必须查完这些文件才能判定不存在 | 错误和未覆盖的文件不能变成不存在的结果（`docs/index-tree-contract.md`） |
| L6 | compaction 在 CAS 前构建包含新位置的 exact 候选目录，并上传 PK delta 或 snapshot（现有代码）。输出文件在同一代标为已覆盖，不留下未覆盖窗口（方案 A）。CAS 后，先完成本地 exact 安装，再发布新 ReadView；本地安装失败时不发布。5.3 规定细节 | 新数据和它的索引在同一次发布中一起可见。窗口内的查找成本随未覆盖文件数线性增长，不满足 G3。新位置在 CAS 前已经持久化，所以同代确认不增加构建工作（10.1 第 13 项） |
| L7 | PK 路径的取消、错误和 S3 故障处理沿用 K5 和第 8 部分 | 不另定规则 |

L1 同时识别单列 IN 和优化器改写的 OR。OR 的每个分支都必须提供完整主键。多个分支可以分别给出复合主键各列的相等条件。查询按编码后的键去重，并保留原始过滤条件。某个分支不能限定主键时，该 OR 不能单独限定候选键。

### 5.3 未覆盖文件（L6）

| 方案 | 做法 | 地位 |
| --- | --- | --- |
| A | 复用现有的 exact 构建：内存层预算允许时生成本代的 L0 层，否则重写 shard。输出文件在同一代标为已覆盖。compaction 的文件重写、relocation 的生成和 exact 的构建都不变，只改覆盖的确认时机 | 决定 |
| 转换表 | 查找时把 exact PK directory 返回的旧位置翻译成新位置 | 不采用。`EXACT_L0_BATCH_ENTRIES`（32,768）只是构建时每批的条目数，不是层的容量上限；内存层放不下时，现有代码重写 shard。远端 PK delta 只保存新位置，不能当作转换表 |
| B | 窗口内，查询并行读取每个未覆盖文件的 PK 列 segment，读取经过缓存；有 PK bloom 时先剪枝。往返次数仍是常数，S3 请求数随未覆盖文件数线性增长 | 只作为 A 实现之前的基线 |
| C | 沿用 `PkFiles` 的整对象读取：每个文件最多读 64 MiB，不经过缓存 | 不采用 |

方案 A 也要覆盖 compaction 进行期间写入的行，现有代码已经处理。已进入 base 的写入按旧位置和版本戳校验，捕获后新删除的行（`D_new`）跳过 relocation（`src/engine/write/checkpoint_build/freeze.rs:594-597`）。仍在 Tail (C, Q] 中的写入，由 `remap_overlay` 重映射 `FileOverlay`。两部分随同一个 ReadView 安装。

### 5.4 成本

记号：

| 记号 | 含义 | 上限或来源 |
| --- | --- | --- |
| k | 一个查询要查的 key 数 | 点查时 k = 1 |
| m | 增量 (Q, I] 中的 mutation 数 | 原始记录总字节不超过 `write.retained_bytes`（默认 512 MiB） |
| n_T | Tail (C, Q] 的 `primary` 条目数 | 由 checkpoint 的间隔决定 |
| n_i | exact PK directory 第 i 个 L0 层的条目数 | 由这一代的变更数决定，受内存层预算约束 |
| n_t | exact PK directory 的 T 层条目数 | 受内存层预算约束（默认 512 MB） |
| S | shard 数 | 每个 shard 最多 1,000,000 个条目（`EXACT_SHARD_ENTRIES`） |
| B | bbtree 节点的扇出 | 默认叶子页 1024 字节，内部页 512 字节 |

每个 key 的查找：

| 步骤 | 结构 | 复杂度 | 依据 |
| --- | --- | --- | --- |
| 1. 增量和 Tail | V4 得到的私有 `primary` 同时包含 Tail 和增量（imbl `OrdMap`，持久化 B 树）。已索引可见时，直接查已发布的 `primary` | O(log(n_T + m)) | `src/engine/index/snapshot.rs:8`、`:55` |
| 2. exact PK directory 的内存层 | 最多 3 个 L0 层和 1 个 T 层，都是 bbtree map | Σ O(log_B n_i)（最多 3 项）+ O(log_B n_t) | `directory.rs:169-180`；`src/engine/directory/bbtree/layer.rs:67`、`:176` |
| 3. 选 shard | 按 shard 下界做 `partition_point` | O(log S) | `directory.rs:184-186` |
| 4. 查 shard | mmap 读取 bbtree，每次批量查 8 个 key（`get_many`） | O(log_B 10⁶)。按默认节点大小估计，树高约 5 层（估计，没有测量）。热时在 OS page cache 中，冷时触发本地 SSD 的 page fault，不访问 S3 | `src/engine/directory/bbtree/shard.rs:242-290` |
| 5. 文件身份 | zonemap 的 `HashMap<FileID, FilePosition>` | O(1) | `docs/index-persistence-format.md:134` |
| 6. `FileOverlay` | 按 `FileKey` 查 `OrdMap`，再查这个文件的行选择 | O(log F)，F 是有 overlay 的文件数 | `snapshot.rs:57` |
| 7. deletion selection 和 Tail 的 `live` | 页内 bitmap | O(1)。deletion 页不在缓存中时要从 S3 读取 | `src/engine/index/live.rs:57` |

exact PK directory 分层的原因：每个 generation 只构建一个小的 L0 层，不重写 shard；L0 满 3 层时合并进 T；内存层超出预算或恢复下载量将超过 1 GiB 时，才合并进 shard。这是用读放大换写放大。层数有固定上限，所以查找仍然是 O(log n)。保持 4 个内存层的合并策略在 S5 验证（`docs/index-structure-decision.md`）。

实时可见的增量解析（V4）：

| 项 | 内容 |
| --- | --- |
| 做什么 | 复制已发布的 `IndexSnapshot` 的根，逐条重放 (Q, I] 的 mutation：绑定 Arrow payload，从每个 Put 行编码 PK 和表声明的其他 key，在 `primary` 中替换旧版本，在 `live` 中更新存活 bitmap。跳过 `resolve_base` |
| CPU | O(m log(n_T + m))，加上逐行编码 key。成本正比于 mutation 数和 key 列的字节数，不正比于行的总字节数：解析不读取其他列 |
| 反序列化 | 正常运行时没有。增量中的 `RawRecord` 在内存中持有 Arrow `RecordBatch`。只有恢复时才从 WAL 字节解码 |
| 内存 | O(m)，计入这个查询的 K9 授予（7.5） |
| 发生的时机 | 每个实时可见的查询一次，在查找第一个 key 之前 |
| 与 index 的关系 | index 推进 Q 时对同一批记录做同样的工作，一批一次，结果共享。实时可见把这份工作提前到每个查询里各做一份 |

总成本：

| 模式 | 内存查找 | 说明 |
| --- | --- | --- |
| 已索引可见 | O(k log n) | 每一层都有上限 |
| 实时可见 | O(m log n + k log n) | 点查时 m ≫ k，成本由增量解析决定。平时 Q 只落后 I 不到 1 秒（3.1），m 小。index 停止推进（F8）或刚重启时（3.4），m 可以增长到 `write.retained_bytes` 对应的 mutation 数。10.2 中"增量大小与解析时间"按 mutation 数衡量增量大小 |

取行的 I/O：冷缓存时往返次数是常数（L4）。从 Vortex 文件取一行要读入并解码的范围没有核对。

### 5.5 不做的事项

| 事项 | 决定 | 原因 |
| --- | --- | --- |
| exact PK directory 各层并行查找 | 不做 | 并行是正确的：视图不可变，按层的优先级合并，墓碑也算命中，结果与执行顺序无关。但一次内存层查找只需要几十到几百纳秒，派发到别的线程再汇合要微秒级；并行还会失去"在新层命中就提前结束"。并行放在 key 之间：按 shard 分组，`get_many` 每次批量查 8 个 key（`directory.rs:169-198`），key 更多时按 T_q 分给多个任务（L4） |
| 绕过 SQL 的 `get` API | 先不做 | 10.2 测出 DataFusion 的计划开销太大时再决定 |

### 5.6 业界做法

| 类别 | 产品 | 做法 | kivodb 的取舍 |
| --- | --- | --- | --- |
| 索引放在每个数据文件里 | ClickHouse、Kudu | ClickHouse 每个 part 有自己的稀疏主键索引（默认每 8192 行一个条目），合并时新 part 的主键索引随之合并。Kudu 每个 DiskRowSet 有 key 的 bloom 和 min/max | compaction 没有窗口，但查找要检查每个范围或 bloom 匹配的文件，成本随文件数增长。kivodb 已排除（`docs/index-structure-decision.md` Alternative C）。采用它的原则：新数据和它的索引一起可见 |
| 全局索引指向粗粒度的稳定位置 | Paimon（动态 bucket） | 本地 RocksDB 保存 key → 分区和 bucket。compaction 只在 bucket 内移动行，不改变索引 | 定位到 bucket 后还要在 bucket 内查找。kivodb 定位到行 |
| 全局索引指向精确的行位置 | Lance、Doris | Lance 默认在 compaction 时重映射所有索引，避免查询退化；可选的 Fragment Reuse Index 推迟重映射，加载索引时翻译旧行地址，版本越多加载越慢，需要定期清理。Doris merge-on-write 在 compaction 完成时用 rowid 转换表更新 delete bitmap，再替换输入 | L6 采用同一步重映射，不采用转换表。Doris 的问题（compaction 期间新写入的 delete bitmap 没有重新计算，PR #63167）说明并发写入必须进入重映射（5.3） |

### 5.7 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| 识别完整 PK 条件的规则；PK 查找算子的接口 | L1 |
| 多个 key 时的分组和任务划分 | L4 |
| 同代确认对应的持久化合同修改（`docs/index-persistence-format.md:143-146` 现在规定由下一代确认覆盖），以及同代确认的故障测试 | L6；10.1 第 13 项 |
| 方案 B 的读取方式：PK 列 segment 的读取和 bloom 剪枝 | 5.3 |

## 6 缓存

覆盖的需求：G5、R3。

### 6.1 决定

| 决定 | 原因 |
| --- | --- |
| 缓存的粒度是 Vortex segment，键是文件身份加 `SegmentId` | 每个 segment 有自己的 CRC32C，可以单独校验，不需要第二个对象（`docs/index-persistence-format.md` §10）。窄投影只读取需要的 segment |
| 缓存不需要失效协议 | data 对象不可变。`ObjectRef` 包括 `key`、`version`、`length` 和 `sha256`，同一个键永远对应同一份字节。compaction 产生新的文件身份；旧身份的条目不再被访问，由淘汰算法清除 |
| 缓存对 DataFusion 透明 | 缓存位于 Vortex 的 `SegmentSource` 链中，DataFusion 和 Vortex 的解码都不知道它。命中和未命中返回相同的字节。kivodb 负责这一层 |
| 缓存分为内存层和本地磁盘层（EBS） | 本地磁盘层和 S3 组成分层存储。本地磁盘层丢失后可以重建，只影响查询效率，不影响正确性（R3） |
| 使用 foyer 实现缓存 | foyer 支持内存层和磁盘层，支持按字节计权，支持 FIFO、S3-FIFO、LRU、W-TinyLFU 和 SIEVE。SlateDB 和 RisingWave 使用它。许可证为 Apache-2.0 |
| 淘汰算法为 S3-FIFO | 见 6.4 |
| 内存层和磁盘层的容量固定 | 缓存有淘汰算法，容量由配置决定。内存层容量是 `kivodb-resource-management.md` 4.2 中"缓存"类的额度 |

### 6.2 在调用链中的位置

```text
DataFusion：TableProvider（kivodb）→ DataSourceExec → VortexDataSource
Vortex scan：DataSource::scan → Partition::execute（kivodb 提供 DataSource，并负责打开文件）
Vortex layout：LayoutReader
  → VerifyingSource（kivodb.crc32c，解码前校验 CRC32C）
  → SegmentCacheSourceAdapter → SegmentCache（kivodb 提供，后端是 foyer）
  → SharedSegmentSource → FileSegmentSource（合并相邻请求）
  → VortexReadAt（kivodb 对象读取，组件 8）→ S3
```

kivodb 在打开文件时，用 `with_segment_cache()` 传入这个文件的缓存视图，用 `with_footer()` 传入已经缓存的 footer。footer 不经过 `SegmentCache`。

### 6.3 缓存的对象

| 对象 | 键 | 校验 |
| --- | --- | --- |
| 数据 segment（包括未覆盖文件的 PK 列） | 文件身份加 `SegmentId` | 每次读取时，`VerifyingSource` 校验 CRC32C |
| Vortex footer | 文件身份 | footer 不在 CRC32C 的范围内。磁盘层的校验方式在详细设计中确定 |
| S3 上的 deletion selection 页 | `ObjectRef` | 从 S3 读取时校验 SHA-256 |
| 文件的 bloom 对象 | `ObjectRef` | 从 S3 读取时校验 SHA-256。剪枝的第 3 步读取它（4.2 P2） |

所有对象共用一个缓存和一个容量，按字节计权。zonemap 和 exact PK directory 的内存层常驻内存，不进入缓存。exact PK directory 的 shard 由 OS page cache 管理，不进入缓存。

### 6.4 淘汰算法：S3-FIFO

kivodb 的优势场景是：激进写入时，按时间范围、以任意 key 分组聚合，可以按 Dynamic 列过滤，PK 查询不弱于同类产品。这个场景对算法有以下要求：

| 要求 | 来源 | S3-FIFO 的行为 |
| --- | --- | --- |
| 新对象没有访问历史，也能进入缓存 | checkpoint 不断产生新文件。查询按最近的时间范围过滤，新文件最热 | 新对象直接进入小队列，不比较访问频率 |
| 不再被访问的条目很快被淘汰 | compaction 替换文件后，旧文件身份不再被访问 | 主队列中的条目没有新访问时，频率逐次降低，然后被淘汰 |
| 只访问一次的对象不挤出热数据 | 覆盖整个历史的大范围查询（G5） | 只访问一次的对象留在小队列中，然后被淘汰 |
| 重复查询的数据进入受保护的部分 | 同类聚合查询重复执行 | 从小队列淘汰的身份记录在 ghost 队列中；再次访问时直接进入主队列 |
| 按字节计算容量 | segment 大小差别大，Variant 的 segment 较大 | foyer 的 weighter |

不选的算法：

| 算法 | 原因 |
| --- | --- |
| LRU | 大扫描挤出热数据 |
| W-TinyLFU | 新对象要与被淘汰的对象比较访问频率，新文件处于劣势；旧文件过去的高频率保留到计数衰减 |
| SIEVE | 论文评估的负载中很少有扫描，扫描下的行为没有被证明 |

S3-FIFO 的风险：一次聚合查询读取的数据量超过 ghost 队列的容量时，重复查询的数据不能进入主队列。G5 评估器测量这个风险。

### 6.5 规则

- 缓存不是权威数据。kivodb 只把校验通过的字节写入缓存：来自 S3 的字节先校验；校验失败时，kivodb 绕过缓存重读一次，仍然失败时查询返回 `Corruption`（第 8 部分 E7）。
- 缓存条目的完整性由缓存后端负责。磁盘层的条目读回内存时，foyer 校验 XxHash64 并比较 key；校验失败时，foyer 删除这个条目并返回未命中（R3）。内存层的命中不校验，与数据库对其他内存中数据的做法相同。kivodb 在缓存命中时不另外校验。格式层的校验（segment 的 CRC32C、deletion 解码的 SHA-256）对每次读取都执行，所以损坏的字节只会变成错误，不会变成结果。
- 缓存后端返回的其他错误（例如磁盘层的 I/O 错误）按未命中处理：kivodb 从 S3 读取，并记录日志。缓存的错误不会让查询失败。
- 缓存条目不保护对象。GC 是否回收一个对象，只由快照和保留规则决定，不由缓存决定。
- 同一个键的并发未命中只产生一次 S3 读取，每个等待者有自己的取消状态。
- 缓存容量只限制缓存中的字节。正在运行的查询持有的 buffer 计入这个查询的内存；条目被淘汰后，buffer 在查询释放它时才释放。
- 同一个 buffer 只记账一次。

### 6.6 与其他产品的差异

| 方面 | 其他产品 | kivodb |
| --- | --- | --- |
| 条目是否有效 | DataFusion 用路径、文件大小和 `last_modified` 判断 | 不可变的文件身份，不需要判断 |
| 缓存单位 | SlateDB 缓存大小基本固定的 SST block | 大小差别很大的压缩 segment，必须按字节计权 |
| 数据形态 | ClickHouse 另有解压后数据的缓存 | 只缓存编码后的 segment，每次命中都要解码 |
| 内存归属 | ClickHouse userspace page cache 的内存不预留，服务器需要内存时释放 | 内存层容量是固定的额度 |

### 6.7 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| S3-FIFO 的参数：小队列比例、ghost 队列比例、进入主队列的频率阈值 | G5 评估器 |
| 内存层和磁盘层的容量默认值 | `kivodb-resource-management.md` 4.1 |
| 磁盘层的写入时机和写入速率上限，以及大扫描对磁盘写入的影响 | G5 评估器；磁盘写入计数 |
| footer 和 deletion selection 页在磁盘层的校验方式。2026 年 11 月 8 日已决定：磁盘层条目由 foyer 校验（6.5）；footer 不进入磁盘层 | R3 |
| checkpoint 写完新文件后，是否用本地临时文件预先填充缓存 | 新文件最热；需要测量首次查询的 S3 GET 次数 |

G5 评估器回放一个 kivodb trace：持续写入，同时进行 checkpoint 和 compaction；重复执行最近时间范围的分组聚合；插入一次全历史扫描；混入 PK 点查。评估器比较 foyer 的 `S3Fifo`、`Lfu`、`Lru` 和 `Sieve`，测量扫描前后热查询的命中率、字节命中率和 S3 GET 次数。

## 7 并行执行和资源

覆盖的需求：G6、R5、R6、R7、R8c、R10；`kivodb-resource-management.md` 第 3–5 节。

本部分规定查询怎样使用读线程、查询类内存、对象读取额度和 spill 目录，以及多个查询同时运行时怎样分配这些资源。

### 7.1 现状

| 事实 | 位置 | 影响 |
| --- | --- | --- |
| v2 的内部并发默认等于机器核数（`get_available_parallelism`），不是 KivoDB 的读线程数 | `vortex-datafusion-0.90.0/src/v2/source.rs:281` | KivoDB 必须覆盖这个值，否则并发超出线程配置 |
| 只有 DataFusion 调用 `repartitioned` 时，v2 才把内部并发改为 `target_partitions` | `source.rs:512-520` | 每个文件一个 v2 子计划时，总并发等于文件数乘以每个文件的并发 |
| Vortex 接受自定义的 `Executor`。Tokio 下，Vortex 的 CPU 工作直接 spawn 到 runtime 的工作线程上，不使用 blocking 线程 | `vortex-io-0.90.0/src/runtime/mod.rs:56-80`；`runtime/tokio.rs:59-73` | KivoDB 可以登记每个查询的 Vortex 任务 |
| 释放结果流不会停止 Vortex 已经开始的读取和任务 | 10.1 第 2 项 | 取消和等待由 KivoDB 负责（3.5） |
| DataFusion 把子任务的 panic 重新抛给读取结果流的一方 | `datafusion-physical-plan-55.2.0/src/stream.rs:144-148` | panic 必须停在这个查询自己的 task 里 |
| DataFusion 优化器给没有声明协作调度的叶子算子包一层 `CooperativeExec`，让执行流定期让出线程。不让出线程的执行流会占住工作线程，查询也无法取消 | `datafusion-physical-plan-55.2.0/src/coop.rs:1-22`、`:220`、`:459`；`datafusion-physical-optimizer-55.2.0/src/optimizer.rs:177` | KivoDB 的扫描算子必须协作调度 |
| `FairSpillPool`：每个可 spill 的使用方最多分到"（池大小 − 不可 spill 的内存）÷ 可 spill 的使用方数"；不可 spill 的内存先到先得 | `datafusion-execution-55.2.0/src/memory_pool/pool.rs:145-166`、`:236-272` | 先到的查询可以占满不可 spill 的内存 |
| DataFusion 的内存申请不等待：申请不到时立即返回错误 | `pool.rs:236-272` | 只靠失败加重试时，大查询可能一直申请不到内存 |
| S3 请求数和在途字节数由 Tokio `Semaphore` 限制。这个 `Semaphore` 按申请顺序发放许可，`acquire_many` 也一样 | `src/object_store/s3.rs:97-99`、`:182-184`；`tokio-1.53.2/src/sync/semaphore.rs:19-20` | 读取额度不会饿死任何一个申请者 |
| 资源文档规定：所有查询共用一个查询内存限制，暂时不设置单个查询的限制 | `kivodb-resource-management.md` 4.3 | K8 增加单个查询的限制，全局限制保持不变 |

### 7.2 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| K1 | DataFusion 的 `target_partitions` 等于这个查询的线程上限 T_q（K8），不使用机器核数 | 线程数由 `kivodb-resource-management.md` 第 3 节的配置决定。DataFusion 和 v2 的默认值都会超出这个配置 |
| K2 | 表提供者返回一个 KivoDB 扫描算子，它有 T_q 个 partition。这些 partition 共用一个任务队列。任务分为三类：一个 base 文件的一个行范围（大文件拆成多个行范围）、一组 Tail 页、增量。每个 partition 做完一个任务，就取下一个任务。每个 base 任务仍然走"KivoDB 可见性数据源 → Vortex 扫描"，这是 10.1 第 1 项已经验证的单文件路径。这个决定代替原来"每个文件一个 v2 子计划，用 `UnionExec` 组合"的做法，M4 已按本决定修改 | 每个文件一个子计划时，DataFusion 为每个子计划起一个 task，并发数等于文件数，内存和 I/O 没有上限。按文件静态分组时，文件大小不均会使 partition 之间的工作量不均。共享队列同时解决这两个问题（7.4）。Tail 页组也成为任务，可以并行执行；`kivodb-resource-management.md` 第 7 节指出，Tail 只有一个 partition 时扫描是串行的 |
| K3 | 一个 base 任务内部同时推进的 Vortex split 数，不超过这个任务行范围内的 split 数。Vortex 按 8192 行的倍数切 split；默认文件有 8192 或 16384 行，所以一个任务最多推进 2 个 split。KivoDB 不用 `with_concurrency` 限制这个数：Vortex 0.90 会把它乘以机器核数（`vortex-layout-0.90.0/src/scan/repeated_scan.rs:243`） | 并行来自队列中的多个任务。上限由文件行数的配置决定，可以从配置推导，不依赖测量。在途读取另受 Range 限额约束（K4） |
| K4 | 一个 DataFusion `MemoryPool`（`FairSpillPool`）是查询类内存的唯一账本。算子、增量解析和增量 PK 集合都从这个账本申请。ReadView 留住的旧版本字节按发布版本只记一次。每个查询有一个计数视图，它先检查这个查询的上限 M_q（K8），再向共享的池申请；M1 用它显示每个查询的内存。扫描缓冲区计入预留空间。在途读取的字节受全局 Range 限额约束，并且保留给 Q 和 checkpoint 的额度不变 | 只用一个账本，避免多个限额互相不知道对方。`FairSpillPool` 使一个查询的可 spill 内存不超过平均份额。在途读取的规则沿用 `docs/index-read-boundaries.md` |
| K5 | 每个查询的登记项持有取消标记和任务登记。KivoDB 的 Vortex `Executor` 把这个查询的 Vortex 任务登记进去。对象读取在调度新请求前检查取消标记。结果流释放后，KivoDB 不再调度新任务。Close 和 DROP 等待登记的任务结束 | 落实 3.5、R6、R8c。原生的结果流释放不会停止已经开始的读取（10.1 第 2 项） |
| K6 | 每个查询的执行流在读 runtime 的一个 task 中运行，结果通过 channel 交给 `RecordCursor`。这个 task 因 panic 结束时，查询返回内部错误。共享组件（缓存、查询登记表）的临界区不调用处理查询数据的代码。KivoDB 扫描算子用 `make_cooperative` 包装输出流，或者实现同等的让出后再声明为协作调度。只声明协作调度不会让出线程 | 满足 R7：一个查询的 panic 停在它自己的 task 里，共享的锁不会进入 poison 状态。协作调度使一个查询不能长时间占住工作线程。包装只在 batch 之间让出，不能打断一次长时间的同步计算（10.1 第 12 项） |
| K7 | spill 使用 DataFusion 的 `DiskManager`，放在 KivoDB 专用的子目录中，上限由配置决定。启动时只清理这个子目录 | 实现 R10 和 `kivodb-resource-management.md` 第 5 节的已有决定 |
| K8 | 每个查询有两个上限：线程上限 T_q 和内存上限 M_q。T_q 的默认值是全部前台读线程。M_q 的默认值小于整个查询内存池。默认值来自配置；宿主可以在每次查询时传入更低的值。全局查询内存限制保持不变。KivoDB 不提供资源组 | CPU 可以被别的查询抢回来，所以一个查询在系统空闲时可以用满全部读线程（G6）。不采用"每个查询只用一个线程"：单个查询的延迟不再随线程数下降，只有一个查询时其余线程空闲，违背 G6 的单查询延迟指标。内存不能被抢回来：查询占住的内存，要等它结束或者 spill 才释放。M_q 小于整个池，所以一个查询占不满整个池。全局限制约束总量，单查询上限约束一个查询的份额，两者不冲突。KivoDB 是嵌入式库，没有用户身份，不能把用户绑定到资源组；每次查询传入上限，起到同样的作用 |
| K9 | 查询在开始执行前申请一份内存授予。授予不够时，查询在内存准入队列中按到达顺序（FIFO）等待。查询在执行中不等待内存。7.3 规定细节 | 申请失败就立即返回时，释放出来的内存往往先被小查询拿走，大查询每次重试都失败（饥饿）。执行中等待内存会造成死锁：两个查询各占一部分内存，又都在等对方释放。查询开始前还没有占任何内存，所以在开始前等待不会造成死锁 |

### 7.3 内存准入（K9）

| 规则 | 内容 |
| --- | --- |
| 授予的大小 | 授予等于增量解析需要的内存，加上每个可 spill 算子的最低内存。查询到达队头时，查询入口固定 ReadView，从这个 ReadView 得知增量的大小，计算授予。排队期间，查询不持有 ReadView（3.4）。预留失败时，查询释放 ReadView，留在队头；下次有内存释放时，重新固定 ReadView 并重新计算授予 |
| 不能满足的授予 | 授予大于 M_q 或者大于全局查询内存限制时，查询立即返回"资源耗尽"，不进入队列。原因：这个查询永远拿不到这么多内存 |
| 队列 | 队头的查询拿到授予以后，后面的查询才能放行。后到的查询不能插到前面 |
| 队列长度 | 队列长度有上限。队列满时，新到的查询立即返回"资源耗尽" |
| 等待中取消 | 调用方可以取消正在排队的查询（R8c）。排队没有超时，这和"没有查询时间限制"的已有决定一致。DROP 和 Close 开始后，排队的查询返回 R8b 的错误 |
| 执行中 | 不可 spill 的内存只能从授予中分配。超出授予的部分只能是可 spill 的内存，通过 `FairSpillPool` 申请，总量不超过 M_q。申请不到时，算子 spill，不等待。不可 spill 的内存超出授予时，这个查询返回"资源耗尽" |
| 保证 | 每个进入队列的查询最终都能拿到授予并开始执行。代价是队头阻塞：大查询排在队头时，后面的小查询也要等待 |
| 并发查询数 | 不限制。队列按内存放行，不按查询数量放行 |

其他资源不需要准入。已经开始的查询总能分到这些资源：

| 资源 | 分配方式 | 保证到什么程度 |
| --- | --- | --- |
| 读线程 | 所有查询的 task 在读 runtime 上轮流执行。每个 task 每处理完一个 batch 或一个任务就让出线程（K2、K6）。一个查询同时运行的 task 数正比于 T_q（K1） | 不会饿死。各查询分到的 CPU 大致正比于它可运行的 task 数。这是估计，没有测量 |
| 对象读取额度 | Tokio `Semaphore` 按申请顺序发放（7.1）。一个查询在途的读取数正比于 T_q（K3）。保留给 Q 和 checkpoint 的额度不变 | 不会饿死。大请求排在队头时，后面的小请求要等待 |

不做的事项：

| 事项 | 决定 | 原因 |
| --- | --- | --- |
| 硬性的 CPU 份额（CPU slot 调度，类似 ClickHouse 的 workload 调度） | 不做 | Tokio 不支持按查询设置优先级，硬性份额需要另外的调度器。T_q 已经给出一个查询的并发上限 |
| 小查询单独的准入通道（类似 SQL Server 的小查询通道） | 先不做 | 等 10.2 测出队头阻塞对小查询延迟的影响后再决定 |

### 7.4 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| ClickHouse `max_threads`、`max_memory_usage`；SQL Server `MAX_DOP`、`REQUEST_MAX_MEMORY_GRANT_PERCENT`；PostgreSQL `max_parallel_workers_per_gather` | 每个查询有线程上限和内存上限，另有全局上限。ClickHouse 的 `max_threads` 默认等于核数，一个查询可以用到大部分机器 | K8 采用"单查询上限加全局上限" |
| ClickHouse `MergeTreeReadPool` | 把要读的 part 和 mark 范围分成小任务，放进共享任务池；一个线程做完自己的任务后，可以继续拿其他线程剩下的任务 | K2 采用同样的共享任务队列 |
| Morsel-driven parallelism（Leis 等，SIGMOD 2014） | 把输入分成小块（morsel），工作线程动态领取。并行度可以在运行中调整，负载自动平衡 | K2 的任务就是 morsel |
| SQL Server 内存授予 | 查询开始前申请内存授予。不够时在 `RESOURCE_SEMAPHORE` 队列中等待 | K9 采用这种做法 |
| ClickHouse memory overcommit | 内存用尽时，申请内存的查询等待一段时间，同时停掉超出自身份额最多的查询 | 不采用。被停掉的查询已经做完的工作全部作废；而且一个查询是否被停掉，取决于别的查询的需求。K9 在查询开始前就决定是否放行 |

### 7.5 第 3、4 部分留给本部分的事项

| 事项 | 来源 | 决定 |
| --- | --- | --- |
| 增量解析的内存怎样记账，与 `index_workspace_bytes` 是什么关系 | 3.4、3.8 | 增量解析的内存计入查询类内存，包含在 K9 的授予中。它不使用 `write.index_workspace_bytes`：这个额度属于写入类的维护工作区（`docs/index-publication.md`）。复用 `build_mode` 时，预算参数取这个查询的授予 |
| partition 数量；是否把多个 base 文件合成一个 KivoDB 数据源 | 4.3.4、M4 | partition 数等于 T_q（K1、K2）。base 文件、Tail 页和增量都成为同一个任务队列中的任务，不合成一个 Vortex 数据源 |
| 增量 PK 集合的内存记账 | 4.3.4 | 计入 K9 的授予。表示方式在详细设计中确定 |
| bloom 读取的并发、预算和取消 | 4.2.5 | bloom 读取使用这个查询的对象读取额度和取消标记（K4、K5）。bloom 对象的内存属于缓存类（第 6 部分） |
| Vortex 任务和 I/O 的取消和等待 | 3.5 | K5 |

### 7.6 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| 任务的大小：base 行范围的行数、一组 Tail 页的页数 | K2；10.2 |
| M_q 默认值与查询内存池的比例；队列长度的上限 | K8、K9 |
| 每个可 spill 算子的最低内存 | K9；DataFusion 算子的 spill 行为 |
| 查询登记项、任务登记和计数视图的接口 | K4、K5；M1 |
| 增量 PK 集合的表示 | 7.5 |

## 8 S3 回源读取的故障处理

覆盖的需求：R1、R2、R3、R4；从 S3 读到损坏的数据。

本部分规定回源读取遇到 S3 故障和损坏数据时怎样处理：哪些错误重试，重试由谁负责，重试受什么限制，最后返回什么错误。回源读取指缓存未命中时从 S3 读取数据（组件 8）。

### 8.1 重试原则

本原则适用于读和写。E1–E9 是它在读路径上的做法；写路径的现状和跟进项见 8.2 和 8.6。

| 原则 | 定义 | 读路径怎么做 | 写路径怎么做 |
| --- | --- | --- | --- |
| 只重试可恢复的错误 | 同一个请求不做任何其他改变，重试后有可能成功，这个错误就是可恢复的错误。现在只有 `Transient` 一类。`EngineError::retry_class()` 是唯一的分类 | 只重试 `Transient`（E2）。来自 S3 的字节校验失败时重读一次，这是唯一的例外，这次重读计入预算（E7） | 重试 `Transient`。结果未知（`OutcomeUnknown`）时，先用只读请求核对结果，再决定是否重试 |
| 不可恢复的错误立即返回 | `NotFound`、`Corruption`、`Authorization`、`Configuration`、`Unsupported`、`Unclassified`，以及资源不足。资源不足时重试只会再占用资源 | E2、E6 | `Retry::fail` 对这些错误停止重试 |
| 重试不占用大量资源 | 退避期间不持有请求槽位（`concurrent_requests`）、I/O 字节额度（`io_bytes`）和失败尝试的缓冲区，下次尝试前重新申请。重试只保留下一次尝试必须用的东西，并且只在操作的时间上限内保留 | 查询的内存授予和 ReadView 保留，因为查询本来就在等这次读取。共享的缓存未命中只由一个读取者重试（E1、E3） | 编码好的文件字节保留，因为重新编码的代价更大。两轮之间不持有执行槽位 |
| 重试总量有上限 | 每个操作有尝试次数上限和总时间上限。每个 store 有一个全局重试配额，读和写共用 | E3、E4 | 已有每个操作的上限；全局配额是跟进项（8.6） |

### 8.2 现状

| 事实 | 位置 | 影响 |
| --- | --- | --- |
| `S3Store` 关闭了客户端的传输重试（`max_retries: 0`）。`read` 只尝试一次，每次尝试的超时是 `ObjectLimits::timeout`，默认 5 s；超时返回 `Transient` | `src/object_store/s3.rs:130-134`、`:285-290`；`src/common/config/objects.rs:29` | `S3Store` 之上没有读取重试，也没有隐藏的重试 |
| 读取时，连接、请求、超时、5xx 和 429 都归为 `Transient`。其他错误分别归为 `NotFound`、`Authorization`、`Configuration`、`Unsupported`、`Unclassified` | `s3.rs:595-628`、`:680-688` | 可以按类别决定是否重试 |
| `EngineError::retry_class()` 把错误分为 `Transient`、`PublicationUnknown`、`Capacity`、`Lifecycle` 和 `Terminal`。写路径的 `Retry` 只对 `Transient` 和 `PublicationUnknown` 安排下一轮 | `src/engine/domain/error.rs:147-177`；`src/engine/write/retry.rs:56-59` | 读路径复用这个分类（E2） |
| `S3Store::read` 读取整个对象，并计算 SHA-256。代码里没有生产用的 Range 读取：`RangeSource` 只有 `UnavailableRangeSource` 一个实现 | `s3.rs:292-350`；`src/engine/storage/analytics/read.rs:1`、`:99-112` | 回源读取的 Range 适配器还要实现 |
| Range 读取契约规定：调用方负责逻辑重试的次数和总时间；每次尝试都带固定的版本条件；引用的对象缺失时报错；版本变化是冲突；响应体长度不对或 Content-Range 不一致是损坏；取消以后不再调度新的读取，已经接受的 I/O 持有资源，直到真正结束 | `docs/index-read-boundaries.md` "Positioned transport contract" | 本部分沿用这些规则，不重新定义 |
| `VerifyingSource` 逐个校验 segment 的 CRC32C，但不知道字节来自缓存还是 S3 | `src/engine/storage/segment_checksum.rs:258-279`；6.7 | 不知道来源，就无法区分 R3（来自缓存，当作未命中）和 S3 上的真实损坏。2026 年 11 月 8 日修订后不再需要区分：缓存命中由缓存后端校验，来自 S3 的字节在写入缓存之前由 kivodb 校验（E7） |
| 写路径两轮之间不持有执行槽位，退避时间以 `retry_backoff_max` 为上限 | `src/common/config/kivo_config.rs:371`、`:436-444` | 符合 8.1 |
| 数据上传遇到 `OutcomeUnknown`、`PreconditionFailed` 或 `Transient` 时，先用 `verify_data` 核对对象，再重试 | `src/engine/storage/analytics/file_write/upload.rs:254-292` | 符合 8.1 |
| 写路径一轮之内的多次尝试之间没有退避：`upload_inner` 和 `fenced` 失败后立即发起下一次尝试 | `upload.rs:254-292`；`src/engine/write/publication/current.rs:184-211` | 不符合 8.1。S3 返回 503 SlowDown 时，立即重试会放大请求量（8.6） |
| 没有跨操作的重试配额。每个写操作各自重试，读和写也互相不知道对方在重试 | 只有每个操作自己的 `retry_attempts` | 不符合 8.1。S3 大面积故障时，总重试量随并发操作数增长（8.6） |

### 8.3 决定

| # | 决定 | 原因 |
| --- | --- | --- |
| E1 | KivoDB 的 Range 读取适配器（组件 8）是回源读取的唯一重试者。`S3Store` 只做单次尝试。缓存、Vortex 和 DataFusion 都不重试。同一个键的并发未命中共享一个读取（6.5），重试只在这个读取里发生 | R1 要求只有一个组件重试。两层都重试时，尝试次数是两层上限的乘积 |
| E2 | 只重试 `retry_class()` 为 `Transient` 的错误。读路径不另写分类。`NotFound`、版本变化、`Authorization`、`Configuration`、`Unsupported`、`Unclassified` 和 `ResourceExhausted` 立即返回 | 8.1 的第一条原则。重试 `Unclassified` 会掩盖它的类别；读取没有副作用，不需要猜它属于哪一类 |
| E3 | 每次尝试有超时。每次读取有尝试次数上限和总时间上限。两次尝试之间用指数退避加 full jitter。退避期间，读取释放请求槽位、I/O 字节额度和失败尝试的缓冲区，下次尝试前重新申请；读取在退避期间检查取消标记，取消后不再发起新的尝试 | 满足 R1 和 8.1 的第三条原则。full jitter 使多个读取不在同一时刻重试 |
| E4 | 每个 store 有一个全局重试配额（令牌桶），读和写共用。每次重试消耗令牌，请求成功后归还一部分令牌。令牌用完时不再重试：读取返回"不可用"；写操作结束本轮，下一轮仍按已有的轮次退避进行。第一次尝试不受配额限制 | S3 大面积故障或返回 503 SlowDown 时，所有操作一起重试，会把请求量放大几倍。配额使故障期间的总重试量有上限 |
| E5 | 重试用完时，读取返回"不可用"错误，带对象 key、范围、尝试次数和最后一次错误的类别。查询在第一个失败的读取处失败，K5 取消这个查询的其余任务 | 满足 R2：查询的失败时间不超过一次读取的总时间上限加上等待读取额度的时间，不会一直挂起 |
| E6 | 错误类别沿用 Range 读取契约。引用的对象缺失时，返回"损坏"类错误，说明引用的对象缺失：R4 保证这种情况不会发生，发生就说明对象保护有缺陷。版本变化时，返回冲突。响应体长度不对或 Content-Range 不一致时，返回损坏 | 不同的结果要能区分开，失败不能变成空结果 |
| E7 | 来自 S3 的字节在写入缓存之前校验：segment 用 CRC32C，整个对象用 SHA-256。校验失败时，绕过缓存重读一次，这次重读计入 E3 的预算；仍然失败时，查询返回"损坏"错误，带 key 和 segment ID（整个对象带对象 key）。校验失败的字节不写入缓存。缓存命中时，kivodb 不另外校验：缓存条目的完整性由缓存后端负责（6.5）。2026 年 11 月 8 日修订 | 损坏可能发生在传输中或内存中，重读一次可以排除这种情况；连续两次都失败，说明对象本身损坏。从磁盘读进内存时校验、内存命中时不校验，与 PostgreSQL 和 InnoDB 的做法相同。只有一个组件负责缓存条目的完整性，边界清楚 |
| E8 | 不自动修复。读到损坏对象的查询失败，不跳过损坏的数据，也不返回部分结果。发现和定位损坏由 M3（第 9 部分）负责 | S3 是唯一的权威副本，没有第二份可以用来修复。跳过损坏的数据，会使结果不完整却看起来正常 |
| E9 | bloom 读取失败时（取消除外），不按 bloom 剪掉这个文件，照常扫描。bloom 的读取失败和损坏计入指标 | bloom 只用于剪枝。不剪枝只多读数据，结果仍然正确。如果数据文件也读不到，查询在读数据时按 E5 失败 |

### 8.4 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| AWS SDK standard 重试模式 | 区分暂时性错误、限流错误和不可重试的错误。限制最大尝试次数（默认 3 次），用指数退避加 full jitter。每个客户端有一个重试配额令牌桶：每次重试扣除令牌，请求成功后归还；令牌用完时不重试，直接返回错误。配额不限制第一次请求 | E2、E3、E4 采用 |
| Marc Brooker，"Exponential Backoff And Jitter"（AWS Architecture Blog，2015） | 比较几种 jitter 方式。加 jitter 显著减少竞争下的总工作量；full jitter 的调用次数最少 | E3 采用 full jitter |
| ClickHouse | S3 读取有两层重试：AWS 客户端的 `RetryStrategy`，以及读取缓冲区内部的 `s3_max_single_read_retries` | 不采用两层重试。E1 只保留一层，使尝试次数和总时间有一个确定的上限 |
| Rust `object_store` crate 的 `RetryConfig` | 客户端自带重试 | 不采用。现有代码把它设为 0（E1） |

### 8.5 其他部分留给本部分的事项

| 事项 | 来源 | 决定 |
| --- | --- | --- |
| bloom 读取的 S3 故障处理 | 4.2.5 | E9 |
| 校验失败的来源区分 | 6.7 | E7：不需要区分。缓存命中由缓存后端校验，来自 S3 的字节在写入缓存之前校验（2026 年 11 月 8 日修订） |
| 读取错误能否传给 DataFusion | 10.1 第 2 项 | 已核对，能。E5 的错误经这条路径返回 |

### 8.6 写路径的跟进项

这两项不符合 8.1。写路径设计负责修改；本部分不改写路径的决定。

| 事项 | 依据 |
| --- | --- |
| 一轮之内的多次尝试之间加退避，退避期间不持有请求槽位 | 8.1 第三条原则；8.2 |
| 写操作的重试接入 E4 的全局重试配额 | 8.1 第四条原则；E4 |

### 8.7 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| 每次尝试的超时、尝试次数上限、总时间上限、退避的基础时间和最大时间 | E3；`kivodb-read-path-reliability-requirements.md` 第 5 节 |
| 重试配额的容量、每次重试的成本和成功后归还的令牌数 | E4 |
| R2 的错误返回时间上限 | E5；`kivodb-read-path-reliability-requirements.md` 第 5 节 |
| 错误类型的结构：key、范围、尝试次数、最后一次错误的类别 | E5、E6；M1 |
| Range 读取适配器的实现：沿用 Range 读取契约 | E1；`docs/index-read-boundaries.md` |

## 9 运维和可观测性

覆盖的需求：可维护性需求 M1–M3；读和写的指标。

本部分中的"需求 M1–M3"指 `kivodb-read-path-maintainability-requirements.md` 中的需求，不是 4.3 中编号相同的决定。可维护性需求文档原计划把可观测性写成单独的文档；本部分先规定读和写的指标，trace 不在本部分。

### 9.1 现状

| 事实 | 位置 | 影响 |
| --- | --- | --- |
| 写路径用 pull 模式向宿主暴露观测数据：每张表提供 `maintenance_sample()`、`index_sample()`、`checkpoint_sample()`、`backlog_sample()`，返回带类型的结构 | `src/engine/write/maintenance.rs:17-48`、`:205`；`src/engine/write/table.rs:366`；`src/engine/write/checkpointing.rs:571`；`src/engine/write/backlog.rs:24` | 读路径用同一种方式 |
| `last_write_sample()` 只保留最近一个提交组的阶段耗时（`WriteSample`、`AppendTimings`），没有累计值和直方图 | `src/engine/write/table.rs:33-58`、`:399-407`；`src/engine/wal/measure.rs:6-23` | 写指标需要新增累计值和直方图 |
| 依赖中没有 metrics、prometheus、opentelemetry 或 tracing，代码中没有直方图 | `Cargo.toml` | 直方图由 KivoDB 实现（固定分桶），或者经批准后增加依赖 |
| DataFusion 的 `DiskManager` 只提供全局的 `used_disk_space()` | `datafusion-execution-55.2.0/src/disk_manager.rs:285` | 每个查询的 spill 字节由 KivoDB 的计数视图记录（K4） |
| `S3Store::read` 读取完整对象，按固定的身份校验 SHA-256，不一致时返回 `Corruption` | `src/object_store/s3.rs:292-350` | M3 可以直接复用 |

### 9.2 运维（需求 M1–M3）

| # | 决定 | 原因 |
| --- | --- | --- |
| O1 | 需求 M1：列出查询登记表（K5）中的每一项：查询 ID（kivodb 分配）、表、可见性模式、状态（排队、执行、结束中）、运行时间、内存（K4 的计数视图）、spill 字节。一个登记项在这个查询登记的全部任务结束后才删除 | "结束中"的查询仍然阻塞 Close（3.5、K5），运维人员要能看到它们。排队的查询也列出来，用来判断 K9 的队头阻塞 |
| O2 | 需求 M2：按查询 ID 取消，使用和调用方取消（R8c）同一个取消标记。排队的查询直接离开队列 | 只有一条取消路径。取消的效果和资源释放沿用 K5 和 R6 |
| O3 | 需求 M3：校验作为一个特殊的查询运行：固定一个 ReadView，经过 K9 的内存准入（授予是一个对象的最大字节数），同一时间只读一个对象。它从 S3 读取每个数据文件，以及这个 ReadView 引用的 deletion 页和 bloom 对象，绕过缓存，校验 SHA-256。每个对象的结果是"正常""损坏"或"不可用"三者之一；一个对象出错后继续校验下一个，最后汇总报告。不自动修复（E8）。重试沿用第 8 部分 | 复用现有组件：校验出现在需求 M1 的列表中，可以用需求 M2 取消。绕过缓存，才能校验 S3 上的权威副本，也不会把冷数据挤进缓存。代价：运行期间固定的 ReadView 留住旧对象，与长查询相同（R4） |

O1 的 spill 字节表示该查询当前持有的本地临时文件字节总数。登记项通过弱引用观察文件。文件持有查询登记，因此取消后尚未释放的文件仍归属原查询。数据库磁盘管理器统一执行总容量限制。

### 9.3 可观测性的原则

| # | 决定 | 原因 |
| --- | --- | --- |
| O4 | pull 模式：kivodb 提供带类型的 Sample，宿主定期读取，按 9.5 的名称、类型和标签导出为 Prometheus 指标。kivodb 不引入 Prometheus 依赖 | 与写路径一致。kivodb 是嵌入式库，导出格式由宿主决定 |
| O5 | 指标分三层。端到端：吞吐、延迟、错误。阶段：说明时间花在哪个阶段。原因：说明一个阶段为什么慢。常驻指标只保留每层最主要的指标；更细的分解在实现阶段按需要增加 | 端到端说明系统快不快；阶段和原因说明为什么。拆分过细的指标增加维护成本，却很少被使用 |
| O6 | 指标类型使用 Prometheus 的 counter（只增不减）、gauge（当前值）、histogram（分布）。延迟、每组行数、每次查询的请求数用 histogram，使用指数分桶 | counter 由宿主两次读取相减得到速率 |
| O7 | 命名遵守 Prometheus 规范：前缀 `kivodb_`，snake_case，基本单位后缀（`_seconds`、`_bytes`），counter 以 `_total` 结尾。`table` 是标签；实例共享的资源（缓存、S3）不带 `table` | 标签的取值都是有上限的枚举，`table` 的取值数等于表数，基数有上限 |
| O8 | trace 不在本部分 | 已有决定：trace 以后讨论 |

### 9.4 诊断路径

| 症状 | 先看的阶段指标 | 再看的原因指标 |
| --- | --- | --- |
| PK 查询变慢 | `kivodb_query_increment_resolve_seconds` | 增量解析慢：`kivodb_unindexed_bytes`（index 是否落后）。否则看 `kivodb_pk_query_s3_requests` 和 `kivodb_s3_request_duration_seconds` |
| 扫描变慢 | `kivodb_query_admission_wait_seconds` | 准入等待短：`kivodb_scan_bytes_total`、`kivodb_pruned_files_total`、缓存命中字节和未命中字节 |
| Put 变慢或被拒绝 | `kivodb_write_queue_wait_seconds`、`kivodb_wal_write_duration_seconds` | `kivodb_write_group_rows`、`kivodb_write_backpressure_total`、`kivodb_uncheckpointed_bytes`；查询留住的旧版本看 `MaintenanceSample::retained_view_bytes` |

### 9.5 指标

写：

| 指标名称 | 类型 | 标签 | 解释 |
| --- | --- | --- | --- |
| `kivodb_write_requests_total` | counter | `table` | 成功返回的 Put 请求数 |
| `kivodb_write_rows_total` | counter | `table` | 成功写入的行数 |
| `kivodb_write_bytes_total` | counter | `table` | 成功写入的 WAL 编码字节数 |
| `kivodb_write_errors_total` | counter | `table`、`error` | 返回错误的 Put 请求数。`error` 取值：`resource_exhausted`、`backpressure`、`closed`、`other`。条件不满足是业务结果，不计入 |
| `kivodb_write_duration_seconds` | histogram | `table` | 从调用 Put 到返回的时间。返回时，WAL 已经持久，并且已在 I 发布 |
| `kivodb_write_queryable_delay_seconds` | histogram | `table` | 从 Put 返回到它的 revision 变为可查询（≤ Q）的时间 |
| `kivodb_write_queue_wait_seconds` | histogram | `table` | 一个 Put 在所有排队阶段的等待时间之和（准备、组提交、WAL 派发、租约） |
| `kivodb_wal_write_duration_seconds` | histogram | `table` | 一组写入的 WAL 写入时间，包括 fsync |
| `kivodb_write_group_rows` | histogram | `table` | 每个提交组的行数。组越小，fsync 的成本越难分摊 |
| `kivodb_write_backpressure_total` | counter | `table`、`reason` | 反压生效的次数。`reason` 取值：`uncheckpointed`、`retained_view`、`wal_high_watermark`、`wal_observation`、`result_history`、`completion_headroom`（`src/engine/write/backlog.rs:63-93`） |
| `kivodb_unindexed_bytes` | gauge | `table` | 还没有被 index 处理的原始记录字节数，即 (Q, I] |
| `kivodb_uncheckpointed_bytes` | gauge | `table` | 还没有被 checkpoint 写入 S3 的原始记录字节数，即 (C, I] |

读：

| 指标名称 | 类型 | 标签 | 解释 |
| --- | --- | --- | --- |
| `kivodb_queries_total` | counter | `table`、`kind` | 结束的查询数，包括成功和失败。`kind` 取值：`pk`、`scan` |
| `kivodb_query_duration_seconds` | histogram | `table`、`kind` | 从查询开始到结果流结束的时间，包括等待调用方读取结果的时间 |
| `kivodb_query_errors_total` | counter | `table`、`error` | 返回错误的查询数。`error` 取值：`cancelled`、`resource_exhausted`、`unavailable`、`corruption`、`other` |
| `kivodb_query_admission_wait_seconds` | histogram | `table` | 查询在内存准入队列中的等待时间（K9） |
| `kivodb_query_increment_resolve_seconds` | histogram | `table` | 实时可见查询解析增量的时间（V4）。已索引可见的查询不记录 |
| `kivodb_scan_files_total` | counter | `table`、`kind` | 查询读取的 base 文件数 |
| `kivodb_scan_bytes_total` | counter | `table`、`kind` | 查询读取的字节数，包括缓存命中和回源 |
| `kivodb_pruned_files_total` | counter | `table` | 剪枝跳过的文件数（cluster 范围、统计、bloom 三步合计） |
| `kivodb_query_spill_bytes_total` | counter | `table` | 查询写入 spill 文件的字节数 |
| `kivodb_pk_query_s3_requests` | histogram | `table` | 每次 PK 查询发出的 S3 请求数（G3）。热缓存时应为 0 |

缓存和 S3（实例级，不带 `table`）：

| 指标名称 | 类型 | 标签 | 解释 |
| --- | --- | --- | --- |
| `kivodb_cache_hit_bytes_total` | counter | `tier` | 缓存命中的字节数。`tier` 取值：`memory`、`disk` |
| `kivodb_cache_miss_bytes_total` | counter | `tier` | 缓存未命中的字节数 |
| `kivodb_s3_requests_total` | counter | `op` | 发出的 S3 请求数，包括重试。`op` 取值：`get`、`put`、`head`、`list`、`delete` |
| `kivodb_s3_request_duration_seconds` | histogram | `op` | 每次 S3 请求的耗时（一次尝试） |
| `kivodb_s3_retries_total` | counter | `op` | S3 请求的重试次数 |

`kivodb_unindexed_bytes` 和 `kivodb_uncheckpointed_bytes` 来自 `MaintenanceSample` 中已有的数据。其他写指标需要新增累计值或直方图（9.1）。

### 9.6 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| RocksDB `Statistics` | 嵌入式库提供累计的 ticker（只增不减）和 histogram，应用按需读取，两次读取相减得到区间值 | O4、O6 采用同样的 pull 模式 |
| ClickHouse `system.events`、`system.metrics` | `system.events` 是启动以来的累计计数；`system.metrics` 是可以立即计算或有当前值的指标 | 对应 counter 和 gauge（O6） |
| Prometheus 命名规范 | 单词前缀、基本单位、counter 以 `_total` 结尾、不用高基数的标签 | O7 |

### 9.7 详细设计中确定的事项

| 事项 | 依据 |
| --- | --- |
| 查询 ID 的形式；列出和取消查询的接口 | O1、O2 |
| 需求 M3 一次校验的范围（全部表、一张表、一组文件） | O3；可维护性需求第 5 节 |
| 读路径 Sample 的结构；写路径新增的累计值和直方图 | O4；9.1 |
| histogram 的分桶边界 | O6 |
| 每个查询的 spill 字节的记录方式 | O1；9.1 |

## 10 待核对的事实和测量

规则：设计阶段的临时测试只核对正确性和能力，也就是组件能不能做到。性能测量在实现阶段进行。

### 10.1 设计前要核对的事实（正确性和能力）

2026 年 11 月 1 日核对了第 1–13 项。核对使用独立的临时 crate：vortex 和 vortex-datafusion 0.90.0、DataFusion 55.2.0、Arrow 59.3.0。数据跨越 3 个行块，每个查询都和独立计算的参考结果比较。第 1–7 项和第 9–12 项的文件由临时 crate 按相同的 Vortex 写入设置生成，没有 `ChecksumStrategy`；第 8 项使用真实的写入、checkpoint 和 compaction 代码；第 13 项是源码核对，没有运行代码。

| 事项 | 结论 | 影响的部分 |
| --- | --- | --- |
| 1. v2 在可见行选择下如何划分 partition，以及统计信息、filter 和 LIMIT 如何保持结果一致 | 有条件能。v2 把行选择固定为全部行；KivoDB 可见性数据源可以注入行选择，删除、filter、LIMIT 的结果正确。多文件用 `UnionExec` 组合，结果正确。原样报告物理 Exact 行数时，`COUNT(*)` 答错。AND 合并的 PK 条件不保证先于用户表达式求值 | 1.5、M4、M5、T1 |
| 2. v2 扫描如何接入对象身份固定、读取预算、取消和输出缓冲区持有 | 有条件能。全部读取经过自定义 `VortexReadAt`；读取错误传给 DataFusion。释放结果流后，已经开始的读取继续，并产生新的读取请求。输出 batch 可以持有读取缓冲区的所有者 | 3.5、第 7、8 部分 |
| 3. 分段写入下，窄投影是否只读取需要的 segment | 有条件能。扫描请求的 segment 只属于投影和过滤的列。打开文件时的 footer 预读和 range 合并会读入相邻的 segment | 4.1.4、10.2 |
| 4. Vortex 是否为 `typed_value` 的子列建立 min/max zone map | 不能。可为 NULL 的父层使 Vortex 跳过 zone map（4.1.1） | 4.1.1、4.1.3、S9 |
| 5. 异构数据中，Vortex 是否对 `metadata` 列使用字典编码 | 能。字段集合 1 种时是常量编码，4–1000 种时是 dict 编码。前提是字段插入顺序相同 | S7 |
| 6. v2 能否对不同文件使用不同的子列 projection | 有条件能。每个文件一个 v2 子计划，在子计划内投影和计算，再用 `UnionExec` 组合。一个扫描请求不能同时表达两种物理 schema | 4.1.4、M4 |
| 7. `variant_get` 条件改写成虚拟列后，能否正确参与剪枝 | 能。没有漏掉有结果的文件；null 计数要包括路径缺失的行 | 4.1.3、4.2.3 |
| 8. `FileOverlay` 和 `live` 能否直接给出行数 | 能。`RowSelection` 保存基数，`LivePage` 在内存中计数，deletion selection 的基数在 zonemap 中。小规模测试的 12 个场景中，公式与逐行结果一致，两个集合不相交。20,000 行的测试被测试的资源限额阻止，跨 65536 行页边界的检查在实现阶段的测试中完成 | T2、T3 |
| 9. S9 的还原规则是否无损；下推后，路径列和 `metadata`、`value` 是否得到 zone map | 原来的两条规则有损：路径缺失和空对象 `{}` 下推后的物理数据相同，这两类用例各有 2,000 行还原错误。增加 `object_present` 后，10 类用例共 20,000 行往返后逐行相同。下推后各叶子列都有 zone map，不下推的对照组没有。规则的两个前提成立（`parquet-variant-59.3.0/src/variant/metadata.rs:157`；`parquet-variant-compute-59.3.0/src/variant_array.rs:819-843`）。S9 已按结果修改 | S9、4.1.3 |
| 10. 一个 partition 能否依次执行多个文件的扫描任务，包括带行选择的行范围任务 | 能。3 个文件、9 个行范围任务，1 个和 3 个 partition 下，全列、窄投影、跨块过滤、LIMIT 和 `COUNT` 的结果都和参考结果相同；1 个 partition 依次执行了全部 9 个任务。行范围和 deletion selection 都使用文件内的绝对行号。`with_concurrency(1)` 不把任务内部的并发限制为 1，K3 已按结果修改 | K2、K3 |
| 11. 自定义 Vortex `Executor` 能否登记一个查询的全部 Vortex 任务，并在结果流释放后等到它们结束 | 有条件能。包装后的 `Executor` 登记 spawn、spawn_io、spawn_cpu 和 spawn_blocking_io。取消查询并释放 plan 和文件对象后，登记数和在途读取都变为 0，之后没有新的读取。前提：一个查询的 Vortex 工作使用同一个 Handle；`VortexFile` 对象只在一个查询内存在，因为文件的 segment driver 随文件对象一直运行；先结束根任务并释放 plan 和文件对象，再等待。vortex-datafusion 的 persistent 表格式通过 DataFusion 派生任务，绕过 `Executor`，KivoDB 不使用它。测试只用了内存读取，真实的文件和 S3 读取路径没有运行 | K5、3.5 |
| 12. KivoDB 扫描算子协作调度时，在只有一个工作线程的 runtime 上，第二个查询能否在第一个大查询结束之前产出结果 | 能。在 `worker_threads = 1` 的 multi_thread runtime 和 current_thread runtime 上，用 `make_cooperative` 包装后，第二个查询在大查询输出 128 个 batch 时产出结果（大查询共 512 个 batch）；不包装时，要等大查询的 512 个 batch 全部输出。128 是这次环境的观测值，不是保证。默认优化器为没有声明协作调度的算子加 `CooperativeExec`；只声明协作调度不会让出。K6 已按结果修改 | K6 |
| 13. compaction 安装时能否让 exact PK directory 覆盖输出文件：relocation 记录或 PK delta run 是否包含每个被移动 PK 的新位置；应用映射时能否只使用本地数据；重启后能否从 PK delta run 恢复同样的覆盖状态；现在推迟到下一次 checkpoint 才确认覆盖的原因；一次 compaction 的映射规模与 L0 层的设计容量（`EXACT_L0_BATCH_ENTRIES`）是否冲突 | 有条件能。现有代码在 CAS 前已经构建包含新位置的 exact 候选目录，并上传 PK delta 或 snapshot。本地 relocation 记录包含每个存活行的新位置；构建只用本地数据；重启后从远端 snapshot 和 delta 恢复新位置，不需要本地记录。推迟确认是一项保守的政策，没有找到技术上的必要性。32,768 是构建时每批的条目数，不是 L0 层的容量上限。只做了源码核对；同代确认的协议修改和故障测试没有执行。L6 已按结果修改 | L6、5.3 |

### 10.2 实现阶段的测量

| 测量 | 影响的部分 |
| --- | --- |
| 布局、压缩和统计信息对窄投影读取字节数的影响。不能仅凭接口支持 projection 判定满足 G1、G4 | 4 |
| DataFusion 点查询的计划开销 | 5 |
| 真实 compaction 输出文件中，非 cluster key 列（特别是时间列）每个文件的范围宽度 | 4.2.4 |
| 真实数据中多类型路径和低频路径的比例；从剩余区域读取一个路径与读取拆出的列的字节数和 CPU 差别 | 4.1.2 S4、S5；4.1.4、4.1.6 |
| 剪枝 CPU 在真实 zonemap shard 上随文件数的变化；fastbloom 的判断代价 | 4.2 |
| 增量大小与解析时间、base PK 检查 CPU 的关系。V1 的默认值由它确定 | 3（V1） |
| 内存准入队列的队头阻塞对小查询延迟的影响；并发查询之间的 CPU 份额 | 7.3 |

## 11 参考

- Robert Schulze, Tom Schreiber, Ilya Yatsishin, Ryadh Dahimene, Alexey Milovidov. ClickHouse - Lightning Fast Analytics for Everyone. PVLDB 17(12), 2024. DOI 10.14778/3685800.3685802。https://vldb.org/pvldb/vol17/p3731-schulze.pdf
- ClickHouse JSON 数据类型：https://clickhouse.com/docs/sql-reference/data-types/newjson
- ClickHouse `ReplacingMergeTree`：https://clickhouse.com/docs/engines/table-engines/mergetree-family/replacingmergetree
- Databricks `variant_get`：https://docs.databricks.com/aws/en/sql/language-manual/functions/variant_get
- DataFusion 55.2 `SQLOptions`：https://docs.rs/datafusion/55.2.0/datafusion/execution/context/struct.SQLOptions.html
- DataFusion 55.2 `PruningPredicate` 和 `PruningStatistics`：https://docs.rs/datafusion-pruning/55.2.0/datafusion_pruning/struct.PruningPredicate.html
- Andrew Lamb, Yijie Shen, Daniël Heres, Jayjeet Chakraborty, Mehmet Ozan Kabak, Liang-Chi Hsieh, Chao Sun. Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine. SIGMOD 2024. DOI 10.1145/3626246.3653368。
- InfluxDB 3 query plans（`DeduplicateExec`）：https://docs.influxdata.com/influxdb3/clustered/reference/internals/query-plan/
- Delta Lake deletion vectors：https://docs.delta.io/3.1.0/delta-deletion-vectors.html
- Juncheng Yang, Yazhuo Zhang, Ziyue Qiu, Yao Yue, K. V. Rashmi. FIFO queues are all you need for cache eviction. SOSP 2023。https://junchengyang.com/publication/sosp23-s3fifo.pdf
- Yazhuo Zhang, Juncheng Yang, Yao Yue, Ymir Vigfusson, K. V. Rashmi. SIEVE is Simpler than LRU: an Efficient Turn-Key Eviction Algorithm for Web Caches. NSDI 2024。https://www.usenix.org/conference/nsdi24/presentation/zhang-yazhuo
- foyer `EvictionConfig`：https://docs.rs/foyer-memory/latest/foyer_memory/enum.EvictionConfig.html
- ClickHouse userspace page cache：https://clickhouse.com/docs/operations/userspace-page-cache
- Parquet Variant shredding 规范：https://github.com/apache/parquet-format/blob/master/VariantShredding.md
- Apache Iceberg 表格式规范，Bounds for Variant：https://iceberg.apache.org/spec/
- Spark SPARK-53659，Parquet 写入时推断 Variant shredding schema：https://github.com/apache/spark/pull/52406
- DuckDB 2.0 VARIANT：https://duckdb.org/docs/2.0/sql/data_types/variant
- Lance JSON：https://jackye1995.github.io/lance/guide/json/
- ClickHouse 源码（`src/Columns/ColumnObject.cpp` 等）：https://github.com/ClickHouse/ClickHouse/tree/master/src
- Apache Iceberg PR 6622，Spark 的聚合下推在有删除文件时不使用统计：https://github.com/apache/iceberg/pull/6622
- Apache Impala IMPALA-12894，有 dangling delete 文件时 `COUNT(*)` 的优化结果错误：https://issues.apache.org/jira/browse/IMPALA-12894
- ClickHouse `MergeTreeReadPool`：https://github.com/ClickHouse/ClickHouse/blob/master/src/Storages/MergeTree/MergeTreeReadPool.h
- Viktor Leis, Peter Boncz, Alfons Kemper, Thomas Neumann. Morsel-driven parallelism: a NUMA-aware query evaluation framework for the many-core age. SIGMOD 2014. DOI 10.1145/2588555.2610507。
- DataFusion，Using Rust async for Query Execution and Cancelling Long-Running Queries：https://datafusion.apache.org/blog/2025/06/30/cancellation
- SQL Server 内存授予，`sys.dm_exec_query_memory_grants`：https://learn.microsoft.com/en-us/sql/relational-databases/system-dynamic-management-views/sys-dm-exec-query-memory-grants-transact-sql
- ClickHouse memory overcommit：https://clickhouse.com/docs/operations/settings/memory-overcommit
- AWS SDK 重试行为（standard 模式、重试配额）：https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
- Marc Brooker. Exponential Backoff And Jitter. AWS Architecture Blog, 2015：https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter/
- ClickHouse `s3_max_single_read_retries`（`src/Core/Settings.cpp`）：https://github.com/ClickHouse/ClickHouse/blob/master/src/Core/Settings.cpp
- ClickHouse 稀疏主键索引：https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes
- Kudu `diskrowset.cc`：https://apache.googlesource.com/kudu/+/refs/tags/1.16.0-RC1/src/kudu/tablet/diskrowset.cc
- Paimon Data Distribution（动态 bucket、跨分区 upsert）：https://paimon.apache.org/docs/1.4/primary-key-table/data-distribution/
- Lance Fragment Reuse Index：https://jackye1995.github.io/lance/format/index/system/frag_reuse/
- Doris `rowid_conversion.h`：https://apache.googlesource.com/doris/+/refs/heads/master/be/src/storage/rowid_conversion.h
- Doris PR 63167，compaction 期间新写入的 delete bitmap：https://github.com/apache/doris/pull/63167
- RocksDB Statistics：https://github.com/facebook/rocksdb/wiki/Statistics
- ClickHouse `system.events`：https://clickhouse.com/docs/operations/system-tables/events
- ClickHouse `system.metrics`：https://clickhouse.com/docs/operations/system-tables/metrics
- Prometheus 指标命名规范：https://prometheus.io/docs/practices/naming/
