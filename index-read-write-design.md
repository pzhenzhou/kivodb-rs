# KivoDB 索引、Write Path 与 Read Path 重构设计

状态：写侧三类目录、checkpoint、恢复及 compaction 接线已实现（S6，2026-10-30）。查询 read path、候选执行和 DataFusion 接入仍为计划。本文不是性能测试报告。Operation、Revision 和 GC 按已批准例外保留 IPC 树与 pack。

配套任务：[阶段与任务清单](index-read-write-tasks.md)。本文按用户要求保存在项目根目录，使用中文。现有 `docs/` 文件的英文规则保持不变。

## 阅读约定

- “必须”表示正确性或资源合同。“默认”表示首轮实现选择，可通过明确配置调整。
- 所有 API 名称都是拟议接口，除非明确标注为当前已存在。
- 文件大小、缓存容量和触发阈值都是初始设计值，不代表已测得的最佳参数。

<a id="d01"></a>
## D01 目标、范围与设计优先级

KivoDB 是面向结构化记录和事件分析的嵌入式数据库。持久化数据位于 S3。Arrow 保存尚未 checkpoint 的记录。Vortex 提供列式文件、布局与扫描能力。DataFusion 执行 SQL 和关系运算。

本次确认的决定如下。

当前分阶段重构以 `tmp/index-review/index-refactor-tasks.md` 为执行清单。S3 和 S5 已完成三类写侧目录。S6 已删除 Primary、File、Selection 树、resident base 和 posting 路径。候选算法、访问单位和读取单元成本仍属于 read path 待办。D05.2.1 只保留 Operation、Revision 和 GC 的 IPC 树合同。

任务拆分遵循以下边界：write path 包含实现与验证；read path 只保留设计。下表规定责任范围，不替代本文件的实现状态行。IX-S5-05 的真实 PK reader 属于写侧交付。

| 任务类别 | 后续交付范围 | 不得混入的工作 |
| --- | --- | --- |
| W：write path 代码重构 | 写入、WAL/I、后台 Q、索引及可见性构建、文件与目录写出、checkpoint publication/install、维护状态机和生命周期 | 不借此实现查询执行器或新的通用读引擎 |
| R：read path 设计 | S3 部分读取、缓存、PK 定位、扫描、DataFusion 接入、语句快照、下推与结果流的详细设计 | 不交付这些能力的生产读取逻辑，不添加 DataFusion 运行依赖 |
| B：读依赖抽象与骨架 | 只为 W 的真实依赖定义输入输出、固定身份、错误、预算、取消和所有权合同；提供可注入接口和最小骨架 | 不实现 Range 获取、远端目录查找、缓存调度或查询扫描的详细逻辑 |

后文描述完整目标架构，不能将其中的“必须”或“首轮”自动解释为本轮编码范围。D06 的读取与缓存、D11 的查询执行及 D13 的查询资源条款属于 R；校验描述符、统计、Bloom 等写出逻辑属于 W。接口归属见 D14，阶段任务见配套清单。

**依赖的完成边界：** 当前写侧已经接入精确目录、zonemap、恢复和 compaction。IX-S5-05 的真实 PK reader 已通过真实 S3 fixture 验收，读取成本见 D05.3。查询 reader 仍待实现。未注入依赖的 `Unavailable*` 组合明确返回错误，不能返回空数据、absent 或成功 EOF，也不能据此推进 Q/C 或授权回收。测试 fake 不证明生产读取能力。

| 决定 | 具体含义 |
| --- | --- |
| 分析聚合优先 | 默认布局服务于跨用户范围过滤与聚合；用户 timeline 仍保证完整结果和明确排序 |
| Range GET 目标设计 | 部分读取与完整性校验一起设计；本计划只安排读接口骨架及写侧校验元数据生成 |
| 不兼容历史格式 | 新目录和对象前缀使用新格式；不实现旧格式 reader、迁移或双写 |
| 后台准备 Q | 后台准备完整可见性后推进 Q；查询扫描不逐行查询最新 PK 版本 |
| compaction 独立 | 物理合并和旧行清理独立调度；关闭 compaction 不改变查询结果 |
| 首轮最小索引集 | 精确 PK、聚簇边界、文件统计、显式文件 Bloom；不交付字段倒排和额外 ordered index |
| 嵌入式只读 SQL 设计 | 定义库内 Arrow 流合同；本计划不实现 SQL、HTTP、Flight 或其他服务端协议 |

首轮不实现多 writer、跨表事务快照、SQL DDL/DML、在线改变聚簇策略、索引自动调优、额外排序副本、历史原操作结果过期或独立远端 GC 服务。删除语义保留在底层 mutation 合同和测试中；本次不因此新增 SQL DELETE 或条件更新 API。

本设计显式调整旧合同，不能将两个方案混用：

| 现有设计假设 | 本设计决定 |
| --- | --- |
| Q 必须包含全部 named ordered roots 和字段 postings | Q 必须包含完整可见关系；首轮没有可延迟补建的二级索引 |
| base 数据和 PK 映射完整驻留 | zonemap 元数据常驻；PK 使用本地 mmap 分片和有界内存层；数据与原结果按需读取 |
| 增量 checkpoint 追加多个 version runs，查询选择 winner | 持久化精确 PK 目录；Q 后台准备位置屏蔽，扫描不做版本合并 |
| 保留 v1 并提供转换 | 使用独立新格式，不保留兼容路径 |
| partition/sort 声明直接决定全部物理索引 | 逻辑声明与物理布局分离，不自动派生字段 postings |

上表替代 [原索引设计](docs/write-path-index-design.md) 和 [旧增量 checkpoint 提案](docs/incremental-checkpoint-design.md) 中冲突的目标条款。旧文件保留当前实现和历史提案的上下文，并标明适用范围。新格式的共享合同见 [Index persistence format](docs/index-persistence-format.md)。这些文档决定不表示新实现已经完成。

<a id="d02"></a>
## D02 当前实现与数据结构取舍

当前代码提供以下事实。

- [IndexSnapshot](src/engine/index/snapshot.rs) 保存 Tail PK locator、live selections 和 base overlay。旧 ordered roots 和字段 postings 已删除。
- [zonemap](src/engine/storage/analytics/zonemap/mod.rs) 保存文件元数据、带类型统计和独立 deletions 表。
- [exact](src/engine/storage/analytics/exact/mod.rs) 使用本地 bbtree 分片、L0/T 内存层及远端 snapshot/delta。
- [checkpoint freeze](src/engine/checkpoint/analytics/runtime/freeze.rs) 发布新对象图。旧 resident base 和 physical posting writer 已删除。
- [真实 PK reader](src/engine/storage/pk_columns.rs) 下载完整 flat segment 后投影 PK 与系统列。该 reader 不提供远端按列读取。
- [S3 adapter](src/object_store/s3.rs) 提供整对象读取与校验。查询 Range reader 仍是计划。
- [metadata writer](src/engine/checkpoint/analytics/metadata.rs) 写出按表 opt-in Bloom。默认 `bloom_keys` 为空；旧 `base_bloom` 开关不能启用该能力。
- [Cargo.toml](Cargo.toml) 锁定 Vortex 0.88.0、Arrow 59.3.0 和 bbtree revision。项目没有 DataFusion 依赖。

| 结构或策略 | 当前决定 | 替代方式或边界 |
| --- | --- | --- |
| Tail PK `imbl::OrdMap` | 保留 | 不可变快照共享、typed PK 精确查找 |
| base 全量 `BTreeMap<PK, FileRow>` | 已移除 | bbtree 本地分片和有界 L0/T |
| resident Arrow base | 已移除 | 固定文件引用；查询扫描仍待实现 |
| 自动 ordered roots、字段 postings、跨文件倒排字典 | 已移除 | 聚簇元数据、统计、显式 Bloom；查询执行仍待实现 |
| Kivo 直接 Roaring 依赖 | 已移除 | 删除集合使用区间、位置数组和定长位图；Vortex 的间接依赖按批准例外保留 |
| PK 持久化 | 已实现 | bbtree 定义的 file map 字节；内存指针不能进入持久化对象 |
| 协议和 GC 树 | 保留最小子集 | Operation、Revision、GC 继续使用 IPC page/pack |

删除集合的每页最多覆盖 65,536 个位置。Bitmap payload 固定为 8,192 字节。运行时整文件删除集合使用排序且无重复的 `Vec<u64>`。Bloom 只提供保守排除，不能替代 PK 目录或精确可见性。

<a id="d03"></a>
## D03 责任、权威与不变量

| 责任方 | 所有权 |
| --- | --- |
| Catalog | TableSpec、名字、稳定 FieldID、DDL publication 和表生命周期协调 |
| Engine write | accepted work、提交顺序、WAL、原操作结果、I |
| Engine Q publisher | Tail PK、Tail live selections、base 屏蔽增量、Q |
| Engine checkpoint | 增量构建、完整 manifest、发布确认、安装、C |
| Engine maintenance | compaction、后台预算、保护图和回收策略 |
| Engine storage/query | 固定 row domain、校验描述符、Vortex 适配、DataFusion provider |
| Object store | 有界对象 I/O、版本条件、Range、条件写；不拥有 CURRENT 协议 |
| Vortex | 文件编码、布局、受支持的过滤投影、扫描和 I/O 合并机制 |
| DataFusion | SQL、计划、residual、聚合、Join、排序及结果执行 |

必须保持以下不变量。

1. 同一 table/history 只有一个逻辑 revision 序列。跨 history 的 revision 不可比较。
2. `C <= Q <= I`。Put 成功需要 WAL durable 和 I 发布，不等待 Q 或 C。
3. Q 发布完整连续前缀；不能只发布一个逻辑批次的部分 mutation。
4. `(Q,I]` 既不能成为查询候选，也不能屏蔽 Q 中的旧行。
5. ReadView 原子固定 schema、history、manifest generation、C、Q、locator、可见性和 Tail buffers。
6. 每个 PK 在一个 ReadView 中最多产生一个 live 位置；delete winner 不产生行。
7. WAL 只用于恢复与原结果合同，正常查询不能扫描 WAL。
8. C 只在远端发布确认且本地安装后推进。compaction 只改变 generation，不推进 C。
9. 所有发布后的 root、bitmap page、文件引用不可原地修改；旧读者持有自己的版本。
10. 原 operation ID、digest、status、affected rows、revision 和 observed C 不得在 checkpoint 或 compaction 中重算。

Put 不同步等待 S3，但后续准入受 Q 健康影响。Q 瞬时错误按 D08.3 自动恢复；失败区间未完成或其他健康门未解除时，不提前开放准入。

本地 WAL 不保证永久本地卷丢失后的零数据损失。本设计保持现有恢复范围，不通过索引重构扩大 durability 承诺。

```mermaid
flowchart LR
    P[Put preparation] --> W[Durable WAL]
    W --> I[Publish I]
    I --> A[Complete Put]
    I --> QW[Background Q preparation]
    K[Local exact PK shards and layers] --> QW
    QW --> Q[Publish immutable ReadView]
    Q --> S[Snapshot scan]
    Q --> F[Incremental flush]
    F --> C[Confirmed manifest and local install]
    C --> K
    C --> M[Independent compaction]
    M --> C
```

<a id="d04"></a>
## D04 表声明、物理 schema 与文件布局

### D04.1 逻辑声明和物理声明

保留现有 `keys`、`primary_key`、`partition_key` 和 `sort_key` 的类型与标识约束。移除物理索引不放宽 Put 的字段、NULL 和 key 类型校验。声明的非前缀条件仍可通过扫描完整执行，但不再承诺专用 postings。

本设计区分四个键概念。主键（PK）确定记录身份。访问键表示声明的定位能力，不等同于记录身份或物理排序。

| 概念 | 合同 |
| --- | --- |
| `partition_key` | 用户声明的逻辑分区字段，必须是 PK 的子集；声明本身不要求独立目录或文件。 |
| PK | 记录身份和 upsert 对象。物理编码顺序为 partition 字段、属于 PK 的 sort 字段、其余 PK 字段，按稳定字段路径去重。 |
| 聚簇键 | `cluster_by` 指定的数据文件排序字段。默认顺序为 sort、partition、PK，去重后补齐完整 PK。该默认值不代表所有分析场景的最佳布局。 |
| 访问键 | 首轮专用访问键为 PK 和聚簇前缀。其他声明 key 不自动生成精确索引，只能使用适用的统计、显式 Bloom 和后续扫描能力；这些 key 不在首轮专用访问键覆盖范围内。 |

本节只定义键的含义和写出要求。访问键的候选组合和查询执行算法属于 read path 待办。

新增表级 `PhysicalLayoutSpec`，仅由 Catalog 编译为稳定字段路径：

| 字段 | 首轮定义 |
| --- | --- |
| `cluster_by` | 可选的已声明 key 字段路径顺序；省略时为 sort、partition、PK 拼接并去重 |
| `bloom_keys` | 要建立文件 Bloom 的 named KeyID 列表；默认空 |
| `layout_version` | 编译后的物理布局版本；与逻辑 schema version 分开保存 |

`cluster_by` 只允许已有、可排序、满足现有 key 非空约束的字段。不允许 Dynamic 路径、Float64 或任意 SQL 表达式进入首轮聚簇键。最终排序补齐 full PK 作为稳定 tie-break。用户 timeline 的逻辑顺序仍为 partition、sort、PK；物理默认顺序改变不改变用户要求的 ORDER BY。

首轮不推断时间字段，不按用户自动建立对象目录，不自动创建时间桶。修改表的布局或 Bloom 声明需要新表导入；不提供在线 ALTER。未来若支持在线索引构建，必须另行定义覆盖范围和缺失回退协议。

### D04.2 物理列

顶层用户字段使用稳定 FieldID 映射，例如 `f_17`，不再统一封装在 `row: struct` 下。结构化字段内部仍保持 Struct/List，不无条件扁平化。目录保存 schema fingerprint 和逻辑到物理的映射。用户名字变化不能改变字段身份。

隐藏列包括 `__kivo_revision` 和 `__kivo_mutation_ordinal`。PK 的 typed 列保留在数据中。query adapter 隐藏系统列并恢复逻辑字段名。文件 ordinals 由 winner 选择和最终排序后的位置确定，不写入业务字段。

Dynamic 保留 unshredded Variant 和原 Arrow extension metadata。不得将其转换成 JSON 文本或将不支持的值变成 NULL。文件 footer 不是 schema 权威，reader 必须与 pinned Catalog/schema 描述比较。

### D04.3 文件、统计和稀疏边界

使用流式编码和有界批次。目标压缩文件大小为 128 MiB，硬上限为 256 MiB。小 flush 可以产生小文件，不为等待目标大小而无限保留 Tail。编码器写入有配额的临时文件，不返回整文件 Vec。工作集包括输入批次、Vortex scratch、校验缓冲和 footer 状态；不能只限制 sink 字节。输出超硬上限时，在发布前按行边界切分并重建。每次失败都缩小非空行区间，重建次数有界。单行可表示性必须在 durable decision 前证明，见 D08.1；不能让已成功 Put 因格式上限永久阻塞 C。

首轮上传采用单独计费的整对象缓冲，复用现有 create-only Put 语义，不承诺流式网络上传。全局上传缓冲默认 256 MiB，一次最大文件占满该预算；哈希、重试和传输共享同一份 bytes，不能另复制整对象。上传缓冲与每 worker 64 MiB 编码工作集、Range 预算分别计费。数据对象上限改为 256 MiB，元数据仍受各自小对象上限约束；不能只提高现有 max_object_bytes 而不调整账本及配置验证。

构建 owner 在创建临时文件前预留空间，在接受上传前取得缓冲许可。冻结文件以固定 length/digest 重开并校验，任何内容变化都失败。取消观察不删除实际编码、哈希或上传仍使用的文件。失败重切分先等待旧 I/O 结束；输出重新分配 FileID，旧 ordinal 不复用。重试仍使用原 key、字节和条件；未知输出身份按 D09.2 解析。临时文件及许可在实际工作结束且不再承担重试/恢复责任后释放。单个超限值不通过无限重切分处理。

`FileState = (DataFileRef, deleted_selection)` 是同一 manifest 下的数据描述与删除集合的逻辑组合，不要求两者存入同一目录行。`DataFileRef` 固定文件身份、大小、行数、schema/layout、聚簇范围、稀疏边界、可选 Bloom 和校验描述符。D05.2 的 zonemap 分片保存文件字段及带类型的列统计；独立 `deletions` 表保存删除集合引用。删除集合属于固定 manifest 的 C。只有数据重写才分配新 FileID。

首轮对可排序标量列保存保守 min/max、null count 和物理 row count。Float64、Dynamic、复杂容器的 min/max 暂不用于排除。统计缺失意味着不能据此裁剪。删除行仍在物理统计内，因此统计可以过宽，但不能把物理 count/min/max 直接当成可见关系的精确聚合结果。

稀疏边界每 8,192 个物理行记录一个聚簇 tuple 和起始 ordinal，最后记录文件末端。等值重复键必须包含全部可能重叠的相邻区间。边界只缩小候选范围，扫描仍执行完整谓词。该粒度是逻辑行范围，不承诺对应一个 Vortex 压缩块。

文件内部布局、编码和可用的 zone statistics 复用 Vortex。当前 Variant 的文件级统计限制通过顶层列映射和标量统计路径隔离；若锁定版本仍不能选择性生成统计，文件目录保存必要标量摘要。不得为启用统计改变 Dynamic 语义。

<a id="d05"></a>
## D05 新对象图与持久化目录

本节定义三类目录。**zonemap 分片**是按聚簇最小值排序的文件元数据数组。**`deletions` 表**按 FileID 关联累计删除集合。**精确目录**把完整 typed PK 解析为唯一 live 文件位置，或证明该 PK 不存在。分片包络是分片内所有文件聚簇范围的保守并集边界。`pk_covered` 表示同一发布版本的精确目录是否完整覆盖某文件。

```mermaid
flowchart TD
    C[Table CURRENT] --> R[Complete manifest root]
    R --> Z[Zonemap index and shards]
    R --> V[Deletions table]
    R --> P[Exact directory recovery references]
    R --> O[Operation directory]
    R --> H[Revision and schema coverage]
    Z --> D[Vortex data]
    Z --> S[Sparse boundaries and optional Bloom]
    Z --> K[Integrity descriptors]
    V --> E[Per-file delete selections]
    O --> X[Original result segments]
    H --> X
```

Operation 和 Revision 是协议目录。它们与 GC 继续使用 IPC 树和 pack。该例外不适用于 PK、文件元数据或删除集合。

### D05.1 格式与身份

当前 manifest 使用 discriminator `kivodb.manifest/analytics-1`。对象使用独立 `rust-analytics-1` 前缀和不可复用的对象 key。启动先检查 Catalog、table CURRENT 和本地 store 格式，再打开任何数据解码器。不兼容目录返回 Unsupported；不自动重新初始化，不替换现有权威。

manifest 是完整快照根，不是需要重放历代 manifest 的 delta。根记录 table/history、generation、C、schema 引用、各目录根和总计数。generation 与 C 独立，允许相同 C 下多次 compaction 发布。

每个对象引用具有 key、opaque version、length、SHA-256、对象种类和格式版本。保留的协议树 PageRef 额外包含页范围、解码大小上限及计数。zonemap 和 PK 对象使用各自 schema，不套用 PageRef。描述符不能将某个旧文件的 ordinal 重新解释成新文件位置。

### D05.2 三类目录的存储、更新与权威

| 目录 | 表示与更新 | 权威与生命周期 |
| --- | --- | --- |
| zonemap | 内存 Arrow array，S3 单批 IPC。分片行按 `(cluster_min, file_id)` 排序，含带类型统计、sparse、可空 `bloom_<KeyID>` 和 `pk_covered`。 | manifest 固定 index 与分片。旧视图保留旧数组和对象引用。 |
| `deletions` | 按 FileID 排序的完整 IPC 表。每行保存 row_count、cardinality、mode 和可空 selection 引用。Flat 指向一个完整单文件删除对象。 | 删除状态属于同一 manifest。它不是需要重放的历史删除链。 |
| 精确目录 | 本地 bbtree 不可变 mmap 分片，加最多三个 L0 和一个累计 T。S3 保存 PK 分片目录、分片和每 generation 的 delta。 | S3 已发布状态是恢复权威。本地版本固定 history、generation 和 C。 |

zonemap 默认每片最多 4,096 行。分片更新可以切分和合并。未变化分片复用 ObjectRef。仅改变删除成员时，构建器不修改对应 zonemap 行。加载器建立一项对应一个 FileID 的 `HashMap<FileID, FilePosition>`。包络保存分片的最小 cluster_min 和最大 cluster_max；文件范围重叠时，范围筛选必须保留所有重叠文件。

PK 分片最多 1,000,000 条。查找先查由新到旧的 L0，再查 T，最后查一个候选分片。内存层 tombstone 屏蔽旧分片位置；分片只含 live 条目。T 重建与分片重写构建私有新版本。旧 ReadView 保留旧版本。分片重写只改收到条目的分片；相邻小分片只有同时收到更新且满足合并规则时才合并。重写并行度为 1。

`exact.memory_bytes` 默认 512,000,000 B，全局共享。账本包括保留的内存层和构建预留；T 重建预留按已测构建峰值加余量计算，不使用旧方案的 `2 × T + L0` 公式作为证明。内存压力选择 T 最大的表请求重写。mmap 页属于 OS page cache，不计入该内存层额度。`exact.local_bytes` 默认 8 GiB；删除失败的文件继续占用磁盘账本。完整资源口径见 [资源设计](kivodb-resource-management.md)。

每次 manifest 发布产生一个 PK delta run，包括 C 不变的 compaction 和没有 PK 变化的发布。delta 固定 table/history、parent generation、generation 和 checkpoint。无变化时写零行批次。恢复拒绝 generation 缺口、错 history 和冲突重复。

PK snapshot 是分片目录及其引用的全部分片。分片目录先存分片行，再存稳定文件编号字典。分片 value 是 32 字节的 stamp、文件编号、ordinal 和标记。分片重写完成后，manifest 的 `pk.snapshot` 和 `snapshot_generation` 指向新 snapshot，`deltas` 清空。本 generation 的 delta 保存在 `covered_delta`，作为已被 snapshot 覆盖的发布证据，恢复不重放它。其他发布追加 `deltas`。

当前恢复链字节上限为 775,926,618 B，代码常量为 `exact::persist::RECOVERY_BYTES`。恢复链大小等于 snapshot 分片目录、全部分片和之后全部 delta 的字节和，不含不重放的 `covered_delta`。发布器在下一个 delta 会超限时先重写分片；内存压力可以更早触发。发布器再次检查重写后的总量；单独 snapshot 超限时返回资源错误。系统没有固定 generation 数上限。

该上限来自 IX-S0-01(b) 的 B10 修订。原验收阈值为 1 GiB 和 60 s。本地 SeaweedFS 单次 10M fixture 测得 517,284,412 B 和 5.359 s；后续预算按 1.5 倍修订为 775,926,618 B 和 8.039 s。时间值只用于同类 fixture，不是生产超时或真实 S3 保证。决定和日志见 `tmp/index-review/ix-s0-01-decisions.md`。本任务没有重测。

正常重启校验本地安装记录与远端权威，读取 snapshot 元数据和 delta，复用有效本地分片；分片 GET 为零不表示全部 S3 GET 为零。卷丢失时恢复器下载分片并重建内存层。整个索引恢复期间 Q 等待，写入准入关闭。恢复器完成校验和安装后才能开放准入。

Close 释放 owner 持有的内存层与 mmap，保留已安装分片及安装记录，并清理未发布临时文件。DROP 退休本地分片；旧视图仍持有的映射和 lease 继续有效。启动清理未被安装记录引用的遗留文件。索引恢复不扩大 WAL 对永久卷丢失的 durability 承诺。

三类目录使用的格式标识、字段顺序和可空性见 [格式规范](docs/index-persistence-format.md)。JSON 仅保存控制描述符，不保存 PK、删除成员或统计值。发布器先确认子对象身份，再冻结父对象。Unknown 解析和保护 registry 遵守 D09。

#### D05.2.1 保留的协议与 GC 树

Operation、Revision 和 GC 继续使用 `storage/analytics/tree/`、`pack.rs` 和共享 page codec。这是 S6 已批准的保留子集。Primary、File 和 Selection 树已退役；系统不把它们当作 fallback。

协议树的同步算法只消费已验证页。异步 owner 负责预取、额度和实际工作完成责任。构建器按有序批次复制受影响节点，失败不改变已发布根。IPC 字节上限、完整 separator、至少两个 child、四 child 可表示性和深度上限继续约束这些树。算法返回私有候选及子对象在前的依赖顺序；发布 owner 确认子 pack 身份后才编码父页。旧 PageRef 继续保护整个 pack。

bbolt v1.4.3、revision `68e6b96e6b74ebc396ac1aa7186c92e616960bd1` 是保留树的算法参考，不是 bbtree 的格式依据。Kivo 维护自己的协议树实现。PK 的 ownership、故障语义及协议树例外见 [精确目录合同](docs/index-tree-contract.md)。

### D05.3 与存储无关的精确目录合同

精确目录使用 D04.1 定义的完整 PK 编码。字段顺序、类型和 codec 共同组成 comparator identity，并随 history 固定。点查、前缀扫描、删除、后台 Q 批量解析和恢复使用同一映射。字段重命名不改变稳定 FieldID；不能把不同 comparator 的条目混入同一版本。

逻辑 live 条目为 `(typed PK, VersionStamp, FileRow)`，其中 `FileRow = (FileID, ordinal)`。每个固定版本内，每个 PK 最多有一个 live 位置。FileID 通过 D05.2 的内存映射解析为当前生成的文件元数据，分片中的文件编号通过 snapshot 的稳定文件字典解析，不再使用原型叶页的文件 key 表。解析结果必须验证文件成员、ordinal 范围和同一 C 的删除集合。旧快照不能使用新 generation 的删除状态。

写侧消费者定义行为 trait，composition 注入实现。以下是行为要求，不固定 Rust 方法名或磁盘格式；组件已确定为 bbtree 分片 file map。

| 操作 | 输入与输出 | 合同 |
| --- | --- | --- |
| 点查与批量点查 | 固定版本、完整 typed PK → live 或已证明的 absent | 保留请求关联；Tail locator 优先；错误、未覆盖及未恢复状态都不是 absent。 |
| 前缀扫描 | 固定版本、typed PK 前缀与输出预算 → 有序位置流 | 只按同一 comparator 的前缀解释；完整输出范围；I/O 或解码错误不能成为成功 EOF。此处不实现查询候选算法。 |
| 批量 upsert | 私有候选版本、按 PK 有序的最终变化 → 候选版本 | checkpoint 和 compaction 均按最终变化接受逻辑批次。Kivo 先按原 mutation 顺序选 winner，再排序构建目录。构建失败不发布部分批次。P3 覆盖批次中途失败、CAS 前失败、Unknown 和旧视图释放；Unknown 先按原发布身份解析，不能让旧视图看到候选位置。 |
| 版本 pin | ReadView 的 history、generation、覆盖 C → 固定目录版本 | 新版本发布后旧 pin 仍返回旧位置；最后一个 pin 释放前不得回收对应状态。组件没有原生版本能力时，适配层必须证明该合同。 |
| 导出 | 固定覆盖点与版本 → 完整有序条目流及覆盖描述 | 输出受字节预算约束，失败明确传播。导出只描述已固定状态；它不能代替 Kivo 的 manifest 发布。 |

目录实现必须支持条目总量大于内存容量。Kivo 按 D05.2 分别核算内存层、构建工作区、本地磁盘和元数据。旧视图保留其 lease。OS page cache 不属于内存层 quota，因此该 quota 不是进程 RSS 上限。配置与容量错误归 `common::config` 和 Kivo 的资源合同。

delete winner 从新版本的 live 映射中删除该 PK，并把旧行加入累计删除集合。用于恢复的 delta 和内存 L0/T 保留删除标记。在线查找只按固定视图检查这些有界层，不读取远端 delta 历史。Tail locator 仍保存自己的 tombstone。

若 `pk_covered=false`，精确解析仍须覆盖这些文件后才能证明 absent。IX-S5-05 已实现真实 reader，固定 manifest、文件身份、schema、行域和删除集合。当前文件使用单个 flat segment；reader 在 I/O 前按完整编码对象预留额度，下载完整 segment，再投影 PK 及必要系统列。该实现不承诺网络只传输 PK 列。该任务属于写侧，不属于查询 read path。所有未覆盖候选文件解析完成后才能证明 absent。目录命中必须验证当前 manifest 成员及 live 状态。远端 delta 在 compaction 发布前必须完整记录搬迁；pk_covered=false 只允许本地目录安装滞后，不能让恢复链滞后。标记翻转也发布新 generation。能力未就绪时返回明确错误，不推进 Q/C。组件只读 map 本身不能证明 Kivo 的版本 pin 或批量原子发布合同；Kivo 的发布和生命周期验收负责这些边界。

### D05.4 原操作结果

operation ID 由独立生成器在请求接纳后、revision 分配前生成，采用时间有序且唯一的编码；不修改 publication/history 使用的全局 fresh_id。IR-P2-08 固定回拨、同刻并发、序列耗尽和重启策略。运行期生成顺序单调，重启后不复用 ID；不承诺跨重启严格排序，也不以 ID 推导 revision。已返回 opaque ID 保持原字节精确解析。

operation 目录映射 operation ID 到原结果 segment 的精确位置。revision 目录覆盖完整连续历史，包括 schema-only 和 result-only revision。原结果 segment 有界，可包含多个操作。首轮不实现过期。

`resolve_operation` 捕获同一 publication 状态中的持久化结果根与 `(C,I]` 内存结果。先查已接受/内存状态，再按需读取持久化结果。两侧覆盖必须无缝交接。远端 cache miss、超时和未知发布都不能返回 NotCommitted。

<a id="d06"></a>
## D06 S3 Range、完整性与缓存

本节读取、验证消费和缓存流程是 R 类设计。W 负责生成及发布完整性描述符；其消费端只有写路径确实依赖时才列为 B 类接口骨架。本节不要求在 write path 重构中实现完整 Range reader 或缓存。

S3 支持单次 GET 的一个连续 byte range。Kivo 将其实现为 `[start,end)`，传输层转换为 HTTP 的 inclusive end。首轮不发送 multipart multi-range 请求。

### D06.1 两层接口

`object_store` 的拟议 `read_range(pin, range, budget)` 只负责固定 key/version、范围、长度、请求资源和返回内容身份。返回值不得声称已验证整个对象 SHA-256。超时、条件失败和不支持 Range 分别保留错误类别。

`engine/storage` 的 `VerifiedReadAt` 持有数据对象引用和校验描述符，为 Vortex 提供 positioned reads。它才负责将物理返回字节与被 manifest 认证的分块 hash 对照。已知对象长度来自 descriptor，不为每次读取另发 HEAD。

### D06.2 校验描述符

数据文件按原始对象字节划分固定 256 KiB 块，尾块保留实际长度。每块保存 SHA-256。描述符记录 format、history、对象 key、length、whole digest、块大小和按序块 hash；描述符本身通过普通 ObjectIdentity 整体校验。

描述符在文件编码完成后生成，与数据一起上传，并被文件目录固定引用。不得把描述符放在一个必须先信任未校验 footer 才能定位的位置。256 MiB 数据文件最多 1,024 个块，hash 表大小可直接界定。物理空文件不作为 data 文件发布。

一次读取的流程为：

1. 验证范围和算术溢出。
2. 从 pinned 描述符确定覆盖的完整校验块。
3. 查找已验证块缓存，并合并缺失的相邻块请求。
4. 带固定版本条件执行 Range GET。
5. 验证返回版本、Content-Range、总长度和实际 body 长度。
6. 校验每个完整块，成功后才发布缓存条目并返回请求切片。

footer、schema、布局和数据段执行同一规则。块 hash 没有校验通过之前，不能让 Vortex 解释这些字节。HTTP 200 返回整个对象时，仅在请求本来覆盖整个对象且长度预算允许时接受；其他情况报 Unsupported，不能无界缓冲。

一次小查询仍可能读取若干校验块，而不是只读取几条记录的净字节。Range 请求数、块放大和合并过读必须计量。第一版采用固定范围合并，不增加自适应整文件预取算法。

### D06.3 缓存与请求合并

复用 Vortex 的 coalescing 和 segment scan 能力。适配器提供后端约束，默认最大合并请求 8 MiB、允许间隔 256 KiB；校验块扩展后不得突破请求预算。Kivo 不建立第二套无界预取器。

元数据缓存与已验证数据缓存独立计量。key 包含完整对象身份；块缓存另包含块号，Vortex segment 缓存另包含文件身份和 segment ID。不能只按 S3 path 或 FileID 的短字符串复用内容。

后续 read path 实现时必须提供有界内存缓存；本地磁盘块缓存可配置，默认关闭。本计划只保留其设计。两者都是可丢失加速状态，不属于权威 manifest。磁盘缓存再次载入时重新校验。并发 miss 共享同一实际读取任务；一个等待者取消不撤销其他消费者所需的 I/O。淘汰条目但仍有外部引用时，预算继续由最后的 owner 持有。

实际 I/O owner 同时持有源对象保护 pin。即使所有等待者取消，也必须在实际读取结束后才释放该 pin，避免 collector 与仍在执行的 range read 竞争。

<a id="d07"></a>
## D07 位置集合与 ReadView

### D07.1 两种位置域

- `MemRef = (history, RunID, revision, row)`，只引用该 run 的 Arrow 数据。
- `FileRow = (history, immutable FileID, ordinal)`，只引用排序完成的物理文件。

位置集合携带完整域和 span。row ordinal 为 u64，不能截断为 u32。需要 bitmap 时以最多 65,536 个位置分一页，页号为 u64。布局重写后分配新 FileID，所有旧位置仍归旧快照所有。

当前 `RowSelection` 支持 `All`、`None`、`Ranges`、`Positions` 和 `Bitmap`。Ranges 是有序、不重叠半开区间；Positions 严格递增。内存 Bitmap 复用 Arrow 位图。持久化对象固定 domain、span、cardinality、encoding 和 encoding version。持久化 Bitmap 的 Binary payload 恰为 8,192 字节。局部位置 `p` 对应字节 `p / 8` 的第 `p % 8` 位，最低有效位为第 0 位。末页 span 外的位必须为零。解码必须检查长度、span 外的位和 cardinality。

构建结束时比较可用表示的大小，保持确定性 tie-break。查询不得为统一接口将所有表示先展开或转成 Roaring。交集只有在相同 row domain 中才有意义。扫描批次内部可以使用 Arrow mask，但它不是业务列的 NULL validity。

持久化累计删除集合使用 `SelectionRoot(domain, span, cardinality, mode)`。当前 mode 为 All、None 或 Flat。All 表示整文件删除；None 表示没有删除。两者没有 payload 引用。Flat 指向一个 `analytics-file-selection/1` 对象。跨文件 `analytics-deletions/1` 表保存该引用与计数。

Flat 对象按 page number 排序，列为 `number: UInt64` 和 `payload: Binary`。payload 内嵌一条 `analytics-selection/1` 页消息。page number 为 `ordinal / 65536`；末页 span 截断到文件行数。每页独立选择 All、Ranges、Positions 或 Bitmap；空页省略。完整对象成功解码后，缺少页号表示该页没有删除。引用对象缺失或解码失败必须报错。

Flat 不使用 Selection 树、PageRef 或跨对象页引用。文件删除状态变化时，writer 写出该文件的完整新对象；未变化文件复用旧引用。解码器验证完整 domain、严格页序、payload、cardinality 和对象字节上限；对象最多含 65,536 个非空页。根 cardinality 等于各页计数的 checked-sum。完整选中收敛为 All，零选中收敛为 None。内存 Tail selection 保持独立 MemRef 域。字段与编码见 [格式规范](docs/index-persistence-format.md)。

### D07.2 ReadView 组成

ReadView 固定以下不可变值：

- table/history、schema、manifest identity/generation、C 和 Q；
- 精确目录不可变版本（分片、T、L0）、zonemap 和原结果目录引用；
- base 文件在 C 时的删除集合引用；
- `(C,Q]` 对 base 的删除位置增量 `base_overlay`；
- Tail 最新 PK locator，以及每个 raw run 的 live 位置集合；
- Tail buffers、资源 leases 和对象保护 pins。

对文件 F，可见集合为 `All(F) - deleted_at_C(F) - base_overlay(F)`。对 Tail run，只扫描该 ReadView 的 live 集合。查询谓词不能改变这两个业务可见性定义。

持久化删除集合可以冷加载，query 不需要因此查询 PK。旧 ReadView 的 bitmap 页面和 overlay 不可被新 Q 或 compaction 修改。

<a id="d08"></a>
## D08 Write Path 与后台 Q 发布

### D08.1 前台不增加远端依赖

保留现有 Put acceptance、typed 校验、Dynamic 转换、digest、revision 分配、WAL durable receipt 和 I 发布合同。准备阶段必须验证布局字段、完整 cluster tuple、key 和单行/原结果的持久化可表示性，但不访问 base，也不构建持久化索引。使用 common::config 派生的同一组限制，不能另取 SchemaLimits 默认值。格式超限在 durable decision 前整批拒绝，返回可匹配的输入或资源错误；不能写成成功 WAL 后交给 checkpoint 拒绝。

保留的协议与 GC 树页面检查覆盖最小叶页、双 child 根和四 child 内部页。新的三类目录在选型及格式实现时分别证明单值可表示性，不能把该原型约束扩展为统一树格式要求。原结果检查覆盖最大 revision/observed C 数字宽度和完整 outcome；schema-only 记录在 Catalog 接受定义前检查。单行数据及必需元数据必须有已验证的最坏编码上界；无法证明时，在本地有界预检实际编码该行，保留该编码方案作为单行文件 fallback。预检必须覆盖尚未分配的 revision 等系统列的最坏开销，不能把当前测试编码大小当作未来上界。文件 footer/schema、Dynamic 和编码 scratch 也计入限制，不假定压缩会缩小。P0 必须以边界 fixture 证明这些检查覆盖 writer；未证明的类型/大小不能放行。单个 revision 的 Q 状态上界同样在决定前检查，见 D08.2。

同一批次允许重复 PK，WAL 保存原 mutation 顺序。最后 mutation 决定该批次后的可见值；原 affected_rows 仍是原操作结果，不改成 winner 数量。无效但后来被覆盖的输入行仍使整个批次失败。

accepted work 的取消只撤销观察。Q 的速度不会改变已经成功的 Put 结果。由于 Q backlog 导致资源不足时，新的 Put 可以在现有准入位置被拒绝；已经接受的工作保留完成责任和容量。

### D08.2 Q 私有构建

每个 history 只有一个 Q 构建 owner。构建捕获 `(base identity, generation, epoch, old Q, target T)` 和完整 raw interval。可以并行执行页面 I/O，但发布顺序不能乱序。

1. 按完整 revision 边界选取有界 microbatch。
2. 对本轮 mutation 按 PK 找到最终状态。为此前 locator 中的旧 Tail live 位置清除 live 标记。
3. 对本轮首次进入当前 Tail locator 的 PK，批量查持久化 PK 目录。按所选实现的访问单位合并请求，不能为每行发独立 GET。
4. 如果 base 条目为 live，将其精确 FileRow 加入 `base_overlay`。absent 不增加位置。
5. locator 写入本轮最终 stamp、kind 和可选 MemRef；live winner 的位置加入相应 Tail selection。
6. 已存在于 Tail locator 的 PK 不重复查询 base。第一次覆盖时记录的 base 屏蔽持续有效，即使后续 mutation 变成 delete。
7. 校验 root、位图和 lease 完整后，在短 publication 临界区复核 captured state 并一次推进 Q。

构建中的 `(old Q,T]` 不可被读者观察。若 checkpoint 改变 epoch/base，构建结果作为 stale 丢弃，重新捕获。锁外完成 I/O、CPU、quota acquisition 和 bulk release。

首轮允许在私有状态内分块处理一个 revision，但不 spill Tail locator/overlay，也不分段发布 revision。准入按 mutation 数、typed key 字节和最坏路径复制/selection 开销估算单 revision 的临时及长期增量；超过单 worker 工作集或可保留状态上限时，在 durable decision 前拒绝。处理时同时保留旧 root 和私有新 root；相同共享节点只计一次，新增节点在分配前扣账。published locator、overlay 和旧读者所留节点不计入临时 64 MiB 后立即退账，而属于独立 retained-state 预算。

接受输入时预留它推进 Q 所需的状态额度，Q 发布将该额度转交不可变节点 owner。后台不能因消费者已取消而退还额度。旧读者可能阻止额度回收，此时限制新准入，不能回收旧快照。survivor rebase 额外副本使用 D09.2 的独立 handoff，不借用 accepted work 的完成空间。

一次查询 `country='CN'` 时，Q 内的新版本即使已经改为 `US`，旧 CN 行也必须被 overlay 屏蔽。若这个新版本仍在 `(Q,I]`，旧 CN 行仍可见。这是独立于 query predicate 的规则。

### D08.3 Q 失败与进度

Q 与维护共用 [W-12 错误分类表](kivodb-rs-design-review-plan.md#retry-classification)，不另定义分类。失败入口保留 typed source、构建阶段及失败区间。瞬时 I/O 在固定对象身份下按有界轮次重试；每轮的尝试次数与总时长有界。单轮耗尽进入 WaitingRetry，由定时调度经有上限退避自动开始下一轮，不依赖新 I 通知或人工 resume。只有实际工作结束后才能开始替代轮次，不能把 Future 超时当作工作停止。

每 history 只有一个 Q owner。状态包括 Running、WaitingRetry、Stopped(reason, failure_epoch, failed_interval) 和 Closing。WaitingRetry 封闭新写准入，保留已 accepted 完成责任、旧 ReadView 和失败记录。显式 `resume_indexing(expected_failure_epoch)` 可以提前唤醒瞬时重试，但不重置活动轮次预算、不创建第二个 owner。

ResourceExhausted 进入 Stopped，容量释放或配置验证后显式 resume；有效预留仍不足视为预算模型缺陷。Unsupported 只有所需能力就绪后才能显式 resume。Corruption、身份/coverage 错误和内部不变量失败停止自动恢复，修复后经 fenced reopen/recovery 验证，不能仅清错在线 resume。其他错误按共用表处理，未分类错误默认终态并在 health 暴露。

自动恢复和显式 resume 都检查 history、failure epoch、base/generation、能力和容量，不能越过 publication pause、Unknown、DROP 或 Close。从当前已发布 Q 的下一完整 revision 重新捕获输入，不复用半成品、不跳过失败区间；base/epoch 改变后放弃 stale 私有结果。等待生命周期门时不得忙重试。只有成功处理失败区间且其他健康门和容量均允许，才能重新开放写准入。

Q backlog 同时统计 revision 数、逻辑字节、retained bytes 和最老年龄。输入限流不是内存硬上限。新准入按容量和 high/low watermarks 控制，并为已接受 work、Q 和 checkpoint 留出独立完成容量。

旧快照保持有效。已覆盖 target 的 waiter 按原合同成功；未覆盖 waiter 返回明确失败、超时或取消，不能读取旧 Q 后假装满足要求。已经返回失败的 waiter 不因恢复而改写结果，调用者可重新等待。health/progress 保留最近失败、失败区间、轮次、下次重试及 Q/C 进度，不能在失败区间未完成时报告恢复。

<a id="d09"></a>
## D09 增量 checkpoint 与原子安装

### D09.1 捕获和构建

checkpoint 捕获当前 ReadView，并令 `T = captured Q`。它只拥有 `(C,T]`，不在构建时扩大输入。`T=C` 且无独立维护变更时是 no-op。

1. 验证原操作结果及 revision 覆盖完整。
2. 从 captured Tail locator 取 `(C,T]` 的最终 PK 状态。live winners 取完整 typed rows；delete winners 保留删除状态。
3. 按 schema/layout 分组，执行有界排序；超过内存预算时使用显式 spill。
4. 按 cluster tuple 和 PK 排序后构建 Vortex 文件，分配 FileID 与最终 ordinal。
5. 生成文件统计、稀疏边界、可选 Bloom 和完整性描述符。
6. 将 captured `base_overlay` 合并到旧文件的持久化删除集合，写出发生变化文件的完整 Flat 对象。新文件初始为 AllVisible。
7. 对变化的 PK 批量更新精确目录；live 指向新文件，delete winner 删除该 PK 条目。
8. 写入 `(C,T]` 的全部原结果及 schema/revision 覆盖，不只保存 live winners 的结果。
9. 构建变化的 zonemap 分片、完整 deletions 表、精确目录候选、本 generation 的 PK delta（需要时含 snapshot）及协议目录，并完成本地逻辑 proposal；按 D09.2 自底向上冻结远端引用和完整 manifest。

常规 flush 不读取全部 base 数据来寻找旧位置。Q 已提供这些位置；本地精确目录、受影响删除集合和原结果元数据参与维护。未变化的数据文件、zonemap 分片和可复用目录对象保留原对象身份。

同一文件多次 checkpoint 的删除集合是该 manifest 下的累计精确集合，不形成每次查询都要重放的无界 delta 链。文件间可复用未变化的对象；单文件 Flat 对象整体重写。原结果也不串成必须遍历全部历史的查找链。

### D09.2 发布与安装状态

```mermaid
stateDiagram-v2
    [*] --> Captured
    Captured --> LocalReady
    LocalReady --> Uploading
    Uploading --> Uploaded: freeze children then parents and root
    Uploaded --> Preparing: pause Q and freeze survivors
    Preparing --> Prepared
    Preparing --> Uploaded: pre-CAS failure, release pause
    Prepared --> InFlight
    InFlight --> Confirmed
    InFlight --> Unknown
    InFlight --> Rejected
    Unknown --> InFlight: retry original identity
    Unknown --> Confirmed: exact authority observed
    Confirmed --> Installed
    Rejected --> [*]
    Installed --> [*]
```

上传前取得构建、临时文件和安装 handoff 预算；每次上传另取 D04.3 的整对象缓冲。上传使用 immutable create-only key。LocalReady ticket 只表示固定输入的本地 DAG 和不含远端引用的叶产物已完成，owner 持有源文件、预算、parent identity 和逻辑引用；它不是最终 remote manifest，也不保证尚未得到的 opaque version。LocalReady 分配稳定 publication ID，本地引用不能伪装成 ObjectIdentity。票据是观察，不取得文件生命周期所有权。

上传按依赖 DAG 自底向上进行。data identity 确认后，writer 冻结完整性描述符。sparse、Bloom 和文件描述符确认后，writer 冻结 zonemap 分片，再冻结 zonemap index。单文件删除对象先于 deletions 表。PK 分片先于 snapshot 分片目录。每个 generation 的 PK delta 必须在 manifest CAS 前确认。Operation、Revision 仍按子 pack、父 pack 的顺序冻结；该 pack 规则不适用于三类数据索引。

每个父对象等待全部子引用获得完整 key/version/length/digest 后才冻结并上传。无依赖对象可以在预算内并发；循环依赖必须拒绝。只有 Uploaded 状态持有完整且不可变的 manifest identity。本地 DAG、journal 和上传结果必须受工作集及临时空间额度限制。

proposal journal 区分 LocalRef、FrozenBytes 和 RemoteIdentity，保存已确认子对象与每个已发出请求的原 key/bytes/condition。中途失败复用已确认对象；冻结过的父字节不得按新子版本重编码后覆盖原 key。create-only 响应未知时，固定 key 读取并校验原 length/digest，获得精确后端 version，或重试原请求；无法解析就停止该分支，不能猜 version 后继续。未开始 CURRENT CAS 的 proposal 可放弃，但实际 I/O 必须收尾，未知输出继续受保护，不能当成确定不存在。CURRENT CAS 一旦开始，只能解析原 publication。

每个 history 的 flush 和 compaction 共用一个 publication owner。上传不持 publication 锁。进入安装准备前复核父 manifest；随后暂停 Q 发布、改变 epoch 并等待旧 Q worker 退出临界阶段。I 和已接受工作继续完成。

在新 base 下，从原 raw mutations 重建 `(T,frozen Q]`：重新定位被覆盖的 base 位置、生成 survivor locator 和 selections。不能原样复制旧 FileRow，因为 T 时写入的新文件可能已成为 survivor 的覆盖对象。重建可执行有界远端元数据 I/O，但发生在 CAS 前且在锁外。

handoff 的状态额度必须覆盖所服务 history 的整个允许 Tail 状态上界 R，加上新根及安装固定开销；compaction 的 T=C 同样适用。R 按允许的最大 mutation/key 数及最坏 base 位置分布推导，覆盖 rebase 后新增的 overlay 页面，不能只测当前 root 字节。上传期间 survivors 可增长，但 Q 的 retained-state 准入不能超过 R，因此不依赖捕获时的较小估计。旧状态仍在原账本中，新副本从 handoff 扣账，构建 scratch 另计。配置不满足此关系时不启用该维护配置。安装后新节点转入 retained-state 账本前须取得对应额度；未转入时继续持有原 handoff lease，不能先释放后重新收费。旧读者占用使下一次 handoff 无法预留时，在暂停 Q 之前限制维护及新准入。

暂停后固定 frozen Q，先 join 旧 worker，再在既有预留内分块 rebase。CAS 前任何读取、容量或验证失败都由 pause owner 在复核 epoch 后释放私有 survivor state、撤销自己的 pause 并唤醒原 Q 调度；base、C、Q 保持原值。错误单独记入 checkpoint 健康状态，不能清除独立的 Q failure。已上传 proposal 可有界保留，重试先复核 parent 并重新 freeze/rebase；parent 改变则放弃。不得持 pause 等待旧读者无限释放资源。放弃时在锁外释放工作 owner，上传孤儿仍走保护协议。Unknown 已进入 CAS，不能走此解锁回退路径。

准备完成后，用既有 publication ID 和已冻结 manifest identity 冻结 CURRENT 字节及原始 IfVersion 条件。成功 CAS 或读到精确匹配的 CURRENT 才能确认。未知尝试之后的旧 CURRENT 或 precondition failure 不能证明未提交。

安装临界区同时检查 history、parent、pause epoch 和 frozen Q，切换 base、目录、survivor state、结果覆盖及 C。Q 和 I 不回退。所有可能失败的分配、读取和验证先在 Prepared 阶段完成。锁外释放旧 owner。

Unknown 保留 proposal、源对象、prepared state 和 pause 所有权。沿用现有健康门：拒绝新提交，已接受 Put 继续完成；恢复只解析原 publication identity，不重新绑定一个新 CAS。确认成功却无法安装时阻断该 history，交给 fenced recovery。

新格式发布继承 [W-12](kivodb-rs-design-review-plan.md#w12) 和 [W-13](kivodb-rs-design-review-plan.md#w13)。错误使用共用分类表；typed Unknown 保留 artifact、manifest 或 CURRENT 阶段，不能字符串化成 ComponentFailed。在可能 dispatch CAS 前记录阶段。只有证明未发起 CAS 且实际工作已收尾，才能以新 publication 开始下一有界轮次；未知 artifact 残留只记录诊断并交统一 GC，不阻断 checkpoint 等待清理。

CURRENT Unknown 由单 publication owner 自动调度有界解析轮次。先非 fenced 读取：精确匹配 pending 则安装；仍为原 parent 时允许按 observed version 执行受限 fence；其他 CURRENT 视为分歧并保持阻断。fence 结果必须结构化区分已提交、已确认未提交和仍未知。fence 响应未知保留原请求身份继续解析；未经 install 或确认 fence 生效不得清门。确认 fence 后先收尾原工作、撤销所属 pause，再允许新 proposal；其他 Q/容量门仍独立生效。新格式必须复用 RV-B 第 3、5、7 条验收，不能退回只由显式 API 触发解析。

### D09.3 WAL 和内存回收

只有确认并安装的 C 可以授权覆盖回收，且仍受其他 WAL consumer retention floor 限制。上传完成、CAS 未确认或 compaction generation 增长都不是回收依据。

Tail 的逻辑覆盖变小不等于 Arrow 内存立即释放。旧 ReadView、返回的 batch slice 和 pending work 可以继续持有原 buffers。实际 budget lease 必须跟随最后一个 owner。

<a id="d10"></a>
## D10 独立 compaction 与对象回收

### D10.1 与 Q、checkpoint 的区别

Q 准备逻辑可见性，checkpoint 将新状态持久化，compaction 改善物理布局。compaction 不决定一个新 Put 是否可见，也不成为每次查询的同步步骤。

关闭 compaction 后，查询和 flush 仍必须正确。文件数、旧数据字节和目录深度可能增长，最终触发有界资源错误或后台债务准入限制；“不依赖 compaction 保证正确”不等于“关闭 compaction 后仍保证无限持续写入”。

### D10.2 候选与构建

候选、收益和输出规则以 [compaction-design.md](compaction-design.md) §3.3、§3.4、§3.5 为准。选择器使用同一套确定性规则：

1. 选择器在预算内枚举同 history 的相邻窗口及其子集。多文件候选必须满足行数和字节的规模比例。单文件 purge 使用持久化删除比例。
2. 选择器为每个候选固定参考查询范围、权重和切分计划。高扇出处的合格候选优先；其他候选按读取收益与成本排序。单文件 purge 有有限等待轮数。
3. 输出在行数容量、字节容量和受保护空隙处切分。可跨越空隙和可选非输入边界分别按 §3.5 处理。partition 值变化不强制切分。
4. 构建器用实际输出复核文件数、规模比例、读取收益和严格进度。输出文件数不能增加。元数据边界交叠不能替代 live 行的 ordinal 证据。
5. 没有合格候选时，系统不进入构建。静默只降低扇出初筛阈值，不豁免其他门槛。失败状态、有限尝试和恢复规则遵循 §3.6.2。

compaction 安装即使不推进 C，也必须发布新 generation 及完整 PK 搬迁 delta（D05.2）。compaction 固定 `(manifest generation, C)`，读取该 base 的持久化删除集合，不把当前 Tail overlay 写入 C。它流式扫描 base 的 live rows，按相同 cluster order 有界归并，生成新文件和位置。由于 C 的可见性已经准备完成，这里不从历史版本链重新选择 winner。

B 输入合同为每文件独立的 CompactionInput 流，固定 manifest、DataFileRef、FileState、schema/layout 和 comparator identity。流已应用该 C 的累计删除集合，不应用 Tail overlay，不做业务谓词过滤。每个 batch 包含完整业务列、typed PK、VersionStamp，以及与每行一一对应的原 FileID/u64 ordinal；它保留系统列，不能用过滤后的行号代替原 ordinal。每个文件按完整 cluster tuple 加 PK 非递减输出，ordinal 严格递增。流和逃逸 batch 都持有对象 pin 与 buffer lease，缺页/解码错误不是 EOF。

写侧归并这些有序流，校验输入身份、顺序、边界、stamp 及 PK 目录中的原位置后更新目录。composition 未注入真实输入能力时，reader 返回明确错误并停止任务。零 live 文件仍须证明完整消费和 `live_count = physical_rows - deleted_cardinality`，才可从新文件目录移除；不生成空数据文件、不提前删除输入对象。写侧接口已经接线；该合同不表示查询扫描已经实现。

只对被搬迁的 live PK 更新目录位置，检查原条目仍指向输入位置和 stamp。删除集合可以在输出文件中归零。原操作结果不因数据 compaction 改写。

### D10.3 安装与竞争

compaction 构建使用独立状态，可以和 flush 并行。共同 publication owner 串行提交，已准备的 flush 优先。提交以当前 head 为基础，按 [compaction-design.md](compaction-design.md) §4.2 重验输入身份、累计删除、受保护空隙、实际输出和资源预算。无关范围的 flush 不使候选失效；受保护空隙或身份失效时，执行器放弃未发布 proposal。

提交计算 capture 之后的新增删除 `D_new`。PK 条件 apply 检查原位置和 stamp；跳过集合必须等于位置映射 `M(D_new)`，输出 selection 保存这些新增删除。执行器以 head 的 C、目录和原操作结果构建新 manifest。

安装按 [compaction-design.md](compaction-design.md) §4.3 暂停 Q。执行器只把输入文件的 `base_overlay` 通过位置映射搬到输出文件，复用其余 tail 根。映射缺失或可见性校验失败时，执行器返回错误；自动路径不回退到全量 survivor 重建。安装只提高 generation，C/Q/I 不变。一旦 CAS 开始，系统保留原 publication identity 和 Unknown 解析责任。窗口反馈只缩小后续预算，不取消已发出的 CAS。

### D10.4 对象保护与回收

Engine 维护保护 registry，至少覆盖当前根、旧 ReadViews、查询结果 leases、构建输入、准备安装状态、上传输出和所有 unknown publication。统一远端 GC 处理已被替换的对象、pre-CAS 残留和 fence 后确认未发布的产物。adapter 提供有界分页 list 和 delete；collector 在本系统管理的 history/publication 唯一前缀下枚举候选，覆盖未记诊断就崩溃留下的对象。列表或候选账本都不能推断业务权威或单独授权删除。

root pin 保护整个可达子图，包括尚未冷加载的页面和数据。collector 在锁外有界遍历固定保护根，形成带 epoch 的不可达证据；读取失败或 reader 未就绪不能产生该证据。新 root 注册、从已有 root 派生子 pin、上传输出登记和 retirement 共用 registry 的串行化点。新 root 必须来自已保护根/构建输入和事先登记的输出；禁止凭裸 ObjectIdentity 复活已失去保护的旧 root。新增保护或释放保护都更新 epoch。

对象状态为 Live、Retiring 或 Deleted。collector 在短 registry 临界区复核证据 epoch、完整身份及无保护条件，并原子标记 Retiring。这是与 pin acquisition 的线性化点。epoch 改变则放弃证据，锁外重新遍历。Retiring 后拒绝新 pin 和引用该对象的新 root 注册；不得先检查再在锁外标记。实际 DELETE 在锁外执行，优先使用版本保护删除；版本条件只能保护身份，不能替代 pin 协议。

确定删除后标记 Deleted，原 key 永不复用。删除失败或响应未知时保留 Retiring，固定身份解析或重试；不能重新开放 pin，也不能先退还仍占用的资源。崩溃后若丢失 retirement 证明则先保守保留，不根据旧候选列表继续删除；完成 fenced recovery、重建权威根和未决发布保护后，重新枚举并生成新的引用与 retirement 证明。没有版本保护能力时，仅在唯一 immutable key 和相同不可达/retirement 证明下删除。延迟一段时间本身不是安全证明。

引用扫描从 CURRENT、完整 manifest、活跃发布/Unknown 和全部 registry 保护根出发。缺少来源记录不等于不可达；无法重建保护或完整遍历时保留候选并报告限制。先前未发现或延迟 PUT 后才出现的对象由后续扫描发现，不能把一次枚举视为完整历史。协议或 GC pack 只要仍有任一可达页面就整体保留；unknown publication 未解析前禁止清理其可能引用对象。

首轮不实现独立进程 collector 或远端无 pin 的读者。真实图读取能力未就绪时，只验收受控输入下的回收协议，不执行无证明删除。GC 不是 F2 或 checkpoint 继续推进的前置条件，孤儿诊断不设阻断推进的债务上限。统一容量门只能在 GC 实现和垃圾增长率测量后另行决策。

<a id="d11"></a>
## D11 Read Path 与 DataFusion 接入

本节只交付重构设计，不安排查询执行代码。以下“新增”“支持”和执行步骤均指未来 read path 实现的目标合同。P5 负责细化设计及必要边界。D11.6 的 Bloom 生成和持久化由 W 任务承担，查询消费仍属于 R。

### D11.1 查询入口与快照

新增嵌入式 `Database::query(sql, options)`，返回带 schema、快照信息和资源 leases 的流。table handle 的 query 只允许访问其绑定 table/history，多表查询使用 Database 入口。首轮只允许单条只读语句，不允许通过 DataFusion DDL、DML、外部路径或任意文件 table function 绕过 Kivo Catalog。

`QueryOptions` 包含最低 revision 要求和执行 deadline。最低要求按 TableID/history 绑定，不按可复用表名绑定。执行先等待所需 Q，再由每语句 snapshot registry 固定表快照。同一语句内同表的自连接、子查询和重复 scan 复用同一 ReadView。多个表分别固定快照，不承诺共同事务时刻。

每条语句首先固定 Catalog 的名字到 table/history 绑定。首次取得 ReadView 时通过该 history 的生命周期门检查可用性并取得 pin。其间发生 DROP 时，取得旧 pin 或明确失败，不能改用同名新表；后续 alias 复用已固定绑定。Catalog 绑定固定不表示各表 Q 处于同一提交时刻。

默认查询读取当前已发布 Q，不等待 I。用户需要 read-after-write 时传入返回的 revision。目标 history 不匹配立即失败；目标未达到时不能静默读取旧版本。

### D11.2 计划与候选

首轮使用确定性的访问路径规则：

| 条件 | 路径 |
| --- | --- |
| 所有 PK 字段均有受支持的 typed 等值常量 | 先查 pinned Tail locator，未覆盖时查 base PK 目录 |
| 聚簇前缀等值或范围 | zonemap 分片包络、行范围与稀疏边界缩小文件及行区间 |
| 其他受支持标量条件 | 文件统计、显式 Bloom 和 Vortex 扫描 |
| 不支持下推的 SQL 表达式 | 保留 DataFusion residual，不猜测等价转换 |

PK 路径只是定位当前快照的唯一位置，不进行多个版本归并；其余谓词仍在该位置求值。首轮不对 PK 的大 IN 列表建立独立索引执行器，走普通扫描下推。显式声明的 key 非前缀条件通过扫描保证完整结果。

未来查询的 base PK 点查使用固定精确目录返回的 FileKey（cluster_min 和 FileID），精确验证同一 manifest 的 FileState、FileID 及 ordinal/schema 边界。如果 live PK 条目与同一 base 的删除集合冲突，返回 Corruption，不能静默返回空结果。PK lookup 的这些有界元数据检查不等同于扫描时逐行版本合并。

未来 TableProvider 的 planning 使用固定 schema 和已加载的 zonemap Arrow arrays。分片包络先排除不重叠范围；分片内筛选同时检查 cluster_min 和 cluster_max。元数据常驻不表示数据文件常驻。执行器通过有界队列调度候选文件、footer 和扫描 I/O。PK 路径 pin 相同 generation 的本地精确目录；未覆盖文件仍需完整解析。查询不得读取每代远端 PK delta 进行在线版本合并。DataFusion `PruningStatistics` 的接线仍未实现。

### D11.3 扫描数据流

```mermaid
flowchart TD
    S[Embedded SQL] --> R[Statement snapshot registry]
    R --> P[Kivo TableProvider]
    P --> F[Bounded file pruning]
    P --> T[Pinned Arrow tail]
    F --> V[File visibility selections]
    V --> X[Vortex scan over VerifiedReadAt]
    T --> M[Tail live selections]
    X --> D[DataFusion operators]
    M --> D
    D --> O[Arrow result stream]
```

对文件执行顺序如下：确定身份与 schema；取得已发布删除集合；与候选行区间组合；扫描所需列并执行可支持的过滤；向 DataFusion 输出相同逻辑 schema 的可见 batches。可在不丢失必要位置对应关系时提前执行安全裁剪，但可见性不得依赖谓词筛出的新版本。

Vortex 扫描器使用原始文件 ordinal 的 selection；不能拿过滤后的第 N 行当成文件第 N 行。首轮集成验证必须证明 position domain 在过滤与投影后保持正确。禁止全表展开删除集合来生成一个无界 positions 数组；使用页、区间或扫描器可消费的 bitmap。

Kivo 的 `KivoScanExec` 复用 Vortex 的 ScanBuilder、布局和官方表达式转换。只有在官方 FileSource 能注入 pinned reader 和可见性时才复用其外层封装；不使用自动发现文件的 ListingTable 作为 Kivo 权威。该判断是接口适配检查，不允许省略 pinned identity 或可见性。

Tail 使用已发布 live selection，不从 WAL 读数据，不逐行访问 base PK。内存批次与文件批次共享逻辑 schema，但两者位置域保持独立。

### D11.4 SQL 支持边界

首轮支持结构化列上的 SELECT、WHERE、projection、GROUP BY、普通聚合、Join、ORDER BY 和 LIMIT，以及 DataFusion 已支持且语义匹配的表达式。参数绑定、扩展函数及窗口函数不作为首轮发布验收承诺，也不自行实现替代算子。

Dynamic 支持不改变值语义的整体投影。它的路径提取、比较、聚合和排序在首轮显式 Unsupported。不得因为 DataFusion 把底层 Variant 看作 Struct，就意外开放其内部编码字段作为业务字段。

首轮不使用 footer 的物理 row count 直接回答 COUNT，不使用未去除删除行的 min/max 回答精确聚合。统计只能作为保守剪枝或明确标注为非精确的成本提示。

### D11.5 下推、排序和 LIMIT

每个 filter 单独判定 Exact、Inexact 或 Unsupported。只有完整处理类型、NULL、cast 和时区语义的过滤才能声明 Exact。仅 min/max、Bloom 或稀疏范围裁剪属于 Inexact，必须保留 residual。

LIMIT 在完整可见性和所有必须执行的过滤之后应用。多个文件各自有序不等于全局有序；首轮不对全表声称全局排序。DataFusion 执行必要的 sort/Top-K，timeline 查询显式使用 ORDER BY。不得依赖上游仍列为后续工作的动态 Top-K 或复杂嵌套表达式下推。

### D11.6 文件 Bloom

仅对 `bloom_keys` 声明的完整 typed tuple 构建 Bloom。编码使用现有 KeyCodec 的 typed bytes，包含 schema/comparator 版本；不对原始字符串拼接做 hash。只用于完整 key 等值或受支持的有限 IN 排除，不用于范围或 NOT 条件排除。

初始格式使用版本化 SHA-256 双哈希：从 digest 取两个固定 little-endian u64，第二个强制为奇数；按定义的 wrapping u64 运算生成 probe，再对 bit count 取模。按物理行数上界计算目标 1% 假阳性率的 bit 数和 probe 数，参数写入 payload；重读使用 payload 参数，不用进程默认值重新猜测。重复值可多次插入，不影响正确性。

Bloom 作为有界独立对象，manifest 固定完整身份和适用 key。payload 超过配置预算时标记为未提供，reader 回退扫描；损坏或引用对象缺失必须报错，不能把它当作 negative。physical rows 包含旧行时 Bloom 可能更宽，但不可漏掉 live 行。

<a id="d12"></a>
## D12 启动、原结果恢复与 schema 生命周期

启动沿用现有单 writer 的 Catalog/table fencing；本地 WAL 锁不是分布式选主。先判别新格式，再验证 CURRENT、必要根、schema 及已认证的连续 revision/result 覆盖摘要。协议目录深层页在访问时校验。PK 恢复校验本地或下载的分片，并回放 snapshot 之后的连续 delta。完整目录图审计属于单独的验证操作。启动不能宣称已检查尚未读取的子页。

初始恢复状态为 `Q=C`，base PK 和可见性都来自同一 manifest。WAL 只回放 `(C,L]` 到 I；随后后台 Q 发布器准备新可见性。必须保留 `reclaimed_through <= C <= last_revision` 等本地 WAL 完整性检查。缺失 active WAL 不是空 history。

普通启动不读取所有 Vortex 数据体、全部 Bloom 或每个删除位图。其内容在首次使用时做固定身份、完整性、格式与 domain 校验。启动完成不表示所有冷数据都已验证；冷数据错误必须在相关操作中明确返回。

必要根、schema 和覆盖描述符的校验可以随表数及元数据规模增长，不能承诺 O(1) 启动。大结果 payload 按需解析，不为证明记录覆盖而物化所有结果值；目录维护无重叠的 revision coverage 和结果计数，发布方验证新 payload 与描述符一致。父节点摘要被信任的前提是它属于已认证的完整 publication；它不允许将之后发现的子页损坏当成无结果。

首轮保持现有 schema 生命周期能力，不新增通用在线 schema 演进。每个文件、raw run 和 ReadView 固定 schema identity；同一 flush 不混合不兼容 schema。schema-only revision 和 result-only revision 仍能推进 Q/C，不强制生成非空 data 文件。

DROP 由 Catalog tombstone 协议决定名字释放。新建同名表分配新 history。旧查询继续使用旧 pins，不能被自动重绑定。新查询在可用性检查时拒绝已关闭或已移除表。

<a id="d13"></a>
## D13 资源、调度、取消和 Close

写侧预算、accepted work、Q/维护和 Close 属于 W。查询并发、DataFusion pool、query spill、扫描缓存与结果流取消只定义设计；不要求 W 实现。涉及 B 的资源合同通过受控输入验证，实际 reader 的资源行为留待其实现后验收。

所有配置归 `common::config`，runtime handles 与请求选项不进入持久化配置。队列容量、对象大小、retained bytes、CPU 工作集和 spill 各自约束，不能相互代替。

| 配置组 | 初始值或规则 | 性质 |
| --- | --- | --- |
| 文件 | target 128 MiB，hard max 256 MiB | 临时文件流式编码；上传另取整对象预算 |
| 上传缓冲 | 全局 256 MiB；最大文件一次占满 | 与编码/Range 分账，重试共享同一 bytes |
| 完整性块 | 256 KiB | 写入时固定在 descriptor，后续不能重解释 |
| Range | 单请求最多 8 MiB；合并间隔 256 KiB | 实际同时受全局 I/O 字节预算约束 |
| 保留的协议/GC 目录页 | correctness profile encoded 256 KiB、decoded 1 MiB；实际限制随 history 固定；fanout 128；depth 32 | 不适用于 PK 分片、zonemap 或 Flat 删除对象 |
| PK 精确目录 | 内存层默认 512,000,000 B，全局；本地分片默认 8 GiB | mmap page cache 不计入内存层 quota；具体口径见 D05.2 |
| sparse 边界 | 每 8,192 行 | 最终 file ordinal 域 |
| 元数据缓存 | 全局 64 MiB | 必要 root 与安装 handoff 独立预留 |
| verified data/segment 缓存 | 全局 256 MiB，共用总账 | 同一底层 buffer 不重复收费 |
| Range in-flight | 全局 64 MiB，最多 16 请求 | 至少两请求槽及 16 MiB 可供 Q/checkpoint 使用 |
| Q 工作集 | 全局 64 MiB，两个 worker；每 history 单 owner | 远端等待不持有 CPU permit |
| Q retained state | 独立显式容量 R；包含 accepted 预留、当前与旧快照的独占节点 | 不以临时工作集代替；P1 固定实际节点收费与配置值 |
| 安装 handoff | 至少一份允许的 Tail 状态上界 R 加新根固定开销 | 旧状态仍计费；不依赖捕获时 survivors 大小 |
| flush 工作集 | 每 worker 64 MiB；默认一个 worker | 超出排序工作集使用有界 spill |
| compaction | 默认一个 worker；最多八输入、1 GiB 编码输入 | 独立工作集，不能占用全部维护容量 |
| query | 默认两个并发查询；每查询 DataFusion pool 256 MiB | 不是进程 RSS 限额，扫描缓存另计 |
| 临时空间 | flush、compaction、query 分别配置；初值 1/2/1 GiB | query 为每查询上限，必须有全局总上限校验 |
| 磁盘缓存 | 默认关闭 | 启用时要求显式容量，按不可变校验块缓存 |

这些数值是首轮可复现配置，不是硬件无关的推荐值。配置校验必须确保最大请求可进入预算、一个目录页可解码、一个已接受任务有完成空间，以及安装 handoff 与旧根共存。不得把单个巨大值的拒绝转化为无限循环缩小批次。

Q、flush 和 compaction 使用 composition 选择的 Tokio runtime。CPU 密集排序、编码和校验在获取 CPU/内存许可后执行。不得创建每请求 runtime、额外无界线程池或在持 publication/cache 锁时等待 I/O。

取消 query 会停止继续调度新扫描，已开始的共享读取由 owner 管理。返回的 Arrow batch 即使 outlive query 也持有其 buffer lease。Close 停止新请求，通知执行流停止并等待实际 worker/I/O 退出；已逃逸的物化 batch 继续有效。Close 不等待用户释放所有已物化 batch，也不能提前释放其预算。未消费的流终止时给出明确 Closed/Cancelled 错误，不伪装成功 EOF。

Close 必须 join 已接受写入、Q/维护任务和 publication resolution 窗口。Drop 不承担 awaited shutdown。Unknown 的 proposal identity 和必要恢复源保留到明确解析。

<a id="d14"></a>
## D14 拟议接口与模块边界

以下是职责合同，不要求公开所有内部类型，也不要求逐字使用这些类型名。

| 接口/类型 | 输入和输出 | 必须保证 |
| --- | --- | --- |
| `PhysicalLayoutSpec` | cluster paths、Bloom KeyID → compiled layout | Catalog 绑定稳定字段，不持 runtime |
| `DataFileRef` / `FileState` | 稳定数据描述 / 当前 manifest 的删除集合 | 精确目录只保存 FileID 与 ordinal，通过当前生成的映射解析文件；同根验证成员与删除状态 |
| `LocalProposal` / upload owner | 本地 DAG、固定源文件 → 自底向上的 remote identities | LocalReady 不含虚构 version；冻结父字节后不变更引用 |
| `CompactionInput` | 固定每文件有序 live batches、系统列、原位置和 lease | 只应用 C 的删除集合；错误不是 EOF，零 live 仍证明完整消费 |
| `PinnedRangeReader` | ObjectIdentity、u64 range、budget → pinned bytes | 不换版本、不越界、不声称整对象已校验 |
| `IntegrityDescriptor` / `VerifiedReadAt` | 固定对象与块摘要 → Vortex aligned buffer | 先校验后解码，lease 跟随共享 buffer |
| `PkSnapshot::lookup_batch` | pinned root、typed PK 集合 → live/absent | 按实现批量解析、无版本链合并、未恢复或未覆盖不是 absent |
| `FileDirectory::scan` | root、typed pruning → 有界 descriptor stream | 范围重叠完整，不提前物化所有文件 |
| `VisibilitySnapshot` | pinned file domain → 删除集合；run → live 集合 | schema/history/domain 匹配，根不可变 |
| `RowSelection` | All/None/ranges/positions/bitmap | 保留 u64 row domain，不强制统一转 Roaring |
| `ReadView` | 业务快照与目录/selection 引用 | 移除 `resident_base()` 全量数据暴露 |
| `Database::query` | SQL、QueryOptions → QueryStream | 每语句 snapshot registry，无外部文件逃逸 |
| `QueryStream` | schema、snapshots、异步 batches | 错误不是 EOF，输出持有资源 ownership |
| `KivoTableProvider` / `KivoScanExec` | DF projection/filter/limit → 固定快照扫描 | 核心目录不依赖 DF Expr；下推语义明确 |

上述接口的任务归属如下。

| 边界 | 任务类别与落实方式 |
| --- | --- |
| layout、索引/selection 构建、ReadView 发布、校验描述符写出 | W：实现写侧算法、格式和不可变状态 |
| Q 的 `ExactDirectory::lookup_batch` 与未覆盖文件 reader | W：已实现有界查找、完整 absent 证明及真实 flat segment 读取；查询 reader 另行交付 |
| recovery/result 的元数据读取、compaction 的输入 batch stream | B：只定义固定身份与 coverage/domain 合同；W 实现消费、发布及错误处理 |
| 新 `PinnedRangeReader` / `VerifiedReadAt` 消费端 | R：详细设计；确实被 W 引用的边界按 B 提供最小骨架，不实现传输或缓存逻辑 |
| `Database::query`、`QueryStream`、`KivoTableProvider` / `KivoScanExec` | R：仅文档；W 不依赖 SQL，因此不为了占位增加这些具体代码或依赖 |
| 查询裁剪、PK access path、语句 registry、下推和结果流 | R：仅文档，不混入目录写出或 Q worker |

依赖方向为写侧消费者定义读取合同，composition 注入实现。写入不得反向依赖 DataFusion 类型。骨架必须能编译并明确拒绝未实现调用；禁止用 panic、默认空集合或假成功隐藏依赖缺失。fake 只进入测试。已有读取功能保持其既有合同；不能为了符合新骨架范围将旧行为静默替换为空实现。

新增实现仍位于既有五个 top-level source 目录。query、storage、visibility、directory 和 maintenance 可以是 engine 内部模块；不新增 multi-crate workspace。object_store 不依赖 Catalog manager、DataFusion 或 row-domain 模型。

PutTicket、revision token、operation resolution 和业务错误的已有意义保持不变。若旧 API 暴露 resident base，只移除该存储实现泄漏，不能把等价名字换成隐式全表下载接口。

<a id="d15"></a>
## D15 故障矩阵与验收场景

本表覆盖完整目标架构。W 验证写侧状态和生产者输出；B 验证接口与失败传播；R 场景只完成设计评审。V16、V17 的 SQL 执行验证，以及其他场景中的实际查询/Range/cache 集成，均不作为 write path 代码完成的前置条件。配套清单逐项标明验证层次，不能将 fixture 通过记为真实 read path 通过。

| 场景 ID | 触发条件 | 必须观察到的行为 |
| --- | --- | --- |
| V01 | 同批/跨批重复 PK，最后为 Put 或 Delete | 每 PK 最多一个 live 位置；原 mutation 顺序和 affected_rows 保留 |
| V02 | 旧行匹配条件，新版本不匹配 | Q 内更新屏蔽旧行；`(Q,I]` 更新不屏蔽旧行 |
| V03 | Q 冷目录读取失败或取消观察 | Q 不越过失败前缀；旧快照可读；已接受 Put 仍完成 |
| V04 | Q 构建期间 checkpoint 改变 epoch | stale 私有结果不发布，按新 base 重建 |
| V05 | checkpoint T 后还有 Tail 更新 | 安装重建 survivor，旧位置被屏蔽，新版本只返回一次 |
| V06 | flush 只有删除、schema 或原结果 | 正确推进覆盖，不要求生成 live data 文件 |
| V07 | compaction 关闭、滞后或文件范围重叠 | 结果完整；资源耗尽明确报错，不以部分结果成功 |
| V08 | compaction 构建时 parent 改变 | CAS 前作废；CAS 后仅解析原 publication |
| V09 | CAS 已生效但响应丢失 | 保持 Unknown；精确确认后安装，不改变 publication identity |
| V10 | 确认后安装前崩溃；安装后 reclaim 前崩溃 | 依权威恢复新 C；按固定覆盖回收，不丢原结果 |
| V11 | Range 错版本、短读、越界或返回全文件 | 明确错误；不解析未经验证内容、不突破预算 |
| V12 | footer/data 块、校验描述符或磁盘缓存损坏 | 校验失败；不产生空 batch 或 false negative |
| V13 | 多读者同块、单读者取消、缓存淘汰 | 共享 I/O 正确收尾；最后 owner 前不释放预算 |
| V14 | row ordinal 超过 2^32、末页、空/全选/区间 | 没有截断；domain 与 cardinality 校验正确 |
| V15 | NULL、嵌套值、Dynamic logical/container NULL | 保持 typed 语义；不支持表达式明确 Unsupported |
| V16 | 同表自连接、多个 scan、并发 Q 推进 | 同一语句固定同一个表快照 |
| V17 | residual、ORDER BY、LIMIT 与删除组合 | 与完整可见关系执行结果一致，不提前截断 |
| V18 | close/drop/安装后仍持有 batch 或 ReadView | 已物化数据有效；流终止有明确结果；名字不重绑定 |
| V19 | 原结果冷查、目录缺页、result-only 历史 | exact absence 才能 NotCommitted；错误不伪造结果 |
| V20 | 旧格式打开或传入其他 history revision | 读取 payload 前明确拒绝，不初始化覆盖 |
| V21 | 低预算、慢读者、flush 与 query 争用 | 在容量内推进或明确拒绝，维护保留容量可用 |
| V22 | GC 与新 pin 或 Unknown 并发 | root pin 保护冷子图；原子 retirement 与 pin 排序，Retiring 不接受新引用 |
| V23 | 最大 key/cluster tuple、separator、单行、schema 和原结果 | 超限在 durable decision 前拒绝；合法边界能写出叶页、双 child 根、可分裂内部页及单行文件 |
| V24 | 最大文件上传、取消、切分、子对象响应丢失 | 编码/上传分账；源文件活到实际完成；父身份自底向上冻结，重试不改变字节 |
| V25 | selection 稀疏缺页、混合编码、cardinality 溢出 | 精确 absent 页才为 None；缺引用对象报错；只复制变化路径 |
| V26 | 单 revision 达上限、survivors 增长、CAS 前 rebase 失败 | 预留覆盖长期状态及双份存活；无部分 Q；失败撤销所属 pause，Unknown 不撤销 |
| V27a | Q 瞬时错误跨轮次与 Close/Unknown 竞争 | 有界轮次及退避自动恢复；不依赖新 I 或人工请求；不越过健康门、不改写旧 waiter 结果 |
| V27b | Q ResourceExhausted、Unsupported 与显式 resume | 容量/能力就绪并验证 epoch 后恢复；损坏须 fenced recovery；从已发布完整前缀继续 |
| V28 | compaction 过滤后位置稀疏、系统列错误、全删文件 | 验证原 ordinal/stamp；零 live 完整消费后移除目录成员，C 和原结果不变 |
| V29 | coverage 缺口、重叠、错误计数或未知格式 | 拒绝发布/相关读取；不能凭最大 revision 推断连续覆盖 |

验证使用独立参考模型：按原 mutation 次序折叠 PK 得到某 revision 的完整关系，再执行同一 SQL 或比较排序后的逻辑行。不能只比较两个共享同一错误 locator 的访问路径。

故障注入优先使用确定性 barrier 和测试 I/O。真实 S3 兼容服务用于验证 HTTP Range、版本条件和丢失 CAS 响应；生产 AWS S3 验证单独标明环境，不能把本地 fixture 当成已证明所有后端行为。

<a id="d16"></a>
## D16 性能、可观测性与完成门槛

### D16.1 必须证明的结构性结果

以下条款保留完整架构的最终门槛。第 1、3、4、7 项由写侧功能和计数器验收提供证据；第 7 项已由 S3 检查，第 3 项已有 S5 恢复检查。S7 的 IX-S7-03 性能基线及计数汇总按 2026-10-30 决定暂缓。第 2、5、6 项的查询执行部分尚未验收。当前任务不运行性能测量，也不把功能测试当作吞吐量或延迟证据。

1. Put 完成路径没有旧 base 的 S3 lookup。
2. 扫描没有逐行 PK version lookup 或查询时版本合并；PK 等值定位本身允许有界目录读取。
3. 重启不全量下载历史 data 来逐行重建 PK。本地精确目录丢失时，可以从已发布的索引 snapshot 和 delta 重建；恢复对象、字节和时间单独计量。
4. 小 delta checkpoint 不重写全部旧 data；zonemap、deletions、PK delta、分片重写和协议目录字节分别计量。
5. 冷缓存窄投影 fixture 的实际下载字节小于完整对象，包括校验块和元数据开销。
6. 关闭 compaction、缓存全失和 Bloom 未启用时，查询结果保持完整正确。
7. 在固定 manifest、文件元数据未缓存的条件下，文件数从 100 增至 10,000，文件元数据加载的串行依赖保持两轮：index 一轮，分片并发一轮。总 GET 数允许随分片数增长。计数器分别记录依赖层数、GET 数、字节及有界并发下的调度波次；该合同不承诺耗时不变。PK 恢复对象、未覆盖文件 PK 列和 compaction 数据读取另计。该条不改变第 2 条的 PK 等值定位；读取队列和工作集仍须有界。

### D16.2 指标

下表是观测目标，不表示全部生产指标已经注册。

| 分组 | 指标 |
| --- | --- |
| 提交与可见性 | Put latency、I→Q latency、I-Q revisions/bytes、最老 backlog、Q stale builds |
| 远端读取 | GET/Range 次数、请求/返回字节、校验块放大、合并过读、metadata/data 分项 |
| 扫描 | 候选/排除文件数、选择行数、扫描列数、解码字节、residual 行数 |
| 缓存与快照 | hit/miss、共享读取、resident/pinned/evicted-but-pinned bytes、旧快照年龄 |
| 维护 | flush/compaction CPU 与 I/O、数据/目录/位图/结果写入字节、obsolete bytes、C 进度 |
| publication | phase、unknown 次数、pause age、安装耗时、原 identity 解析次数 |
| 查询与资源 | planning/first batch/total latency、spill bytes、quota rejection、实测 RSS |

计数使用有界标签；不要将 PK、文件 key、SQL 文本或 operation ID 作为无限基数 metric label。具体 identity 放结构化日志。DataFusion pool 和 Kivo 账本不等于 process RSS。

### D16.3 工作负载与对照

本节是后续性能工作的要求。本轮不执行；查询负载还依赖未实现的 read path。

固定环境、版本、数据 schema、数据量、分布、更新比例和并发。每个负载同时测冷缓存与暖缓存：跨用户时间聚合、用户 timeline、完整 PK 点查、多维过滤、频繁更新删除、大 base 小 delta、固定 live PK 下长原结果历史，以及 held old views。

在同一新实现中提供测试专用对照：关闭裁剪的完整可见关系扫描、整对象下载、开启 Range。对照不得关闭 durability 或可见性。当前旧实现没有 SQL，不能宣称与旧 SQL 做了端到端对比。

先测单项，再测 query、Put、Q、flush、compaction 共同运行。报告维护进度和后台债务，不能只报告短时 ingest 峰值。尚未设置毫秒级 SLA；不得从论文或上游 benchmark 推导本产品的固定加速倍数。

<a id="d17"></a>
## D17 实施边界、兼容性验证与后续工作

S3/S5 已验证 Vortex 0.88.0、Arrow 59.3 和对象存储的写侧接线。S6 删除了旧数据索引路径；Operation、Revision 和 GC 树按例外保留。后续若改变依赖版本或 feature，必须重新验证类型与格式边界。本次只修改文档，不修改依赖或编译代码。

对应 vortex-datafusion、DataFusion 55 的兼容性和扫描桥接属于 R 的设计及未来实现验证。保留四个风险：带版本/校验的 Vortex positioned reader；原始 row ordinal selection；标量投影与过滤；Dynamic 整体值的无损 Arrow 导出。当前不通过引入 SQL 代码来解决这些风险，也不将文档分析写成编译或运行证据。

历史 P0–P6 编号保留原设计的责任划分。当前执行与验收以 `tmp/index-review/index-refactor-tasks.md` 的 IX-Sx 任务为准。S6 只收口旧路径删除和文档。S7 的崩溃与释放验收尚待执行；性能基线暂缓。本轮没有 SQL 编码阶段，也没有旧数据目录 fallback。

后续独立设计包括字段倒排、额外 ordered index、自动索引选择、在线物理布局变更、动态路径提取、物化聚合、跨进程读 pin 和通用远端 orphan GC。不能将这些能力作为首轮完成条件，也不能在实现中暗中引入未经定义的兼容协议。

<a id="d18"></a>
## D18 参考依据

### 本地依据

- [当前 Tail 索引](src/engine/index/snapshot.rs)、[精确目录](src/engine/storage/analytics/exact/mod.rs)、[checkpoint freeze](src/engine/checkpoint/analytics/runtime/freeze.rs)。旧 posting 和 physical writer 已删除。
- [Put ingestion](docs/put-ingestion.md)、[checkpoint 发布](docs/checkpoint-publication.md)、[恢复与维护](docs/recovery-maintenance.md)。
- [Catalog authority](docs/catalog-authority.md)、[WAL 合同](docs/wal-log-design.md)、[既有增量提案](docs/incremental-checkpoint-design.md)。
- Go reference 的 `docs/write-path-design.md`、`docs/write-path-index-design.md`、`docs/catalog.md`、`docs/dynamic-value-contract.md` 只提供业务参考。Go 的批内重复 PK 拒绝规则不覆盖 Rust 已明确采用的有序批次 upsert。

### 上游接口与近五年研究

| 资料 | 本设计采用的启发或边界 |
| --- | --- |
| [AWS GetObject](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html) | 单个连续 Range、固定版本和传输语义；内容校验仍由本设计补足 |
| [Vortex I/O](https://docs.vortex.dev/developer-guide/internals/io) | positioned read、coalescing、segment cache；适配时增加业务身份和资源约束 |
| [Vortex 文件格式](https://docs.vortex.dev/specs/file-format) | footer、layout 与 segment 的定位；不将未验证 footer 作为校验信任根 |
| [Vortex DataFusion integration](https://docs.vortex.dev/developer-guide/integrations/datafusion) | 复用扫描和表达式转换；复杂嵌套投影与动态 Top-K 不作为已具备能力 |
| [DataFusion TableProvider 55](https://docs.rs/datafusion/55.0.0/datafusion/datasource/trait.TableProvider.html) | projection/filter/limit、Exact/Inexact 及流式执行合同 |
| Arrow 位图 | 内存 selection 复用 `BooleanBuffer`；持久化使用定长 Binary payload，不嵌入 Roaring 格式 |
| [ClickHouse，VLDB 2024](https://www.vldb.org/pvldb/vol17/p3731-schulze.pdf) | 聚簇、稀疏索引和分层裁剪；不照搬其更新、删除或 durability 语义 |
| [The FastLanes File Format，VLDB 2025](https://www.vldb.org/pvldb/vol18/p4629-afroozeh.pdf) | 细粒度访问和部分解码的方向；不为此另写文件格式 |

上述论文位于本次采用的 2022—2026 研究窗口。参考不等于产品兼容性或性能证据。Kivo 的 Q 可见性、原结果恢复和部分读取校验仍需按本文独立实现和验证。
