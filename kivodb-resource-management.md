# kivodb-rs 资源管理决定

状态：决定记录，2026 年 10 月 25 日。2026 年 10 月 30 日增加 3.6 节（执行模型）。本文记录 read path 重新设计过程中确定的全局资源决定。本文不是详细设计，也不描述已实现的行为。当前代码中的资源配置与本文不同，第 9 节列出差异。

## 1 范围和前提

- 资源问题是全局问题。read path、write path 和后台维护使用同一个进程的 CPU 和内存。本文同时覆盖读和写的关键路径。
- 本文只管理 CPU（线程）和内存。kivodb 是 cloud native 的数据库，数据存放在 S3 上。
- kivodb 自己管理线程和内存。宿主应用不参与 kivodb 的资源分配。宿主应用可以不是 Rust 程序。API 层（Go、Rust 等）是另一个主题，本文不讨论。
- kivodb 不做严格的资源隔离，所有限制都是软限制。这个选择来自应用场景，与 DuckDB 和 SlateDB 的做法一致（见第 10 节）。

## 2 术语

| 术语 | 定义 |
| --- | --- |
| 前台工作 | 直接响应调用方请求的工作：查询（前台读）和 Put（前台写） |
| 后台工作 | 不直接响应请求的工作：索引构建（推进 Q）、checkpoint（推进 C，包括上传 S3）、compaction、GC |
| 软限制 | kivodb 用这个值决定反压、spill 或拒绝。实际使用量可以短时间超过这个值 |
| 记账的字节 | kivodb 组件自己统计的内存字节数 |
| 预留空间 | 留给不计量内存的空间：分配器开销、碎片、依赖库的内部缓冲、scan 缓冲区、算子之间的 batch |
| 反压 | 写入超过额度时，kivodb 降低写入的接受速度 |

## 3 线程

### 3.1 配置

用户配置两个值：

| 配置 | 含义 |
| --- | --- |
| 线程总数 | kivodb 可以使用的线程总数。软限制 |
| 读写比例 | 前台读线程与前台写线程的比例。默认读线程多于写线程 |

kivodb 不提供分别配置读线程数和写线程数的方式。原因：两个独立的值的和可能与线程总数不一致。线程总数是唯一的来源。

### 3.2 线程组

| 线程组 | 工作 | 线程数 |
| --- | --- | --- |
| 前台读 | 查询 | （线程总数 − 3）× 读的比例，至少 1 |
| 前台写 | Put：WAL 准备、编码、提交 | （线程总数 − 3）× 写的比例，至少 1 |
| 索引构建 | 推进 Q | 固定 1，暂时不可调整 |
| checkpoint | 推进 C，包括上传 S3 | 固定 1，暂时不可调整 |
| compaction 和 GC | 合并文件，回收 S3 对象 | 固定 1，暂时不可调整 |

### 3.3 规则

1. 5 组线程的总和不超过线程总数。所以线程总数至少为 5。
2. 等待 I/O 不占用 CPU。S3 请求由各线程组自己的 runtime poll，不使用单独的线程（见 3.6 节）。fsync 在写 runtime 的 blocking pool 中执行。这些 blocking 线程不计入线程总数，`max_blocking_threads` 限制它们的数量。
3. 线程总数增加时，前台读线程和前台写线程按读写比例增加。后台线程池不增加。
4. kivodb 使用线程池，不使用 thread-per-core（TPC）架构。线程不绑定 CPU 核。
5. 线程总数的默认值不超过 CPU 核数。线程总数超过核数时，各线程组通过 OS 的时间片竞争 CPU，分开的线程组不再能保护延迟。

### 3.4 后台线程池分开的原因

| 线程池 | 被延迟时的后果 | 分开的原因 |
| --- | --- | --- |
| 索引构建 | 写入后到可以被查询的时间变长；因为 `C <= Q`，checkpoint 也被延迟 | 它决定可见性。它的工作切片短，不能排在长的 checkpoint 后面 |
| checkpoint | C 不推进，Tail 和 WAL 不能回收，写入被反压 | 它决定写入的持续吞吐。它不能排在长的 compaction 后面 |
| compaction 和 GC | 读取变慢，S3 存储成本增加 | 被延迟时不影响正确性和可见性 |

RocksDB 用同样的理由把 flush（HIGH 线程池）和 compaction（LOW 线程池）分开：flush 停顿会阻塞写入，提高 p99 延迟。

### 3.5 不采用 TPC 的原因

| 方面 | kivodb 的事实 | 与 TPC 的冲突 |
| --- | --- | --- |
| 负载 | 核心场景是时间范围聚合。公开的 get-by-PK 不是高 QPS 的优化目标 | TPC 的主要收益针对高 QPS 的小请求 |
| 数据倾斜 | 文件大小和选择率不均匀 | TPC 中热点核不能借用其他核。线程池可以通过 work stealing 平衡 |
| 执行引擎 | DataFusion 在多线程、work-stealing 的 Tokio runtime 上执行 partition | TPC 与 DataFusion 的执行模型冲突 |
| 前后台隔离 | Tokio 没有 scheduling group 和 share | TPC 需要自己实现 Seastar 那样的调度器 |
| 写入 | 每张表只有一个逻辑提交顺序 | 同一张表的写入不能分到多个核 |
| 绑定核 | kivodb 是嵌入式的 | 绑定核与宿主应用冲突，而且只有 Linux 能硬绑定 |

### 3.6 执行模型：每个线程组一个 Tokio runtime

决定：kivodb 为 3.2 节的 5 个线程组各创建一个 Tokio runtime。每个 runtime 的 worker 数等于该线程组的线程数。

| runtime | worker 数 | 运行的工作 |
| --- | --- | --- |
| 读 | 前台读的线程数 | 查询：DataFusion plan，以及查询的 S3 读取 |
| 写 | 前台写的线程数 | Put：WAL 准备、编码、提交。fsync 在本 runtime 的 blocking pool 中执行 |
| 索引 | 1 | 索引构建和 Q 的发布 |
| checkpoint | 1 | artifact 构建、S3 上传、CURRENT CAS、本地安装 |
| compaction | 1 | compaction 的读取、合并和上传；GC 删除 S3 对象 |

规则：

1. 一个 task 在一个 runtime 中完成全部工作，包括它的 S3 I/O。task 不把工作交给其他 runtime。
2. runtime 之间只有两种交互：提交 job；job 完成后通过 `watch` 或 atomic 发布结果。每个 job 各发生一次。
3. 每个 runtime 使用自己的 `S3Store` 实例。所有实例共用同一组全局并发和字节限制（`Semaphore`）。原因：HTTP 连接的后台 task 运行在建立连接的 runtime 上。如果多个 runtime 共用一个连接池，一个 runtime 的请求就依赖另一个 runtime 的线程。
4. 在同一个 runtime 中，CPU 片段不与该 runtime 正在进行的 S3 I/O 重叠。只有 1 个 worker 的 runtime 执行 CPU 片段时，不能 poll 自己的 I/O。所以 checkpoint 按“先构建，后上传”的顺序执行。
5. fsync 使用写 runtime 自己的 blocking pool。`max_blocking_threads` 限制 blocking 线程的数量。
6. kivodb 不在调用方的 runtime 上运行自己的工作。API 入口把请求提交给对应的 runtime。
7. Close 先 drain 并 join 已接受的工作，然后在一个不属于任何 runtime 的线程上 shutdown 各个 runtime。原因：在 async context 中 drop `Runtime` 会 panic。

被比较的方案：

| 方案 | 结论 | 原因 |
| --- | --- | --- |
| 所有线程组共用一个 runtime | 不采用 | Tokio 的 work stealing 在一个 runtime 的全部 worker 之间进行。task 不能绑定到部分 worker，所以一个 runtime 内不能分组 |
| 读 runtime，加一个内部 runtime；内部 runtime 用 semaphore 给各组分配线程 | 不采用 | 线程数与 5 个 runtime 相同，但隔离依赖三条代码纪律：每个 CPU task 在整个运行期间持有 permit；task 不 spawn 不持有 permit 的子 task，依赖库内部的 spawn 也算；task 唤醒其他 task 后不紧接着执行长的 CPU 片段。第三条的原因：被唤醒的 task 放在当前 worker 的 LIFO slot 中，其他 worker 不能 steal 它。关闭 LIFO slot 的 `disable_lifo_slot` 需要 `tokio_unstable`。5 个 runtime 由结构保证隔离，后续修改不会无意中破坏它 |
| 后台使用 OS thread，不使用 runtime | 不采用 | 后台工作包含 S3 I/O，需要 async。用 runtime 包装线程后，同一个线程既能执行 CPU 工作，也能 await I/O |
| 其他 async runtime（glommio、monoio 等） | 不采用 | DataFusion、object_store 和 Vortex 依赖 Tokio。glommio 和 monoio 是 TPC 架构，与 3.5 节冲突 |
| 用 `spawn_blocking` 执行 CPU 工作 | 不采用 | 所有线程组共用一个 blocking pool，默认上限是 512 个线程。它不能隔离线程组，也不受线程总数限制。DataFusion 文档说明 `spawn_blocking` 是为 blocking I/O 设计的，不适合 CPU 密集型工作 |
| 读路径单独使用一个 IO runtime | 暂不采用 | 规则 1 让读 runtime 自己 poll S3 I/O。这个风险记录在第 8 节 |

成本（测量）：

环境：Apple M4（10 核），tokio 1.53.2，release 构建。两个 `multi_thread` runtime A 和 B，各 4 个 worker。每个场景 200,000 次操作，运行 3 次。源码和输出在 `tmp/runtime-isolation/`。

| 场景 | 3 次结果 |
| --- | --- |
| 同一个 runtime：spawn 后 await `JoinHandle` | 182 / 191 / 190 ns |
| 跨 runtime：A 在 B 上 spawn，然后 await | 7,296 / 7,514 / 7,687 ns |
| B 的 4 个 worker 被 CPU 循环占满时，A 在自己内部 spawn | 337 / 386 / 343 ns |
| B 被占满时，A 向 B 提交一个 task | 3 次都在 2 s 内没有完成 |
| 8 个空闲 runtime（共 32 个 worker）在 2 s 内消耗的进程 CPU 时间 | 0.064 / 0.029 / 0.040 ms |

从测量得到的结论：

- runtime 的数量不增加线程数。线程总数由 3.1 节的配置决定。空闲 runtime 的 CPU 开销可以忽略。
- 一次跨 runtime 的往返约 7.5 µs，是 runtime 内部的约 40 倍。所以规则 2 把跨 runtime 的交互限制为每个 job 一次。测量时目标 worker 大部分时间已经 park，所以这个值是上限。目标 worker 正在运行的情况没有测量。
- B 被占满时，A 仍然正常运行，这说明 runtime 之间的调度是隔离的。A 的 spawn 从约 185 ns 增加到约 340 ns，当时总线程数没有超过核数。这部分干扰来自共享的硬件，原因没有验证。

## 4 内存

### 4.1 配置

用户配置两个值：

| 配置 | 含义 |
| --- | --- |
| 内存大小 | 记账的字节 + 预留空间。软限制。目标是接近进程的 RSS |
| 3 类比例 | 记账的部分在写入、查询算子、缓存之间的分配比例 |

预留空间是内存大小的固定比例，用户不能配置。DataFusion 文档建议为不计量的小分配预留约 10%。

### 4.2 内存的分类

| 类别 | 组件 | 性质 |
| --- | --- | --- |
| 写入 | WAL 缓冲、已接受的写入、Tail、Tail 的内存索引；维护工作区（索引构建、checkpoint、compaction） | 已接受的写入在完成前不能回收。维护工作区用完就释放 |
| 查询算子 | DataFusion 的哈希表和排序缓冲区；快照（正在运行的查询持有的 ReadView） | 算子内存可以 spill。快照在查询结束前不能回收 |
| 缓存 | Vortex segment、文件元数据、索引页 | 随时可以回收 |

各组件的额度由 kivodb 从这 3 类推导，不开放给用户。

### 4.3 查询内存

- 所有查询共用一个整体限制。原因：只限制单个查询时，并发查询的数量没有上限，总内存仍然没有上限。
- 每个查询另有一个内存上限 M_q，默认值小于整个查询内存池。宿主可以在每次查询时传入更低的值。原因：查询占住的内存，要等它结束或者 spill 才释放；M_q 使一个查询不能占满整个池。整体限制约束总量，M_q 约束一个查询的份额，两者同时生效（`kivodb-read-path-hld.md` K8）。
- 查询在开始执行前申请一份内存授予。授予不够时，查询按到达顺序排队等待；执行中不等待内存（`kivodb-read-path-hld.md` K9、7.3）。原因：申请失败就立即返回时，大查询可能一直抢不到内存；执行中等待会造成死锁。
- DataFusion 的一个 `MemoryPool` 可以被并发执行的多个计划共用。

### 4.4 PK 精确目录

PK 精确目录的 L0 和 T 属于写入类别中的后台索引内存。所有表共用 `exact.memory_bytes`，默认值为 512,000,000 B。配置校验拒绝 0 和小于三个 L0 构建额度的值。

记账包含所有仍被引用的内存层。旧 ReadView 持有的 T 不能提前释放。T 的重建预留采用分配计数器记录的构建峰值，包含临时分块和分配器开销，不能仅使用最终树大小。开始构建前先预留额度，完成后记录实际保留字节和构建峰值。定长 16 B key 超过 32,768 条时，预留为每条 54 B 加 2 MiB 固定余量。该值来自 `tmp/index-review/ix-s5-02-local-components-r10.log`：1.2M 条峰值为 63,300,933 B，3.72M 条峰值为 194,154,886 B。该公式是经验预留，不是上游分配器的形式化上界。小批次保留每条 128 B 的预留；变长 key 使用每条 192 B 加 key payload；两者另加 4,096 B。构建结果超过预留时返回错误，不安装候选。记账取实际保留量与“当前 T、L0 加最大 T 构建峰值”两者的较大值；旧副本不能提前释放，也不能重复计算同一份重建预留。新 generation 超过预算时，后台 owner 选择当前 T 最大的表进行分片重写。重写失败不能改变已发布版本。

本地分片使用 `exact.local_bytes`，默认值为 8 GiB。分片在写入前取得磁盘额度。最后一个分片所有者成功删除文件后，记账释放额度。删除失败时，清理所有者保留文件路径和额度，供后续重试使用。mmap 页属于 OS page cache，不能用内存层额度代替其 RSS 测量。分片重写工作区单独受限。

## 5 超过额度时的行为

| 情况 | 行为 |
| --- | --- |
| 写入超过额度 | 反压，只降低写入速度 |
| 查询算子超过额度 | 使用 DataFusion 的 spill |
| spill 超过上限 | 当前查询失败。kivodb 把 DataFusion 返回的 `std::io::Error` 转换为 kivodb 的"资源耗尽"错误 |
| 算子不能 spill（例如 hash join） | 返回"资源耗尽"错误 |
| 进程内存 | kivodb 不因内存不足而自己失败。只有 OS 的 OOM killer 能终止进程 |

spill 的规则：

- spill 使用 DataFusion 的能力，行为与 DataFusion 一致。
- kivodb 把 DataFusion 的 spill 配置（位置、上限）开放给用户。
- DataFusion 55.2 的默认值：位置是 OS 临时目录，上限是 100 GB（`DEFAULT_MAX_TEMP_DIRECTORY_SIZE`），所有使用同一个 `DiskManager` 的查询共用这个上限。

持续写入时的预期行为：反压限制了 Tail 的大小，所以写入压力增加时，查询会变慢，但不会失败。查询变慢的原因是 Tail 变大、compaction 落后、缓存被逐出。这三个原因都受写入额度限制，所以查询变慢有上限。

## 6 后台线程池内的约束

- compaction 可以关闭。当前默认关闭（`compaction.enabled = false`）。
- compaction 打开时，compaction 优先于 GC。
- GC 不能被饿死。compaction 产生的旧对象由 GC 回收。即使 compaction 一直有工作，GC 也必须在有限的时间内运行。具体的调度方法属于详细设计。

## 7 扩展目标和验收

| 负载 | 线程总数增加时的目标 |
| --- | --- |
| 查询 | 吞吐线性增长 |
| 突发写入 | 吞吐随前台写线程增长 |
| 持续写入 | 有固定上限，由索引线程和 checkpoint 线程的处理速度决定。这是后台线程池不可调整的后果 |

查询的扩展不加专门的机制，使用 DataFusion 的并行能力。基准测试是验收标准：

| 项目 | 内容 |
| --- | --- |
| 负载 | S1 时间范围聚合；S2 PK 查询 |
| 状态 | 热缓存（隔离 CPU 的扩展）；冷缓存另测 |
| 线程数 | 前台读线程 1、2、4、8，一直到核数 |
| 指标 | 单个查询的延迟；并发查询的吞吐；每个线程的效率 = N 线程的吞吐 /（N × 单线程的吞吐） |
| 目标 | 第一次建立基线之后确定 |

DataFusion 以外、由 kivodb 决定的扩展因素：

| 因素 | 后果 |
| --- | --- |
| scan 提供的 partition 数 | partition 比线程少时，多出的线程空闲 |
| partition 的均匀程度 | 最慢的 partition 决定延迟。DataFusion 54 的 morsel-driven scan 只支持 Parquet |
| Tail 的并行方式 | Tail 只有一个 partition 时，它的扫描是串行的 |
| 共享缓存的锁 | 线程越多，争用越大 |
| 共享的查询内存池 | 并发查询越多，每个查询分到的内存越少，spill 越多 |

## 8 已知后果

| 后果 | 原因 |
| --- | --- |
| 持续写入的吞吐有固定上限 | 索引构建和 checkpoint 各只有 1 个线程。S5 测量中，索引构建和 pack 的 CPU 时间接近墙钟时间，是 CPU 密集型的 |
| 多张表的索引构建和 checkpoint 排队执行 | 后台线程池只有 1 个线程 |
| 实际内存会超过记账的字节 | DataFusion 不计量 `DataSourceExec` 的内部内存和算子之间的 batch |
| 本地磁盘有 5 个使用者 | WAL、checkpoint 临时文件、compaction 临时文件、spill 文件、精确目录分片文件 |
| 后台空闲时，查询不能使用后台的 3 个线程 | 每个线程组一个 runtime（3.6 节），work stealing 不跨 runtime |
| 负载高时，查询的 p99 延迟可能升高 | 读 runtime 同时执行 CPU 处理和 S3 I/O（3.6 节规则 1）。DataFusion 文档说明了这个风险。出现这个问题时，给读路径增加一个 IO runtime |

## 9 与当前实现的差异

下列差异由后续的设计和任务处理，本阶段不解决。

| 当前实现 | 本文的决定 |
| --- | --- |
| kivodb 的 task 运行在调用方的 Tokio runtime 上（`src/engine/wal/executor.rs` 调用 `Handle::try_current()`） | kivodb 自己创建 5 个 Tokio runtime（3.6 节） |
| CPU 工作通过调用方 runtime 的 `spawn_blocking` 执行，例如 `src/engine/write/worker.rs`、`src/engine/write/indexing.rs`、`src/engine/write/checkpointing.rs` | CPU 工作在所属线程组的 runtime worker 上执行；`spawn_blocking` 只用于 fsync 等 blocking I/O |
| 所有组件共用一个 `S3Store`，它持有一个 `HttpClient`（`src/object_store/s3.rs`） | 每个 runtime 一个 `S3Store` 实例，共用全局并发和字节限制 |
| 各组件有独立的 worker 数配置：`write.prepare_workers`、`commit_workers`、`wal_workers`、`index_workers`、`checkpoint.workers`、`compaction.workers` | 线程总数 + 读写比例；后台 3 个池各 1 个线程 |
| 约 10 个按组件划分的内存配置，例如 `wal.max_buffer_bytes`、`write.accepted_bytes`、`checkpoint.resident_bytes`、`compaction.memory_bytes` | 内存大小 + 3 类比例；组件额度由 kivodb 推导 |
| 写入反压默认关闭（`backlog.enabled = false`），限速默认关闭（`max_rps = 0`） | 写入超过额度时反压 |

## 10 待定事项

| 事项 | 何时确定 |
| --- | --- |
| 预留空间的固定比例 | 详细设计 |
| 读写比例和 3 类内存比例的默认值 | 详细设计 |
| GC 不被饿死的具体方法 | 详细设计 |
| 单个 CPU 片段的长度上限（3.6 节规则 4，以及 GC 不被饿死） | 详细设计 |
| 写 runtime 的 `max_blocking_threads` 默认值 | 详细设计 |
| 一个文件拆成多个行范围任务，由一个 partition 依次执行（`kivodb-read-path-hld.md` K2）是否可行 | `kivodb-read-path-hld.md` 10.1 第 10 项 |
| 查询扩展的效率目标 | 第一次建立基线之后 |

## 11 参考

业界做法：

| 产品 | 线程 | 内存 | 是否严格隔离 |
| --- | --- | --- | --- |
| DuckDB | 一个全局线程池（`threads`），所有查询共用，没有优先级 | 一个全局上限（`memory_limit`，默认为 RAM 的 80%），缓存和算子共用 | 否。部分操作绕过 buffer manager，索引不受 buffer manager 管理 |
| SlateDB 0.17 | 使用调用方的 Tokio runtime。compaction、GC、写入可以放到不同的 runtime 上 | 没有全局上限。`max_unflushed_bytes` 让写入暂停 | 否 |
| RocksDB | HIGH 线程池运行 flush，LOW 线程池运行 compaction | — | 否 |
| ScyllaDB（Seastar） | 每个核一个线程。前后台在同一个线程上，按 scheduling group 的 share 分配 CPU 时间；share 由控制器根据积压调整 | — | 按 share 分配，不是硬隔离 |

资料：

- DuckDB Configuration Overview：https://duckdb.org/docs/2.0/configuration/overview.html
- DuckDB Out-of-Memory Issues：https://duckdb.org/docs/2.0/guides/performance/oom.html
- Memory Management in DuckDB（2024）：https://duckdb.org/2024/07/09/memory-management.html
- SlateDB DbBuilder：https://docs.rs/slatedb/latest/slatedb/struct.DbBuilder.html
- SlateDB Settings：https://docs.rs/slatedb/latest/slatedb/config/struct.Settings.html
- RocksDB Wiki, Thread Pool：https://github.com/facebook/rocksdb/wiki/Thread-Pool
- ScyllaDB, How Scylla Leverages Control Theory to Keep Compactions Under Control（2018）：https://www.scylladb.com/2018/06/12/scylla-leverages-control-theory/
- Seastar Tutorial, Isolation of application components：https://docs.seastar.io/master/tutorial.html
- DataFusion MemoryPool（55.2.0）：https://docs.rs/datafusion-execution/55.2.0/datafusion_execution/memory_pool/trait.MemoryPool.html
- DataFusion disk_manager.rs（55.2.0）：https://docs.rs/datafusion-execution/55.2.0/src/datafusion_execution/disk_manager.rs.html
- DataFusion crate 文档（55.2.0），“Thread Scheduling, CPU / IO Thread Pools, and Tokio Runtimes” 一节：https://docs.rs/datafusion/55.2.0/datafusion/index.html
- Tokio runtime Builder（1.53.2）：https://docs.rs/tokio/1.53.2/tokio/runtime/struct.Builder.html
- Yang et al., "FIFO queues are all you need for cache eviction", SOSP 2023
