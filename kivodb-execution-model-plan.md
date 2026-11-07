# Plan：执行模型——kivodb 持有多个 Tokio runtime（本次 4 个：写、索引、checkpoint、compaction+GC；读 runtime 随读路径建立）

## 背景

- **依据：** `kivodb-resource-management.md` 的 §3.1–3.3 和 §3.6 是已确认的原则（HLD 即原则）。§9 的第 1–3 行列出已实现的 write path 与这些原则的差异：
  - kivodb 运行在调用方的 runtime 上（`src/engine/wal/executor.rs:176` 调用 `Handle::try_current()`，各处使用根 `tokio::spawn`）；
  - CPU 工作经过共享的 `spawn_blocking` 线程池，非测试代码中约 50 处；
  - 所有组件共用一个 `S3Store` 和一个 HTTP 客户端。
- **目标：** kivodb 按一个线程配置创建自己的 runtime。写、索引、checkpoint、compaction+GC 各在自己的 runtime 上运行。每个 runtime 有自己的 S3 客户端，全局的请求数和字节限额仍然共用。Close 先 drain 已接受的工作，再在不属于任何 runtime 的线程上关闭各 runtime。
- **完成条件：** 下面的结构测试证明：每类工作运行在各自的 runtime 上；后台 runtime 占满时，Put 和索引发布仍然完成。全部仓库检查通过，包括 `make e2e`。

## 与既有设计决定的对应

除了表中标为"偏离"的 2 项，具体工作都严格按照 §3.1–3.3 和 §3.6 执行。标为"详细设计决定"的项，是设计留给详细设计、或者设计没有写到的事项。

| # | 工作 | 设计来源 | 性质 |
| --- | --- | --- | --- |
| 1 | 用户只配置线程总数和读写比例；派生 5 个线程组的大小：读、写按比例分（线程总数 − 3），各至少 1；索引、checkpoint、compaction+GC 各 1 | §3.1、§3.2、§3.3 规则 1、3 | 严格 |
| 2 | 每个线程组一个 runtime，worker 数等于组的线程数 | §3.6 决定 | 严格（读 runtime 见第 12 项） |
| 3 | 一个 task 在自己的 runtime 中完成全部工作，包括 S3 I/O | §3.6 规则 1 | 严格 |
| 4 | runtime 之间每个 job 只交互一次：提交 job，再用 `oneshot` 或 `watch` 返回结果 | §3.6 规则 2 | 严格 |
| 5 | 每个发起 S3 请求的 runtime 一个 S3 客户端，共用全局并发和字节限额；本次 4 个 runtime 都发起 S3 请求（见做法第 6 项） | §3.6 规则 3 | 严格 |
| 6 | 单 worker 的 runtime 按"先构建，后上传"执行 | §3.6 规则 4 | 严格（实施时核对现有顺序） |
| 7 | fsync 用写 runtime 自己的 blocking pool，由 `max_blocking_threads` 限制 | §3.3 规则 2、§3.6 规则 5 | 严格 |
| 8 | API 入口把请求提交给对应的 runtime，不在调用方的 runtime 上运行 kivodb 的工作 | §3.6 规则 6 | 严格 |
| 9 | Close 先 drain 并 join，再在一个不属于任何 runtime 的线程上关闭各 runtime | §3.6 规则 7 | 严格 |
| 10 | CPU 工作不用 `spawn_blocking` | §3.6 被比较方案的最后一行、§9 第 2 行 | 严格；大结构的释放仍在 blocking 线程上执行，依据是 read-path HLD 3.5 |
| 11 | 写 runtime 的 `max_blocking_threads` 默认值取 `wal.sync_concurrency` | §10 留给详细设计 | 详细设计决定 |
| 12 | 读 runtime 本次不建，它的线程份额在配置中保留 | §3.6 要求 5 个 runtime | **偏离**：现在没有读路径代码；一个没有调用者的 runtime 违反"每个接口项都有当前的调用者"这条规则。读路径实现时再建 |
| 13 | 保留 `write.prepare_workers`、`commit_workers`、`wal_workers`、`index_workers`、`checkpoint.workers`、`compaction.workers`，把它们当作 task 并发数 | §9 第 4 行要求用"线程总数 + 读写比例"替代它们 | **偏离**：它们限制的是 task 并发数，不创建线程；内存额度从它们推导（`src/common/config/maintenance.rs:110-114`、`kivo_config.rs:714`）。替代工作放到内存 plan |
| 14 | 线程总数的默认值等于 CPU 核数；核数少于 5 时取 5 | §3.3 规则 1（至少 5）和规则 5（默认不超过核数） | 详细设计决定：核数少于 5 时两条规则冲突，以规则 1 为准，并在进度文件中记录 |
| 15 | Catalog DDL、启动恢复和 Close 的 owner 在写 runtime 上运行 | §3.2 没有列出这几类工作 | 详细设计决定：它们是前台的元数据操作，和 Put 同属写路径 |
| 16 | DROP 的退役（retirement）在 compaction+GC runtime 上运行 | §3.2 没有列出 | 详细设计决定：它是后台回收，不影响可见性 |
| 17 | 索引的定时器和 maintenance turn 在 checkpoint runtime 上运行 | §3.2 的 checkpoint 组负责"推进 C" | 详细设计决定：它们用 `checkpoint.workers` 调度，并推进 C |

## 具体做法

1. **线程配置（`src/common/config/` 中新建 `threads.rs`）：**
   - `ThreadConfig { total, read_ratio }`。校验规则：`total >= 5`。
   - 派生出 `ThreadGroups { read, write, index: 1, checkpoint: 1, maintenance: 1 }`。派生只在 `common::config` 中做。

2. **`Executors`（新建 `src/engine/runtime.rs`）：**
   - 保存 4 个 `tokio::runtime::Handle`（write、index、checkpoint、maintenance），可以 Clone。
   - 业务代码只接收 handle，不创建 runtime。
   - 测试专用的 `Executors::current()` 把 4 个槽位都设为 `Handle::current()`，所以现有 236 个 `#[tokio::test]` 不需要修改。

3. **`RuntimeSet`（同一文件）：**
   - `Database::start` 创建它。每个 runtime 用 `Builder::new_multi_thread().worker_threads(n).thread_name("kivodb-<组>").max_blocking_threads(..).enable_all()` 构建。
   - `RuntimeSet` 归 `Inner` 所有。`shutdown()` 在一个专用的 `std::thread` 上执行。
   - 没有经过 Close 就被 drop 时，`Drop` 把 runtime 交给一个 detached 线程去释放。原因：在 async context 中 drop `Runtime` 会 panic。

4. **只改根 spawn，子 spawn 自动继承：**
   - `tokio::spawn` 运行在调用者所在的 runtime 上。所以只需修改"从别的组件的上下文启动本组件工作"的根 spawn，让它改用目标组的 handle。组件内部的 `tokio::spawn` 不变。

   | runtime | 要修改的根 spawn（代表） |
   | --- | --- |
   | 写 | 启动（`database.rs:155`）；`worker::prepare`（`write/worker.rs:24`）；表的写 worker（`write/table.rs:233`）；WAL executor（`wal/executor.rs:206`，替换 `Handle::try_current`）；Catalog DDL（`catalog/manager.rs:120`） |
   | 索引 | `Scheduler::request`（`write/indexing.rs:119`） |
   | checkpoint | `kick_checkpoint` 和 cleanup（`write/checkpointing.rs:630`、`:694`）；maintenance turn 和定时器（`write/maintenance.rs:364`、`:420`）；发布和安装（`write/publication.rs:430`、`publication/install.rs:146`） |
   | compaction+GC | compaction（`write/compaction/schedule.rs`、`compaction/work.rs:191`）；GC（`write/garbage.rs:128`、`gc/owner.rs:408`、`gc/control.rs:267`、`gc/snapshot/*`）；DROP 退役（`retirement.rs:42`） |
   | 不改，自动继承 | `storage/analytics/**`、`index/pk_files.rs`、`object_store/s3/maintenance.rs`：它们在组件的 task 内被调用 |

   实施时逐个核对。如果一个根 spawn 会从多个组件的上下文进入，就交给负责这项工作的组。

5. **Put 入口：** `WriteTable` 的入口用 `Executors::write.spawn` 提交 job，调用方 await 现有的 ticket，只有一次跨 runtime 往返。

6. **S3 客户端：只有发起 S3 请求的 runtime 才需要。本次 4 个 runtime 都发起 S3 请求：**

   | runtime | 发起的 S3 请求 | 依据 |
   | --- | --- | --- |
   | 写 | Catalog DDL 的 CAS；启动恢复读取远端的 base。Put 本身不访问 S3 | `lifecycle.rs` 的 `authority::initialize`、`restore`；`bind_remote` |
   | 索引 | Q 的 PK 查找：经 `PkFiles` 读取未覆盖的文件和 deletion selection 页 | `write/indexing.rs:289`（`resolve_base` 调用 `lookup_batch`）；`write/analytics.rs:188` |
   | checkpoint | 上传 artifact；CURRENT CAS | `write/analytics.rs` 的 `writer` |
   | compaction+GC | compaction 的读取和上传；GC 删除对象 | `write/analytics.rs` 的 `compaction_writer`；GC 绑定 |

   - 新增 `S3Store::sibling()`：用保存的已解析 builder 配置和凭证新建 `HttpClient` 和 `AmazonS3`；`slots`、`data_slots`、`bytes`、`shared` 用 `Arc` 共用，所以全局限额和关闭闸门仍然只有一份。同时在途的请求数和连接数仍受共用的 `concurrent_requests` 限制。
   - 现在 `bind_analytics_checkpoint`（`write/analytics.rs`）把同一个 `objects` 同时交给 `PkFiles`（索引）、`writer`（checkpoint）和 `compaction_writer`（compaction）。需要把它改成分别接收各自 runtime 的 sibling。`lifecycle.rs` 的 authority 启动恢复和 `recover_analytics` 用写 runtime 的 sibling；`bind_remote` 为 checkpoint 发布绑定 checkpoint sibling。GC 绑定用 compaction+GC 的 sibling。S3 e2e 夹具（`s3_database.rs`）也照此修改。
   - 核对：关闭任意一个 sibling 时，所有 sibling 只被封闭一次。
   - 读 runtime 建立时，再给它一个 sibling。

7. **CPU 不再走 `spawn_blocking`（单独一个阶段，有自己的验收门槛）：**
   - 逐处分类：
     - (a) CPU 工作（prepare、编码、索引构建、哈希）：在 runtime worker 上内联执行。
     - (b) blocking 的本地 I/O（WAL 追加和 fsync、写文件、mmap 安装、`store.close()`）：保留在所属 runtime 的 `spawn_blocking` 中。
     - (c) 大结构的释放：保留在 blocking 线程上。
     - (d) 测试中会阻塞在 barrier 上的 hook：在 `#[cfg(test)]` 下保留 blocking，或者改成 async。内联执行会让单 worker 或 current_thread 的 runtime 死锁。
   - 把 checkpoint 和 compaction 的 CPU 改为内联之前，先确认它们按"先构建，后上传"的顺序执行。

8. **Close：**
   - `Database::close` 把 seal、drain、join 提交到写 runtime，并等待结果（沿用现有逻辑）。
   - 然后把 `RuntimeSet` 交给一个 `std::thread` 关闭，并通过 `oneshot` 等它完成。
   - 如果 Close 是从 kivodb 自己的 runtime 内部进入的（`database.rs:155` 中观察者已经消失的启动路径），只交出 runtime，不等待它关闭。

## 阶段（每个阶段构建并通过全部测试后，才开始下一个）

**当前状态（2026-11-03）：阶段 1–5 已完成。本次完成阶段 5：纯 CPU 工作回到所属 runtime worker；有界文件流中的混合 CPU/I/O 保留 blocking 边界。**

阶段 3 验证：`cargo build --locked`、`cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings` 全部通过；`cargo test --locked` 的库测试 417 项、集成测试 1 项、文档测试 3 项通过；`make e2e` 的 22 项测试通过。任务位置与后台阻塞隔离测试通过，撤销 index 和 GC 路由的反向验证按预期失败。本阶段新增构建产物及 S3 fixture 已清理。详细记录见 `tmp/execution-model/execution-model-progress.md` 和 `tmp/execution-model/execution-model-stage3/`。


阶段 4 验证：`cargo build --locked`、`cargo fmt --check`、`cargo clippy --locked --all-targets -- -D warnings` 全部通过；`cargo test --locked` 的库测试 421 项、集成测试 1 项、文档测试 3 项通过；最终 `make e2e` 的 22 项测试通过。新增测试覆盖四组客户端的实际 I/O 位置、跨表复用、共享请求和字节限额、共享 Close、compaction 交接后的额度与关闭责任，以及 operation result 查询取消后的资源保留。反向验证按预期失败。`wal_prepare` 完成修改前后各 5 次交替运行，确定性计数与摘要一致；逐项耗时及波动见 `tmp/execution-model-stage4/benchmark-comparison.md`。详细记录见 `tmp/execution-model/execution-model-progress.md`。阶段 3 原有进度文件在本次开始时不存在，以上阶段 3 数字保留为历史记录。


- [x] **阶段 1：基线：**
   - 运行 `cargo test --locked` 和 `make e2e`，保存输出。
   - 运行一次 `wal_prepare` bench。
   - 把根 spawn 和 `spawn_blocking` 的清单及每处的分类写入 `tmp/execution-model/execution-model-progress.md`。
- [x] **阶段 2：配置 + `Executors` + `RuntimeSet` + Close：** `Database` 创建 runtime；各组件暂时照旧 spawn。
- [x] **阶段 3：根 spawn 改道：** 通过 `WriteService` 和 `EngineLifecycle` 注入 `Executors`。按写、索引、checkpoint、compaction+GC 的顺序逐组修改，每组改完都跑测试。
- [x] **阶段 4：S3 sibling。**
- [x] **阶段 5：CPU 不再走 `spawn_blocking`：** 逐个文件修改，每个文件改完都跑测试。

阶段 5 验证：build、fmt、clippy 全部通过；库测试 424 项、集成测试 1 项、文档测试 3 项通过；S3 e2e 的 22 项全部通过。三项反向检查按预期失败。WAL 修改前后各 5 次配对测试完成，完整结果见 `tmp/execution-model-stage5/benchmark-comparison.md`。本阶段 38 GiB 构建目录、临时 fixture 和测试镜像已清理。纯 CPU 迁移、保留的混合文件 I/O 边界和取消责任验证见 `tmp/execution-model-stage5/progress.md` 与 `tmp/execution-model-stage5/blocking-inventory.md`。

## 验收

- **结构测试：** 只检查工作在哪里运行，以及身份和计数；不测墙钟时间。尽量扩展现有的 database 和 checkpoint 测试。
  1. **位置：** 测试 hook 记录 Put prepare、索引构建、checkpoint turn、compaction turn、GC turn 所在线程的名字（`std::thread::current().name()`）。每个名字必须是所属组的名字，并且都不能是调用方 runtime 的线程。
  2. **隔离：** 用 barrier hook 卡住 compaction+GC runtime 上的一个 compaction turn。卡住期间，Put 返回，Q 推进。然后放开 hook，关闭数据库。
  3. **Close：** 在 `#[tokio::test]` 中调用 `Database::close`，它能返回；之后各 runtime 已经关闭，在保存的 handle 上 spawn 会失败。在 async 测试中不经 Close 直接 drop `Database`，不会 panic。
  4. **共用限额：** 通过一个 sibling 拿走全部 `concurrent_requests` 的 permit 后，另一个 sibling 的 `try_acquire` 失败。关闭一个 sibling 后，两个都被封闭。
  5. **配置：** `total < 5` 被拒绝；各组之和 ≤ `total`；每组至少 1；比例的取整符合规则。
  - 每个新测试都要先确认：没有对应的修改时它失败，有修改时它通过。
- **仓库检查：**
  - `cargo build --locked`
  - `cargo fmt --check`
  - `cargo clippy --locked --all-targets -- -D warnings`
  - `cargo test --locked`
  - `make e2e`：本次修改 `src/object_store/`，所以必须运行。
- **基本性能对比（重构的验收门槛）：** 修改前后各运行一次 `wal_prepare` bench。每项变化都说明方向（正面、负面、无变化或不显著）和原因。只有差异很大时，一次样本才可以接受。
- **进度和清理：**
  - `tmp/execution-model/execution-model-progress.md` 记录任务契约、清单、各阶段结果和偏离。
  - 结束时删除临时探针。
  - 没有要求时不提交。
