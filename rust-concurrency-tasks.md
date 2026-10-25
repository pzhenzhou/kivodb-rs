# Rust 并发与公共 API 后续任务

本文件是大文件拆分任务的唯一后续任务清单。以下任务全部未完成。
本次静态整改不改变锁中毒、失败传播、状态协议或测试同步。
源码证据以拆分基线 `48da7408fdc1dbf5e19bb7b70eefac289a9e7db7` 为准。
下列路径已更新到阶段 C 的拆分候选版；验收条件不变。

| 任务 | 触发条件与后果 | 源码证据 | 所有者闭包与范围 | 验收条件 |
| --- | --- | --- | --- | --- |
| 锁中毒与失败传播 | 临界区 panic 后，`into_inner()` 允许调用方继续读取可能不一致的状态。 | `write/table.rs` 的 gate/publication；`write/checkpointing.rs`、`write/maintenance.rs`；`wal/history.rs` 的 Shared、Operation；`storage/analytics/file_write.rs` 的 Registry。 | 分别按 write publication、接纳 gate、checkpoint、maintenance、WAL Shared、FileWriter Registry 的所有读写者和完成通知实施。不得只替换一个 lock 调用。 | 每个所有者注入临界区 panic；组件进入失败状态；拒绝后续工作；已接纳工作完成或返回明确未知结果；Close 排空；取消不提前释放资源。 |
| WAL 重复失败状态 | Gate 与 Resources 同时表示 WAL 失败，Operation::drop 复制状态；漏同步会使调用者看到不同状态。 | `wal/history.rs` 的 `Gate.failed`、`Resources.failed`、`Operation::drop`、`EnteredAppend::lease`。 | Shared、操作租约、append、recovery、close 及所有失败状态读取者。 | 一个权威失败状态；覆盖 append 失败、恢复失败、panic、并发 Close 和资源转交。 |
| Compaction 状态表示 | `catalog`/`catalog_failure`、`pause`/`paused_at` 可表达无意义组合；读写者必须维持隐式约束。 | `write/compaction.rs` 的 State、Default、update、prepare、installed。 | 完整策略状态所有者及候选、工作生命周期、提交预算的调用方。 | 以具名状态变体表达合法组合；功能、fidelity、matrix、scale、取消、恢复测试通过；基本性能对比通过。 |
| 五个 sample API 的失败契约 | sample 读取中毒锁时恢复内部值，当前返回类型不能统一报告组件失败。 | `WriteTable::{backlog_sample,maintenance_sample,checkpoint_sample,index_sample,last_write_sample}`；分别位于 write/backlog.rs、maintenance.rs、checkpointing.rs、table.rs。 | 五个公开方法、返回类型、调用者和诊断展示。该任务需要单独决定公共 API 兼容策略。 | 五个方法使用一致且可测试的失败契约；逐个注入中毒；调用者能区分正常样本和失败。 |
| Tokio mutex 与取消所有权 | FreezeState 的异步锁串行化冻结过程，锁内 await 被取消时需要证明原提案仍由唯一所有者完成。 | `checkpoint/analytics/runtime.rs` 的 `Ready.state`、`upload_build`，以及 `runtime/freeze.rs` 的 `freeze_inner`。 | 冻结提案、目录上传、CURRENT 发布、重试及 Close；同时审核移动代码中的其他 Tokio mutex。 | 记录每个锁保护对象、跨越 await、串行化条件；在每个可取消边界强制取消；证明重试保持发布身份和完成所有权。无法证明时先修复协议。 |
| 测试同步 | sleep 与真实时间不能保证线程或任务已经进入预期状态，可能漏测交错或产生偶发失败。 | `write/tests/fixtures.rs::until` 和 Hooks；`write/analytics_checkpoint_tests/fixtures.rs::{s3_setup_configured,wait_s3}`。 | 以共享 helper 为单位迁移全部调用者；保留真实 I/O 必需的端到端测试。 | 使用屏障或 hook 强制交错；可控时钟控制时间；重复运行受影响测试；不靠增加 sleep 或重试通过。 |
| 公共 API 静态规范 | 公开元组和公开元组字段不满足具名字段规则，但本次不能改变其名称、字段或签名。阶段 D3c 已为范围内 103 个 pub 项补充文档（只加注释）。 | `storage/analytics/tree/node.rs` 的 `pub struct LocalRef(pub u64)` 暴露内部表示；`storage/analytics/page` 的 `PrimaryValue.location: (FileKey, u64)` 是两个不同含义字段的元组。 | 两个类型的所有构造者、读取者和持久化编码。 | 单独确认兼容策略；PrimaryValue 的编码字节不变；API 路径、字段和签名检查；下游编译验证。 |
| profile_put_to_i 夹具预算 | wide_unique 工作负载（2048 行、8 个宽字段）首次 Put 需要 400,814,783 字节 Q workspace，夹具只配置 67,108,864 字节，测试在 warmup 时返回 ReservationRejected。该 ignored 性能测试因此无法产生测量结果。 | `write/tests/profile.rs` 的 profile_put_to_i；原提交 48da7408 与拆分后版本给出相同错误（tmp/rust-style-split/baseline/profile-original.log、final-profile.log）。 | 夹具配置、Q workspace 准入模型及该测试的工作负载定义。 | 先确认 382 MiB 的准入需求是模型高估还是工作负载确实需要；按结论修正准入模型或夹具，不靠放宽断言；测试完整运行并输出测量结果。 |
| 静态规范迁移候选 | 以下项在本次范围内保留，规则尚未完全满足：多级路径、match 分支与闭包参数的单字母名、测试文件中的元组。 | tmp/rust-style-split/stage-d2-paths-after.txt 的 107 处（名称冲突或 super::super 祖先函数调用）；范围外 23 个文件（含 test/bench/wal_prepare.rs）仍有 clippy::wildcard_imports 命中（stage-d1-wildcard-after.txt）。 | 每条规则一批，按 kivodb-rust-style 的迁移流程执行。 | 每批 fmt、build、clippy、全量测试和测试清单比较；最后一处违规消除后再启用对应 lint。 |

## 实施要求

每项任务先确认当前源码证据，再写可执行的失败复现。每项任务保留独立补丁和验证记录。
锁边界或调度行为改变时，使用 performance 技能执行相关性能矩阵。

## 测试同步的共享 helper 范围

`write/tests/fixtures.rs::until` 的调用方包括 write/tests.rs、checkpoint_tests.rs、wal_concurrency_tests.rs、resource_tests.rs、index_tests.rs、delivery_tests.rs、analytics_tests.rs、maintenance_tests.rs、publication_tests.rs、recovery_tests.rs，以及 analytics_checkpoint_tests/compaction_commit.rs 和 compaction_lifecycle.rs。整改时应按共享 helper 闭包运行这些测试。

`analytics_checkpoint_tests/fixtures.rs::wait_s3` 与 S3 setup 的调用方包括 checkpoint.rs、s3.rs，以及既有 analytics_checkpoint_gc_tests.rs 和 analytics_checkpoint_graph_tests.rs。S3 故障代理保持真实 I/O；不得把等待超时的增加当作同步修复。
