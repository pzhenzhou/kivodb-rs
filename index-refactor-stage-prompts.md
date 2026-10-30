# 索引重构分阶段执行 prompts（S1–S9）

本文按重新划分的阶段组织 prompt。每个阶段一个 text 代码块，可独立复制。一个 prompt 按顺序执行该阶段的全部任务，任务之间自动继续。

本文取代 `tmp/index-refactor-task-prompts.md` 的执行顺序与“完成一项即停止”规则。`index-read-write-tasks.md` 已于 2026-10-18 同步 S0—S9 的阶段、依赖、移交和承接；prompt 内的“依赖”和“移交”与清单一致，二者冲突时以清单为准并报告。

整理日期：2026-10-18。P0（IR-P0-01—04）与 IR-P1-01 已完成并复核。

## 阶段顺序

| 阶段 | 任务（按顺序） | 只依赖 |
| --- | --- | --- |
| S0 合同与格式 | IR-P0-01—04、IR-P1-01 | 已完成 |
| S1 纯本地组件 | IR-P1-02 收口 → IR-P2-01 → IR-P2-06 → IR-P2-02 → IR-P2-08 | S0 |
| S2 维护活性 | W-12（F2b）→ W-13（F2c） | F0 重试合同（文档已同步） |
| S3 资源底座 | F1 → F2a → IR-P1-03 剩余 → IR-P1-04 | S2 |
| S4 新 Q | IR-P2-09 → IR-P2-05 → IR-P2-07 → IR-P2-03 → IR-P2-04 | S1、S3 |
| S5 结构验证 | F3 | S4 |
| S6 增量 checkpoint | IR-P3-01 → IR-P3-02 → IR-P3-03 → IR-P3-04 | S5 |
| S7 恢复与维护 | IR-P4-01 → IR-P4-02 → IR-P4-03 → IR-P4-04 | S6 |
| S8 读设计与骨架复核 | IR-P5-01 → IR-P5-02 → IR-P5-03 | S7 |
| S9 写侧验收 | IR-P6-01 → IR-P6-02 → IR-P6-03 | S8 |
| 生产启用 gate | F0 目标 profile、F3 生产参数、W-12 生产退避值、F5 真实 reader、D16 性能判定 | 用户目标数值；不属于 S1–S9 |

S2 排在 S3 前，原因是 F2a（W-05）的 Q 瞬时恢复消费 W-12 的共用分类。F3 排在 S4 后，原因是它需要测量 absence lookup 与 I→Q。

<a id="s1"></a>
## S1：纯本地组件

```text
请执行索引重构阶段 S1「纯本地组件」。按下列顺序完成每项任务的交付与验收；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中本阶段各任务、index-read-write-design.md 对应条款、docs/index-persistence-format.md、docs/index-tree-contract.md、docs/index-read-boundaries.md 和 kivodb-rs-design-review-plan.md 的适用合同。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。本 prompt 已移除的旧依赖不是停止理由。开工前只核对本 prompt 列出的依赖的实际交付证据。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作。该任务保持 partial，在阶段报告中汇总。不得修改验收标准迁就实现。
5. 验收需要的外部环境不可用（例如 Docker/S3 fixture）：记录“未运行”，不用 fake 代替，继续不依赖该证据的后续任务。
6. 保持 C <= Q <= I、ordered batch upsert、batch atomicity、原结果身份、Unknown 解析和旧快照保护。JSON 只用于控制元数据。W 交付实际逻辑；B 只交付合同、骨架和受控 fixture；R 只交付设计。骨架返回明确错误，不返回 absent、空数据或成功 EOF；fake 不进入生产 composition。
7. 新配置放在 common::config。不添加 DataFusion。依赖变更时检查 Cargo.lock diff、cargo tree -d 和 features。
8. 每项任务运行 focused tests，并记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。证据齐全后才更新 index-read-write-tasks.md 中该任务的状态行，状态中写明移交项。
9. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check，汇总到 tmp/index-refactor/s1/ir-s1-progress.md。不提交 commit。docs/ 下文档使用英文。

阶段目标：实现不依赖运行时资源账本、远端读取和 publication 的本地组件。预算只用显式数值参数（history 参数或 correctness_profile），不接入运行时账本。

任务：
1. IR-P1-02 收口。依赖：IR-P1-01。复核 analytics/integrity.rs 的现有实现和测试证据，不新增功能。本任务范围是描述符生成、编码、身份与引用校验。移交：上传 owner 调用 → IR-P1-04；目录 writer 调用 → IR-P2-07；manifest 引用发布 → IR-P3-02。验收：原条款中不依赖这些接收任务的部分。
2. IR-P2-01 Arrow IPC 页 codec 与字节上界。依赖：IR-P0-03、IR-P0-04。已移除旧依赖：IR-P1-03。页字节上限作为显式参数输入。验收：原条款全部，覆盖 V20、V23、V29 的 codec 部分。
3. IR-P2-06 Kivo 同步 COW 构建。依赖：IR-P0-04、IR-P2-01。已移除旧依赖：IR-P2-05（改为 IR-P2-05 依赖本任务）。输入是调用方提供的已验证不可变页集合，测试中用内存页表。所需页不在输入中时，树返回 typed 补页需求（页集合），不修改状态，不应用部分 mutation。workspace 上限是显式数值参数，超出返回 typed ResourceExhausted。验收：原条款全部。“补页重做”在树层验证：补齐页后重跑，结果与一次提供全部页相同，mutation 不重复应用。移交：异步补页调度、lease 和 CPU owner → IR-P2-05。
4. IR-P2-02 位置集合。依赖：IR-P0-03；IR-P2-06 只用于稀疏 COW selection 目录。已移除旧依赖：IR-P2-07。范围：带 domain 的值类型、交/差/逐页扫描、持久化编码、按 page number 的稀疏 COW selection 目录和祖先 cardinality。移交：selection 缓冲的运行时 lease 计费 → IR-P2-04；selection 页的 pack 写出 → IR-P2-07；与 FileState/PK 文件 key 的一致性 → IR-P3-02。验收：其余原条款，覆盖 V14、V18 的值语义和 V25。
5. IR-P2-08 时间有序 operation ID 生成器。依赖：IR-P0-03。已移除旧依赖：IR-P1-03。生成失败使用现有 Accepted 的显式完成路径。移交：持久化 operation 目录中的精确解析 → IR-P3-02。验收：原条款全部。

本阶段边界：不实现预取调度、pack 上传、Q worker、checkpoint 或远端 reader。不决定 F3 生产参数。

阶段退出：5 项任务按上述范围完成。codec 上界、BTreeMap 独立模型、旧根不变、先子后父新页序列、selection 边界和 ID 生成测试通过。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s2"></a>
## S2：维护活性

```text
请执行索引重构阶段 S2「维护活性」，即 kivodb-rs-design-review-plan.md 的 F2b（W-12）和 F2c（W-13）。按顺序完成；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、kivodb-rs-design-review-plan.md 的 W-12、W-13、「Q 与维护共用错误分类表」和 RV-B，以及 docs/checkpoint-publication.md、docs/checkpoint-design.md、index-read-write-design.md D08.3。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”是本阶段的依据。本阶段在当前格式上实施，不依赖 F1、新格式或远端 GC。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作，并在阶段报告中汇总。不得修改验收标准迁就实现。
5. Docker/S3 fixture 不可用时，记录“未运行”，不用 fake Transient 代替 e2e，继续不依赖该证据的工作。
6. 保持 C <= Q <= I、原 publication 身份、Unknown 解析、服务 fail-stop 和旧快照保护。不修改 AGENTS.md 的重试原则（单轮有界次数和总时长）。新配置放在 common::config。
7. 每项任务运行 focused tests，记录到 tmp/write-path/w12-progress.md 或 tmp/write-path/w13-progress.md：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。在 review plan 对应条目附实施状态和证据链接，只写证据，不改合同。
8. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check，以及 make e2e（或 make e2e-up 后执行 KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --test s3_catalog -- --ignored --test-threads=1），汇总到 tmp/index-refactor/s2/ir-s2-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
1. W-12（F2b）维护活性、分阶段错误与统一重试合同。依赖：F0 的 D08.3 与共用分类合同（已在文档中同步，开工时核对）。范围：review plan W-12 全节，包括保留 typed source；共用分类函数；remote_error 保留 typed OutcomeUnknown、阶段和身份；记录 CAS 是否可能已发起的可信状态；做法 A 的有界轮次和跨轮退避；checkpoint 与 reclaim 分开记录失败；health 字段；pre-CAS 孤儿只做诊断；retry_attempts 语义迁移；改写 automatic_retry_budget_stops_and_explicit_request_can_resume；审计 S3 adapter 错误映射；扩展 proxy fixture（持续故障窗口、pre-dispatch hold/release、命中/转发计数、endpoint 级连接故障）。移交：生产退避取值和默认值的目标 profile 判断 → 生产启用 gate；本阶段交付每轮成本测量报告和可配置的正确性退避参数。Q 自动恢复接入 → S3 的 F2a 和 S4 的 IR-P2-04。验收：RV-B 第 3 条和第 5 条，经真实 classify → immutable → remote_error；第 5 条的成本项只报告，不判定生产取值。
2. W-13（F2c）CURRENT 自动解析与受限 fence。依赖：W-12。范围：review plan W-13 全节。同步 recover_publication 的 API 注释、docs/checkpoint-publication.md 和调度说明。验收：RV-B 第 7 条。

本阶段边界：不实现 F1、远端 GC、新格式目录或 Q 容量维度。不新增远端删除。

阶段退出：W-12、W-13 交付完成；RV-B 第 3、5、7 条在真实 adapter 和扩展 fixture 上通过，或明确记录未运行原因。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s3"></a>
## S3：资源底座

```text
请执行索引重构阶段 S3「资源底座」：review plan 的 F1、F2a，以及 IR-P1-03 剩余部分和 IR-P1-04。按顺序完成；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、kivodb-rs-design-review-plan.md 第 3.1 节、W-01、W-02、W-03、W-05、W-06、W-07、RV-A、RV-B，index-read-write-tasks.md 的 IR-P1-03、IR-P1-04，index-read-write-design.md D06、D08.2、D09.2、D13，以及 tmp/index-refactor/p1/ir-p1-03-progress.md、tmp/index-refactor/p1/ir-p1-04-progress.md。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。IR-P1-03 和 IR-P1-04 原先受 F1 阻断；F1 现在是本阶段的正式任务，由本阶段实施。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作，并在阶段报告中汇总。不得修改验收标准迁就实现。
5. Docker/S3 fixture 不可用时，记录“未运行”，不用 fake 代替，继续不依赖该证据的工作。
6. 保持 C <= Q <= I、ordered batch upsert、batch atomicity、原结果身份、Unknown 解析和旧快照保护。只建立一个预留账本；不得建立平行账本或各自独立的拒绝口径。限流不能冒充硬内存保证。新配置放在 common::config。
7. 每项任务运行 focused tests，记录到 tmp/index-refactor/evidence/f1-progress.md、tmp/index-refactor/evidence/f2a-progress.md、tmp/index-refactor/p1/ir-p1-03-progress.md、tmp/index-refactor/p1/ir-p1-04-progress.md：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。证据齐全后更新 index-read-write-tasks.md 中 IR 任务的状态行，并在 review plan 对应条目附证据链接。
8. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check 和 S3 e2e，汇总到 tmp/index-refactor/s3/ir-s3-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
1. F1 统一多维预留。依赖：无（合同见 review plan 第 3.1 节）。范围：W-01、W-02、W-07：多维 Accepted lease；全有或全无预留与回滚；prepare 后按实际编码收紧；WAL 和 Q 派生 lease 的短临界区转交；结构化拒绝维度；获取/释放依赖图；wal_started 交接与 Accepted 完成责任；Close 和取消所有权。验收：RV-A 全部。
2. F2a Q 容量与旧格式保护。依赖：F1；W-12 的共用分类和轮次（S2）。范围：W-03 的覆盖 headroom 原子预留（含 schema-only）；W-05 的 retained-state 与 workspace 两个维度、decide 最终检查、Q 失败保留 typed source，瞬时错误按 W-12 分类自动恢复，ResourceExhausted/Unsupported 显式 resume，损坏走 fenced recovery；W-06 独立 handoff（Tail 上界 R 加根开销）。在当前格式上实施。验收：RV-B 第 1、2、4、6、8 条。
3. IR-P1-03 剩余部分。依赖：F1、F2a。在同一账本上为新格式增加节点收费、生产 R 关系、单 revision 超预算前台拒绝和最小预算推进。复核已完成的独立部分（analytics_io 配置、ReadBytes、读取资源合同）。移交：捕获后 survivors 增长仍在预留内 → IR-P3-03。验收：其余原条款，以及 V26 中除 survivors 增长外的部分。
4. IR-P1-04 有界文件编码与整对象上传。依赖：IR-P1-03、IR-P0-02、IR-P1-02。范围：原条款全部；接入 IR-P1-02 移交的描述符生成。验收：V23、V24 在实际 adapter 上运行（大于 64 MiB 和硬上限文件、失败、取消、超限切分、源文件变动、响应丢失）。

本阶段边界：不实现目录 pack、Q worker 新格式接入、远端 reader 或 multipart。

阶段退出：4 项任务交付完成；RV-A 和 RV-B 第 1、2、4、6、8 条通过；V23、V24 实际 adapter 验收通过或记录未运行原因。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s4"></a>
## S4：新 Q

```text
请执行索引重构阶段 S4「新 Q」。按下列顺序完成每项任务的交付与验收；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中本阶段各任务和 P2 退出 gate、index-read-write-design.md 对应条款、docs/index-persistence-format.md、docs/index-tree-contract.md、docs/index-read-boundaries.md 和 kivodb-rs-design-review-plan.md 的适用合同，以及 S1–S3 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。F3 不再是本阶段退出条件；它是 S5。本 prompt 已移除的旧依赖不是停止理由。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作。该任务保持 partial，在阶段报告中汇总。不得修改验收标准迁就实现。
5. Docker/S3 fixture 不可用时，记录“未运行”，不用 fake 代替，继续不依赖该证据的工作。
6. 保持 C <= Q <= I、ordered batch upsert、batch atomicity、原结果身份、Unknown 解析和旧快照保护。JSON 只用于控制元数据。远端 page source 和 PK lookup 仍是 B 骨架与受控 fixture；骨架返回明确错误，不返回 absent、空数据或成功 EOF；fake 不进入生产 composition。资源使用 S3 阶段的统一账本，不另建账本。
7. 每项任务运行 focused tests，记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。证据齐全后更新 index-read-write-tasks.md 中该任务的状态行。
8. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check，汇总到 tmp/index-refactor/s4/ir-s4-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
0. IR-P2-09 精简 PK 叶页条目与文件引用表。依赖：IR-P2-01、IR-P0-03。范围：按 D05.3 和格式规范 §3、§8 修订 PK 叶页：删除 kind 列，location 改为非空，file_refs 改为 file_keys（cluster_min, FileID）；更新 storage::analytics 的 schema、page codec、bounds/preflight、fixtures，以及 IR-P2-01 页测试和 IR-P2-06 树测试中构造 PK 条目的部分。后续任务读取 PK 叶页时使用修订后的格式。验收：原条款全部，覆盖 V23、V29。
1. IR-P2-05 有界逐层预取与构建调度。依赖：IR-P2-06、IR-P2-01、IR-P2-09、IR-P1-01、IR-P1-03。消费 IR-P2-06 的 typed 补页需求。从 IR-P2-06 移交：异步补页重做、lease 和 CPU owner 生命周期。验收：原条款全部，覆盖 V03、V13、V21、V26 的调度部分。
2. IR-P2-07 依赖有序的 pack 写出与候选交接。依赖：IR-P2-06、IR-P1-04、IR-P1-02。从 IR-P1-02 移交：目录对象的描述符生成；从 IR-P2-02 移交：selection 页的 pack 写出。复用 IR-P1-04 的上传 owner。验收：原条款全部，覆盖 V18、V22、V24。
3. IR-P2-03 移除自动派生索引并重构 ReadView。依赖：IR-P2-01、IR-P2-02。附加范围（P0-03 留下的接线，原先没有 owner）：把 HistoryFormat 和 PhysicalLayout 接入 Catalog 的表创建与 history 绑定，使 ReadView 固定 history format。不把新格式设为生产默认。验收：原条款全部，并验证 history format 与 Catalog 权威一致、重开后不变。
4. IR-P2-04 批量旧位置解析和 Q 原子发布。依赖：IR-P2-03、IR-P2-05；W-12 的共用分类（S2）；F2a 的 Q 维度（S3）。从 IR-P0-03 移交：Q lookup 使用完整物理 PK 身份，并与点查和删除一致；从 IR-P2-02 移交：selection 缓冲的 lease 计费。验收：原条款全部，覆盖 V01—V04、V21、V26、V27a、V27b。

阶段退出：原 P2 退出 gate 中除 F3 和 IR-P2-08 以外的条件全部满足。在受控 base/PK reader fixture 上，Q 的完整关系与独立 mutation 模型一致；骨架未就绪时 Q 保留旧前缀并报告错误。不宣称真实冷 base 的 Q 已可运行。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s5"></a>
## S5：结构验证（F3）

```text
请执行索引重构阶段 S5「结构验证」，即 kivodb-rs-design-review-plan.md 的 F3（I-01、I-02、I-06 的测量部分，RV-D）。完成后报告结论，不自动开始 S6。

通用规则：
1. 阅读 AGENTS.md、kivodb-rs-design-review-plan.md 第 1.3 节和 I-01、I-02、I-06、RV-D，index-read-write-design.md D05、D16，docs/index-tree-contract.md，test/bench/README.md，以及 S1–S4 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 使用 S1–S4 的参数化 codec、同步树、pack writer、Q 和受控 reader。受控 reader 统计 GET 次数和字节。不实现真实 S3 Range reader。
3. 支持性能结论时写明 workload、环境、版本、冷/热状态、并发，以及延迟、吞吐、字节、分配和放大。测量值和目标值分开写。不自行制定产品 SLA。
4. 新增持久化字段（例如内部页过滤器）属于格式变更，本阶段只做对照实验，不落入正式格式。
5. 不提交 commit。docs/ 下文档使用英文。

任务：F3 目录成本验证。
- 数据参数：1,000 万 PK，资源允许时做 1 亿 PK 的放大验证；delta 为 1、1K、32K；分布为均匀随机、时间有序、热点覆盖、唯一插入；包括长 key 和单个叶页引用多个文件的分布。
- 对照：页目标大小、普通/右边界 fillPercent、pack 上限、内部页缓存、批量路径合并、encoded/decoded 缓存账本；过滤器三组对照（无过滤器、内部页过滤器、仅全局过滤器）。
- 输出：每个 delta 的 GET/PUT 次数、目录读写字节、I→Q、CPU、RSS 和 lease 峰值、实际页样本与填充率、split 次数、pack 上传字节、预取页数、工作集峰值；operation 目录的 touched leaves（I-02）；hash CPU 占比（I-06）。
- 交付：测量报告 tmp/index-refactor/evidence/f3-measurement.md；结构决策 docs/index-structure-decision.md（英文）。

结论规则：
- docs/target-environment.md 存在且字段已确认时，按目标 profile 判断结构。
- 目标 profile 不存在或未确认时，只判断当前 B+tree 是否被正确性问题或明显失控的成本排除。未被排除就保留结构，S6 可以开始。页字节上限、fillPercent、pack 上限保持每 history 配置；生产定值移到生产启用 gate。不宣称性能通过。
- 结构被排除时停止。提出设计修订和 P2/P3 任务修订，不静默更换结构。

阶段退出：测量报告和结构决策完成；结论明确属于“保留”或“排除”。运行 cargo build --locked、cargo fmt --check、git diff --check；修改了代码时再运行 cargo test --locked 和 cargo clippy --locked --all-targets -- -D warnings。汇总到 tmp/index-refactor/s5/ir-s5-progress.md。
```

<a id="s6"></a>
## S6：增量 checkpoint

```text
请执行索引重构阶段 S6「增量 checkpoint」。按下列顺序完成每项任务的交付与验收；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中 IR-P3-01—04 和 P3 退出 gate、index-read-write-design.md D04、D05、D09、D11、D13、docs/index-persistence-format.md、kivodb-rs-design-review-plan.md 的 W-12、W-13、RV-B，docs/index-structure-decision.md，以及 S1–S5 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。IR-P3-02 只需要 S5 的结构结论，不需要生产参数定值。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；S5 结论为“排除”；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作。该任务保持 partial，在阶段报告中汇总。不得修改验收标准迁就实现。
5. Docker/S3 fixture 不可用时，记录“未运行”，不用 fake 代替，继续不依赖该证据的工作。
6. 保持 C <= Q <= I、ordered batch upsert、batch atomicity、原结果身份、Unknown 解析、单 publication owner 和旧快照保护。JSON 只用于控制元数据。新增 reader 骨架失败时不伪造准备完成，不推进 C。
7. 每项任务运行 focused tests，记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。证据齐全后更新 index-read-write-tasks.md 中该任务的状态行。
8. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check 和 S3 e2e，汇总到 tmp/index-refactor/s6/ir-s6-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
1. IR-P3-01 增量列式文件和裁剪元数据。依赖：IR-P2-04、IR-P1-02、IR-P1-04。从 IR-P0-03 移交：新格式整行可表示性检查接入 Put，在 durable decision 前拒绝，使用持久化的 history 参数。验收：原条款全部，覆盖 V01、V06、V15、V21、V23、V24。
2. IR-P3-02 持久化 PK、删除集合和原结果覆盖。依赖：IR-P3-01、IR-P2-02、IR-P2-07、IR-P2-08；S5 结构结论为“保留”。从 IR-P1-02 移交：manifest 引用发布；从 IR-P2-02 移交：PK 文件 key 在同一 manifest 的文件目录中存在，并且 FileID 一致；从 IR-P2-08 移交：持久化 operation 目录的精确解析。验收：原条款全部，覆盖 V05、V06、V19、V25、V29。
3. IR-P3-03 完整发布、Q rebase 和安装。依赖：IR-P3-02；W-12、W-13（S2）；F2a 的 handoff（S3）。从 IR-P1-03 移交：捕获后 survivors 增长仍在预留内。验收：原条款全部；在新格式上复用 RV-B 第 3、5、7 条，必须经过真实 S3 adapter 和扩展 fixture。覆盖 V04、V05、V09、V10、V18、V21、V24、V26。
4. IR-P3-04 对齐 WAL、结果和内存回收。依赖：IR-P3-03。验收：原条款全部，覆盖 V10、V18、V19。

阶段退出：原 P3 退出 gate 满足。在受控读依赖下，连续小增量 flush、原结果交接和失去 CAS 响应后的发布解析正确；I/Q/C 与引用对象一致。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s7"></a>
## S7：恢复、compaction 与回收

```text
请执行索引重构阶段 S7「恢复、compaction 与回收」。按下列顺序完成每项任务的交付与验收；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中 IR-P4-01—04 和 P4 退出 gate、index-read-write-design.md D08、D10、D12、D13、docs/index-persistence-format.md、docs/index-read-boundaries.md（CompactionInput）、kivodb-rs-design-review-plan.md 的「F4 统一远端 GC 子任务」，以及 S1–S6 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 某条验收需要后续阶段的交付物，而本 prompt 没有列出移交：不要停滞。把它记为计划缺陷，写明建议的接收任务，继续不依赖它的工作。该任务保持 partial，在阶段报告中汇总。不得修改验收标准迁就实现。
5. Docker/S3 fixture 不可用时，记录“未运行”，不用 fake 代替，继续不依赖该证据的工作。
6. 保持 C <= Q <= I、原结果身份、Unknown 解析、单 publication owner 和旧快照保护。reader 骨架未就绪时不发布、不回收、不授权删除，也不把它当作空库初始化。GC 不是 checkpoint 推进条件。
7. 每项任务运行 focused tests，记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）：改动边界、实际命令和结果、故障用例、移交项、未解决问题、版本。证据齐全后更新 index-read-write-tasks.md 中该任务的状态行。
8. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check 和 S3 e2e，汇总到 tmp/index-refactor/s7/ir-s7-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
1. IR-P4-01 恢复与原结果状态机。依赖：IR-P3-04。从 IR-P0-03 移交：Database 启动路径识别新格式 discriminator；旧格式和未知格式在数据 decoder 前拒绝；初始化不覆盖已有权威；恢复使用完整物理 PK 身份。不把新格式设为生产默认。验收：原条款全部，覆盖 V29；V03、V10、V12、V19、V20 的真实冷恢复记为待 F5 集成。
2. IR-P4-02 独立物理 compaction。依赖：IR-P4-01。验收：原条款全部，覆盖 V05、V07—V10 的写侧部分和 V28。
3. IR-P4-03 保护 registry 和统一远端 GC。依赖：IR-P4-02、IR-P2-07。范围包括真实对象 list/delete adapter。验收：原条款全部，覆盖 V09、V18、V22；真实 adapter 与受控图扫描分别验收。
4. IR-P4-04 维护债务与显式 Close。依赖：IR-P4-03。验收：原条款全部，覆盖 V03、V13、V18、V21、V27a、V27b。

阶段退出：原 P4 退出 gate 满足。报告真实 reader 缺失造成的冷启动和维护可用性限制，不把 fixture 结果当作生产端到端证明。全部阶段检查通过。报告改动文件、已完成条款、移交项、实际检查和剩余阻断。
```

<a id="s8"></a>
## S8：读设计与骨架复核

```text
请执行索引重构阶段 S8「读设计与骨架复核」。按下列顺序完成每项任务；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中 IR-P5-01—03 和 P5 退出 gate、index-read-write-design.md D07、D11、D13、D14、docs/index-read-boundaries.md，以及 S1–S7 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：IR-P5-01 只依赖 IR-P0-02，已移除旧依赖 IR-P4-04。IR-P5-03 依赖 S7 完成。
3. R 任务只交付设计文档，不实现 SnapshotScan、KivoScanExec、TableProvider、SQL 入口、缓存或查询执行器，不新增 DataFusion 依赖。B 任务只交付抽象、可编译骨架和测试 fake。
4. 某条验收需要后续阶段的交付物：记为计划缺陷，写明建议的接收任务，继续其他工作。不得修改验收标准迁就实现。
5. 每项任务记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）。证据齐全后更新 index-read-write-tasks.md 中该任务的状态行。设计文档放在 docs/，使用英文。
6. 阶段结束：只修改文档时检查引用、术语、合同一致性和 git diff --check；修改了骨架代码时再运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings。汇总到 tmp/index-refactor/s8/ir-s8-progress.md。不提交 commit。

任务：
1. IR-P5-01 快照扫描与 PK 路径设计。依赖：IR-P0-02。验收：原条款全部。
2. IR-P5-02 SQL、语句快照、下推与结果流设计。依赖：IR-P5-01。验收：原条款全部。
3. IR-P5-03 写侧必需的读抽象与骨架复核。依赖：IR-P5-02 和 S7。复核 S1–S7 实际使用的 page source、PK lookup、metadata/result reader、固定快照 batch stream 和 Range 边界；移除没有写侧消费者的占位接口；产出消费者依赖表，每项标明现有实现、仅骨架或未来读实现。验收：原条款全部。

阶段退出：原 P5 退出 gate 满足。查询能力仍标为待后续实现。报告改动文件、已完成条款、实际检查和剩余阻断。
```

<a id="s9"></a>
## S9：写侧验收

```text
请执行索引重构阶段 S9「写侧验收」。按下列顺序完成每项任务；一项完成并记录后自动开始下一项，不需要等待确认。

通用规则：
1. 阅读 AGENTS.md、index-read-write-tasks.md 中 IR-P6-01—03、P6 退出 gate 和第 10 节测试责任映射、index-read-write-design.md D02、D13、D15、D16、D17、docs/index-structure-decision.md，以及 S1–S8 的进度记录。核对代码、测试和工作树，保留已有修改。
2. 依赖覆盖：本 prompt 的“依赖”和“移交”取代 index-read-write-tasks.md 中对应任务的旧“前置依赖”。D16 的性能通过判定移到生产启用 gate。
3. 只有以下情况才停止整个阶段：本 prompt 列出的依赖实际缺失；合同冲突需要用户决定；本范围内无法修复的检查失败。停止时报告证据和建议。
4. 不实现查询执行器来完成测试。未执行的 SQL、Range、cache 用例不标为通过。受控 reader 测量不当作真实 S3 或端到端查询性能。
5. 每项任务记录到 tmp/index-refactor/<任务组小写>/ir-<任务号小写>-progress.md（例如 p2/ir-p2-01-progress.md）。证据齐全后更新 index-read-write-tasks.md 中该任务的状态行。
6. 阶段结束运行 cargo build --locked、cargo fmt --check、cargo test --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check 和 S3 e2e；依赖有变化时检查 Cargo.lock diff 和 cargo tree -d。汇总到 tmp/index-refactor/s9/ir-s9-progress.md。不提交 commit。docs/ 下文档使用英文。

任务：
1. IR-P6-01 模型与故障矩阵。依赖：S8。按第 10 节区分实际测试、合同评审和待 F5 集成项，汇总 S1–S7 中全部移交项是否已在接收任务中验收。验收：原条款全部。
2. IR-P6-02 资源与成本测量。依赖：IR-P6-01。交付写侧 benchmark 和资源报告（I→Q、C 进度、写放大、账本与 RSS，并显式标记 fake reader 的影响），以及未来真实读取测量规格。移交：按目标 profile 判定 D16 是否通过、F3 生产参数定值 → 生产启用 gate。验收：原条款中不依赖目标 profile 的部分。
3. IR-P6-03 清理替代路径与交付文档。依赖：IR-P6-01、IR-P6-02。验收：原条款全部。

阶段退出：W 代码和测试、B 抽象骨架与失败传播、R 设计评审全部完成。列出生产启用 gate 的剩余项：F0 目标 profile、F3 生产参数、W-12 生产退避值、F5 真实 reader、D16 性能判定。不宣称新格式可以生产使用。报告改动文件、已完成条款、实际检查和剩余阻断。
```
