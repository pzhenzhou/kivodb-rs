# KivoDB 索引重构阶段与任务

状态：现存任务记录将 S0—S5 标为已完成；S5 的结构结论为“保留 COW B+tree”。S6 已于 2026-10-19 完成受控读依赖下的增量 checkpoint 验收，后续任务按第 2 节的 S7—S9 执行。S6 的本次实现、检查日志和移交项见 [S6 进度](tmp/index-refactor/s6/ir-s6-progress.md)。阶段记录见 [S0](tmp/index-refactor/p0/ir-p0-progress.md)、[S1](tmp/index-refactor/s1/ir-s1-progress.md)、[S2](tmp/index-refactor/s2/ir-s2-progress.md)、[S3](tmp/index-refactor/s3/ir-s3-progress.md)、[S4](tmp/index-refactor/s4/ir-s4-progress.md)、[S5](tmp/index-refactor/s5/ir-s5-progress.md)。这些记录于 2026-10-19 根据现存文档、提交和测试源码重建；原始验收日志未恢复，该次证据重建未重跑代码测试或测量。证据来源、缺失项和复核范围见 [证据索引](tmp/index-refactor/evidence/index-refactor-evidence-progress.md)。新格式尚未在生产 composition 启用；捕获后 survivors 增长已在 IR-P3-03 验收，真实 reader 和生产参数仍属于后续集成及生产启用 gate。read path 只列设计任务及写侧所需的接口骨架，不列详细读取实现。分阶段执行 prompt 见 [阶段 prompts](index-refactor-stage-prompts.md)。

主设计：[索引、Write Path 与 Read Path 重构设计](index-read-write-design.md)。

## 1．范围、编号与执行规则

目标是规划完整的 write path 代码重构，并完成配套 read path 设计。任务分成三类：

- **W：write path 代码重构。** 实现写入、WAL/I、Q 可见性构建、文件和目录写出、checkpoint、恢复与维护的写侧算法和状态机。
- **R：read path 设计文档。** 细化 Range、缓存、扫描、PK 查询、DataFusion、下推和结果流；不实现详细代码。
- **B：写路径所需的读接口。** 只安排抽象与可编译骨架，定义输入输出、所有权和错误；不展开具体读取逻辑。

不兼容旧数据或元数据；不实现网络服务、SQL DDL/DML、字段倒排和额外 ordered index。read path 的真实代码实施不属于本任务清单。

任务编号为 `IR-Px-NN`，测试场景引用设计中的 V01—V29，其中 V27 分为 V27a/V27b。每项任务的状态只在实际完成并记录证据后更新。W 任务不能用骨架代替本身逻辑；B 任务按用户要求只交付抽象和骨架；R 任务以设计文档验收。骨架调用明确失败，不以空数据、absent 或成功 EOF 伪造可用实现。

W 的代码完成与整个系统端到端可运行分别验收。W 可通过注入受控 reader fixture 验证状态机；该结果不证明真实冷查、冷恢复、compaction 读取或 SQL 已可用。实际依赖 B 的路径在 reader 未就绪时必须停止推进相应 Q/C 或维护操作，保留原状态并报告明确错误。不能删除相关验证后将整体能力标为完成。

树实现借鉴 bbolt 的算法与边界处理，不按其源码结构移植。核心抽象、模块边界、ownership 和 Rust 编码风格从 Kivo 的合同出发，redb 仅作写法参考。写侧的逐层预取请求组织、CPU 调度和同步树构建属于 W，必须实际实现；它们消费的远端 page source 仍属于 B，只提供接口、明确失败的骨架和受控 fixture。页 codec 的本地验证不等同于实现真实 S3 reader。

每项任务完成时记录：改动边界、实际检查命令和结果、故障用例、未解决问题、所用版本。测试命令必须来自当前 Rust 仓库，不能照搬 Go Make targets。代码任务执行前重新检查工作树并保留用户未提交修改。

```mermaid
flowchart LR
    S0[S0 Contracts and format] --> S1[S1 Local components]
    S1 --> S2[S2 Maintenance liveness]
    S2 --> S3[S3 Resource foundation]
    S3 --> S4[S4 New Q]
    S4 --> S5[S5 Structure validation F3]
    S5 --> S6[S6 Incremental checkpoint]
    S6 --> S7[S7 Recovery and maintenance]
    S7 --> S8[S8 Read design and skeletons]
    S8 --> S9[S9 Write acceptance]
    S9 -.-> G[Production enable gate]
```

任务编号 `IR-Px-NN` 保持不变，`Px` 只是编号分组；执行顺序和阶段退出以第 2 节为准。各节末尾的“Px 退出 gate”是该编号分组的完成条件，在第 2 节对应阶段核对。

阶段划分遵守以下规则，避免阶段因后续交付物或未排期的前置条件而停滞：

1. **验收只包含本任务及更早阶段能检查的内容。** 需要后续消费者接线的条款，以“移交”写明接收任务；接收任务以“承接”写入验收。移交不是放宽验收：接收任务未验收前，该条款不算完成。
2. **外部前置条件必须是阶段中的正式任务，或属于生产启用 gate。** review 计划的 F1、F2a、F2b（W-12）、F2c（W-13）、F3 已排入 S2、S3、S5。不再存在未排期的隐式 gate。
3. **性能目标数值不阻断正确性阶段。** 页字节上限、fillPercent、pack 上限和维护退避作为每 history 或 common::config 的配置进入代码。生产定值与性能判定属于生产启用 gate。
4. **执行中发现某个前置条件属于后续阶段时，按计划缺陷处理。** 记录建议的接收任务，修订本清单，继续不依赖它的工作；不让任务无期限停留在 partial。

## 2．阶段总览与读写归属

write path 拆成完整编码任务；read path 拆成设计文档任务；写侧对读侧的依赖拆成 B 类抽象和骨架。以下退出条件是未来任务的验收要求，不是当前实现状态。B 接口在其写侧消费者实现前确定；S8 复核边界，不要求等到 S8 才允许前置 W 任务编译。

每个阶段只依赖更早的阶段。阶段内按列出顺序执行；一项任务完成并记录后即可开始下一项。

| 阶段 | 任务（按顺序） | 只依赖 | 退出条件 |
| --- | --- | --- | --- |
| S0 合同与格式 | IR-P0-01 → IR-P0-02 → IR-P0-04 → IR-P0-03；IR-P1-01 | — | 已完成：依赖、格式、判别、共享类型、树合同与读取骨架有证据 |
| S1 纯本地组件 | IR-P1-02（收口）→ IR-P2-01 → IR-P2-06 → IR-P2-02 → IR-P2-08 | S0 | codec 上界、BTreeMap 模型、旧根与先子后父序列、selection 边界、ID 生成测试通过；只用显式数值参数，不接运行时账本 |
| S2 维护活性 | W-12（F2b）→ W-13（F2c） | F0 重试合同 | RV-B 第 3、5、7 条在当前格式和真实 adapter 上通过；共用分类与扩展 fixture 可复用 |
| S3 资源底座 | F1 → F2a → IR-P1-03（剩余）→ IR-P1-04 | S2 | RV-A 与 RV-B 第 1、2、4、6、8 条通过；新格式节点收费；文件 sink 与上传 owner 的 V23、V24 实际 adapter 验收 |
| S4 新 Q | IR-P2-09 → IR-P2-05 → IR-P2-07 → IR-P2-03 → IR-P2-04 | S1、S3 | P2 分组 gate 中除 F3 外的条件；受控 reader 下 Q 关系正确，骨架未就绪时保留旧前缀 |
| S5 结构验证 | F3 | S4 | 成本曲线与结构决策；结论为“保留”或“排除”，规则见第 5 节末 |
| S6 增量 checkpoint | IR-P3-01 → IR-P3-02 → IR-P3-03 → IR-P3-04 | S5 结论为“保留” | 受控读输入下不全量重写 base；C、原结果和 survivors 一致；新格式 RV-B 第 3、5、7 条通过 |
| S7 恢复与维护 | IR-P4-01 → IR-P4-02 → IR-P4-03 → IR-P4-04 | S6 | 受控读取输入下协议正确；真实 reader 未实现时不误发布或回收 |
| S8 读设计与骨架复核 | IR-P5-01 → IR-P5-02 → IR-P5-03 | IR-P5-03 依赖 S7；其余只依赖 S0 | 文档完整，不实现查询执行或详细读取逻辑 |
| S9 写侧验收 | IR-P6-01 → IR-P6-02 → IR-P6-03 | S8 | 写侧代码与骨架分别验收；全部移交项已在接收任务验收；不宣称 SQL 可用 |

S2 排在 S3 前，原因是 F2a（W-05）的 Q 瞬时恢复消费 W-12 的共用分类。F3 排在 S4 后，原因是它需要测量 absence lookup 与 I→Q。

**生产启用 gate（不属于 S1—S9）。** 新格式进入生产 composition 前，需要：F0 目标 profile（`docs/target-environment.md`，由用户确认数值）；F3 生产页字节上限、fillPercent 和 pack 上限定值；W-12 生产退避取值；F5 最小真实读集成；按目标 profile 的 D16 性能判定。这些项不阻断 S1—S9 的正确性退出。

read path 的直接任务是 IR-P5-01（扫描与 PK 路径设计）、IR-P5-02（SQL、快照、下推与结果流设计）、IR-P5-03（写侧必需的抽象与骨架复核）。投影、过滤、聚合、Join、排序和 LIMIT 均只形成设计，不安排执行器代码。

<a id="p0"></a>
## 3．P0：合同、格式和依赖验证

### IR-P0-01 — 固定协议修订和实现基线

- 状态：完成。证据：[协议基线进度](tmp/index-refactor/p0/ir-p0-01-progress.md)。
- 前置依赖：无。
- 设计依据：[D01](index-read-write-design.md#d01)、[D02](index-read-write-design.md#d02)、[D03](index-read-write-design.md#d03)。
- 工作：核对当前代码及测试清单；同步适用的 write/index/checkpoint 合同，明确 Q 新含义、无历史兼容、移除派生二级索引、compaction 独立。保留 WAL、原结果和 Catalog 权威合同。
- 交付物：合同差异表、受影响模块清单、可复用的测试列表。将旧文档的实现状态与提案状态分开。
- 验收：没有继续要求 query-time version merge 或 v1 conversion 的适用条款；没有把 Go 的重复 PK 拒绝规则带回 Rust。此任务不通过修改代码弱化合同。

### IR-P0-02 — 验证写出依赖并固定读取边界

- 状态：完成 P0 受限单 chunk 写出验证；已固定源码分配模型、scratch/footer 上界、编码前容量检查及失败/取消 owner fixture。生产 sink 属于 IR-P1-04。见 [依赖验证进度](tmp/index-refactor/p0/ir-p0-02-progress.md)。
- 前置依赖：IR-P0-01。
- 设计依据：[D06](index-read-write-design.md#d06)、[D11](index-read-write-design.md#d11)、[D17](index-read-write-design.md#d17)。
- 工作：W 验证已有 Vortex 0.88、Arrow 59.3 与 object_store 的写出组合；B 固定写侧需要的 page source、PK lookup、固定身份 batch stream 的类型边界；R 记录未来 DataFusion/扫描适配风险。
- 交付物：写出能力的最小验证、实际依赖/feature 记录、读取接口草案。仅实际 W 需求触发依赖变更，不添加 DataFusion 或 vortex-datafusion。
- 验收：写出保留 schema、typed key、原始 ordinal 与 Dynamic 值语义；写侧不依赖 SQL 类型。读桥接只检查合同，不把尚未执行的扫描集成标为通过。
- 补充交付：固定每文件 CompactionInput 的排序、C 可见性、完整业务列、系统列、原 FileID/ordinal/stamp 和 lease 合同；验证 Vortex 文件 sink 的 scratch/footer 上界，不能以输出流式推断工作集有界。

### IR-P0-03 — 定义物理布局与新格式判别

- 状态：完成 P0 布局、判别、共享不可变类型、history 控制记录、配置和格式 fixture；现有 Put/checkpoint 限额传递已修复。生产 IPC 页 codec、树、pack writer 和新格式启动切换不在本项交付中。见 [布局进度](tmp/index-refactor/p0/ir-p0-03-progress.md)。
- 前置依赖：IR-P0-01、IR-P0-02、IR-P0-04。
- 设计依据：[D04](index-read-write-design.md#d04)、[D05](index-read-write-design.md#d05)、[D14](index-read-write-design.md#d14)。
- 工作：编译 PhysicalLayoutSpec；固定 cluster_by 默认顺序与 Bloom opt-in；定义新 Catalog/table/local-store 判别和独立对象前缀；定义对象图、DataFileRef/FileState、页 header 和 comparator identity。PK 目录 key 固定为按声明顺序去重的 partition 字段、属于 PK 的 sort 字段、PK 其余字段；按稳定 FieldID path 映射，每个 PK 字段恰好一次，不引入非 PK 字段。按共享格式规范固定 Arrow IPC 页 schema、typed 值、同 schema/level pack、PageRef、受认证 footer、空树、coverage 及解码分配合同。JSON 仅用于控制元数据，禁止目录、selection、Bloom、稀疏条目和原结果 payload 的 JSON 包装。
- 交付物：共享不可变类型、格式编码/解码合同、格式正反向 fixture、common::config 参数定义和测试初值；生产页字节上限、fillPercent、pack 上限由 F3 定案并记录到 history，不在 P0 提前宣称冻结。
- 移交（2026-10-18 复核时确定）：本任务以共享类型和格式 fixture 验收。运行时接线由以下任务承接：HistoryFormat/PhysicalLayout 接入 Catalog 表创建与 history 绑定 → IR-P2-03；Q lookup 使用完整物理 PK 身份并与点查、删除一致 → IR-P2-04；新格式整行可表示性在 Put 的 durable decision 前拒绝 → IR-P3-01；Database 启动路径的新格式判别、旧/未知格式拒绝与非覆盖初始化，以及恢复的 PK 身份 → IR-P4-01。
- 验收：字段映射依赖 FieldID，不依赖显示名字；不自动创建旧 ordered/postings；旧格式在数据 decoder 前被拒绝；初始化不会覆盖已有权威。覆盖 V20；验证 PK 声明顺序与目录顺序不同、sort 含非 PK 字段、字段重叠和重命名，点查/删除/Q lookup/恢复的完整 PK 身份一致。
- 补充验收：以 [共享格式规范](docs/index-persistence-format.md) 建立正反向 fixture；覆盖双 child 根、四 child 内部页的 separator、最大 pack 引用、Arrow offsets/validity/IPC metadata/padding、完整 cluster tuple、单行与结果可表示性；控制元数据单独计算 JSON 开销。验证混合 schema 拒绝、footer/page 校验、单页 Range 读取、页内文件 key 表、pack 上限与子先父后冻结。PK 叶页 fixture 由 IR-P2-09 按修订格式更新。输入超限在 durable decision 前拒绝；Catalog schema 也受同一约束。实现前固定可计算的上界，未证明的大小不放行。覆盖 V23、V29。

### IR-P0-04 — 定义 Kivo 树抽象与算法参考基线

- 状态：完成设计交付；本项不实现树，后续同步树交付见 IR-P2-06。证据：[参考设计进度](tmp/index-refactor/p0/ir-p0-04-progress.md)。
- 前置依赖：IR-P0-01。
- 设计依据：[D05.2.1](index-read-write-design.md#d0521-bbolt-树算法的六处适配)。
- 工作：固定 bbolt 的算法参考 commit、来源路径、MIT 许可信息及适用边界；从 Kivo 的 pinned root、已验证页、私有状态、lease 和候选输出设计核心抽象。划分异步预取、同步树构建、IPC codec、pack 写出和 publication 的职责，不照搬 Bucket/Tx/node、parent 指针或 freelist，不机械翻译 Go 代码，也不引入没有消费者的通用抽象。
- 交付物：职责及所有权图、必要接口合同、参考依据与差异表、Kivo 模块维护负责人、上游测试场景到 Kivo 测试的映射。实际复用代码片段时另记范围和版权/许可声明；设计借鉴不要求源码一一对应。
- 验收：bbolt 是树算法与边界的主要参考，redb 只参考 Rust 写法；明确 child-minimum separator 及半开区间映射。树输出候选根、新页依赖序列和被替换页候选，不拥有 C/Q/I、CURRENT 或删除权限。确定 common::config 中普通/右边界 fillPercent 的配置合同，具体数值留给成本实验，不伪造已有性能结论。

**P0 退出 gate：** 依赖实际可用，协议边界无冲突，新格式拒绝旧状态；Kivo 树抽象、算法参考及六项适配责任明确。禁止在 P0 宣称 SQL 或新持久化已经完成。

<a id="p1"></a>
## 4．P1：读取抽象、写侧完整性与资源合同

### IR-P1-01 — 定义固定身份读取抽象与骨架

- 状态：完成接口/骨架及受控 fixture；真实 HTTP、远端读取和消费者运行时接入不在本项完成声明中。见 [P1-01 记录](tmp/index-refactor/p1/ir-p1-01-progress.md)。
- 前置依赖：IR-P0-03。
- 设计依据：[D06](index-read-write-design.md#d06)、[D13](index-read-write-design.md#d13)。
- 工作：B 定义 object identity、半开 range、预算、取消和错误合同；只为写侧真实依赖提供可注入骨架。R 记录 HTTP inclusive end、版本、Content-Range、短读及重试设计。
- 交付物：接口、值类型、明确 Unsupported 的骨架、受控测试替身；Range 传输设计。无实际 S3 Range adapter 或 HTTP 数据读取逻辑。
- 验收：骨架可编译，调用不能伪造数据或成功；依赖缺失向消费者传播。V11、V13 完成合同评审；真实 HTTP/取消验证标为后续读取集成。

### IR-P1-02 — 实现校验描述符写出并定义消费边界

- 状态：S1 范围完成。已复核流式摘要、IPC 描述符、receipt 和 DataFileRef 引用校验；4 项 focused tests 通过。上传 owner、目录 writer、manifest 发布分别移交 IR-P1-04、IR-P2-07、IR-P3-02。见 [P1-02 记录](tmp/index-refactor/p1/ir-p1-02-progress.md)。
- 阶段：S1。
- 前置依赖：IR-P1-01。
- 移交：上传 owner 调用描述符生成 → IR-P1-04；目录 writer 调用 → IR-P2-07；manifest 引用发布 → IR-P3-02。
- 设计依据：[D06](index-read-write-design.md#d06)。
- 工作：W 流式计算 whole digest、256 KiB 块摘要和尾块长度，编码及发布描述符；R 定义范围扩展、消费校验和 Vortex alignment；B 按需提供 VerifiedReadAt 边界骨架。
- 交付物：写出编码器、格式验证用例、描述符身份与 manifest 引用；消费端合同。无远端获取、校验缓存或扫描适配的详细实现。
- 验收：空/尾块、完整长度、摘要及引用正确；写出与独立摘要计算一致。V11、V12 的 reader 行为保留设计验收，不能当作实际读取测试通过。

### IR-P1-03 — 实现写侧配额并设计读取资源合同

- 状态：S3 范围完成。统一账本、节点收费、R/handoff 关系、前台拒绝、最小额度推进和旧 owner 保留已有证据；捕获后 survivors 增长移交 IR-P3-03。见 [P1-03 记录](tmp/index-refactor/p1/ir-p1-03-progress.md)。
- 阶段：S3。
- 前置依赖：IR-P1-02；review 计划的 F1（统一多维预留）和 F2a（Q 容量维度与 handoff），均为 S3 中排在本任务之前的正式任务。
- 移交：捕获后 survivors 增长仍在预留内 → IR-P3-03。
- 设计依据：[D06](index-read-write-design.md#d06)、[D13](index-read-write-design.md#d13)。
- 工作：W 实现 Q/checkpoint 工作集、handoff 与 accepted work 的资源预留；B 定义输入 bytes/lease 的所有权；R 细化缓存身份、共享 miss、淘汰、Vortex coalescing 和磁盘缓存规则。
- 交付物：写侧账本与预算校验、读取资源合同；必要的 lease 抽象骨架。无缓存管理器、共享读取调度器或磁盘缓存代码。
- 验收：受控输入和取消下，写侧 owner 不提前释放预算；未就绪 reader 不占用无法释放的任务。V12、V13、V21 中实际 cache/query 竞争留待后续实现。
- 补充验收：分开临时 Q 工作集、accepted 预留、retained locator/overlay/旧快照、handoff 和上传缓冲。固定节点收费与 R 配置；handoff 至少覆盖允许的 Tail 状态上界 R 加根开销。单 revision 超预算前台拒绝；捕获后增长的 survivors 仍在预留内。覆盖 V26。

### IR-P1-04 — 实现有界文件编码与整对象上传适配

- 状态：完成。有配额 Vortex 文件 sink、切分、独立 256 MiB 上传 owner、完整性描述符、取消/Close 和清理债务已交付；V23/V24 真实 adapter 验收通过。pack writer 与 manifest 发布分别移交 IR-P2-07、IR-P3-02。见 [P1-04 记录](tmp/index-refactor/p1/ir-p1-04-progress.md)。
- 阶段：S3。
- 前置依赖：IR-P1-03、IR-P0-02、IR-P1-02。
- 承接：IR-P1-02 的描述符生成接入上传 owner。
- 设计依据：[D04](index-read-write-design.md#d04)、[D09](index-read-write-design.md#d09)、[D13](index-read-write-design.md#d13)。
- 工作：W 增加带临时空间租约的 Vortex 文件 sink；编码工作集含 scratch/footer。上传采用独立全局 256 MiB 整对象缓冲，数据对象 hard max 为 256 MiB，元数据另限；固定源文件 length/digest 与 create-only key。保留同一 bytes 用于实际发送和重试，不额外复制整对象。
- 交付物：编码/上传 owner、分账配置校验、临时文件生命周期及有界重试；不引入 multipart 或声称流式网络上传。
- 验收：实际写侧 adapter 验证大于 64 MiB 及硬上限文件；检查失败、取消、超限切分、源文件变动和响应丢失。worker/I/O 真正结束前不能删除源文件或释放许可。写出协议测试不能由未实现 reader 的假成功替代。覆盖 V23、V24。

**P1 退出 gate：** 写侧校验元数据、配额、文件 sink 和上传适配有测试；读接口骨架有明确失败行为；HTTP、缓存和查询读取只形成设计。I/O 抽象不拥有 checkpoint 或 Catalog publication。

<a id="p2"></a>
## 5．P2：精确目录、位置集合与后台 Q

P2 保留既有任务编号，分属两个阶段：S1 执行 `IR-P2-01 → IR-P2-06 → IR-P2-02 → IR-P2-08`，只使用显式数值参数和内存页输入；S4 执行 `IR-P2-09 → IR-P2-05 → IR-P2-07 → IR-P2-03 → IR-P2-04`，接入统一账本、上传 owner 和 Q。同步树先于预取调度：树对缺页返回 typed 补页需求，调度器消费它。F3 不是 P2 分组的完成条件，而是 S5。

### IR-P2-01 — 实现 Arrow IPC 页 codec 与字节上界

- 状态：本地 codec 范围完成；typed 页、PK 引用表、语义校验和字节上界已实现，3 项 codec 与 10 项格式 fixture 通过。阶段总检查见 S1 记录。证据：[P2-01](tmp/index-refactor/p2/ir-p2-01-progress.md)。2026-10-18 设计修订：PK 叶页改为文件 key 表并删除 kind 列，返工由 IR-P2-09 承担。
- 阶段：S1。
- 前置依赖：IR-P0-03、IR-P0-04。页字节上限作为显式参数输入，不依赖运行时账本。
- 设计依据：[D05](index-read-write-design.md#d05)。
- 工作：复用 Arrow IPC 库实现各目录的 typed 页编码、本地页验证与可证明的字节上界；包含 offsets、validity、padding、metadata、文件 key 表和最大子引用。每页一个未压缩 RecordBatch，不支持跨页节点或 overflow key。此任务不包含树修改算法或远端读取。
- 交付物：页 codec、上界计算、精确 PK entry、页内文件 key 表、正反向 fixture；供同步树使用的不可变页视图和编码合同。
- 验收：实际字节始终满足 `encoded_bytes <= ipc_size_upper_bound <= page_encoded_limit`；覆盖最长 key、最大引用、四 child 内部页及对齐边界；排序、重复键、schema、digest 和分配上限错误明确失败。LocalRef 不得替代最终引用参与低估。覆盖 V20、V23、V29。

### IR-P2-05 — 实现有界逐层预取与构建调度

- 状态：S4 范围完成。有界预取、补页重做、CPU/lease owner、失败节点额度归还及 B 接口已通过受控测试；真实远端 reader 保留后续集成。证据：[P2-05](tmp/index-refactor/p2/ir-p2-05-progress.md)。
- 阶段：S4。
- 前置依赖：IR-P2-06、IR-P2-01、IR-P1-01、IR-P1-03。
- 承接：IR-P2-06 的异步补页重做、lease 和 CPU owner 生命周期。
- 设计依据：[D05.2.1](index-read-write-design.md#d0521-bbolt-树算法的六处适配)、[D13](index-read-write-design.md#d13)。
- 工作：W 对固定 root 和有序 key 批次逐层合并读取请求，包含命中路径、祖先和 rebalance 所需兄弟页；按预算拆成私有子批次。只在输入页和 CPU/workspace 额度就绪后调用 spawn_blocking。同步构建发现额外依赖时返回明确补页需求，由异步调度重做当前子批次，不重复应用 mutation。
- 交付物：预取与补页调度器、已验证页/lease 输入、CPU owner 生命周期；B 的 page source、PK lookup 和 descriptor stream 合同及受控 fixture。远端加载、缓存和 S3 Range 仍为骨架/后续集成，不使用假成功。
- 验收：去重路径读取、有界工作集、兄弟依赖与补页重做均有确定性测试；同步算法无 await、block_on 或网络 I/O；取消/Close 不提前释放实际工作持有的 lease；缺页和未就绪 source 不当 absent、不发布中间根。覆盖 V03、V13、V21、V26。

### IR-P2-06 — 基于参考算法实现 Kivo 同步 COW 构建

- 状态：S1 同步树范围完成，3 项模型/冷页/资源故障测试通过；异步补页、lease、CPU owner 移交 IR-P2-05，阶段总检查见 S1。证据：[P2-06](tmp/index-refactor/p2/ir-p2-06-progress.md)。
- 阶段：S1。
- 前置依赖：IR-P0-04、IR-P2-01。输入是调用方提供的已验证不可变页集合（测试中用内存页表）；所需页缺失时返回 typed 补页需求，不修改状态、不应用部分 mutation。workspace 上限是显式数值参数，超出返回 typed ResourceExhausted。
- 移交：异步补页调度、lease 和 CPU owner → IR-P2-05。本任务在树层验证补页重做：补齐页后重跑，结果与一次提供全部页相同，mutation 不重复应用。
- 设计依据：[D05.2.1](index-read-write-design.md#d0521-bbolt-树算法的六处适配)。
- 工作：使用 Kivo 自己的逻辑节点和 ownership，借鉴 bbolt 完成查找、路径复制、split、merge、rebalance、根增长/收缩及批量更新；按 IPC 上界决定分裂，私有合并可暂超单页上限但受 workspace 限制，输出前必须重新分裂。按实际 comparator 识别右边界写入，消费 common::config 的普通/右边界 fillPercent；不根据时间字段名推定局部性。
- 交付物：同步树构建器、候选根、先子后父的新页逻辑序列、去重的被替换页候选；各目录的 typed 值及摘要适配。不采用上游数据库事务或 freelist，不为贴合上游对象关系添加转发层。
- 验收：在 Kivo 接口上重建上游节点/随机操作场景，以 BTreeMap 独立核对插入、覆盖、删除、点查与范围遍历。持续验证旧根不变、每页编码上界和先子后父依赖；覆盖合并再分裂、长 key、连锁分裂、根收缩、资源失败及补页重做。删除单 PK 不重写无关文件 key。覆盖 V18、V21、V23、V25、V29。

### IR-P2-07 — 实现依赖有序的 pack 写出与候选交接

- 状态：S4 范围完成。依赖有序 pack、selection 写出、原上传身份重试及冷页重开验证通过；候选安装移交 IR-P3-03，保护 registry/GC 移交 IR-P4-03。证据：[P2-07](tmp/index-refactor/p2/ir-p2-07-progress.md)。
- 阶段：S4。
- 前置依赖：IR-P2-06、IR-P1-04、IR-P1-02。
- 承接：IR-P1-02 的目录对象描述符生成；IR-P2-02 的 selection 页 pack 写出。
- 设计依据：[D05](index-read-write-design.md#d05)、[D09](index-read-write-design.md#d09)。
- 工作：消费逻辑新页序列，剔除私有中间页，按 schema/level 分组生成有界 pack；子 pack RemoteIdentity 确定后替换父 LocalRef 并冻结父字节。旧 PageRef 原样复用。列表可分页暂存，向 publication 交付候选根及依赖图，向 GC 交付无删除授权的被替换页候选。
- 交付物：pack writer、候选依赖图、identity 转换和受控 receipt 测试；复用现有上传 owner，不建立第二个 publication owner。
- 验收：混合 schema、父子同 pack 和循环依赖被拒绝；子版本变化不能覆写已冻结父 key；一页更新不复制旧 pack 无关页；中途失败保留旧根和 Unknown 保护。旧读者或其他根仍引用的 pack 不因页被替换而释放。覆盖 V18、V22、V24。

### IR-P2-02 — 实现位置集合和资源 ownership

- 状态：S1 本地位置集合、二进制页和稀疏 COW 目录完成，2 项 focused tests 通过；lease、pack 写出、FileState/PK 一致性分别移交 IR-P2-04、IR-P2-07、IR-P3-02。证据：[P2-02](tmp/index-refactor/p2/ir-p2-02-progress.md)。
- 阶段：S1。
- 前置依赖：IR-P0-03、IR-P0-02；IR-P2-06 只用于稀疏 COW selection 目录。
- 移交：selection 缓冲的运行时 lease 计费 → IR-P2-04；selection 页的 pack 写出 → IR-P2-07；与 FileState/PK 文件 key 的一致性 → IR-P3-02。
- 设计依据：[D07](index-read-write-design.md#d07)。
- 工作：实现带 domain 的 All/None/Ranges/Positions/Bitmap；保留 u64 page/ordinal；复用 Roaring 库；提供交、差和逐页扫描接口，避免统一展开或重建 Roaring。
- 交付物：写侧逻辑 RowSelection、持久化选择编码及 Arrow 构建输入处理；查询 Vortex/Arrow selection adapter 仅设计或必要骨架。
- 验收：空/全选、65,536 边界、超过 2^32、末页、不同文件/内存域误用都有测试；旧 selection 不因新版本更新而变化。覆盖 V14、V18。
- 补充交付及验收：实现按 page number 的稀疏 COW selection 目录、整域 All/None 与页内混合编码、祖先 cardinality 汇总。精确 absent 页才是 None，引用缺页必须报错；单位置更新不能重写完整引用数组。覆盖 V25。

### IR-P2-03 — 移除自动派生索引并重构 ReadView

- 状态：S4 范围完成。派生索引已移除，ReadView 固定 live selections/overlay/history；Catalog 权威绑定和重开测试通过。生产新格式启动仍待后续恢复集成。证据：[P2-03](tmp/index-refactor/p2/ir-p2-03-progress.md)。
- 阶段：S4。
- 前置依赖：IR-P2-01、IR-P2-02。
- 承接：IR-P0-03 的 HistoryFormat/PhysicalLayout 接入 Catalog 表创建与 history 绑定，使 ReadView 固定 history format；验证其与 Catalog 权威一致、重开后不变。不把新格式设为生产默认。
- 设计依据：[D02](index-read-write-design.md#d02)、[D07](index-read-write-design.md#d07)、[D14](index-read-write-design.md#d14)。
- 工作：将查询状态改为 Tail PK、Tail live selections、base overlay 和目录引用；停止为 declared key 自动维护 ordered roots 与字段 postings。保留 key 校验和原结果语义。
- 交付物：新的不可变 ReadView 和内部访问合同；存储实现不得暴露完整 resident base。
- 验收：快照固定多个字段作为一份状态；所有旧 reader pins 保持有效；测试没有以“删掉索引”放宽 typed key 或结果完整性要求。覆盖 V01、V14、V18。

### IR-P2-04 — 实现批量旧位置解析和 Q 原子发布

- 状态：S4 范围完成。批量物理 PK lookup、Q 原子发布、失败区间与显式恢复已实现；受控模型、旧 pin、读取竞争和 Close 测试通过。不宣称真实冷 base Q 可用。证据：[P2-04](tmp/index-refactor/p2/ir-p2-04-progress.md)。
- 阶段：S4。
- 前置依赖：IR-P2-03、IR-P2-05；W-12 的共用分类（S2）；F2a 的 Q 容量维度（S3）。
- 承接：IR-P0-03 的 Q lookup 完整物理 PK 身份（与点查、删除一致）；IR-P2-02 的 selection 缓冲 lease 计费。
- 设计依据：[D08](index-read-write-design.md#d08)。
- 工作：按 revision microbatch 准备 Q；去除旧 Tail live 位置；首次触及 PK 按页批量 lookup base；累积 base overlay；发布前检查 epoch/base/old Q；接入 backlog 与健康状态。
- 交付物：Q worker、lookup 请求批次组织、progress/barrier 和错误传播；PK reader 只注入 B 接口，不实现远端目录读取。
- 验收：Put 完成无 S3 lookup；Q 不跨越失败前缀；同一 PK 多次覆盖不重复无意义 base 查找；新值不匹配条件时仍屏蔽旧值；`(Q,I]` 不参与屏蔽。覆盖 V01—V04、V21。
- 补充验收：单 revision 可私有分块但不能部分发布；预留额度随不可变节点转移。按 D08.3 消费 W-12 共用分类，保留 typed source/阶段；瞬时错误按单 owner、有界轮次和退避自动恢复，不依赖新 I。ResourceExhausted/Unsupported 按容量/能力及 failure epoch 显式 resume，损坏走 fenced recovery；两种恢复都不越过 Unknown/Close/pause、不重用半成品。失败区间完成且其他门允许才开放准入，旧 waiter 结果不改写。覆盖 V26、V27a、V27b。

### IR-P2-08 — 实现独立的时间有序 operation ID 生成器

- 状态：S1 生成器与 composition 接入完成；生成器/Accepted 失败测试 2 项及乱序 prepare 测试 1 项通过。持久化 operation 目录解析移交 IR-P3-02。证据：[P2-08](tmp/index-refactor/p2/ir-p2-08-progress.md)。
- 阶段：S1。
- 前置依赖：IR-P0-03。生成失败使用现有 Accepted 的显式完成路径。
- 移交：持久化 operation 目录中的精确解析 → IR-P3-02。
- 设计依据：[D05.4](index-read-write-design.md#d05)、review 计划 I-02。
- 工作：由 composition 注入独立生成器，在接纳后、revision 分配前生成 operation ID，不修改 publication/history 使用的全局 fresh_id。固定时间字段、同刻序列、重启唯一性及碰撞策略；处理时钟回拨和序列耗尽，不能阻塞 async worker。生成失败显式完成 Accepted，不遗留完成责任。
- 交付物：生成器、编码及解析合同、可控时钟与实例状态测试；既有 opaque ID 精确解析保持不变。
- 验收：运行期生成顺序单调；同刻并发、时钟回拨、序列耗尽、重启后回拨和多实例不复用 ID。重启唯一性不能只依赖墙钟；写明随机唯一性机制的假设与碰撞处理。无需跨重启严格排序，不以 ID 推导 revision 或 prepare 完成顺序。WAL 回放/恢复沿用原 ID，不重新生成。编码的 UTF-8 字节排序与 operation 目录顺序一致；精确 resolve 与原结果不变。

### IR-P2-09 — 精简 PK 叶页条目与文件引用表

- 状态：S4 范围完成。PK live-only 叶页、FileKey 表、字节上界与负向 fixture 已通过；同一 manifest 文件成员校验由 PK reader 合同及 IR-P3-02 承接。证据：[P2-09](tmp/index-refactor/p2/ir-p2-09-progress.md)。
- 阶段：S4（首项）。
- 前置依赖：IR-P2-01、IR-P0-03。
- 设计依据：[D05.3](index-read-write-design.md#d05)、[格式规范](docs/index-persistence-format.md) §3 和 §8。
- 工作：PK 叶页 schema 删除 kind 列，location 改为非空；file_refs 改为 file_keys（cluster_min, FileID）；更新字节上界、语义校验和 P0 格式 fixture。涉及 `storage::analytics` 的 schema、page codec、bounds/preflight 的 shape 计数和 fixtures；同步更新 IR-P2-01 页测试和 IR-P2-06 树测试中构造 PK 条目的部分。
- 交付物：修订后的页 codec、上界计算和正反向 fixture。
- 验收：编码字节满足上界；重复文件 key、越界下标、残留 kind 列或 null location 明确失败；上界推导中不再包含 DataFileRef 的最大引用字段。覆盖 V23、V29。

**P2 分组 gate：** codec 上界、预取/CPU 边界、树算法与旧根、pack 依赖顺序分别通过测试，再验证组合链路。在受控 base/PK reader fixture 上，Q 的完整关系与独立 mutation 模型一致；骨架未就绪时 Q 保留旧前缀并报告错误。IR-P2-08 生成验收完成（S1）。此分组不宣称真实冷 base 的 Q 已可运行，也不能用 query-time winner merge 弥补缺失状态。S1 部分在 S1 退出时核对，其余在 S4 退出时核对。

**S5 结构验证（F3）。** [review 修复计划](kivodb-rs-design-review-plan.md) 的 F3 是 S4 之后、S6 之前的独立阶段。S1/S4 用多组显式参数完成正确性原型，供 F3 测量。缓存及过滤器对照是测量条件；新增持久化字段不属于参数调整。F3 交付成本曲线和结构决策，结论按以下规则给出：

状态（2026-10-18）：S5 范围已完成。16 组最终实验及退出检查通过，结构结论为“保留 B+tree”。目标 profile 未确认，因此不宣称性能通过。测量包含 1000 万条基线及 1 亿条单更新扩展；Q、cache 和过滤器使用受控 fixture，不代表真实 Query 性能。证据见 [S5 进度](tmp/index-refactor/s5/ir-s5-progress.md)、[测量报告](tmp/index-refactor/evidence/f3-measurement.md) 和 [结构决策](docs/index-structure-decision.md)。S6 已完成；证据见 [S6 进度](tmp/index-refactor/s6/ir-s6-progress.md)。

- 目标 profile 已确认时，按其预算判断结构。
- 目标 profile 未确认时，只判断当前 B+tree 是否被正确性问题或明显失控的成本排除。未被排除即“保留”，S6 可以开始；不宣称性能通过。
- 结论为“保留”时，页字节上限、普通/右边界 fillPercent 和 pack 上限保持每 history 配置；common::config 校验这些值，启用 history 后不得静默更换。生产定值属于生产启用 gate，不阻断 IR-P3-02。
- 结论为“排除”（例如要求 LSM、其他树结构或格式改变）时，先修订设计与 P2/P3 任务及依赖，再实施，不能沿当前任务清单静默切换。

<a id="p3"></a>
## 6．P3：增量 checkpoint 与发布安装

### IR-P3-01 — 构建增量列式文件和裁剪元数据

- 状态：S6 范围完成。增量 winner 排序、Vortex 文件、裁剪元数据和 durable decision 前单行检查已验收。证据：[P3-01](tmp/index-refactor/p3/ir-p3-01-progress.md)。
- 阶段：S6。
- 前置依赖：IR-P2-04、IR-P1-02、IR-P1-04。
- 承接：IR-P0-03 的新格式整行可表示性检查接入 Put，在 durable decision 前拒绝，使用持久化的 history 参数。
- 设计依据：[D04](index-read-write-design.md#d04)、[D09](index-read-write-design.md#d09)、[D11](index-read-write-design.md#d11)。
- 工作：捕获 T=Q；选择 delta winners；有界排序与 spill；流式 Vortex 输出；分配最终 ordinals；生成标量统计、8,192 行 sparse 边界、显式 Bloom 和校验描述符。
- 交付物：增量 bundle builder、typed 物理列映射、可选 Bloom codec、受控输出大小逻辑。
- 验收：小 delta 不读取全部 base data；重复 cluster key 不丢边界行；Variant 不禁用所有标量裁剪；统计/Bloom 不能 false negative；单行超限在 durable decision 前拒绝。覆盖 V01、V06、V15、V21。
- 补充验收：使用 IR-P1-04 的文件 sink 和上传 owner；边界行有前台可表示性证据，超大多行文件有限次切分，取消不提前删除源文件或释放许可。覆盖 V23、V24。

### IR-P3-02 — 持久化 PK、删除集合和原结果覆盖

- 状态：S6 范围完成。受控 reader 下的 COW 目录、累计删除集合、全部原结果和连续 coverage 已验收。证据：[P3-02](tmp/index-refactor/p3/ir-p3-02-progress.md)。
- 阶段：S6。
- 前置依赖：IR-P3-01、IR-P2-02、IR-P2-07、IR-P2-08；S5 结构结论为“保留”。不需要生产参数定值。
- 承接：IR-P1-02 的 manifest 引用发布；IR-P2-02 的 PK 文件 key 在同一 manifest 的文件目录中存在，并且 FileID 一致；IR-P2-08 的持久化 operation 目录精确解析。
- 设计依据：[D05](index-read-write-design.md#d05)、[D09](index-read-write-design.md#d09)。
- 工作：只更新受影响 PK 和目录路径；累计旧文件删除集合；新文件 AllVisible；写全部原结果、operation 索引与 revision/schema coverage；生成完整 root。
- 交付物：可独立打开的持久化快照 bundle，明确每个对象的身份和覆盖。
- 验收：live PK 精确指向新文件；delete winner 删除 PK 条目，base 不保存 tombstone；查询不重放无限 delta/version 链；result-only 和 schema-only 可推进覆盖；原结果的 observed C 不被当前 C 覆盖。覆盖 V05、V06、V19。
- 补充验收：PK 文件 key 在同一 manifest 的文件目录中存在，并且 FileID 一致；selection cardinality 正确；revision 连续无重叠，operation 与 Data 结果双射，不能仅凭最大 revision 或计数判断覆盖。覆盖 V25、V29。

### IR-P3-03 — 接入完整发布、Q rebase 和安装

- 状态：S6 范围完成。共享 publication owner、survivor rebase、原子安装和新格式真实 S3 故障恢复已验收；真实冷恢复与联合读取仍待后续集成。证据：[P3-03](tmp/index-refactor/p3/ir-p3-03-progress.md)。
- 阶段：S6。
- 前置依赖：IR-P3-02；W-12、W-13（S2）；F2a 的 handoff（S3）。
- 承接：IR-P1-03 的“捕获后 survivors 增长仍在预留内”。
- 设计依据：[D09](index-read-write-design.md#d09)。
- 工作：复用单 publication owner；CAS 前取得 handoff 容量、暂停 Q、join 旧构建、在新 base 上重建 survivors；冻结原 publication identity；一次安装所有根和 C。
- 交付物：新格式 publication/install、自动恢复与显式 resume/recovery 路径和故障 barriers。复用 S2 交付的 [W-12](kivodb-rs-design-review-plan.md#w12)、[W-13](kivodb-rs-design-review-plan.md#w13) 共享分类、调度和真实故障 fixture。
- 恢复合同：保留 artifact/manifest/CURRENT 阶段的 typed Unknown；单 owner 按尝试数和总时长有界轮次重试，等待实际工作结束后才能替代。pre-CAS 确认未发布后才可换身份；CURRENT Unknown 自动解析，精确 pending 则 install、仍为原 parent 才允许 IfVersion fence、其他 head 保持阻断。fence 响应未知保留原请求，未经 install 或确认 fence 不清门；其他 Q/容量门独立生效。
- 故障验收：在新格式复用 [RV-B](kivodb-rs-design-review-plan.md#rv-b) 第 3、5、7 条，覆盖持续 pre-CAS PUT/GET 中断、跨轮次预算与重建成本、CURRENT 自动解析及 fence 竞争。真实 S3 adapter/扩展 proxy 必须参与，不能用 fake Transient 绕过 classify/immutable。构建输入可使用受控 reader；真实新格式冷恢复及 Q/C 联合读取仍单列后续集成，不能将两者混称通过。
- 验收：Q rebase 不复制旧 FileRow；I 继续完成已接受工作；Unknown 不释放必要资源、不重绑 CAS；确认后安装失败进入明确恢复状态。覆盖 V04、V05、V09、V10、V18、V21。
- 补充验收：消费 IR-P2-07 的候选根和依赖序列；LocalReady 仅承诺固定本地 DAG，不把同步树返回误认作父页已冻结；自底向上冻结 remote identities；中途失败复用已确认子对象，未知输出继续保护。CAS 前 rebase 失败释放所属 pause、保持旧 C/Q 并重新调度；Unknown 不使用此回退。覆盖 V24、V26。

### IR-P3-04 — 对齐 WAL、结果和内存回收

- 状态：S6 范围完成。installed C、consumer floors、原结果根交接和旧 ReadView 资源保留已验收；原结果 reader 保持接口与明确失败的骨架。证据：[P3-04](tmp/index-refactor/p3/ir-p3-04-progress.md)。
- 阶段：S6。
- 前置依赖：IR-P3-03。
- 设计依据：[D05](index-read-write-design.md#d05)、[D09](index-read-write-design.md#d09)、[D13](index-read-write-design.md#d13)。
- 工作：以 installed C 和 consumer floors 授权 WAL 回收；原结果根与内存结果覆盖原子交接；retained Arrow buffer 与旧读者延迟释放。
- 交付物：reclaim 接口和 owner 转移测试；原结果冷 lookup 抽象与骨架，无详细远端读取逻辑。
- 验收：C 推进不导致 resolver 漏操作；上传或 compaction generation 不授权 WAL reclaim；旧 snapshots 的内存仍计量。覆盖 V10、V18、V19。

**P3 退出 gate：** 在受控读依赖下，连续小增量 flush、原结果交接和失去 CAS 响应后的发布解析正确；I/Q/C 与引用对象一致。已有对象发布逻辑继续使用实际实现；新增 reader 骨架失败时不得伪造准备完成或推进 C。

<a id="p4"></a>
## 7．P4：恢复、compaction 与安全回收

### IR-P4-01 — 重构恢复与原结果状态机并注入读取合同

- 状态：完成写侧恢复和 B 读取接口的受控验收。Database 已验证新格式标记、必要根/coverage、WAL Tail 和原结果；真实冷恢复按 S7 prompt 移交 F5。证据：[S7 任务记录](tmp/index-refactor/p4/ir-p4-01-progress.md)。
- 阶段：S7。
- 前置依赖：IR-P3-04。
- 承接：IR-P0-03 的 Database 启动路径新格式判别、旧/未知格式在数据 decoder 前拒绝、非覆盖初始化，以及恢复使用完整物理 PK 身份。不把新格式设为生产默认。
- 设计依据：[D12](index-read-write-design.md#d12)。
- 工作：W 实现 fence、必要根与 coverage 的消费验证、Q=C、WAL `(C,L]` 回放及后台 Q 恢复；B 抽象新增冷 metadata/result 读取；R 定义按需获取和验证流程。
- 交付物：恢复与 resolver 状态机、受控根/原结果输入测试、新 reader 骨架。已有 CURRENT 读取合同不改为空实现。
- 验收：从读取请求序列证明恢复算法不要求全部 data/PK；缺 active WAL、未知格式或 reader 未就绪明确失败，不能当空库初始化。V03、V10、V12、V19、V20 的真实新格式冷恢复另记待集成。
- 补充验收：校验共享格式规定的 coverage 组合，不把未打开叶页称为已审计；损坏子摘要或结果在首次访问时失败。覆盖 V29。

### IR-P4-02 — 实现独立物理 compaction

- 状态：完成固定 C 的独立 compaction 写侧实现和受控验收。验证 live-row 归并、EOF/原位置、Tail rebase、Unknown 原身份和小文件债务；真实输入 reader 待后续集成。证据：[S7 任务记录](tmp/index-refactor/p4/ir-p4-02-progress.md)。
- 阶段：S7。
- 前置依赖：IR-P4-01。
- 设计依据：[D10](index-read-write-design.md#d10)。
- 工作：实现删除比例/小文件候选规则、固定 C/generation 输入、live row 流式归并、新位置与目录更新；走同一 publication owner；安装时 rebase 全部 `(C,Q]`。
- 交付物：独立 compaction worker、归并与文件输出、预算、触发策略和控制开关；输入使用 B 类固定快照 batch stream，不实现详细 Vortex 读取逻辑。
- 验收：受控输入下 C 不变，Tail 覆盖不写入 C，关闭 compaction 不改变模型中的可见关系；与 flush 冲突时 CAS 前作废或 CAS 后原身份解析；reader 未就绪则保留原对象和状态。覆盖 V05、V07—V10 的写侧部分。
- 补充验收：在实现前完成 P0 的 CompactionInput fixture；验证每文件有序流、原 ordinal/stamp、只应用 C 删除集合及 buffer lease。全删文件须完整消费并核对 live count 后才从目录移除。覆盖 V28。

### IR-P4-03 — 实现保护 registry 和统一远端 GC

- 状态：完成保护 registry、受控图回收协议和真实 S3 list/delete adapter 的分别验收。真实冷图 reader 未实现，不宣称端到端 GC 可用。证据：[S7 任务记录](tmp/index-refactor/p4/ir-p4-03-progress.md)。
- 阶段：S7。
- 前置依赖：IR-P4-02、IR-P2-07。
- 设计依据：[D10](index-read-write-design.md#d10)、[D13](index-read-write-design.md#d13)。
- 工作：统一当前/旧 root、构建输入、上传输出、Unknown 和 reader pins；在管理的 history/publication 前缀内有界分页枚举候选，统一处理旧 checkpoint、pre-CAS 残留、fence 后产物及崩溃孤儿；从 CURRENT、完整 manifest 和所有保护根进行有界引用扫描；原子复核保护 epoch 并将对象标为 Retiring，与 pin acquisition 共用线性化点，DELETE 在锁外进行。
- 交付物：单进程 collector、保护 registry、真实 list/delete adapter、扫描预算与调度、重启后重新证明的恢复协议。图读取消费 B 接口；reader 未就绪禁止删除。GC 不作为 F2 或 checkpoint 推进条件，孤儿诊断不设置阻断推进的债务上限。
- 验收：新 pin、旧 reader 和 unknown 竞争时不误删；重启后重建权威和保护根，再以新引用证明回收崩溃 orphan，证明不足则保留；读依赖骨架不能提供虚假不可达证明；不把 grace interval 或 S3 listing 当作证明。覆盖 V09、V18、V22。
- 补充验收：用 barrier 覆盖最后检查后、DELETE 前的 pin 竞争；root pin 保护未冷加载子图。Retiring 禁止新 pin，删除失败/未知不重新开放 pin；epoch 改变重算证明。版本条件本身不能代替可达性证明。覆盖 V22。
- 枚举与恢复验收：覆盖分页、PUT 已发出但诊断未记时崩溃、延迟 PUT 在首轮扫描后出现、成功 checkpoint 的旧对象及 fence 响应未知。后续扫描能发现残留；来源账本缺失不漏掉候选、不授权删除。真实 list/delete adapter 与受控图扫描分别验收，真实冷图遍历缺失不得宣称端到端 GC 可用。
- pack 验收：被替换页列表只作候选发现；同 pack 仍有可达页、旧 root/reader 或 Unknown 保护时不删除。不移植 freelist 页复用语义，不因候选根构建完成就授权回收。

### IR-P4-04 — 接入维护债务与显式 Close

- 状态：完成维护容量、文件债务、自动重试、显式能力恢复和 Close owner 验收。compaction/GC 默认关闭；真实性能尚未测量。证据：[S7 任务记录](tmp/index-refactor/p4/ir-p4-04-progress.md)。
- 阶段：S7。
- 前置依赖：IR-P4-03。
- 设计依据：[D08](index-read-write-design.md#d08)、[D13](index-read-write-design.md#d13)。
- 工作：将 Q backlog、未 checkpoint bytes、旧快照、目录及 compaction debt 纳入容量判断；保留维护资源；Close join 所有 owner；DROP 继续走 Catalog 协议。
- 交付物：预算配置校验、health/progress、结构化日志和生命周期行为。
- 验收：低资源条件下完成已接受任务或显式报告恢复/资源错误；单轮尝试和时长有界，跨轮自动恢复遵守退避和实际工作收尾；用户释放 batch 前不释放 lease；不因 cancel task handle 就认为阻塞任务结束。覆盖 V03、V13、V18、V21。
- 补充验收：瞬时失败按共用分类自动恢复，ResourceExhausted/Unsupported 在容量/能力就绪后显式 resume，corruption 要求修复后 fenced reopen；验证与 DROP、Close、publication pause 的竞争以及旧 waiter 的稳定错误。覆盖 V27a、V27b。

**P4 退出 gate：** 受控读取输入下，恢复、维护竞争、旧 pins 与回收的写侧协议通过验证。报告真实 reader 缺失造成的冷启动/维护可用性限制；不得把 fixture 结果当作生产端到端证明。

<a id="p5"></a>
## 8．P5：Read Path 设计与必要接口骨架

### IR-P5-01 — 完善快照扫描与 PK 路径设计

- 状态：未开始。
- 阶段：S8。
- 前置依赖：IR-P0-02。设计任务不依赖写侧代码进度。
- 设计依据：[D07](index-read-write-design.md#d07)、[D11](index-read-write-design.md#d11)。
- 工作：R 细化 bounded file enumeration、聚簇/统计/Bloom 裁剪、完整 PK equality 路径；描述删除集合与 Q overlay 的组合、VerifiedReadAt/Vortex 扫描及 Tail live selections。
- 交付物：读路径流程、输入输出合同、算法与错误伪代码、Vortex 适配风险记录；不实现 SnapshotScan/KivoScanExec。
- 验收：设计明确原始 ordinal 域、范围重叠、bounded enumeration 和 PK 目录定位；不逐行合并版本，不将文件全部物化。V02、V07、V14、V15 的查询部分以设计评审记录，实际执行测试待后续读实现。

### IR-P5-02 — 完善 SQL、语句快照、下推与结果流设计

- 状态：未开始。
- 阶段：S8。
- 前置依赖：IR-P5-01。
- 设计依据：[D11](index-read-write-design.md#d11)、[D14](index-read-write-design.md#d14)。
- 工作：R 定义 Database query、QueryOptions、QueryStream 和语句 snapshot registry；固定 Catalog 名字绑定与生命周期门；细化 Exact/Inexact/Unsupported、residual、visibility/filter/limit 顺序和取消 ownership。
- 交付物：接口设计、SQL 支持矩阵、结果流时序、异常行为、未来差分测试规格；无 SQL 入口、TableProvider 或执行器代码，不新增 DataFusion 依赖。
- 验收：合同明确同表重复 scan 共用快照、DROP/recreate 不重绑定、跨表无事务快照、统计不冒充精确聚合、Dynamic 只整体投影；错误不是 EOF。V15—V18、V20、V21 的查询执行部分仅设计验收。

### IR-P5-03 — 补齐并复核写侧必需的读抽象与骨架

- 状态：未开始。
- 阶段：S8。
- 前置依赖：IR-P5-02；S7（复核 S1—S7 实际使用的读依赖）。
- 设计依据：[D11](index-read-write-design.md#d11)、[D13](index-read-write-design.md#d13)。
- 工作：B 复核 P1—P4 实际使用的 page source、PK lookup、metadata/result reader、固定快照 batch stream 及必要 Range 边界；补齐可注入签名、ownership、预算与错误骨架。移除没有写侧消费者的占位接口。
- 交付物：必需接口及可编译骨架、消费者依赖表、测试 fake；详细读取逻辑留空并以明确错误结束。未实现状态不得使用 panic 或假成功。
- 验收：W 不依赖 DataFusion；骨架失败不推进 Q/C、不授权回收；取消、超时和资源错误可传播；fake 不进入生产 composition。每个依赖标明现有实现、仅骨架或未来读实现，避免将接口通过等同于端到端可用。

**P5 退出 gate：** read path 设计完整，写侧所需抽象和骨架齐全；没有新增详细 reader、SQL 执行器、缓存或查询优化代码。查询能力仍标为待后续实现。

<a id="p6"></a>
## 9．P6：写侧验收、接口验证与设计交付

### IR-P6-01 — 完成模型与故障矩阵

- 状态：未开始。
- 阶段：S9。
- 前置依赖：IR-P5-03。
- 设计依据：[D15](index-read-write-design.md#d15)。
- 工作：W 建立独立 ordered-mutation 参考模型，组合 Put/Q/flush/compaction/GC 与旧 pins；B 注入受控输入和未就绪错误；按第 10 节区分实际测试、合同评审和待集成项，不实现查询执行器来完成测试。汇总全部移交项是否已在接收任务中验收。
- 交付物：场景分层映射、W/B 实际运行记录、回归测试；R 设计评审及真实 reader 集成缺口。
- 验收：模型不复用被测 locator 的 winner 结果；Unknown 与恢复窗口可重现；骨架错误不产生业务假成功；不将未执行的 SQL/Range/cache 用例标为通过。

### IR-P6-02 — 验证资源与性能成本

- 状态：未开始。
- 阶段：S9。
- 前置依赖：IR-P6-01。
- 移交：按目标 profile 判定 D16 是否通过、F3 生产参数定值 → 生产启用 gate。本任务交付测量报告，验收不依赖目标 profile 的部分。
- 设计依据：[D13](index-read-write-design.md#d13)、[D16](index-read-write-design.md#d16)。
- 工作：W 固定数据分布、版本和并发，测量写入、索引构建、文件编码、目录更新、发布与回收；使用可控读输入延迟测试低预算和旧 pins。复核 F3 的每 history 页字节上限、普通/右边界 fillPercent 和 pack 上限证据，报告实际填充率、split 次数、pack 上传字节、预取页数及工作集峰值，不能仅报告单 key 操作耗时。R 保留冷/热查询、整对象/Range 与裁剪对照的实验设计，不运行未实现的路径。
- 交付物：写侧 benchmark 和资源报告，包含 I→Q、C 进度、写放大、账本与 RSS；报告显式标记 fake reader 的影响，另列未来真实读取测量规格。
- 验收：报告 D16 对 W 的结构性结果和指标；目标 profile 已确认时附对照，未确认时不宣称通过。不将受控输入测量当作真实 S3 或端到端查询性能；没有未经测量的固定加速结论。

### IR-P6-03 — 清理替代路径与交付文档

- 状态：未开始。
- 阶段：S9。
- 前置依赖：IR-P6-01、IR-P6-02。
- 设计依据：[D02](index-read-write-design.md#d02)、[D17](index-read-write-design.md#d17)。
- 工作：删除新格式不再使用的全量 resident base、自动 field postings/ordered roots 和全量 checkpoint 路径；清理对应配置与测试假设。保留仍用于 selections 的 Roaring 和逻辑 KeyCodec。
- 交付物：W 重构代码、B 抽象骨架、更新的英文合同、R 设计文档、分层验收报告和依赖记录。
- 验收：写侧本身没有用骨架替代算法；读侧只含必需骨架；未就绪 reader 的限制明确；没有 SQL/详细读取实现越界；运行适用构建、测试和 lint，不宣称整体新读路径可用。

**P6 分组 gate（S9 退出）：** W 的代码和测试、B 的抽象骨架及失败传播、R 的设计评审全部完成，且全部移交项已在接收任务验收后，才能认定这份实施清单完成。生产启用 gate 的剩余项（F0 目标 profile、F3 生产参数、W-12 生产退避值、F5 真实 reader、D16 性能判定）单独列出。真实 reader 与 SQL 的端到端集成另行立项；不能因此宣称新系统可生产使用。当前 plan 的交付以设计和任务文档完成为准，不等待这些编码任务执行。

## 10．测试责任映射

“W/B 测试”指后续编码任务的验证要求；“R 评审”指设计检查。二者都不表示现在已经运行代码测试。受控 reader 用例只证明写侧消费与失败处理，不替代真实 reader 验收。

| 场景 | 首要负责任务 | 验证层次与保留项 | 汇总复核 |
| --- | --- | --- | --- |
| V01 | IR-P2-04、IR-P3-01 | W：mutation 与持久化 winner 模型 | IR-P6-01 |
| V02 | IR-P2-04、IR-P5-01 | W：Q overlay；R：实际谓词扫描待实现 | IR-P6-01 |
| V03 | IR-P2-05、IR-P2-04、IR-P4-01 | W/B：预取/补页失败与未就绪错误，真实冷读待集成 | IR-P6-01 |
| V04 | IR-P2-04、IR-P3-03 | W：epoch、stale build 与重建 | IR-P6-01 |
| V05 | IR-P3-03、IR-P4-02 | W/B：受控输入下 survivor rebase | IR-P6-01 |
| V06 | IR-P3-02 | W：仅删除/schema/result 的覆盖 | IR-P6-01 |
| V07 | IR-P4-02、IR-P5-01 | W：compaction 前后关系；R：扫描完整性 | IR-P6-01 |
| V08 | IR-P4-02 | W：parent 竞争与原身份解析 | IR-P6-01 |
| V09 | IR-P3-03、IR-P4-03 | W：丢失 CAS 响应与保护集合 | IR-P6-01 |
| V10 | IR-P3-04、IR-P4-01 | W/B：恢复状态机；新 reader 冷恢复待集成 | IR-P6-01 |
| V11 | IR-P1-01、IR-P1-02 | B：错误合同；R：真实 Range/HTTP 验证待实现 | IR-P6-01 |
| V12 | IR-P1-02、IR-P1-03 | W：摘要输出；R：损坏读取和缓存验证待实现 | IR-P6-01 |
| V13 | IR-P1-03、IR-P2-05、IR-P4-04 | W/B：预取/CPU owner、lease 与取消；R：共享 cache I/O 待实现 | IR-P6-01 |
| V14 | IR-P2-02、IR-P5-01 | W：domain/selection；R：查询 ordinal 适配 | IR-P6-01 |
| V15 | IR-P0-02、IR-P3-01、IR-P5-02 | W：typed 写出；R：SQL/Dynamic 表达式 | IR-P6-01 |
| V16 | IR-P5-02 | R：语句快照设计，SQL 执行测试待实现 | IR-P6-01 |
| V17 | IR-P5-02 | R：residual/order/limit 设计，执行测试待实现 | IR-P6-01 |
| V18 | IR-P2-06、IR-P2-07、IR-P2-03、IR-P4-04、IR-P5-02 | W/B：旧树根、pack pins 与 Close；R：查询流及名字绑定 | IR-P6-01 |
| V19 | IR-P3-04、IR-P4-01 | W/B：原结果交接与失败；真实冷 lookup 待集成 | IR-P6-01 |
| V20 | IR-P0-03、IR-P5-02 | W：格式/history 拒绝；R：SQL revision 合同 | IR-P6-01 |
| V21 | IR-P1-03、IR-P2-05、IR-P2-06、IR-P4-04、IR-P5-03 | W/B：预取/私有合并预算及受控输入；R：真实 query 争用 | IR-P6-02 |
| V22 | IR-P2-07、IR-P4-03 | W/B：替换页仅为候选、pack 可达性与 pin/Unknown 竞争 | IR-P6-01 |
| V23 | IR-P0-03、IR-P1-04、IR-P2-01、IR-P2-06、IR-P2-09、IR-P3-01 | W：前台可表示性、IPC 上界与合并再分裂 | IR-P6-01 |
| V24 | IR-P1-04、IR-P2-07、IR-P3-03 | W：先子后父序列、编码上传预算、DAG 冻结与失败恢复 | IR-P6-01 |
| V25 | IR-P2-02、IR-P3-02 | W/B：selection 稀疏页与计数 | IR-P6-01 |
| V26 | IR-P1-03、IR-P2-05、IR-P2-04、IR-P3-03 | W/B：私有子批次/补页、单 revision、survivors 与 pause 释放 | IR-P6-02 |
| V27a | IR-P2-04、IR-P4-04 | W/B：瞬时错误跨轮自动恢复，无新 I/人工请求，生命周期与 waiter 稳定性 | IR-P6-01 |
| V27b | IR-P2-04、IR-P4-04 | W/B：资源/能力显式 resume、failure epoch；损坏 fenced recovery | IR-P6-01 |
| V28 | IR-P0-02、IR-P4-02 | W/B：compaction 输入位置和零 live；真实扫描待集成 | IR-P6-01 |
| V29 | IR-P0-03、IR-P2-09、IR-P3-02、IR-P4-01 | W/B：格式 fixture、coverage 与损坏传播 | IR-P6-01 |

operation ID 的回拨、同刻并发及重启由 IR-P2-08 首验，IR-P3-02 验证目录精确解析，IR-P6-01 汇总复核。当前格式的 RV-B 第 3、5、7 条由 S2 首验；新格式由 IR-P3-03 复验、IR-P6-01 汇总。F3 结构结论在 S5 验收，是 S6 的前置条件；IR-P6-02 只复核成本，不能推迟这个结构结论。生产参数定值属于生产启用 gate。

六项适配另按交付责任复核，避免把它们都推迟到最终集成测试：

| D05.2.1 适配 | 实现责任 | 验收落点 |
| --- | --- | --- |
| 1．页加载与树算法分离 | IR-P0-04、IR-P2-05、IR-P2-06 | 逐层有界预取、兄弟依赖、无阻塞网络 I/O、补页无重复 mutation |
| 2．IPC 字节上限 | IR-P0-03、IR-P2-01、IR-P2-06 | 每个冻结页的实际字节不超过计算上界和 hard limit |
| 3．合并后重新分裂 | IR-P2-06 | workspace 收费、合法输出页、连锁分裂和根收缩 |
| 4．按写入方式设置 fillPercent | IR-P0-04、IR-P2-06；F3 成本实验，IR-P6-02 复核 | 参数化正确性与生产参数证据分开；无目标预算不关闭性能 gate |
| 5．候选根和两份列表 | IR-P2-06、IR-P2-07、IR-P3-03、IR-P4-03 | 先子后父冻结、列表有界、旧 pack 保护、候选不授权删除 |
| 6．参考出处和测试场景 | IR-P0-04、IR-P2-06、IR-P6-01 | 固定参考版本及责任；Kivo 接口上的 BTreeMap 模型、旧根/页上界/依赖顺序断言 |

## 11．检查方式与交付记录

每项编码任务先运行受影响的 focused tests。阶段退出时运行适用构建检查。最终至少执行：

```text
cargo build --locked
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

依赖变更时额外审查 Cargo.lock、`cargo tree -d` 和 feature 选择。不假定所有 features 都应开启。写侧已有 S3 publication 的集成测试按仓库实际 harness 运行并记录服务版本、故障代理与环境；新 Range/cache/query 的真实测试保留在 R 设计中。不能把外部服务不可用或读依赖仅有骨架记成集成用例成功。

每个阶段的报告放在 `tmp/`，至少包含任务编号、commit 或工作树状态、变更摘要、实际执行的检查、失败及修复、资源/性能证据和剩余阻断。报告不能只写“按设计完成”。

本次文档交付只检查链接、任务依赖、场景覆盖、术语与协议一致性。上述代码检查和 benchmark 均是后续实施要求，不表示已运行。
