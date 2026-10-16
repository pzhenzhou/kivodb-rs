# KivoDB 索引重构阶段与任务

状态：任务拆分规格。全部编码任务均未开始；read path 只列设计任务及写侧所需的接口骨架，不列详细读取实现。

主设计：[索引、Write Path 与 Read Path 重构设计](index-read-write-design.md)。

## 1．范围、编号与执行规则

目标是规划完整的 write path 代码重构，并完成配套 read path 设计。任务分成三类：

- **W：write path 代码重构。** 实现写入、WAL/I、Q 可见性构建、文件和目录写出、checkpoint、恢复与维护的写侧算法和状态机。
- **R：read path 设计文档。** 细化 Range、缓存、扫描、PK 查询、DataFusion、下推和结果流；不实现详细代码。
- **B：写路径所需的读接口。** 只安排抽象与可编译骨架，定义输入输出、所有权和错误；不展开具体读取逻辑。

不兼容旧数据或元数据；不实现网络服务、SQL DDL/DML、字段倒排和额外 ordered index。read path 的真实代码实施不属于本任务清单。

任务编号为 `IR-Px-NN`，测试场景引用设计中的 V01—V22。每项任务的状态只在实际完成并记录证据后更新。W 任务不能用骨架代替本身逻辑；B 任务按用户要求只交付抽象和骨架；R 任务以设计文档验收。骨架调用明确失败，不以空数据、absent 或成功 EOF 伪造可用实现。

W 的代码完成与整个系统端到端可运行分别验收。W 可通过注入受控 reader fixture 验证状态机；该结果不证明真实冷查、冷恢复、compaction 读取或 SQL 已可用。实际依赖 B 的路径在 reader 未就绪时必须停止推进相应 Q/C 或维护操作，保留原状态并报告明确错误。不能删除相关验证后将整体能力标为完成。

每项任务完成时记录：改动边界、实际检查命令和结果、故障用例、未解决问题、所用版本。测试命令必须来自当前 Rust 仓库，不能照搬 Go Make targets。代码任务执行前重新检查工作树并保留用户未提交修改。

```mermaid
flowchart LR
    P0[P0 Contracts and write compatibility] --> P1[P1 Read contracts and write integrity]
    P1 --> P2[P2 Directories and Q visibility]
    P2 --> P3[P3 Incremental checkpoint]
    P3 --> P4[P4 Recovery and compaction]
    P4 --> P5[P5 Read design and required skeletons]
    P5 --> P6[P6 Write and boundary acceptance]
```

阶段按上图退出。接口 prototype、设计细化和独立测试可按明确依赖提前进行，但不能跳过前一阶段的正确性 gate。

## 2．阶段总览与读写归属

write path 拆成完整编码任务；read path 拆成设计文档任务；写侧对读侧的依赖拆成 B 类抽象和骨架。以下退出条件是未来任务的验收要求，不是当前实现状态。B 接口在其写侧消费者实现前确定；P5 复核边界，不要求等到 P5 才允许前置 W 任务编译。

| 阶段 | 读写归属 | 核心交付 | 退出条件 |
| --- | --- | --- | --- |
| P0 | W/B 合同与类型边界 | 写侧依赖、格式和读取合同 | 写出依赖有证据；不以 DataFusion 实现作为前置条件 |
| P1 | W/B；R 文档 | 写侧完整性元数据；读取与缓存合同 | 描述符真实生成；读取仅抽象/骨架，未实现调用明确失败 |
| P2 | W/B：后台与共享状态 | 精确目录写出、选择集合、后台 Q | 受控 reader 下 Q 关系正确；Put 不查 base；不依赖查询选版本 |
| P3 | W/B：持久化及快照安装 | 增量 flush 和原子安装 | 受控读输入下不全量重写 base；C、原结果和 survivors 一致 |
| P4 | W/B 生命周期与维护 | 恢复/compaction 消费端、回收状态机 | 受控读取输入下协议正确；真实 reader 未实现时不误发布或回收 |
| P5 | R 设计与 B 边界复核 | 读流程、SQL 合同、必要骨架清单 | 文档完整，不实现查询执行或详细读取逻辑 |
| P6 | W/B 验收；R 设计复核 | 写侧故障、资源、清理和缺口报告 | 写侧代码与骨架分别验收；明确未实施的读取集成，不宣称 SQL 可用 |

read path 的直接任务是 IR-P5-01（扫描与 PK 路径设计）、IR-P5-02（SQL、快照、下推与结果流设计）、IR-P5-03（写侧必需的抽象与骨架复核）。投影、过滤、聚合、Join、排序和 LIMIT 均只形成设计，不安排执行器代码。

<a id="p0"></a>
## 3．P0：合同、格式和依赖验证

### IR-P0-01 — 固定协议修订和实现基线

- 状态：未开始。
- 前置依赖：无。
- 设计依据：[D01](index-read-write-design.md#d01)、[D02](index-read-write-design.md#d02)、[D03](index-read-write-design.md#d03)。
- 工作：核对当前代码及测试清单；同步适用的 write/index/checkpoint 合同，明确 Q 新含义、无历史兼容、移除派生二级索引、compaction 独立。保留 WAL、原结果和 Catalog 权威合同。
- 交付物：合同差异表、受影响模块清单、可复用的测试列表。将旧文档的实现状态与提案状态分开。
- 验收：没有继续要求 query-time version merge 或 v1 conversion 的适用条款；没有把 Go 的重复 PK 拒绝规则带回 Rust。此任务不通过修改代码弱化合同。

### IR-P0-02 — 验证写出依赖并固定读取边界

- 状态：未开始。
- 前置依赖：IR-P0-01。
- 设计依据：[D06](index-read-write-design.md#d06)、[D11](index-read-write-design.md#d11)、[D17](index-read-write-design.md#d17)。
- 工作：W 验证已有 Vortex 0.88、Arrow 59.3 与 object_store 的写出组合；B 固定写侧需要的 page source、PK lookup、固定身份 batch stream 的类型边界；R 记录未来 DataFusion/扫描适配风险。
- 交付物：写出能力的最小验证、实际依赖/feature 记录、读取接口草案。仅实际 W 需求触发依赖变更，不添加 DataFusion 或 vortex-datafusion。
- 验收：写出保留 schema、typed key、原始 ordinal 与 Dynamic 值语义；写侧不依赖 SQL 类型。读桥接只检查合同，不把尚未执行的扫描集成标为通过。

### IR-P0-03 — 定义物理布局与新格式判别

- 状态：未开始。
- 前置依赖：IR-P0-01、IR-P0-02。
- 设计依据：[D04](index-read-write-design.md#d04)、[D05](index-read-write-design.md#d05)、[D14](index-read-write-design.md#d14)。
- 工作：编译 PhysicalLayoutSpec；固定 cluster_by 默认顺序与 Bloom opt-in；定义新 Catalog/table/local-store 判别和独立对象前缀；定义对象图、FileRef、页 header 和 comparator identity。
- 交付物：共享不可变类型、格式编码/解码合同、格式正反向 fixture、配置初值。
- 验收：字段映射依赖 FieldID，不依赖显示名字；不自动创建旧 ordered/postings；旧格式在数据 decoder 前被拒绝；初始化不会覆盖已有权威。覆盖 V20。

**P0 退出 gate：** 依赖实际可用，协议边界无冲突，新格式拒绝旧状态。禁止在 P0 宣称 SQL 或新持久化已经完成。

<a id="p1"></a>
## 4．P1：读取抽象、写侧完整性与资源合同

### IR-P1-01 — 定义固定身份读取抽象与骨架

- 状态：未开始。
- 前置依赖：IR-P0-03。
- 设计依据：[D06](index-read-write-design.md#d06)、[D13](index-read-write-design.md#d13)。
- 工作：B 定义 object identity、半开 range、预算、取消和错误合同；只为写侧真实依赖提供可注入骨架。R 记录 HTTP inclusive end、版本、Content-Range、短读及重试设计。
- 交付物：接口、值类型、明确 Unsupported 的骨架、受控测试替身；Range 传输设计。无实际 S3 Range adapter 或 HTTP 数据读取逻辑。
- 验收：骨架可编译，调用不能伪造数据或成功；依赖缺失向消费者传播。V11、V13 完成合同评审；真实 HTTP/取消验证标为后续读取集成。

### IR-P1-02 — 实现校验描述符写出并定义消费边界

- 状态：未开始。
- 前置依赖：IR-P1-01。
- 设计依据：[D06](index-read-write-design.md#d06)。
- 工作：W 流式计算 whole digest、256 KiB 块摘要和尾块长度，编码及发布描述符；R 定义范围扩展、消费校验和 Vortex alignment；B 按需提供 VerifiedReadAt 边界骨架。
- 交付物：写出编码器、格式验证用例、描述符身份与 manifest 引用；消费端合同。无远端获取、校验缓存或扫描适配的详细实现。
- 验收：空/尾块、完整长度、摘要及引用正确；写出与独立摘要计算一致。V11、V12 的 reader 行为保留设计验收，不能当作实际读取测试通过。

### IR-P1-03 — 实现写侧配额并设计读取资源合同

- 状态：未开始。
- 前置依赖：IR-P1-02。
- 设计依据：[D06](index-read-write-design.md#d06)、[D13](index-read-write-design.md#d13)。
- 工作：W 实现 Q/checkpoint 工作集、handoff 与 accepted work 的资源预留；B 定义输入 bytes/lease 的所有权；R 细化缓存身份、共享 miss、淘汰、Vortex coalescing 和磁盘缓存规则。
- 交付物：写侧账本与预算校验、读取资源合同；必要的 lease 抽象骨架。无缓存管理器、共享读取调度器或磁盘缓存代码。
- 验收：受控输入和取消下，写侧 owner 不提前释放预算；未就绪 reader 不占用无法释放的任务。V12、V13、V21 中实际 cache/query 竞争留待后续实现。

**P1 退出 gate：** 写侧校验元数据和配额有测试；读接口骨架有明确失败行为；HTTP、缓存和查询读取只形成设计。I/O 抽象不拥有 checkpoint 或 Catalog publication。

<a id="p2"></a>
## 5．P2：精确目录、位置集合与后台 Q

### IR-P2-01 — 实现有界不可变目录页面

- 状态：未开始。
- 前置依赖：IR-P0-03、IR-P1-03。
- 设计依据：[D05](index-read-write-design.md#d05)。
- 工作：W 实现 COW B+tree 有界页面构建、批量更新、split 和根固定；分别适配 PK、文件、operation、revision 键空间。B 提供 page source、PK batch lookup 和 descriptor stream 抽象，真实远端读取仅骨架。
- 交付物：页面 writer、精确 PK entry、页内 FileRef table；读依赖合同与受控页 fixture。R 定义范围重叠枚举和冷查设计。
- 验收：给定受控旧页时只复制变化路径；页面边界、重复键和超限输出被拒绝；读错误不能变成 absent 或允许发布。V19、V20、V21 分开记录 writer 与 reader 层结果。

### IR-P2-02 — 实现位置集合和资源 ownership

- 状态：未开始。
- 前置依赖：IR-P0-03、IR-P0-02。
- 设计依据：[D07](index-read-write-design.md#d07)。
- 工作：实现带 domain 的 All/None/Ranges/Positions/Bitmap；保留 u64 page/ordinal；复用 Roaring 库；提供交、差和逐页扫描接口，避免统一展开或重建 Roaring。
- 交付物：写侧逻辑 RowSelection、持久化选择编码及 Arrow 构建输入处理；查询 Vortex/Arrow selection adapter 仅设计或必要骨架。
- 验收：空/全选、65,536 边界、超过 2^32、末页、不同文件/内存域误用都有测试；旧 selection 不因新版本更新而变化。覆盖 V14、V18。

### IR-P2-03 — 移除自动派生索引并重构 ReadView

- 状态：未开始。
- 前置依赖：IR-P2-01、IR-P2-02。
- 设计依据：[D02](index-read-write-design.md#d02)、[D07](index-read-write-design.md#d07)、[D14](index-read-write-design.md#d14)。
- 工作：将查询状态改为 Tail PK、Tail live selections、base overlay 和目录引用；停止为 declared key 自动维护 ordered roots 与字段 postings。保留 key 校验和原结果语义。
- 交付物：新的不可变 ReadView 和内部访问合同；存储实现不得暴露完整 resident base。
- 验收：快照固定多个字段作为一份状态；所有旧 reader pins 保持有效；测试没有以“删掉索引”放宽 typed key 或结果完整性要求。覆盖 V01、V14、V18。

### IR-P2-04 — 实现批量旧位置解析和 Q 原子发布

- 状态：未开始。
- 前置依赖：IR-P2-03。
- 设计依据：[D08](index-read-write-design.md#d08)。
- 工作：按 revision microbatch 准备 Q；去除旧 Tail live 位置；首次触及 PK 按页批量 lookup base；累积 base overlay；发布前检查 epoch/base/old Q；接入 backlog 与健康状态。
- 交付物：Q worker、lookup 请求批次组织、progress/barrier 和错误传播；PK reader 只注入 B 接口，不实现远端目录读取。
- 验收：Put 完成无 S3 lookup；Q 不跨越失败前缀；同一 PK 多次覆盖不重复无意义 base 查找；新值不匹配条件时仍屏蔽旧值；`(Q,I]` 不参与屏蔽。覆盖 V01—V04、V21。

**P2 退出 gate：** 在受控 base/PK reader fixture 上，Q 的完整关系与独立 mutation 模型一致；骨架未就绪时 Q 保留旧前缀并报告错误。此阶段不宣称真实冷 base 的 Q 已可运行，也不能用 query-time winner merge 弥补缺失状态。

<a id="p3"></a>
## 6．P3：增量 checkpoint 与发布安装

### IR-P3-01 — 构建增量列式文件和裁剪元数据

- 状态：未开始。
- 前置依赖：IR-P2-04、IR-P1-02。
- 设计依据：[D04](index-read-write-design.md#d04)、[D09](index-read-write-design.md#d09)、[D11](index-read-write-design.md#d11)。
- 工作：捕获 T=Q；选择 delta winners；有界排序与 spill；流式 Vortex 输出；分配最终 ordinals；生成标量统计、8,192 行 sparse 边界、显式 Bloom 和校验描述符。
- 交付物：增量 bundle builder、typed 物理列映射、可选 Bloom codec、受控输出大小逻辑。
- 验收：小 delta 不读取全部 base data；重复 cluster key 不丢边界行；Variant 不禁用所有标量裁剪；统计/Bloom 不能 false negative；单行超限明确失败。覆盖 V01、V06、V15、V21。

### IR-P3-02 — 持久化 PK、删除集合和原结果覆盖

- 状态：未开始。
- 前置依赖：IR-P3-01、IR-P2-01。
- 设计依据：[D05](index-read-write-design.md#d05)、[D09](index-read-write-design.md#d09)。
- 工作：只更新受影响 PK 和目录路径；累计旧文件删除集合；新文件 AllVisible；写全部原结果、operation 索引与 revision/schema coverage；生成完整 root。
- 交付物：可独立打开的持久化快照 bundle，明确每个对象的身份和覆盖。
- 验收：live PK 精确指向新文件；tombstone 保留；查询不重放无限 delta/version 链；result-only 和 schema-only 可推进覆盖；原结果的 observed C 不被当前 C 覆盖。覆盖 V05、V06、V19。

### IR-P3-03 — 接入完整发布、Q rebase 和安装

- 状态：未开始。
- 前置依赖：IR-P3-02。
- 设计依据：[D09](index-read-write-design.md#d09)。
- 工作：复用单 publication owner；CAS 前取得 handoff 容量、暂停 Q、join 旧构建、在新 base 上重建 survivors；冻结原 publication identity；一次安装所有根和 C。
- 交付物：新格式 publication/install、精确 resume/recovery 路径和故障 barriers。
- 验收：Q rebase 不复制旧 FileRow；I 继续完成已接受工作；Unknown 不释放必要资源、不重绑 CAS；确认后安装失败进入明确恢复状态。覆盖 V04、V05、V09、V10、V18、V21。

### IR-P3-04 — 对齐 WAL、结果和内存回收

- 状态：未开始。
- 前置依赖：IR-P3-03。
- 设计依据：[D05](index-read-write-design.md#d05)、[D09](index-read-write-design.md#d09)、[D13](index-read-write-design.md#d13)。
- 工作：以 installed C 和 consumer floors 授权 WAL 回收；原结果根与内存结果覆盖原子交接；retained Arrow buffer 与旧读者延迟释放。
- 交付物：reclaim 接口和 owner 转移测试；原结果冷 lookup 抽象与骨架，无详细远端读取逻辑。
- 验收：C 推进不导致 resolver 漏操作；上传或 compaction generation 不授权 WAL reclaim；旧 snapshots 的内存仍计量。覆盖 V10、V18、V19。

**P3 退出 gate：** 在受控读依赖下，连续小增量 flush、原结果交接和失去 CAS 响应后的发布解析正确；I/Q/C 与引用对象一致。已有对象发布逻辑继续使用实际实现；新增 reader 骨架失败时不得伪造准备完成或推进 C。

<a id="p4"></a>
## 7．P4：恢复、compaction 与安全回收

### IR-P4-01 — 重构恢复与原结果状态机并注入读取合同

- 状态：未开始。
- 前置依赖：IR-P3-04。
- 设计依据：[D12](index-read-write-design.md#d12)。
- 工作：W 实现 fence、必要根与 coverage 的消费验证、Q=C、WAL `(C,L]` 回放及后台 Q 恢复；B 抽象新增冷 metadata/result 读取；R 定义按需获取和验证流程。
- 交付物：恢复与 resolver 状态机、受控根/原结果输入测试、新 reader 骨架。已有 CURRENT 读取合同不改为空实现。
- 验收：从读取请求序列证明恢复算法不要求全部 data/PK；缺 active WAL、未知格式或 reader 未就绪明确失败，不能当空库初始化。V03、V10、V12、V19、V20 的真实新格式冷恢复另记待集成。

### IR-P4-02 — 实现独立物理 compaction

- 状态：未开始。
- 前置依赖：IR-P4-01。
- 设计依据：[D10](index-read-write-design.md#d10)。
- 工作：实现删除比例/小文件候选规则、固定 C/generation 输入、live row 流式归并、新位置与目录更新；走同一 publication owner；安装时 rebase 全部 `(C,Q]`。
- 交付物：独立 compaction worker、归并与文件输出、预算、触发策略和控制开关；输入使用 B 类固定快照 batch stream，不实现详细 Vortex 读取逻辑。
- 验收：受控输入下 C 不变，Tail 覆盖不写入 C，关闭 compaction 不改变模型中的可见关系；与 flush 冲突时 CAS 前作废或 CAS 后原身份解析；reader 未就绪则保留原对象和状态。覆盖 V05、V07—V10 的写侧部分。

### IR-P4-03 — 实现保护 registry 和有限对象回收

- 状态：未开始。
- 前置依赖：IR-P4-02。
- 设计依据：[D10](index-read-write-design.md#d10)、[D13](index-read-write-design.md#d13)。
- 工作：统一当前/旧 root、构建输入、上传输出、Unknown 和 reader pins；跟踪明确来源的回收候选；删除前重查保护 epoch 与对象身份。
- 交付物：单进程 collector、保护 registry 和安全删除适配。
- 验收：新 pin、旧 reader 和 unknown 竞争时不误删；重启后证明不足的 orphan 保留；读依赖骨架不能提供虚假不可达证明；不把 grace interval 或 S3 listing 当作证明。覆盖 V09、V18、V22。

### IR-P4-04 — 接入维护债务与显式 Close

- 状态：未开始。
- 前置依赖：IR-P4-03。
- 设计依据：[D08](index-read-write-design.md#d08)、[D13](index-read-write-design.md#d13)。
- 工作：将 Q backlog、未 checkpoint bytes、旧快照、目录及 compaction debt 纳入容量判断；保留维护资源；Close join 所有 owner；DROP 继续走 Catalog 协议。
- 交付物：预算配置校验、health/progress、结构化日志和生命周期行为。
- 验收：低资源条件下完成已接受任务或显式报告恢复/资源错误；不无限重试；用户释放 batch 前不释放 lease；不因 cancel task handle 就认为阻塞任务结束。覆盖 V03、V13、V18、V21。

**P4 退出 gate：** 受控读取输入下，恢复、维护竞争、旧 pins 与回收的写侧协议通过验证。报告真实 reader 缺失造成的冷启动/维护可用性限制；不得把 fixture 结果当作生产端到端证明。

<a id="p5"></a>
## 8．P5：Read Path 设计与必要接口骨架

### IR-P5-01 — 完善快照扫描与 PK 路径设计

- 状态：未开始。
- 前置依赖：IR-P4-04、IR-P0-02。
- 设计依据：[D07](index-read-write-design.md#d07)、[D11](index-read-write-design.md#d11)。
- 工作：R 细化 bounded file enumeration、聚簇/统计/Bloom 裁剪、完整 PK equality 路径；描述删除集合与 Q overlay 的组合、VerifiedReadAt/Vortex 扫描及 Tail live selections。
- 交付物：读路径流程、输入输出合同、算法与错误伪代码、Vortex 适配风险记录；不实现 SnapshotScan/KivoScanExec。
- 验收：设计明确原始 ordinal 域、范围重叠、bounded enumeration 和 PK 目录定位；不逐行合并版本，不将文件全部物化。V02、V07、V14、V15 的查询部分以设计评审记录，实际执行测试待后续读实现。

### IR-P5-02 — 完善 SQL、语句快照、下推与结果流设计

- 状态：未开始。
- 前置依赖：IR-P5-01。
- 设计依据：[D11](index-read-write-design.md#d11)、[D14](index-read-write-design.md#d14)。
- 工作：R 定义 Database query、QueryOptions、QueryStream 和语句 snapshot registry；固定 Catalog 名字绑定与生命周期门；细化 Exact/Inexact/Unsupported、residual、visibility/filter/limit 顺序和取消 ownership。
- 交付物：接口设计、SQL 支持矩阵、结果流时序、异常行为、未来差分测试规格；无 SQL 入口、TableProvider 或执行器代码，不新增 DataFusion 依赖。
- 验收：合同明确同表重复 scan 共用快照、DROP/recreate 不重绑定、跨表无事务快照、统计不冒充精确聚合、Dynamic 只整体投影；错误不是 EOF。V15—V18、V20、V21 的查询执行部分仅设计验收。

### IR-P5-03 — 补齐并复核写侧必需的读抽象与骨架

- 状态：未开始。
- 前置依赖：IR-P5-02。
- 设计依据：[D11](index-read-write-design.md#d11)、[D13](index-read-write-design.md#d13)。
- 工作：B 复核 P1—P4 实际使用的 page source、PK lookup、metadata/result reader、固定快照 batch stream 及必要 Range 边界；补齐可注入签名、ownership、预算与错误骨架。移除没有写侧消费者的占位接口。
- 交付物：必需接口及可编译骨架、消费者依赖表、测试 fake；详细读取逻辑留空并以明确错误结束。未实现状态不得使用 panic 或假成功。
- 验收：W 不依赖 DataFusion；骨架失败不推进 Q/C、不授权回收；取消、超时和资源错误可传播；fake 不进入生产 composition。每个依赖标明现有实现、仅骨架或未来读实现，避免将接口通过等同于端到端可用。

**P5 退出 gate：** read path 设计完整，写侧所需抽象和骨架齐全；没有新增详细 reader、SQL 执行器、缓存或查询优化代码。查询能力仍标为待后续实现。

<a id="p6"></a>
## 9．P6：写侧验收、接口验证与设计交付

### IR-P6-01 — 完成模型与故障矩阵

- 状态：未开始。
- 前置依赖：IR-P5-03。
- 设计依据：[D15](index-read-write-design.md#d15)。
- 工作：W 建立独立 ordered-mutation 参考模型，组合 Put/Q/flush/compaction/GC 与旧 pins；B 注入受控输入和未就绪错误；按第 10 节区分实际测试、合同评审和待集成项，不实现查询执行器来完成测试。
- 交付物：场景分层映射、W/B 实际运行记录、回归测试；R 设计评审及真实 reader 集成缺口。
- 验收：模型不复用被测 locator 的 winner 结果；Unknown 与恢复窗口可重现；骨架错误不产生业务假成功；不将未执行的 SQL/Range/cache 用例标为通过。

### IR-P6-02 — 验证资源与性能成本

- 状态：未开始。
- 前置依赖：IR-P6-01。
- 设计依据：[D13](index-read-write-design.md#d13)、[D16](index-read-write-design.md#d16)。
- 工作：W 固定数据分布、版本和并发，测量写入、索引构建、文件编码、目录更新、发布与回收；使用可控读输入延迟测试低预算和旧 pins。R 保留冷/热查询、整对象/Range 与裁剪对照的实验设计，不运行未实现的路径。
- 交付物：写侧 benchmark 和资源报告，包含 I→Q、C 进度、写放大、账本与 RSS；报告显式标记 fake reader 的影响，另列未来真实读取测量规格。
- 验收：满足 D16 对 W 的门槛；不将受控输入测量当作真实 S3 或端到端查询性能；没有未经测量的固定加速结论。

### IR-P6-03 — 清理替代路径与交付文档

- 状态：未开始。
- 前置依赖：IR-P6-01、IR-P6-02。
- 设计依据：[D02](index-read-write-design.md#d02)、[D17](index-read-write-design.md#d17)。
- 工作：删除新格式不再使用的全量 resident base、自动 field postings/ordered roots 和全量 checkpoint 路径；清理对应配置与测试假设。保留仍用于 selections 的 Roaring 和逻辑 KeyCodec。
- 交付物：W 重构代码、B 抽象骨架、更新的英文合同、R 设计文档、分层验收报告和依赖记录。
- 验收：写侧本身没有用骨架替代算法；读侧只含必需骨架；未就绪 reader 的限制明确；没有 SQL/详细读取实现越界；运行适用构建、测试和 lint，不宣称整体新读路径可用。

**P6 退出 gate：** W 的代码和测试、B 的抽象骨架及失败传播、R 的设计评审全部完成后，才能认定这份实施清单完成。真实 reader 与 SQL 的端到端集成另行立项；不能因此宣称新系统可生产使用。当前 plan 的交付以设计和任务文档完成为准，不等待这些编码任务执行。

## 10．测试责任映射

“W/B 测试”指后续编码任务的验证要求；“R 评审”指设计检查。二者都不表示现在已经运行代码测试。受控 reader 用例只证明写侧消费与失败处理，不替代真实 reader 验收。

| 场景 | 首要负责任务 | 验证层次与保留项 | 汇总复核 |
| --- | --- | --- | --- |
| V01 | IR-P2-04、IR-P3-01 | W：mutation 与持久化 winner 模型 | IR-P6-01 |
| V02 | IR-P2-04、IR-P5-01 | W：Q overlay；R：实际谓词扫描待实现 | IR-P6-01 |
| V03 | IR-P2-04、IR-P4-01 | W/B：注入失败与未就绪错误，真实冷读待集成 | IR-P6-01 |
| V04 | IR-P2-04、IR-P3-03 | W：epoch、stale build 与重建 | IR-P6-01 |
| V05 | IR-P3-03、IR-P4-02 | W/B：受控输入下 survivor rebase | IR-P6-01 |
| V06 | IR-P3-02 | W：仅删除/schema/result 的覆盖 | IR-P6-01 |
| V07 | IR-P4-02、IR-P5-01 | W：compaction 前后关系；R：扫描完整性 | IR-P6-01 |
| V08 | IR-P4-02 | W：parent 竞争与原身份解析 | IR-P6-01 |
| V09 | IR-P3-03、IR-P4-03 | W：丢失 CAS 响应与保护集合 | IR-P6-01 |
| V10 | IR-P3-04、IR-P4-01 | W/B：恢复状态机；新 reader 冷恢复待集成 | IR-P6-01 |
| V11 | IR-P1-01、IR-P1-02 | B：错误合同；R：真实 Range/HTTP 验证待实现 | IR-P6-01 |
| V12 | IR-P1-02、IR-P1-03 | W：摘要输出；R：损坏读取和缓存验证待实现 | IR-P6-01 |
| V13 | IR-P1-03、IR-P4-04 | W/B：lease 与取消；R：共享 cache I/O 待实现 | IR-P6-01 |
| V14 | IR-P2-02、IR-P5-01 | W：domain/selection；R：查询 ordinal 适配 | IR-P6-01 |
| V15 | IR-P0-02、IR-P3-01、IR-P5-02 | W：typed 写出；R：SQL/Dynamic 表达式 | IR-P6-01 |
| V16 | IR-P5-02 | R：语句快照设计，SQL 执行测试待实现 | IR-P6-01 |
| V17 | IR-P5-02 | R：residual/order/limit 设计，执行测试待实现 | IR-P6-01 |
| V18 | IR-P2-03、IR-P4-04、IR-P5-02 | W/B：旧 pins 与 Close；R：查询流及名字绑定 | IR-P6-01 |
| V19 | IR-P3-04、IR-P4-01 | W/B：原结果交接与失败；真实冷 lookup 待集成 | IR-P6-01 |
| V20 | IR-P0-03、IR-P5-02 | W：格式/history 拒绝；R：SQL revision 合同 | IR-P6-01 |
| V21 | IR-P1-03、IR-P4-04、IR-P5-03 | W/B：低预算及受控输入；R：真实 query 争用 | IR-P6-02 |
| V22 | IR-P4-03 | W/B：pin/Unknown 竞争，缺读取证明时不回收 | IR-P6-01 |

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
