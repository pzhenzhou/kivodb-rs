# KivoDB 设计 Review 验证与修复计划

日期：2026-10-17。

状态：检查结果与后续实施计划。D-01 的 AGENTS.md 定位修订已完成；其余修复未据此标为完成。

评审基线：HEAD `7b2257b`，加当前工作区设计文件。输入为 [整体设计 Review](kivodb-rs-design-review.md) **v3**；原文含已确认的错误，勘误与 v4 核对规则见第 1.4 节。

已核对的 review SHA-256：`2aa1ec2bd6308c2b1cd2a855fae681ae75444589680e2c39a42cb6c39f9840e6`。后续 review 再变化时，应重新核对受影响条目。

本文是当前修复合同与执行计划，不表示实现已完成。验证证据和修订记录见 [核查进度](tmp/design-review-validation-progress.md)。

## 1. 结论与适用范围

Review 正确识别了当前容量、资源预留和全量 checkpoint 的主要限制。现有实现不能仅凭小规模测试被视为可承载持续大表分析写入。应先处理资源管线与增量持久化，再讨论 runtime 替换。

不过，review 的若干因果解释、性能估算和修复建议需要修正，不能全部直接转成编码任务：

1. 固定预留限制并发成立，但“group commit 不起作用”和精确吞吐公式没有测量证明。
2. CheckpointCapacity 和 PublicationUnknown 已有新写准入门，不能把这两种状态描述成持续无限接纳写入。
3. survivor 重建预算不匹配成立；失败发生在 CURRENT CAS 前，不是已确认发布后的部分安装。
4. B+tree 放大是成立的风险模型，不是已经测出的 6 GiB。换 LSM 会改变现有“单条目、无 version-run 链”的目标合同。
5. v3 的 tail-only 重复检测或事后抽检不能保证全历史 PK 唯一性。不能用它实现“重复时拒绝”。
6. `Q_table = min(Q_s)` 本身不足以构造一致快照；必须固定同一个前缀的 shard roots 和可见性。
7. “Compio 没有收益来源”“TPC 只有某一种负载才有收益”过于绝对。当前只能支持“不作为首轮前置条件”。

### 1.1 最新 workload 基线

采用用户在本次会话中明确的定位：

- 系统面向分析。围绕用户声明的 key 和 partition key 的过滤、分组与聚合是优势场景。
- partition key 可以由用户指定的多个字段组成。推荐结合时间维度，但时间不是必需条件。
- timeline 保持结果完整、排序明确，不作为决定全部默认布局的主负载。
- 按 review v3，将公开 get-by-PK 视为可选、非高 QPS 的优化目标。它与内部 upsert 的精确 PK 解析是不同职责。
- “数据以只插入事件为主”作为需要纳入测量的工作负载假设，不自动变成新的写入语义。现有 Put 仍是有序批次 upsert。

“多个 partition 字段”在本计划中指一个复合 partition key，不推导出多个独立物理分区方案、自动时间桶或每个分区一个 S3 目录。

单纯 `GROUP BY key` 不保证能跳过数据；只有谓词、布局和统计提供排除证据时才能裁剪。聚簇带来的局部顺序、压缩或聚合收益也要与实际执行器能力分别验证。

### 1.2 保持的合同

保留一表一 history revision 序列、批次原子性、`C <= Q <= I`、WAL durable 加完整 I 才返回成功、Q 后台发布、原结果身份、Unknown 解析、Catalog 权威以及旧快照所有权。不因性能优化改变这些合同。

### 1.3 F0 目标环境与预算

F0 必须交付英文 `docs/target-environment.md`，给出带版本的目标 profile；该文件目前尚未创建。用户已确认目标暂未确定。以下字段尚无经确认的生产数值，不能用默认配置或 1,000 万/1 亿 PK 原型参数代替。实施 owner 起草测量环境与成本数据，用户确认目标负载和可接受上限；性能报告引用同一 profile 版本。

| 必填字段 | 定义与单位 | 消费 gate |
| --- | --- | --- |
| 表规模与数据分布 | 单表 live PK、表数、行/key 字节、命名索引数；随机/有序/热点及插入/覆盖比例 | F1/F2 容量、F3 目录成本 |
| 写入与查询负载 | 持续/峰值 rows/s、Put/s、MiB/s、batch 分布和并发；分析并发、投影与过滤条件 | F1–F6 |
| 部署资源 | CPU 核数、RAM、磁盘类型/吞吐、网络、版本；每表和全服务内存上限，单位 MiB/GiB | F1/F2 预留，F3/F6 比较 |
| 对象存储条件 | provider/部署位置、GET/PUT/CAS RTT P50/P95/P99、带宽、冷暖状态 | F2 退避、F3 I/O 成本 |
| 故障窗口 | 典型及最大验收故障时长、读写失效组合、恢复后的可用吞吐 | F2/F5 故障验收 |
| 进度与恢复目标 | 稳态 I→Q/C 延迟；从 S3 恢复起至 Q/C 推进和写准入重开的时间上限；恢复是否带持续写流量 | F2/F5/F6 |
| 重建与维护成本 | 每轮 CPU 秒、本地读写 MiB、workspace 峰值、S3 GET/PUT/字节；长期维护 CPU/I/O 占比上限 | F2 重建退避、F3 结构选择 |
| 性能验收阈值 | 吞吐下限、P95/P99 延迟、拒绝率、内存与维护债务上限；各负载的冷暖条件 | F3/F6 |

F0 退出要求每个字段有数值、单位、来源和目标/实测标记，并检查写入量、内存、故障时长与恢复目标能否同时满足。数值尚未确定时，可以先完成机制修复和参数化正确性测试；F2 的生产退避参数、F3 的目标性能判断和 F6 的性能结论保持未关闭。F3 可以据成本曲线排除不正确或明显不可控的结构，但不能宣布满足未定义目标。不得为了关闭 gate 自行制造产品 SLA。

### 1.4 review v3 勘误与版本切换

以下结论优先用于本计划的实施；review v3 原文由用户维护，尚未替换为 v4。

| review 条目 | 已确认的修正 | 本计划依据 |
| --- | --- | --- |
| W-02：3 个前台 slot | 默认物理 WAL worker 为 `min(2,3)=2`；固定字节预留另限制在途数 | W-02 |
| W-03：容量错误后持续接纳 | 已有 CheckpointCapacity/Unknown 门；风险是已 accepted 超限及其他故障路径 | W-03、W-12 |
| I-01：tail 检查/抽检可保证唯一性 | 无法覆盖已进入 C 的重复 PK，不能实现严格 unique insert | I-01 |
| I-01：LSM 不改变 D05.3 | 目录 lookup 跨 run 解析会改变“无 version-run 链”合同 | I-01 |
| I-01：6 GiB | 给定模型约 5.7704 GiB，且是估算而非测量 | I-01 |
| I-02：通过 revision 目录定位 operation | OperationId 在 revision 分配前产生，单靠 revision 目录不能定位 | I-02 |
| I-06：由 256 MiB 文件推导删除向量上界 | 压缩字节数不能单独限制物理行数或解码大小 | I-06 |
| R-01：`min(Q_s)` 足以获得一致快照 | 还需同一前缀的 root vector 与 base overlay，不能读取各 shard 最新根 | R-01 |

v4 到达后先重算 SHA-256，再逐项对照此表、全部原始 ID 及新增 W-12/W-13 的关联；确认事实、优先级、状态和实施范围后才替换开头的基线与 hash。不能只改版本号或把 v3 的 hash 标成 v4。v4 应包含指向本计划的勘误表；在原文更新前，只读 v3 仍有误导风险，计划本身不能替代对原文的更正。

## 2. 全部问题的处置表

“确认”可以指代码机制确认，不等于触发负载和性能数字已复现。优先级采用实施顺序，不把所有限制都归为数据正确性缺陷。

| ID | 核查结论 | 处置与阶段 |
| --- | --- | --- |
| W-01 | 固定预留和最多 3 个同时持有 Accepted 的上界确认；吞吐推导不成立为实测 | F1：按阶段计费，推导输入相关上界 |
| W-02 | 96 MiB/group、最多 2 个在途及晚拒绝路径确认 | F1：有界公平等待、实际占用计费和 WAL 接管时的 outcome 边界 |
| W-03 | 旧 checkpoint 容量限制确认；不是 Put 的同步行数硬限，可能更早受字节预算限制 | F2 临时保护；F4/F5 增量持久化与端到端验收 |
| W-04 | trim 不裁剪原结果、恢复全量装载确认 | F4：持久化结果目录和原子交接 |
| W-05 | Q 容量计费混合与失败后封闭准入确认；D08.3 瞬时错误人工恢复合同需改变 | F0 对齐自动恢复合同；F2a 依赖 F1 增加 Q 容量维度；瞬时重试与 W-12 共用分类 |
| W-06 | 重建预算不匹配确认；具体负载待复现；CAS 前失败会释放 pause | F2：独立 handoff，F4 复用同一资源合同 |
| W-07 | prepared try_send 晚拒绝确认；默认 200 请求饱和场景未复现 | 与 F1 一起修，禁止单独放大 W-01 并发后遗漏此项 |
| W-08 | 已声明且有测试覆盖的排序语义，不是实现 bug | F0：强化 API 说明；不引入 FIFO 新模式 |
| W-09 | 每 history 独立 backend 和默认 32 槽确认；线程/fsync 的实际增长未测 | F0：容量定位；F6 按需测多表，不改共享 WAL |
| W-10 | 多处独立取 SchemaLimits 默认值确认；当前不存在已证实的值不一致 | F0/F4：统一派生限制并注入消费者 |
| W-11 | 全量重写确认；历史报告数值核对一致，适用环境有限 | F4：增量 checkpoint；F5 重新测量 |
| W-12 | 维护重试耗尽终态及 pre-CAS typed Unknown 丢失确认（L1） | F2b：有界轮次、共用分类、fixture 与自动恢复；可先于或并行 F1 |
| W-13 | CURRENT Unknown 仅有显式解析、旧 CURRENT 不能证明未提交确认（L1） | F2c：自动解析与受限 fence；依赖 W-12 的恢复基础，不依赖 F1 |
| I-01 | 随机 PK 放大风险和计算模型确认；绝对成本待原型；append-only 建议不能直接采用 | F3：基线和对照；保持 upsert，不以抽检替代唯一性 |
| I-02 | 当前 UUIDv4 和随机 operation 索引更新风险确认 | F3：专用有序 operation ID 与有界乱序评估 |
| I-03 | 真实 reader 缺失确认，是显式范围限制；不是 W 完成后的生产可用承诺 | F5：独立最小读集成 gate，不静默扩大 W/B 范围 |
| I-04 | 前缀布局的条件性代价确认；v3 降级合理，但时间优先并非自动适合全部复合分区 | F0 明确布局；F5 三类查询测量；暂不加 Z-order/表达式桶 |
| I-05 | 远端读依赖确认；现有 D08.3 人工恢复会使 S3 抖动持续阻断写入 | F0 改为瞬时错误自动恢复；F2/F5 验证 Q 与 checkpoint 联合恢复 |
| I-06 | 复杂度判断合理；整向量、校验替换、multipart 不是已证明更好的修复 | F3 保留有界设计并拆解测量，暂不改变格式 |
| I-07 | 同批重复 PK 的文档冲突确认 | F0：修订 runtime 文档，保留有序 mutation |
| R-01 | runtime 的业务合同冲突确认；review 的 min-watermark 替代方案不完整 | F0 修订；F6 才考虑表内分片 |
| R-02 | 不采用 Compio 作为当前基线合理；零收益断言未证实 | F0 记录保持 Tokio；F6 有证据才重新评估 |
| R-03 | 推迟 TPC 合理；收益来源和 CPU 占比仍是判断 | F6 可选实验，不阻塞索引重构 |
| D-01 | 部分完成：AGENTS.md 已按最新定位修订 | F0 继续同步 index D01/D04/D16、runtime 和 tasks 验收矩阵 |

## 3. Write path 修复办法

### 3.1 F1 统一多维预留合同

**实施状态（2026-10-18）。** F1 已完成。统一多维账本、输入成本预留与收紧、覆盖/Q/完成容量转交、WAL FIFO、取消和 Close 已有测试证据。见 [F1 progress](tmp/index-refactor/evidence/f1-progress.md)、[S3 progress](tmp/index-refactor/s3/ir-s3-progress.md)。以下合同不变。

W-01/W-02/W-03/W-05/W-06/W-07 使用同一个预留合同和资源维度定义。一个 Accepted lease 聚合该请求的输入/转换字节、accepted 槽、prepared 完成容量、revision/result 覆盖额度、Q retained-state 增量及构建完成容量。WAL 执行和维护 handoff 使用同一合同下的派生 lease，不建立独立拒绝口径或重复出售共享额度。retained-state 与 workspace 保持独立数值维度，不合成一份模糊总量；F2 只增加维度、成本模型和转交点，不新增平行的准入账本。

submit 对当前实现需要的全部维度做一次全有或全无的预留，成功后才发布 Accepted/operation 身份。任一维度不足则完整回滚；若允许准入前等待，等待者不持部分额度，并受统一队列与字节上限限制。schema-only 等其他 revision 生产者也消费同一覆盖维度，不能绕过预留。

固定锁/检查顺序为 service → history；维度顺序为槽位与队列容量 → 输入/转换字节 → revision/result 覆盖 → Q retained-state → 构建完成容量。短临界区只做检查、扣账与转交，不 await、不做 I/O、不执行转换。具体数据结构可按现有 owner 实现，合同要求原子成败，不要求引入新的通用资源框架。

submit 预留的是完成能力，不是长期占住 CPU worker、WAL 执行槽或 maintenance handoff permit。共享 worker 的固定 workspace、checkpoint 和 W-06 handoff 池在配置/服务准入时保留独立完成空间，不能按请求重复占满。后续资源图固定为 prepare → prepared → decide → WAL → I/Q；进入 WAL 等待前释放 CPU/finalizers，maintenance 在暂停 Q 前取得自己的 handoff。任何 owner 不得持有下游所需资源反向等待上游；实现提交一张实际获取/释放依赖图，并验证最小预算下至少一个已接受请求与一个维护任务可前进。

prepare/decide 按编码后的安全成本收紧额度；释放只发生在真实 owner 不再使用资源时。若发现 submit 上界不足，在分配前完成原子扩容检查并明确报告模型缺陷，不能各阶段持旧额度无界等待扩容。WAL 和 Q 的派生 lease 在短临界区完成转交；同一 buffer/节点只计一次，Q 发布转交 retained-state lease，reader pin 延长其寿命。取消观察不释放仍被 owner 使用的额度。

拒绝结果保留业务错误类别，并结构化标明 resource dimension、scope、required/available/limit 与失败阶段；不得仅靠 reason 字符串区分哪个门拒绝。容量健康门、Closed、Conflict、Corruption 与 OutcomeUnknown 仍保持不同语义。RV-A 增加部分获取失败全回滚、并发预算守恒、扩容不足、取消/Close 转交和最小预算无死锁；RV-B 在同一合同上验证 Q、覆盖和 handoff 维度。

### W-01：修复固定大额 Put 预留

**证据。** [submit_put](src/engine/write/mod.rs) 预留 `2*input + dynamic.max_output_bytes + 2*wal.max_record_bytes + 128*rows + 1024`。默认常数部分为 80 MiB，256 MiB accepted 预算至多容纳 3 份；较大输入可能更少。`Accepted::drop` 才释放预留。第 4 次提交被拒绝的前提是前三份 owner 都仍存活，并非任意顺序调用的第 4 个请求必失败。

**修复。** 在 `common::config` 派生结构化输入、Dynamic 转换、mutation/key、IPC 及临时复制的阶段预算。根据 TableDef 的 ValueMode 区分转换路径，不给纯结构化输入机械计入全部 Dynamic 上限。接纳前取得输入所有权和有界完成容量；复杂转换在已获得的 worker scratch 额度内执行。可预知的不可表示输入必须在 durable decision 前拒绝。

prepare 完成后根据真实 payload、mutation 和 buffer 容量收紧预留，并向下一阶段转交 lease。需要额外空间时必须在分配前取得，不能先分配再补账。若采用分阶段扩容，应保证至少一个任务能够前进，避免所有请求持输入额度等待同一个已耗尽的扩容池。`input * 系数` 只有在证明覆盖允许的 Dynamic 膨胀后才可使用。

不要将 `N * 最小预留 <= accepted_bytes` 当成所有大小请求都可并行完成的证明。配置同时验证单最大请求可完成、阶段组合不死锁以及期望小请求并发。

**验收。** 默认配置、结构化与 Dynamic 输入分别 hold 住 prepare/WAL，验证小请求可以超过原 3 个上界；边界大小输入明确拒绝；取消、Close、共享 Arrow buffers 下无提前退账；记录 group 实际记录数和默认并发拒绝率。group commit 仍可合并至多 3 个操作，review 的“完全不起作用”及 `3/(prepare+fsync)` 只能改成待测瓶颈判断。

### W-02：修复 Engine 到 WAL 的容量晚拒绝

**证据。** [submit_encoded/enqueue](src/engine/wal/executor.rs) 使用 `6*max_group_bytes`，默认 96 MiB，256 MiB 只能容纳 2 份。第三份与前两份重叠时会确定拒绝，经 [worker](src/engine/write/worker.rs) 返回整个 group。这是预算过度保守导致的真实配置拒绝，不是伪造的 WAL outcome。

实际物理 worker 数为 [WalExecutionLimits::derive](src/common/config/wal_execution.rs) 中 `min(write.wal_workers, wal.sync_concurrency-1)`，默认 `min(2,3)=2`。不能宣称默认配置已有 3 个前台 worker 因字节预算闲置。

**修复。** 为已 accepted 的 Engine group 提供服务拥有的等待容量路径；保留低层 WAL 非等待 API 的既有合同。等待者以每 history 最多一个 group、全局槽位和持有字节共同约束。准备编码对象的内存由已有 lease 覆盖；等待过程中不持 publication、gate、CPU 或 finalizers permit。当前 finalizers permit 在 decide 完成时已释放，改动必须保持这一点。资源按固定顺序获取，明确关闭、fatal failure 和取消观察的行为。

当前 worker 在 `submit_encoded` 前设置 `wal_started=true`。引入容量等待后，等待期间必须保持 false；取得 WAL 准入并将工作交给可能执行 append 的 owner 时才设置 true。设置与接管必须形成明确的交接，不能在 append 已可能开始后才通过另一次 await 返回设置标志。准入前若确定无法继续，由 owner 显式完成匹配的 Closed/Rejected 或组件失败结果，不能误报 OutcomeUnknown；当前 `Accepted::drop` 的 false 分支是组件失败，并不会自动产生 Closed。正常 Close 仍排空已 accepted 工作，取消观察不撤销工作；只有确定终止且未交给 WAL 的分支适用确定未提交结果。

`Accepted::drop` 在尚无 completion 时还会调用 `service.mark_failed()`，使整个服务 fail-stop，影响不限于当前请求或表。因此仅延后 `wal_started` 不足以修复等待路径。审计 Close、取消和 owner 退出的每个可控分支：若结束 Accepted 的所有权，必须先显式 `finish`；若转交工作，则接收 owner 继续持有它并负责完成。取消观察不能导致 owner 被一起取消。真正的未处理 panic/owner 丢失仍保留 fail-stop 兜底，不能通过填入伪造结果掩盖故障。

等待者继续独占该 history 的提交顺序，保留 decide 产生的私有 revision 和捕获的 `observed_checkpoint`。C 只增不减，原观察值仍合法；不得因等待而重新分配 revision 或把原结果中的 observed C 改成较新值。

编码 group 根据已知 framing/entry/复制峰值计费，而不是所有 group 都按最大值；必须实测并审计峰值，不能直接把系数 6 改成 1。跨 history 的容量等待采用 FIFO，或为队头保留后续释放的额度，禁止持续到来的小 group 饿死大 group。单个 group 超出总容量时明确拒绝，不能永久占据队头。取得 WAL lease 后不重复释放仍被传输或 append owner 使用的 buffer。临时拥塞不再让有效 accepted 工作因 dispatch 容量被丢弃；输入无效、关闭、损坏和未知结果仍保留明确结局。

**验收。** 三表以上同时 hold fsync，第三表有界等待，释放后最终到 I；单表顺序不变。大 group 排队时持续注入小 group，验证无饥饿。分别在等待容量和 WAL 接管之后注入失败，验证确定未提交与 OutcomeUnknown 的边界；正常 Close 排空，取消观察不丢工作。等待期间执行 Close，断言服务未被 `mark_failed`，其他未关闭表仍可用；可控 owner 退出先完成或转交 Accepted。等待期间 finalizers permit 已归还，私有 revision 不变，C 前进不改写原 observed C；按配置最大等待状态验证内存上界。

### W-03、W-11：消除全量 checkpoint 容量边界和重写放大

**证据。** [build](src/engine/checkpoint/build.rs) 复制旧 base 数据和全部结果，并要求 `Q <= max_result_records`；[ResultSegment::validate](src/engine/checkpoint/format.rs) 要求完整历史条数等于 through。默认 live rows 上限 32,768、结果覆盖上限 65,536；实际还会更早受 workspace、result bytes 和文件数限制。schema-only revision 也占覆盖，不能将 65,536 简单等同于任何情况下的 Put 次数。

这些是旧 checkpoint 可表示边界，不是 Put 到 I 的同步硬限。当前 [check_available](src/engine/write/mod.rs) 和 [capacity_failure](src/engine/write/checkpointing.rs) 已在 CheckpointCapacity 后拒绝新工作，已接受请求仍完成。review 的“此后持续接纳直至 Q 永久失败”不是必然链条。

准入门无法撤销已 accepted 工作。若这些工作使 revision/result 覆盖超过旧格式可表示上限，它们仍可进入 I，但在旧格式与容量限制不变时无法被后续 checkpoint 覆盖。表会持续拒绝新写；C 无法越过该边界，未覆盖区间的 WAL 无法回收。此时仅释放内存或 resume 不足以恢复进度，需要有效扩容或消除格式边界；不能把已覆盖且满足其他消费者条件的旧 WAL 也说成一律不可回收。

**临时修复。** 旧实现保留明确容量错误。将 revision/result 剩余量、待完成请求和 checkpoint headroom 纳入准入；不要只计算 `results.len()`，漏掉 schema-only 覆盖。为尚未分配 revision 的 accepted 工作预留覆盖额度，并与准入原子记账，避免并发超卖。启用 backlog 前先修复 W-01 的固定大额 pending charge，并验证默认阈值与 index/workspace 的关系。默认 high watermark 不能直接证明 live PK 或编码 workspace 安全；启用 backlog 也不等于消除旧格式上限。

**根治。** 执行 IR-P2/IR-P3 的有界目录、增量数据输出、累计删除集合、完整 manifest 和结果分段。per-object/per-batch 限制不再误作整张表生命周期限制；总容量仍有显式上界。WAL 仅按 confirmed installed C 和消费者 floor 回收。

**验收。** 在合法预算下超过旧 32,768 live rows、65,536 revisions，完成多次小增量 checkpoint、重启和原结果解析；小 delta 不读取/重写全部 base。只删除、schema-only、result-only 也能推进覆盖。报告 data、directory、selection、result 各自的写入字节。

[Stage 9 报告](tmp/stage9-performance.md) 的 5.68–8.26 倍、6,114,082,017 累计分配字节和 15.65–334.58 rows/s 与 review 引用一致。它们来自非默认配置、内存对象 adapter、每轮等待维护的短实验。累计分配不等于 RSS，维护循环吞吐不等于 Put-to-I 吞吐，不能外推成生产 S3 性能。此处没有重新运行 benchmark。

### W-04：结果历史从常驻内存改为有界持久化查找

**证据。** [RunStore](src/engine/write/runs.rs) 的 trim 只移除 runs，restore_results 将 base 全部结果重装。保留时间不受限，但实际内存受配置限制，并非能无限增长而不报错。

**修复。** 按 D05.4/IR-P3-04 引入持久化 operation/revision 根，只常驻 accepted 与未覆盖 `(C,I]` 原结果。安装时原子切换持久根和内存覆盖；并发 resolver 捕获旧根时持有自己的 lease。只有根交接完成后移除 covered 结果，不能在 uploaded 或 Unknown 时裁剪。

**验收。** 固定 live PK、持续覆盖写，当前结果内存不随全部历史线性增长；缓存全失后仍解析任意保留 operation；checkpoint 并发 resolver 不漏结果，远端错误不是 NotCommitted；原 observed C、status、affected_rows 不重算。真实冷读验收依赖 F5。

### W-05：Q 容量准入与按原因恢复

**实施状态（2026-10-18）。** F2a 的 W-03/W-05/W-06 已在当前格式上实施；覆盖准入、Q retained/workspace、typed 自动/显式恢复、独立 handoff 和旧 pins 的证据见 [F2a progress](tmp/index-refactor/evidence/f2a-progress.md) 与 [S3 验收](tmp/index-refactor/s3/ir-s3-progress.md)。新格式 survivors 增长移交 IR-P3-03，真实冷读取联合恢复移交 F4/F5。以下问题证据描述实施前基线。

**证据。** [index builder](src/engine/index/snapshot.rs) 从旧 `estimated_bytes` 开始计算 work；[fail](src/engine/write/indexing.rs) 将错误字符串封装为 ComponentFailed，没有正常在线清除路径。已运行的 index failure 测试证明失败后拒绝新 Put、已有 I 和结果保留，但注入的是构建失败，不是 review 的完整资源耗尽负载。

**修正触发条件。** RV-B 增加两条独立路径：一条在 CURRENT CAS 前延迟上传；另一条注入普通上传 I/O 失败，耗尽维护的 `retry_attempts=3`。后者的 failure 不是 CheckpointCapacity，也没有进入 blocked，因此现有容量健康门不会阻止新写。关闭可选 backlog 门并保证其他预算不先耗尽时，写入可继续，使 tail 增长直至 index 构建 ResourceExhausted。[维护重试](src/engine/write/maintenance.rs) 和 [容量健康门](src/engine/write/checkpointing.rs) 支持这条机制判断，完整故障链仍需复现。不能用 PublicationUnknown 继续接纳写入；不能忽略 CheckpointCapacity 已封闭准入。2–3 万行是依赖 schema 的估算，不是确定阈值。

**主要修复：准入预防。** 容量不变量是：只要准入接受了一个有效 revision，它及此前所有已 accepted 工作所需的 Q tail 状态和构建 workspace 就有额度保证。准入时尚未分配 revision 的请求也要按安全上界占用额度；已发布 tail、待构建区间、旧快照保留、并存新根和 scratch 必须进入相应账本。共享资源不能重复出售，checkpoint 尚未确认安装就不能提前计算其释放量。资源不足在接纳前拒绝或有界等待，而不是等 I 成功后由 Q 首次发现预算不足。该不变量保证容量，不承诺远端 I/O、损坏或服务故障不会阻止构建。

**账本拆分与计费位置。** 当前 `work = previous.estimated_bytes` 把已有状态与本轮构建开销放进同一预算。按第 3.1 节统一预留合同和 D08.2，拆为 retained-state 与 workspace 两个计费维度：前者覆盖 published locator/overlay、尚未发布的新节点和旧读者保留节点；后者覆盖单轮构建 scratch 和临时编码/解码缓冲。共享节点只计一次，新节点在分配前扣账；Q 发布只转移状态 lease，不能把长期状态随 scratch 一起退账。临时缓冲在实际最后一个消费者释放后归还，survivor rebase 另用 W-06 的 handoff 额度。workspace 可按有界 worker 复用，但必须保证已接受工作有完成容量，不能用重复预留或锁内等待制造死锁。

submit 时依据 schema、mutation 数及 key 编码膨胀上界预留 Q 状态和必要构建额度；prepare 完成 key 编码后，按实际 typed key 字节及最坏路径复制/selection 开销收紧预留。编码后的字节数不等于精确的未来 COW 成本，后者仍需安全上界。decide 是进入 WAL 前的最后校验点，在现有 [next.append 与 headroom 检查](src/engine/write/worker.rs) 附近复核单 revision 的 retained-state 增量与 workspace 可容纳性；失败时显式 finish，不选入 WAL group、不产生该请求的 WAL 记录。不可表示输入可以在此确定拒绝；有效且已预留的请求不得因并发超卖而在此晚拒绝，否则仍是预算模型缺陷。将“决定前拒绝”明确为 durable decision 之前，不要求尚未编码 key 时就知道精确成本。

**Q 恢复合同。** [D08.3](index-read-write-design.md#d08)、D03 和 tasks 的 IR-P2-04/IR-P4-04、V27a/V27b 已统一为本计划的目标合同：瞬时错误采用 W-12 共用分类与有界轮次、退避自动恢复；资源和能力错误按显式恢复条件处理。此同步仅完成文档，不表示代码已实现。Q 与维护不得另写互相冲突的分类。

Q 失败入口必须保留 typed source 和构建阶段，不能先字符串化为 ComponentFailed 再尝试分类。单轮瞬时重试耗尽后进入可诊断的等待重试状态，封闭新写准入，保留已 accepted 完成责任和旧 ReadView；由定时调度经有上限退避自动启动下一有界轮次，不依赖新 I 或人工请求。状态可扩展为 Running、WaitingRetry、Stopped、Closing；状态名是实现建议，自动/人工恢复边界是合同。显式 resume 可提前唤醒瞬时重试，但不能重置正在运行轮次的预算或创建第二个 owner。

恢复仍由每 history 唯一 Q owner 串行完成，检查 history、failure epoch、base/generation 和 publication pause；从当前已发布 Q 的下一完整 revision 捕获输入，不复用失败半成品、不跳过区间。同轮对象 I/O 固定对象身份；checkpoint 改变 base/epoch 后放弃 stale 私有结果，再按新快照重新捕获。不能越过 Unknown、DROP、Close 或另一 owner 的 pause，等待这些条件期间不得忙重试或消耗正常构建额度。

Q 的 ResourceExhausted 保留显式 resume：容量释放/配置验证后才能重试；有效预留仍不足视为模型缺陷。Unsupported 在能力就绪后显式 resume。Corruption、身份/coverage 错误和内部不变量失败停止自动重试，修复后 fenced recovery，不能仅清除错误在线 resume。维护层暂时 quota 竞争可按资源事件重调度，与 Q 已接受构建的预算缺陷不同；这个阶段差异写入 W-12 共用分类表。

**验收。** RV-B 验证低预算准入在耗尽前关闭，已 accepted 工作有 Q 完成额度；Q 瞬时读失败跨过单轮预算后，在 S3 恢复时无需 resume_indexing 即连续推进 Q。只有失败区间已成功处理、其他健康门和容量允许才重开写准入；已有 waiter 的失败不改写，覆盖目标的读取仍返回完整旧快照。RV-E 在 F5 的真实 absence lookup 下联合验证 Q/C 自动恢复，避免只测试 Q 健康的上传故障。ResourceExhausted/Unsupported/Corruption 独立验证显式恢复边界。单个 revision 不可容纳时，在 durable decision 前确定拒绝。

### W-06：给 survivor rebase 独立且足够的 handoff 预算

**证据。** [prepare](src/engine/write/publication.rs) 使用 `checkpoint.memory_bytes-base.bytes`，默认上界 16 MiB，而正常 Q 是 64 MiB。rebase 返回错误时调用 unpause，尚未发起 CURRENT CAS。具体“base 接近 16 MiB 且一直无法收敛”的配置要先验证能通过旧构建器的其他限制。

**修复。** 沿用 D09.2 的 Tail 上界 R 和独立 handoff，而不是将 rebase 挪入同一份已被旧 Q 占用的预算。配置保证旧状态、新 survivor、根引用和 scratch 可以共存。在暂停 Q 前取得额度；捕获后增长受 R 限制。CAS 前失败释放自己的 pause；CAS 后 Unknown 保留 prepared state。

**验收。** 控制上传 barrier，在合法旧 base 下增加 survivors，先证明旧预算失败，再验证新预算完成。检查 CAS 前没有权威变化，Q/I 不回退，旧快照有效。不能仅把 16 MiB 改成 64 MiB 而不扣除其他并存资源。

### W-07：prepared handoff 不因队列拥塞丢弃已接纳工作

**证据。** [worker::prepare](src/engine/write/worker.rs) 的 try_send 会在 queue full 时返回晚拒绝。默认 W-01 上界使 128 槽饱和难以出现；200 次提交也不保证都通过其他准入门。

**修复。** 与 W-01/W-02 同批实施。首选在接纳时为该表保留一份 prepared 容量，连同 Accepted lease 持有；若使用异步发送，则等待任务仍由全局 accepted 槽位和字节预算约束。不得持 CPU permit 或 gate 等待。Close 停止新准入后仍应允许已 accepted 工作完成 handoff 和提交。

**验收。** 可控低队列容量及足够字节预算下 hold fsync，确认超额请求在准入前拒绝或在已接纳 owner 内等待，不能 prepare 完才因队列满失败；取消观察和 Close 无死锁。

### W-08：保留排序合同，补充使用说明

**证据与处置。** [Put ingestion](docs/put-ingestion.md) 和 WriteTable 注释已明确 handoff order。已运行 `put_i_order_duplicates_pending_and_retention`，验证后准备请求可以先提交。这不是错误的 revision 排序。

在 API/示例说明跨请求因果顺序要等待前一 Put 成功，不需要等待 Q。保留同批 mutation 顺序、affected_rows 和 last mutation wins。暂不实现 handle FIFO；它会引入阻塞、失败序号和 handle clone 语义，须有具体产品需求才新增。

### W-09：明确表数容量，不顺带改成共享 WAL

**证据。** [history backend](src/engine/wal/history.rs)、[ReadLane](src/engine/wal/backend.rs)、[WalStore](src/engine/wal/store.rs)、[lifecycle slots](src/engine/lifecycle.rs) 确认独立实例和 32 槽。不能由此推出固定 workload 下 fsync 次数严格随表数线性增长。第 33 张表的外部错误还受 lifecycle/Catalog 映射影响，应测 API 而非假定错误字符串。

**修复。** 文档记录同时打开 histories 的可配置限制和资源成本；测试边界拒绝、恢复容量不足、DROP/Close 后槽位生命周期。用户的多字段 partition key 不等于“一分区一表”，不为此创建海量 WAL 实例。没有数百表需求和 measurements 前保留按 history backend。

### W-10：共享派生限制，不重复实例化默认值

SchemaLimits 类型本来就在 `common::config`；问题是多个消费者直接构造 default，没有来自活动 history 的统一格式限制。

**修复。** 在 P0 建立派生 limits，由 Catalog 编译、Put、KeyCodec、恢复、Q 和 checkpoint 共同消费。推导包含 Arrow offsets/validity/IPC metadata/padding、完整 cluster tuple、FileRef、pack 引用、separator、四 child 页面以及 result/schema 单条上界；只有控制元数据计算 JSON 开销。目录页只采用 Arrow IPC，数据和索引 payload 不得用 JSON 或 hex 包装。活动 history 持久化格式上限，重开预算不足报资源错误，不误报损坏。不为修复而给当前 WAL 任意改版。

**验收。** 正反向边界 fixture、Put 拒绝发生在 durable decision 前、重放一致，以及无隐藏 SchemaLimits::default 绕开派生限制。采用已有 IR-P0-03，不重复建立另一套计划。

<a id="w12"></a>
### W-12：维护活性、分阶段错误与统一重试合同

**实施状态（2026-10-18）。** W-12 与 S2 退出验收已完成；真实 S3 的 7 个持续上传/endpoint 故障场景通过，每轮成本已记录。Q 接线移交 S3 F2a / S4 IR-P2-04，生产退避取值移交生产启用 gate。证据：[W12 progress](tmp/write-path/w12-progress.md)、[S2 验收](tmp/index-refactor/s2/ir-s2-progress.md)。以下问题证据描述实施前基线。

**依赖与交付。** 这是当前 checkpoint/reclaim 的可用性修复，作为 F2b 独立于 F1 的预留重构，可先行或并行实施。共用分类、轮次调度、pre-CAS typed Unknown、配置/测试迁移及下述 fixture 是其交付。Q 容量依赖留在 W-05；CURRENT 自动恢复独立为 W-13。

**证据（L1）。** [maintenance](src/engine/write/maintenance.rs) 在达到 `retry_attempts` 后设置 `retry_exhausted`，后续维护 turn 在共同入口直接返回，checkpoint 和 reclaim 都受影响。该标志目前仅由显式 `request_maintenance()` 或成功 install 清除；定时器唤醒不清除它。[既有测试](src/engine/write/maintenance_tests.rs) `automatic_retry_budget_stops_and_explicit_request_can_resume` 明确覆盖这一策略，本次只阅读、未运行。`maintenance::failure` 向 health/await_checkpoint 暴露错误，但 write `check_available` 不检查它。因此瞬时故障跨过重试窗口后，即使 S3 已恢复，自动 checkpoint 仍可能持续停止。默认是 3 次尝试、1 秒间隔；实际耗尽时间还包括每次 I/O 和构建时间，不能固定宣称几秒必然触发。

旧路径下 C 停滞可能继续引出 tail 耗尽；仅修复容量准入后，表则可能在预算耗尽后一直拒绝写入。因此 F2 必须同时恢复维护活性，不能只保证背压正确：

1. 对下表明确分类为瞬时的故障，维护 owner 在一轮有界逻辑重试结束后保留失败状态与待完成目标，由调度器安排下一轮。使用有上限的指数退避和抖动；每轮尝试次数和总时长有界，跨轮调度遵守下述做法 A。`retry_attempts` 不再表示此类故障的永久终态。重试配置由 `common::config` 管理；不叠加独立无限 transport 重试。
2. 调度不能依赖新 Put 或显式 `request_maintenance()`；容量门关闭时仍保留维护完成资源。等待退避时不持 worker/CPU permit、锁或无用临时缓冲，Close/DROP 可停止未来轮次并完成已有 owner 的收尾。checkpoint 与 reclaim 分别记录失败、计数和下次时间，避免共享耗尽标志或 reclaim 优先级永久阻塞 checkpoint；不得绕过 WAL 已确认的 fail-stop 状态。
3. health 保留最近错误、失败阶段、尝试次数、下次重试和当前进度；排入下一轮不等于恢复成功。相关阶段成功后才清除活动错误，保留累计诊断。已经向 waiter 返回的错误不改写；后续 waiter 可观察恢复后的 C。成功 install 后重新计算容量和 high/low watermarks，在其他健康门允许时自动恢复写准入，无需人工清错。
4. Corruption、身份或覆盖范围不一致保留终态，修复后走 fenced recovery；不能当成普通瞬时错误重试。CheckpointCapacity 保留容量保护，需有效扩容或格式修复。PublicationUnknown 仍按原 publication 身份解析；未经 install 或确认 fence 不得清门。未确认原发布未提交前不得换身份重新发布；确认未提交后按既有协议完成本地收尾并开始新尝试，不等待远端对象删除。固定对象 I/O 重试保持 object identity 与 bytes。

**重试合同冲突与决策：采用做法 A。** [AGENTS.md](AGENTS.md) 要求“Bound attempts and total duration”。无限延长同一逻辑重试会违反这一要求；采用以下明确划分，不修改 AGENTS.md，也不通过重置计数延长同一轮：

- 一轮是一次有界逻辑重试，由对应的单一 Q 或维护 owner 持有轮次 ID、固定目标/对象身份、最大尝试数和绝对截止时间。底层 transport、publication 解析和本地操作共享剩余预算，不能各自获得完整新窗口。
- 本轮耗尽后记录完成状态、错误与消耗。跨轮是维护调度的活性；下一轮必须经过退避、生命周期和资源检查。只有上一轮已确认未发布、实际工作已结束且本地资源收尾责任已交接，才允许用新的 publication 身份重新构建；远端孤儿记录和删除不构成推进门。若已发布，继续原身份的安装/恢复，不能当成未发布重建。
- PublicationUnknown 的解析也分为有界轮次。每轮结束仍未知时，保留原 publication、对象和 prepared state 的所有权，维持健康门；F2 新增调度器驱动的有界解析与受限自动 fence，具体条件见下文。这不是已有自动行为。只有权威解析确认未发布并满足 fencing 条件，才能结束原发布并开始新构建。
- 截止时间到达后不再启动新尝试。对已开始的 blocking/I/O 工作，取消等待不等于停止执行；owner 必须收尾或交给受跟踪的收尾 owner，继续持有 lease，期间不得重叠启动替代轮次。F2 验证可用的 I/O 超时和本地协作取消边界，不把超时返回宣称为底层工作已被强制终止。

<a id="retry-classification"></a>
**Q 与维护共用错误分类表（F0/F2 实施合同）。** Q、checkpoint、reclaim 使用同一个分类定义/函数；分类同时看结构化原因、失败阶段和是否可能产生副作用，不按字符串猜测。调度状态与 owner 各自独立，不要求合并执行器。以下“终态”指停止该项自动重试并暴露原因；只有触及服务/WAL fail-stop 合同时才扩展为服务终态。

| 错误或来源 | 分类与自动动作 | 恢复与证据要求 |
| --- | --- | --- |
| `EngineError::Object(ObjectError::Transient)`；已确认的对象读超时 | 瞬时，进入有界轮次与跨轮退避 | 保持 pinned object identity；覆盖连接中断、限流和暂时服务不可用等已识别原因 |
| artifact / remote manifest 的 typed OutcomeUnknown，且能证明该 publication 从未发起 CURRENT CAS | 对象写入仍未知，但 checkpoint 确定未发布；归为可恢复瞬时维护失败 | 完成本轮本地收尾、记录可能残留对象后，可退避并以新 publication 重建；不等待远端 GC，不改成当前 publication 已提交或普通 Put OutcomeUnknown |
| CURRENT CAS 写超时/OutcomeUnknown，或无法证明 CAS 从未发起 | `PublicationUnknown`，保留 block；走自动有界解析及受限 fence | 只读到旧 CURRENT 不能证明未发布；保持 pending/prepared state，确认 install 或 fence 排除原 CAS 后才清除此门 |
| 其他对象写超时/`ObjectError::OutcomeUnknown`，阶段或权威副作用不明 | 结果未知，不套用 pre-CAS 瞬时规则 | 保留类型与诊断，按所属协议解析；未知阶段不能成为自动新建 publication 的依据 |
| `UnknownCause::Deadline` | Put 观察超时，不是维护错误类别 | 当前没有独立 `EngineError::Deadline`；不得触发重新 Put 或 checkpoint 重试。新增维护超时需保留操作阶段与副作用状态 |
| `ObjectError::PreconditionFailed` / `Conflict`，或 engine `Conflict` | 协议分支，不默认重试 | 校验已存在对象的身份和 bytes，或按 CURRENT 冲突协议解析；不符合协议的身份/覆盖冲突进入终态 |
| 对象 `NotFound` | 按读取目的处理，不默认视为瞬时 | 探测缺失按原协议处理；权威引用的必需对象缺失按损坏处理，不能变为空结果或无限重试 |
| `Authorization` / `Configuration` / `InvalidInput` / `Unsupported` | 终态，等待配置、能力或输入修复 | 常见 S3 权限、bucket 不存在、无效路径等不得落入通用 Transient |
| `Corruption`，身份或覆盖范围不一致 | 终态 | 修复后 fenced recovery，不自动清门 |
| 本地构建或对象层 `ResourceExhausted` | 条件等待或容量终态，不统一当作瞬时 I/O | 维护明确为暂时 quota/permit 竞争时等待释放事件；Q 构建 ResourceExhausted 显式 resume，已预留有效输入仍不足按预算缺陷处理。静态工作集/格式上限及不明原因进入容量终态 |
| `CheckpointCapacity` | 容量终态，保持写准入保护 | 有效扩容或格式修复后重检；时间流逝不构成恢复依据 |
| `ComponentFailed`，含 spawn_blocking join/panic 与通用注入故障 | 默认终态，保留现有服务 fail-stop 语义 | 不能仅因测试注入就标为瞬时；瞬时测试必须注入明确分类的原因 |
| reclaim `MaintenanceAdmission::Busy` | 容量等待，不是失败尝试 | 重新调度，不能消耗故障重试次数或阻塞 checkpoint 公平推进 |
| reclaim `WalError` | 默认终态；仅明确证明可安全重试的 pre-mutation 暂时错误进入瞬时轮次 | `Failed`、恢复失败、损坏、身份/revision 错误禁止自动重试；`Closed` 停止。`Io`/`Backend` 不能整类设为瞬时，必须保留 source、操作阶段及 store 健康状态；不确定副作用走 WAL 既有恢复合同 |
| 本地磁盘 I/O | 默认终态；白名单中的 `Interrupted`/`WouldBlock` 等且操作可安全续做或重做时才是瞬时 | 磁盘满、权限、路径配置错误等待修复；设备故障或完整性风险停止并恢复。部分写入/清理失败保留本地产物和额度，不能假定无副作用 |
| `Closed` / `Dropped` / `DropPending` | 生命周期停止 | 不自动重开；已接受工作按既有完成合同收尾 |
| 未归类、新增变体或已丢失 source 的错误 | 默认终态并在 health 标为未分类 | 记录来源、阶段和匹配类别；加入分类规则与测试后才允许自动重试 |

[对象错误](src/object_store/mod.rs) 经 [EngineError::Object](src/engine/api/error.rs) 保留类型，但 [S3 adapter](src/object_store/s3.rs) 当前对其余读错误兜底为 Transient、写错误兜底为 OutcomeUnknown。F2 必须审计这一映射，显式覆盖常见网络、限流、服务端故障、鉴权和配置错误，并对真正无法识别的原因保守处理；不能把下层宽泛兜底误当成完整白名单。当前 [checkpoint 本地 I/O 映射](src/engine/checkpoint/mod.rs)、[WAL maintenance 映射](src/engine/write/maintenance.rs) 和 [publication::remote_error](src/engine/write/publication.rs) 的兜底都会把部分 typed source 转为 ComponentFailed 字符串。实现分类前先保留 typed source 和操作阶段，不把现有字符串重新解析为类型。

**F2 阻断项：真实 S3 pre-CAS 上传故障。** 已确认的链路是：S3 写网络/5xx/限流等兜底错误 → `ObjectError::OutcomeUnknown` → [immutable IfAbsent 上传](src/catalog/persistence.rs) 回读失败且解析预算耗尽 → `CatalogError::OutcomeUnknown` → `remote_error` 兜底的 `ComponentFailed { component: "checkpoint publication" }`。按此前默认终态分类，RV-B 的自动恢复验收无法通过；不能只在 fake store 注入 Transient 来验证修复。

F2 调整 remote_error 的调用与结果合同，保留 typed OutcomeUnknown，并附带 Artifact、RemoteManifest、CurrentCas 阶段、history/publication 身份及对象 key；维护 owner 另持有 CAS 是否可能已发起的可信状态。状态必须在可能 dispatch CAS 前记录，不能仅凭当前 phase、缺少回执或 pending 是否存在推断。该 publication 在本 live history 的唯一 owner 下从未发起 CURRENT CAS，且不存在其他可继续发起它的工作时，CURRENT 权威确定未改变；即使 artifact 或 manifest 的 PUT 延迟成功，也只能留下非权威对象。此结论不适用于阶段不明的重启现场或已经进入 CAS 的 publication。

**F2 孤儿处理边界：只记录和暴露。** 确认 pre-CAS 后，按做法 A 结束旧轮次，完成本地资源收尾并以新 publication ID 重建。当前对象 adapter 未提供 list/delete；[checkpoint 设计](docs/checkpoint-design.md) 将远端 GC 单列，[publication 验证范围](docs/checkpoint-publication.md) 也未包含远端 GC。F2 不新增远端删除、不要求崩溃可恢复的孤儿账本，不设置阻塞 checkpoint 的孤儿债务上限。告警只提供运维信息，不暂停新轮次或关闭写准入；已有内存、WAL、工作集和 publication 健康门仍按各自合同生效。

对正常结束的 pre-CAS 失败轮次，记录 history/publication ID、独占对象 key/prefix、已尝试对象及其字节上界、写入结果是否未知，并通过有界 health 详情、结构化日志和聚合指标暴露。指标不以 publication ID 或 key 作高基数 label；长期历史不无限保存在进程内。统计表达“可能残留量”，不声称对象一定存在或已删除；对象级重试不能把同一 immutable key 的大小重复累计成多个对象。记录失败、日志丢失或有界详情淘汰应可观测，但不成为新的 checkpoint 进度门。

这些记录是诊断和未来 GC 的候选线索，不是权威删除清单，也不承诺崩溃后完整。进程可能在 PUT 发出后、轮次记录之前退出；F2 不为消除这一窗口增加写前持久化意图或新的提交屏障。完成轮次的记录完整性与跨崩溃对象发现是不同验收。成功 checkpoint 替换留下的旧对象与失败轮次残留统一交给 F4 远端 GC，不能只对 pre-CAS 残留加容量硬门。两类对象的相对增长量需实测，不能因通常首个 PUT 就失败而宣称固定比例。

**F2 配置与测试迁移。** 在 [CheckpointConfig](src/common/config/kivo_config.rs) 中将 `retry_attempts` 的注释、配置文档和诊断统一为“单轮最大尝试次数”；同步检查默认值、序列化和 `1..=128` 边界测试。语义改变不要求随意改变数值范围，首轮保留默认 3 和合法区间，修改校验说明以明确是单轮上限。新增轮次时长、退避上限及其派生关系由 `common::config` 管理，验证正值、初始间隔不超过上限、退避计算不溢出；截止时间优先，可能未用完次数就结束本轮。

改写 `automatic_retry_budget_stops_and_explicit_request_can_resume`，它对旧终态的断言失效属于有意策略变更，不当作回归，也不简单删除。该测试当前占满 resident quota，应拆分为 quota 释放后按条件恢复、明确瞬时错误跨轮自动恢复、终态错误不自动恢复。另测显式请求立即唤醒可恢复维护：可提前结束退避，但不得增加正在执行轮次的预算、清除 Unknown/终态或绕过容量门。保持既有合并请求与进度语义，并同步配置注释、文档及边界测试。

**F2b fixture 交付：后端执行前的持续故障窗口。** [现有 proxy](test/e2e/support/proxy.rs) 的 PUT 故障主要丢弃或 hold 已执行的响应；`HideCommittedPut` 还持续在转发前返回 CURRENT GET 的 503，所以并非所有模式都是单次故障。但它不能覆盖一个窗口内同时阻断 PUT/GET，也不能 hold 尚未送往后端的原始 CAS。扩展 fixture 是 W-12/W-13 的交付物，不能把当前能力描述成 RV-B 已具备。

- 增加有明确起止时间、可由 barrier 提前释放的故障窗口。HTTP 级选择器支持测试独占 prefix、指定表的全部对象或精确 CURRENT，方法覆盖 PUT/GET（需要时 HEAD）；匹配请求在连接上游前返回可选 5xx/429 或断开连接，不转发到后端。非匹配请求仍通过。
- 真正的连接拒绝在 TCP accept 之前发生，无法按 HTTP path 筛选。使用该测试独占 endpoint 的可暂停 listener/网络 fixture，或专用 S3 实例停服再恢复；不能把 accept 后 close/reset 冒充 connection refused。HTTP path 选择性故障与 endpoint 级连接故障分别测试。
- 增加原始 CURRENT PUT 的 pre-dispatch hold/release，可延迟特定旧请求，同时允许后续 GET 与 fence PUT 通过。保留现有后端执行后丢响应模式，分别构造原 CAS 先提交、fence 先提交和 fence 响应丢失。
- 暴露命中/转发计数和阶段 barrier，证明窗口内被拒绝请求没有到达后端，且 immutable 的确认 GET 确实失败。使用单调时间控制窗口，用事件/计数等待达到故障点，避免固定 sleep 猜测；所有连接、线程和 barrier 有界，Close/测试结束可清理。

[S3 e2e 测试](test/e2e/s3_catalog.rs) 用扩展 fixture 经过真实 classify → immutable → remote_error。窗口持续到单轮与跨轮调度均被覆盖，再恢复服务；单次注入 Transient 只作分类单测。fixture 先完成自测并纳入 RV-B 的依赖，S3 transport 保持 `max_retries: 0`。

**F2 每轮成本决策：按全量重建计费和设定退避。** 当前 driving 失败会调用 `discard_local_checkpoint`，随后重新捕获输入并构建，旧 W-11 路径可能每轮全量重写。F2 暂不增加跨轮 LocalReady 复用协议；仅在已确认未发布且完成本地资源收尾后开始新构建，不等待远端删除。每个构建/发布轮次至多启动一次完整构建；构建失败结束本轮，不能在同一轮内重新捕获较新输入。产物就绪后，单轮内允许的对象 I/O 重试保持原 identity/bytes，并受本轮次数和时间预算约束；不能据此把跨轮重建成本计成零。

将每轮 build 次数、CPU 时间、workspace 峰值、本地读写/清理字节、临时文件保留量和远端传输计入 RV-B。按第 1.3 节目标 profile 的部署预算设置有上限的退避：依据每轮完整构建、对象重试和清理的总成本限制长期重建频率，并结合恢复延迟目标选择上限；抖动不能使实际最短间隔低于已核准的成本边界。不宣称当前 1 秒适合大表，也不填写未经测量的通用上限。每轮成本测量报告和可配置的正确性退避参数是 F2 退出条件；按目标 profile 确定的生产取值和默认值属于索引任务清单的生产启用 gate。若无法同时满足成本与恢复时限，再单独评审跨轮产物复用，不能静默切换实现。

<a id="w13"></a>
### W-13：CURRENT 自动解析与受限 fence

**实施状态（2026-10-18）。** 已完成；自动解析、受限 fence、跨轮身份保留及 owner/lifecycle 边界已验收，真实 CURRENT 竞争矩阵与全部 8 项 S3 测试通过。证据：[W13 progress](tmp/write-path/w13-progress.md)、[S2 验收](tmp/index-refactor/s2/ir-s2-progress.md)。以下问题证据描述实施前基线。

**依赖与交付。** F2c 消费 W-12 的 typed 分类、有界轮次及 fixture，可与 W-12 按接口并行准备；不依赖 F1、Q 新格式或远端 GC。完成顺序允许 F2b/F2c 早于 F1/F2a。

**证据与决策。** 允许在线自动解析与受限自动 fence。 当前只有 `resume_publication` 和 `recover_publication` 显式入口；[维护调度](src/engine/write/maintenance.rs) 遇到 pending/blocked 会返回，不会自动调用它们。F2 要在普通 checkpoint/reclaim 分支之前增加专用 pending-resolution 调度，不能被写准入门、原 retry_exhausted 或 reclaim 优先级挡住。复用同一个 publication owner 和生命周期检查；自动调度与显式 API 合并到同一轮，不并发 resolve/fence，不建立第二个 owner。

每轮先做非 fenced 解析。现有 resolve 可以使用原条件和 bytes 重试 CAS，也可通过读回确认提交；它不能从旧 CURRENT 推导未提交。若确认 pending proposal 已提交且安装所有权仍有效，install 原 prepared state。若 S3 已可读、CURRENT 完整校验后仍指向原 parent，则允许在线自动执行与 `recover_publication` 相同的条件 fence。允许范围不是任意“CURRENT 不等于 pending”：指向既非原 parent、也非精确 pending proposal 的权威状态，或存在 history/coverage/安装所有权冲突时，停止自动恢复并要求数据库恢复。

fence 使用刚读到的对象 version 作为 `IfVersion` 条件，保留其权威 pointer，只更换 fence token。原 CAS 若先成功，fence 的旧 version 条件失败，重新读取后确认并 install 原 proposal；fence 若先成功，原 CAS 的旧 version 必须失效。只有确认 fence 生效才可把原 publication 标为未提交，更新本地 head、释放它持有的 pause/block，并调度新 checkpoint。成功排除原 CAS 是结构化的恢复结果，不能把当前 `fenced` 返回的通用 Conflict 字符串当作终态或依赖字符串识别。

fence 自身响应丢失时保留其 attempted identity、条件和 bytes，按原 pending 的恢复协议继续有界确认；不因读到旧值就清门，也不抹掉原 CAS 的不确定性。非 fenced 解析与 fence 共用本轮剩余次数/绝对截止时间；若预算不足则下轮继续，不在二者之间重置窗口。调度必须避免每轮把预算全部耗在对旧 CURRENT 的无效重复上，以保证 fence 最终获得执行机会。只有 install 或确认 fence 后可清 PublicationUnknown；写准入仍须重检容量、Q 健康及 Close/DROP 等其他门。fence 排除原 CAS 不推进 C，容量仍满时需新 checkpoint 成功安装后才可重新接纳写入。

这明确扩大 `recover_publication` 从显式 live-history 恢复入口到同一 live history 的受控维护用途。F2 同步其 API 注释、[publication 合同](docs/checkpoint-publication.md) 和调度说明；不扩大为非空 base 的通用启动恢复，不绕过服务 fail-stop，不改业务 Put 的重试语义。

## 4. Index 设计修复与选型办法

### I-01：先验证随机 PK 成本，拒绝不完整的 append-only 唯一性方案

**确认的风险。** COW 目录的 leaf rewrite 与 base absence lookup 对随机 PK 有真实成本，即使不开放 get-by-PK 也存在。查询扫描不做逐行 winner merge，不等于写侧不需要 winner 解析。

复算 review 的假设：`L=50000, k=32000`，期望不同叶页数为 `L*(1-(1-1/L)^k)=23635.55`，每页按 256 KiB 计为 **5.7704 GiB**。这是满页且均匀访问的假设，不包含 split/internal pages，也未扣除缓存。目标格式已选 Arrow IPC，offsets、validity、IPC metadata/padding、DataFileRef、pack/footer 和页填充率尚无实际编码样本，130 B/entry 不是验证结果。移除 hex 不意味着整页容量或实际写块数固定改善一倍。64 MiB/256 KiB=256 只是在按编码字节计缓存的理想数量；解码页缓存可能更少。Q microbatch 比整个 checkpoint 小，实际 miss 还受重复访问和淘汰影响。

**v3 新建议的正确性问题。** 例如 PK=A 已进入 C，Tail 已清空；再 Put A，仅检查 Tail 会通过。若直接追加并跳过 overlay，同一快照可能产生两个 A，或者无法兑现“重复时拒绝”。事后抽检发现它不能撤销已经成功的 Put，更不能作为唯一性证明。不能把普通重复输入当成 Corruption 来掩盖缺失的校验。

**决策。** 保留已有 upsert，不引入 append-only 作为默认修复。新增写模式只能独立立项，并区分：

- unique insert：承诺重复拒绝，仍需要覆盖历史和并发 pending 的精确检查；改变前台远端依赖或异步结果语义必须另行设计。
- append with engine-assigned immutable row identity：系统保证不复用内部身份，可避开业务 key 去重；业务 key 允许重复，不再是原 upsert PK 语义。
- 可验证的分区内单调 key 等约束：需定义高水位、迟到事件、重试和恢复；不能只依赖调用方声明或抽检。

后三种均不是本次已授权编码范围。仅把“用户实际写入没有重复”的现有 upsert workload 纳入测量，不给它未经证明的零 lookup 快路径。

**修复计划。** F3 在最终持久化格式冻结前验证当前 B+tree 的实际页大小、填充率、缓存和批量更新。参数至少包含 1,000 万 PK、资源允许时 1 亿的放大验证，delta 1/1K/32K，均匀随机、时间有序、热点覆盖、唯一插入，以及长 key/多文件 FileRef 分布。

基础树按 [D05.2.1](index-read-write-design.md#d0521-bbolt-树算法的六处适配) 借鉴 bbolt 的算法与边界处理，redb 只参考 Rust 写法；不做逐行源码移植，不照搬上游核心抽象或对象结构。Kivo 自行按既有合同设计模块、ownership 和必要接口，复用 Arrow IPC 页 codec；C/Q/I、typed PK winner、manifest/CURRENT、Unknown/fence、资源及 reader-pin 协议仍由 Kivo 负责。IR-P0-04 固定参考 commit、许可信息、差异和维护责任；实际复用代码片段时另记范围。IR-P2-01/05/06/07 分别实现 codec、预取调度、同步树构建和 pack 写出。F3 用这些参数化组件测量页大小、普通/右边界 fillPercent 和 pack 上限，不混用另一套树边界规则。沿用结构时，只调整这三类每 history 记录的参数；history 启用后不得静默更换。缓存和过滤器对照属于实验，若新增持久化字段或更换结构，必须先修订设计及 P2/P3 任务，不能当普通参数调优落地。

成本实验比较页面目标大小、内部页缓存、批量路径合并、encoded/decoded 缓存账本及 bounded negative filter；这些对照不自动授权改变已定义持久化格式。过滤器只证明 negative，positive 必须精确查；更新过滤器本身也要计入 COW 和内存成本。

优先验证存放在内部页、覆盖对应 child 子树的过滤器。checkpoint 已经需要 COW 重写变更叶页的祖先路径，过滤器可随这些内部页一起写入，不应机械计成每次另写一条对象路径。额外成本主要包括过滤器字节、缓存占用和构建 CPU；还需测量页面填充率下降、分裂及摘要重建的成本，不能假定维护完全免费。过滤器与所属 root/page 一致发布，覆盖所有需要精确解析的目录条目；negative 不得有 false negative，positive 继续精确查，缺少可选过滤器时回退精确查。

F3/RV-D 固定数据分布、delta、总缓存预算和冷暖条件，对比三组：无过滤器、内部页过滤器、仅全局过滤器。记录过滤器大小和实际误判率；全局过滤器的更新、重建、持久化与恢复成本也纳入预算。重点测量不重复的唯一插入流，报告 absence lookup 的 GET/字节与 I→Q 延迟，以及 checkpoint 写放大。由第 1.3 节目标 profile 判断延迟能否接受，不将唯一插入假设转换成 append-only 语义。

若测量仍不满足第 1.3 节目标 profile 的预算，再评审 LSM 对照。LSM 可以保持“数据扫描不合并版本”，但目录 lookup 仍需跨 run 解析 stamp/tombstone，直接改变 D05.3 的“无 version-run 链”条款。必须同步限定 run fan-in、compaction debt、读取预算及恢复覆盖，并重新制定 P2/P3 计划后才能实施，不能按 review 声称原合同完全不受影响。

**退出条件。** 给出每 delta 的 GET/PUT 次数、目录读写字节、I→Q、C 进度、CPU/RSS/lease、峰值和长期维护债务；用第 1.3 节目标 profile 的预算明确选择结构。在没有数值预算前只报告成本曲线，不宣布“性能通过”或“必须换 LSM”。

### I-02：operation 索引保持精确，减少无谓随机分布

**证据。** [fresh_id](src/common/identity/mod.rs) 使用 UUIDv4，Put 在接纳后、revision 分配前取得 ID。原结果需要按任意已返回 ID 精确解析。仅有 revision 目录不能凭未知 revision 的 operation ID 定位结果。

**修复。** 由独立任务 IR-P2-08 实现 operation ID generator，使用时间有序并具备唯一性的 ID；不能修改所有 publication/history 使用的全局 fresh_id。处理时钟回拨、同时间生成、重启和碰撞，保持对既有 opaque ID 的精确解析。运行期生成顺序单调，重启后不复用 ID，不承诺跨重启严格排序。固定回拨、同刻并发、序列耗尽、实例重启及碰撞策略并测试；IR-P3-02 依赖该任务，持久化与恢复不得重新生成原 ID。ID 顺序不充当 revision 顺序，也不承诺与 prepare 完成顺序相同。

时间有序通常改善局部性，但长时间停留的 accepted 请求会晚落盘，仍有乱序写；因此保留精确 COW 目录能力。若收益不足，与 I-01 共用 LSM 对照，不再创造一套无界旁路索引。

**验收。** 固定 live PK、长期多操作历史；迟完成 prepare、时钟回拨、重启与 result-only 覆盖；冷 lookup 一次失败不变成 NotCommitted。测量实际 touched leaves。`min(k,L)` 只是量级近似，不是“高频必重写整个目录”的证明。

### I-03：明确 W/B 完成与可运行交付的分界

**确认。** 当前 D01、D14、P6 已明确真实 reader 不在 W/B 范围，并警告不能宣称生产可用。reader 未就绪会阻塞新格式的冷查、恢复和维护；新 PK 的 absence 查询同样可能触发，不限于覆盖旧 PK。D16 的 Put 无远端 lookup 可以独立检查，不能将全部 W 结构性验收都归为无法验证。

**修复。** 保持既有 W/B/R 范围，增加独立 F5“最小可运行读集成”里程碑；新格式生产切换以它为 gate。F4 可用 fake 验证写协议，但 fake 不进入生产 composition，也不能据此删除全部可运行路径或声称替代完成。旧格式与新格式使用独立目录，过渡不是混合格式、迁移或隐藏回退。

F5 的具体交付建议：

1. pinned control-object GET、hash/格式/domain 校验、page source、批量 PK lookup、FileState/selection 与结果目录读取。
2. 必要根和 coverage 的恢复消费端真实适配，完整失败传播。
3. compaction 所需的固定文件 batch stream，保留原 ordinal/stamp、C 删除集合和 leases。
4. 元数据可用整对象 GET 加有界缓存；写穿本地缓存只能加速，缓存清空或重启必须能从权威重建。
5. 数据文件可先采用有界整对象读取，但必须单独证明 256 MiB 编码文件的下载缓冲、解码工作集和 batch ownership。现有 restore 整文件不是自动满足流式预算；不满足时需缩小明确配置或完成必要的分段 reader。

不把 SQL、通用缓存框架或完整 Range 优化作为最小元数据 reader 前置。F5 是独立后续范围提案，不伪装成既有 B 骨架任务已经允许的实现。

**验收。** 真实 adapter 下连续两次 checkpoint、更新/新插入、缓存清空后的 restart/result resolution、compaction 和错误注入。任一依赖失败不能推进 Q/C 或授权回收。

### I-04：按分析维度说明布局取舍，暂不增加额外索引

**核查。** 非前缀过滤可能裁剪较弱成立，但“全部文件覆盖全部 key”“读取整个时间窗口全部字节”需要特定分布；列投影、文件/布局统计和 Bloom 仍可能减少读取。默认 sort-first 仅在 sort 首字段是时间时才是时间优先，不能从字段名称推断。

**修复。** F0 明确复合 partition key 与 cluster_by 的关系。推荐示例包含 `(event_date, tenant_id)`、`(tenant_id, event_date)` 和无时间 `(tenant_id, category)`，由高频过滤前缀选择顺序。首轮使用显式 cluster_by 表达主要分析维度；若仍提供省略默认值，必须说明其 sort-first 推导与适用条件，不将它包装成所有表的最优分区布局。

逻辑 partition key 不代表文件物理隔离。需要按分区拆文件时，应另行定义高基数/小文件上限。当前 partition 字段必须是 PK 子集，见 [TableDef 校验](src/common/schema/mod.rs)；不能为推荐时间维度而默默把时间加入业务身份、改变 upsert。用户提供的派生时间列与自动桶表达式也需区分。

**验收。** 带时间过滤、仅 key 过滤、两者都带，以及无过滤 GROUP BY key，报告候选文件/行、读取列和字节。保持非时间复合 partition 的测试。timeline 只验证结果/排序和成本边界；不将时间桶、Z-order 或额外排序副本设成首轮 gate。文件 Bloom 在所有文件都含 key 时不能提供排除收益。

### I-05：Q 远端读取的自动恢复与准入合同

**目标合同。** D08.3 和任务验收矩阵已按 W-05 同步为有界轮次加退避自动恢复；代码实施及真实故障验收仍待完成。Q 使用 W-12 的共用分类表；ResourceExhausted、Unsupported 和损坏按各自显式恢复条件处理，不另开无限积压模式。

**修复。** D03、API health 和运维说明明确 Put 不同步等待 S3，但后续准入受 Q 健康影响。显示失败原因、轮次、下次重试、失败区间和 Q/C 进度；S3 恢复后无需人工 resume，处理完成失败区间且其他门允许时自动开放。人工响应不是瞬时错误恢复的默认前提。

**验收。** F2 验证调度和分类，F4/F5 在真实随机 PK absence lookup 下验证整个故障窗口：Q 与 checkpoint 同时受阻后自动连续恢复，旧 Q/原结果保留、waiter 失败不改写，Unknown/pause 不被越过。单测 Q 健康的上传失败不能替代此项。

### I-06：用成本证据控制复杂度，不先削弱边界

**Selection。** 256 MiB 是压缩文件大小，不能单独推导物理行数和删除向量的可接受解码上限。整体向量可以有界，但需另有 rows/file 上限和最坏编码证明。保留现有 All/None/Paged 与逐页表示；小文件自然只需少量页。比较 whole-vector 与 paged 的写放大、GET 和元数据成本后才考虑改格式。

**完整性。** 暂保留整对象及分块 SHA-256。CRC32C/xxh3 不是同等碰撞性质的替换；“不是对抗性威胁”也不自动证明端到端可靠性目标足够。先测 hash CPU 占比；若确需替换，定义 algorithm ID、差错检测目标、fixture 与版本策略，不能只凭已有依赖改变校验。

**上传。** 新设计已明确首轮临时文件编码加独立 256 MiB 整对象上传预算。先完成 IR-P1-04 的无重复整对象复制和取消/重试测试。multipart 若后续采用，必须保持 create-only 条件、完成未知结果解析、固定 key/bytes、part 清理和 lease，不是只替换一个上传调用。

**复杂度。** 复用共同页面编码与有界 writer 机制，但保留各目录的键、coverage 和 authority 合同。完整 manifest、原结果交接、rebase 和 GC pin 不能为了减少模块数量而省略。F3 的每项复杂度都有独立失败模型和成本测量。

### I-07：统一同批重复 PK 规则

修订 runtime §10 及相关示例：允许重复 PK，WAL 保留顺序，最后 mutation 决定 live 状态，原 affected_rows 保留。不要带入 Go reference 的旧拒绝规则。已运行的 write tests 覆盖现有 Rust 行为；文档修订后复用同一回归测试。

## 5. Runtime 与产品文档计划

### R-01：先对齐协议，避免以调度选型重写业务语义

**确认。** runtime 草案的线性一致 get/CAS、ShardSeq 业务序号、共享 WAL、同步索引成功点、重复 PK 拒绝和跨 shard 发布协议，与当前设计存在冲突或超出范围。ShardSeq 若仅作为内部调度计数，本身不违反每表 revision；冲突在于用它替换业务 revision/coverage。单一 WAL 可以提供批次的原子恢复，但不自动提供多个内存 shard 的原子可见性。

**修复。** 将 runtime 草案标为未采用的候选，重写 §3–§5、§10–§14、迁移/恢复和接口草图，不能只改 §10–§12。保持每表 sequencer 和按 history WAL，批次记录有完整 mutation；Put 在全部 I 发布后完成，Q 独立后台推进。暂不新增 CAS、跨表事务、共享 WAL 或运行时迁移。

若 F6 再做表内 PK 分片，应先实现以下协议再比较 runtime：

1. 全表 revision 分配、schema/result-only/no-op 覆盖由统一 owner 负责。
2. 一个 revision 的所有 shard 工作都有预留容量；无 mutation 的 shard 也能证明它已处理该前缀，不能让 min 水位永久停滞。
3. I 是完整批次 ingestion 的发布；Q 是同一 T 的不可变 root vector，加 schema/base/generation/overlay 原子切换。
4. shard 可以私有构建到更大 T，但当前 ReadView 不能混入超过全表 Q 的 root。
5. checkpoint/rebase、原结果、Unknown、Close 和恢复都按表级前缀协调。

反例：A shard 已把 revision 11 的旧行屏蔽，B shard 只到 10；即使 `min=10`，若读 A 的最新 root，也已经泄漏 11 的可见性变化。因此不能只用 min 数值搭配每 shard 最新视图。可以使用整轮 microbatch 原子发布 root vector，或保留精确前缀版本；两种都要有界。

集中持久决定可以避免通用分布式 2PC，但“预校验后绝不会失败”不能成立为故障模型。I/O、取消观察、worker 退出和恢复仍需明确 owner 与 fail-stop 责任。先不把多 group WAL pipeline 与上述改动捆绑实施；pipeline 另需验证乱序 receipt、sync coverage 和前缀发布。

### R-02、R-03：保留 Tokio 基线，按瓶颈决定后续实验

当前仓库固定 Tokio 1.53.2、Vortex 0.88.0、object_store 0.13.1；DataFusion 尚未引入。查阅到的 Tokio 官方文档为 1.53.3，说明普通文件 I/O 使用 blocking pool，建议批量操作；这里仅作为机制背景，不作为锁定版本兼容性验证。这支持减少无谓交接，不证明 Compio 必定无收益。[Tokio 文件 I/O](https://docs.rs/tokio/latest/tokio/fs/index.html)

Compio 官方同时列出 IOCP、io_uring、polling 后端；Darwin 没有 io_uring 不等于 Compio 无法运行。[Compio 官方仓库](https://github.com/compio-rs/compio)

**决策。** 首轮继续使用现有 multi-thread Tokio、每表业务 owner 和有界 CPU/I/O 工作。既不迁移 Compio，也不将每核 current_thread 作为索引重构前置。分析执行器、spill 和缓存以后可能增加本地 I/O，当前不能证明“只有 WAL 和临时文件”“CPU 绝大部分已在 DataFusion”的运行时占比。

**F6 可选验证。** 先通过 CPU/分配/锁/队列及 I/O profile 定位。分别比较现有 owner、multi-thread actor 分片、相同协议下的 TPC；如果 I/O 调度确为瓶颈，再增加 Compio 对照。保持相同总 CPU、辅助线程、durability、批次、冷暖状态和预算。记录吞吐、P95/P99、I→Q/C、拒绝率和维护债务，不预设固定收益。

测试包括 batch 1/8/64/4096、均匀/热点 key、单热表/多表，及未来分析并发。get-by-PK 不设未经用户要求的微秒级 SLA。仅调度实验不能声称验证生产分析性能。

### D-01：统一产品定位与文档适用范围

**AGENTS.md 部分已完成。** [AGENTS.md](AGENTS.md) 第 13–17 行已按第 1.1 节修订：分析定位，围绕 key/partition key 过滤、分组与聚合，用户指定复合 partition key，推荐时间但不强制；timeline 保留为支持场景。它也已明确 insert-heavy 不意味着 append-only，内部精确 PK 解析仍服务于 upsert。

**F0 剩余工作。** 对齐 index D01/D04/D16、runtime workload、tasks 验收矩阵及相关历史文档的适用范围。保留历史测量原来的 workload，不将旧数字重命名为新分析负载证据。

review v3 对分析优先的修订正确，但还需保留用户明确的“复合 partition key、推荐时间但非强制”。不要把时间过滤写成所有表必须遵循的前提，也不要从“主要插入”推导允许违反 upsert。

D-01 标为部分完成，不能因 AGENTS.md 已更新就关闭 F0。产品定位已经确定，剩余工作是文档同步。

## 6. 执行顺序与完成 gate

本计划的 F0–F6 是 review 修复阶段，不替代已有 IR-P0–IR-P6 编号。

| 阶段 | 工作与依赖 | 产物及退出条件 |
| --- | --- | --- |
| F0 合同与目标环境 | D-01 部分完成；index/runtime/tasks、W-05/I-05 的 D08.3 自动恢复、共用分类、I-07/R-01 及 limits | 同步合同与第 1.3 节目标 profile；目标数值待用户补齐，机制工作可先行，性能 gate 不虚报完成 |
| F1 统一资源管线 | W-01/W-02/W-07；承载 W-03/W-05/W-06 的扩展维度 | 第 3.1 节多维 Accepted lease、全有或全无准入、获取依赖图、转交与拒绝维度；RV-A 守恒/公平/无死锁/Close 通过 |
| F2a Q 容量与旧格式保护 | W-05/W-06/W-03；依赖 F1；Q 瞬时调度消费 W-12 共用合同 | Q retained-state/workspace 维度、覆盖 headroom、独立 handoff，资源/能力/损坏恢复边界；RV-B 容量与 Q 调度验证 |
| F2b 维护活性 | W-12；只依赖 F0 对应重试合同，不依赖 F1，可先行或并行 | typed 错误、共用分类、有界轮次、持续故障 fixture、配置/旧测试迁移；真实 pre-CAS 自动恢复，孤儿仅诊断；参数成本按目标 profile 验收 |
| F2c CURRENT 自动恢复 | W-13；依赖 F2b 的分类/调度/fixture 接口，不依赖 F1，可与 F2b 交错实施 | 自动解析/受限 fence，结构化恢复结果和 API 文档；RV-B CAS 竞争与无人工恢复通过 |
| F3 目录成本验证 | I-01/I-02/I-06；索引任务清单 S5，依赖 S4 的参数化组件与 Q；目标 profile 未确认时按“未被排除即保留”规则给出结构结论 | 实际页样本、三组过滤器、成本曲线与结构 ADR；最终性能判断引用已填目标 profile，属于生产启用 gate || F4 新写侧实现 | IR-P0–P4/P6 中写侧工作，W-03/W-04/W-10/W-11；受 F3 结构选择影响；统一远端 GC 单列子任务 | 增量数据/目录/结果、Q/rebase/recovery 消费端、资源和 GC 协议；统一处理旧 checkpoint 与失败残留，受控 reader 验收明确标注 |
| F5 最小真实读集成与可运行验收 | I-03 独立后续范围；可按固定接口与 F4 交错推进 | 冷页/结果/恢复及 compaction 输入可运行；真实 adapter 下多轮 checkpoint 和重启。此阶段前不声明新格式可生产替代 |
| F6 持续性能与可选 runtime 实验 | I-04、R-02/R-03 和 W-09 扩展；依赖可运行基线、目标 profile 及瓶颈证据 | 引用目标 profile 的持续负载报告；是否引入分片/TPC/Compio 单独决策，未定目标不宣布通过 |

F1–F3 已排入[索引任务清单](index-read-write-tasks.md)的阶段序列：S2 为 F2b（W-12）→ F2c（W-13）；S3 为 F1 → F2a → IR-P1-03 → IR-P1-04；S5 为 F3。S2 排在 S3 前，原因是 F2a 的 Q 瞬时恢复消费 W-12 的共用分类。

I-01/F3 的结构结论是 S5 的退出条件、S6（含 IR-P3-02）的前置条件；S1/S4 先以测试参数准备正确性原型。目标 profile 已确认时按其预算判断结构；未确认时只判断当前 B+tree 是否被正确性问题或明显失控的成本排除，未被排除即保留，不宣称性能通过。保留结构时，每 history 的页字节上限、fillPercent 和 pack 上限作为配置进入代码，生产定值属于生产启用 gate；改结构则先重订 P2/P3。目录成本必须在最终格式冻结前验证；无需为了等待完整 SQL 实现阻塞 F1/F2。真正的查询执行仍单独按 read path 范围实施，F5 的最小写依赖 reader 不能冒充 SQL 已完成。

F2 是并列工作包的集合，不是必须等 F1 完成才开始的单一阶段。W-12/W-13 可先修当前真实 S3 上的活性问题；F1 → F2a 是容量路径，F0 重试合同 → F2b → F2c 是恢复路径。统一分类定义不意味着 Q、checkpoint、reclaim 共享一个重试计数器。

W-05 的 Q 自动恢复、W-12 的重试与错误分类、W-13 的 CURRENT fence 边界须在各包开工前落实到 F0 对应文档。当前 live-history 恢复与 fixture 在 F2 验证；远端 absence lookup 的联合 Q/C 场景在 F4/F5 接入真实 reader 后验收，不能反过来让 F2 等待新格式。F4 的格式/资源实现消费 F1/F2a 合同，F5 可运行交付必须包含全部恢复验收。目标 profile 未定只阻止相应性能 gate 关闭，不阻止正确性修复。远端 GC 不作为 F2 或 checkpoint 继续推进的前置条件。

**F4 统一远端 GC 子任务（IR-P4-03 / D10.4）。** 将 pre-CAS 失败残留、fence 后确认未发布的产物和被成功 checkpoint 替换的旧对象统一处理。publication 的唯一 prefix 用于发现候选对象，不单独证明可删除；以对象枚举及从 CURRENT、完整 manifest、活跃发布/Unknown、读者 pin 等保护根出发的引用扫描为准。引用证明与删除必须处理并发发布、读者进入/退出及延迟 PUT，支持后续扫描发现崩溃或首次扫描之后出现的对象；缺少记录不能推导为不存在。可选账本只加速候选发现，不代替引用证明，不要求 F2 提供无遗漏历史。

该子任务负责 adapter 的 list/delete 能力、引用与保护根协议、GC 调度和故障恢复验收。测试覆盖 PUT 已发出但诊断尚未记录时崩溃、成功 checkpoint 的旧对象、Unknown、共享文件和长期读者 pin，证明不误删且能在安全条件满足后回收。GC 实现和增长率测量完成后，再决定是否需要统一远端容量门及其阈值；不能只限制失败残留，或让尚未实现的清理器成为恢复 checkpoint 的条件。

每项实现先做独立模型/故障测试，再运行相关 build、test 和 clippy。对新格式还要保留 V01–V29 的写侧、读边界和未来查询三类验收。新增修复用例映射：

| 用例组 | 涉及问题 | 必测内容 |
| --- | --- | --- |
| RV-A | W-01/W-02/W-07 | 多维全有或全无、部分失败回滚、守恒和获取图无环；默认并发、三表 WAL 公平、prepared 满、WAL outcome、Close 不误 fail-stop、取消与 lease 转交 |
| RV-B | W-03/W-05/W-06/W-12/W-13 | 按 F2a/b/c 分开验收容量、维护活性和 CURRENT 恢复；持续/pre-dispatch fixture、Q 自动重试、孤儿诊断、fence 竞争与旧 pins |
| RV-C | W-04/W-11/I-02 | 固定 live PK 长结果历史、目录更新、原结果交接、冷重启和 observed C |
| RV-D | I-01 | 随机/有序/热点、唯一插入/覆盖、缓存冷暖；无过滤器/内部页/仅全局三组成本；无 false negative，跨 checkpoint 重复 PK 不漏屏蔽 |
| RV-E | I-03/I-05/W-05/W-12 | 真实冷页/absence lookup、空缓存恢复；Q 与 checkpoint 故障后联合自动恢复，分类一致且保留旧视图 |
| RV-F | I-04/D-01 | 复合分区、含时间/无时间、GROUP BY 与过滤分开测量 |
| RV-G | R-01/I-07 | 批内重复、跨 shard 延迟/no-op/schema revision、同前缀 root vector，恢复无半批 |

<a id="rv-b"></a>
RV-B 第 3、5、7 条也是新格式 IR-P3-03 的验收要求，必须复用真实 adapter/扩展 fixture；受控构建输入与真实新格式冷读取验收分别记录。

RV-B 必须分别保留旧行为复现和修复后的断言，不能用一次成功 resume 代替容量证明：

1. W-03/F2a：在旧 revision/result 上限附近 hold accepted 请求，再触发 CheckpointCapacity。验证新请求被拒绝，但此前 accepted 请求仍可到 I；若覆盖已超可表示上限，在格式和容量不变时后续 checkpoint 无法覆盖该区间，表持续写阻断，未覆盖 WAL 不得回收。
2. W-03/F2a：修复后同时提交多个临界请求，包含 schema-only revision。验证准入原子预留剩余覆盖容量；接纳总量不超界，超额请求在接纳前拒绝，已接纳前缀可被 checkpoint 覆盖。
3. W-12/F2b 使用扩展后的持续故障 fixture，分别在 artifact 与 remote manifest 上传阶段、CURRENT CAS 从未发起时使网络/5xx/限流和确认 GET 持续失败，跨过单轮及维护调度窗口。实际经过 S3 classify → immutable → remote_error；fake Transient 只作单测，不替代 e2e。断言 typed Unknown 与阶段保留、publication 确定未发布，未误入 ComponentFailed 终态或 PublicationUnknown 门。S3 恢复后，无人工 maintenance 请求、无新 Put 唤醒，C 自动推进；此核心验收可在 F1 之前、以现有可表示容量完成。完成轮次的孤儿诊断字段完整且不重复计费，不发出远端删除、不依赖 GC 或告警状态。F2a 完成后另加容量联合场景：保持 Q 健康并持续写到准入关闭，恢复 S3 后 C 推进、容量释放并自动重开准入。旧 tail 耗尽复现及上传延迟 barrier 单独保留，不作为 F2b 先行修复必须等待 F1 的理由。
4. W-05/W-06/F2a：独立验证异常恢复与 handoff：CAS 前 handoff 失败不改变权威、不回退 Q/I；Unknown 和旧 ReadView pins 保持其资源所有权。满足恢复条件后 resume 连续推进，原 waiter 的错误不被改写，不能通过提前释放 pin 或未安装 checkpoint 的额度使测试通过。
5. W-12/W-13/F2b/F2c：使用确定性时钟与按分类表的逐类故障注入验证每轮次数/绝对截止时间、跨轮退避上限和无忙重试；新轮次不延长旧轮次，只有确认未发布才允许新 publication，Unknown 解析每轮有界且保持原身份。验证未分类错误默认终态、常见 S3 瞬时错误能恢复、typed source 不丢失；安全可重试的 reclaim 故障不会永久阻塞 checkpoint，恢复后回收到合法边界。Corruption/身份/覆盖错误不自动重试，Close 结束未来轮次，超时不提前释放仍在执行的工作。health 在退避期间继续暴露错误，原 waiter 结果不改写。同时测量每轮完整构建次数、CPU、workspace、本地 I/O/清理、临时文件与上传成本，包含清理失败及持续故障；用实测成本验证退避参数、长期资源占用和 S3 恢复延迟。同步验证配置边界、quota 条件恢复和显式请求提前唤醒，不保留旧测试对瞬时故障永久停机的断言。
6. W-05/F2a：分别核对 retained-state/workspace 峰值与 lease 生命周期：submit 安全预留、key 编码后收紧、decide 最终检查，后者拒绝的请求没有 WAL 记录。包含长 key、重复 PK、旧读者 pin 和并存私有新根，验证长期状态不随 scratch 释放、共享节点不重复计费，已预留的有效输入不因并发超卖而晚拒绝。
7. W-13/F2c：用扩展 fixture 的 pre-dispatch hold 与持续故障窗口覆盖真实 adapter 的 CURRENT CAS，验证 PublicationUnknown 关闭准入、保留 prepared state 和原结果。S3 恢复后，不调用 `resume_publication`、`recover_publication` 或 `request_maintenance()`，自动调度最终确认 install，或确认 fence 排除旧 CAS 后完成新 checkpoint，C 前进且写准入自动开放。分别控制原 CAS 先落地、fence 先落地、原 CAS 延迟到 fence 之后、fence 成功响应丢失及跨轮确认；断言晚到旧 CAS 不能覆盖新权威、无重复 owner、Q/I/C 不回退。非原 parent/非 pending 的 CURRENT、Close/DROP、丢失安装所有权时不得自动 fence；旧 CURRENT 单次读取不得被当成未提交证明。显式恢复与自动恢复并发时合并处理，每轮预算不因切换 resolve/fence 而重置。

8. W-05/F2a 用可控 Q 构建 I/O 错误验证自动调度，不要求先实现真实 reader；瞬时失败耗尽单轮后保留进度与旧根，定时恢复，不需新 I 或人工 resume。F4/F5 的 RV-E 再用真实随机 PK absence lookup 和持续 GET/PUT 故障窗口，使 Q 与 checkpoint 同时受阻；恢复后两者按各自 owner 连续推进、准入自动开放。与 W-13 组合时 publication pause/Unknown 必须先合法解除，不能相互等待而永久停滞；两侧采用同一错误分类，Q ResourceExhausted/Unsupported 保留显式恢复，损坏不得自动清错。联合目标时限引用第 1.3 节 profile。

## 7. 当前验证状态

review v3 的 22 个原始 ID 均已核对；W-12/W-13 是本计划新增拆分项，合计 24 个跟踪 ID。D-01 的 AGENTS.md 部分已完成；其余实现与新验收未完成。D08.3、fixture 扩展和目标环境说明仍是待交付项，不能描述为当前能力。

已有测试证据为初次核查时执行的 11 passed、0 failed、1 ignored；它们证明既有行为，不证明本计划的修复。命令、证明范围、静态核查和修订过程见 [核查进度](tmp/design-review-validation-progress.md)。本次文档整理未重跑测试；代码、fixture、review 原文和其他设计文件保持原样。

自动恢复、容量保证、真实 S3 故障和性能 gate 只有在对应验收产生证据后才能关闭。目标数值缺失时标为待定，不能把机制检查或原型曲线作为性能通过结论。
