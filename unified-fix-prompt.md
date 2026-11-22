# 交接 prompt：统一修复 golden 发现的问题

把本文全部交给新的 session。

---

## golden 的目标

golden 通过模拟真实 workload，验证 KivoDB 的设计和功能在核心读写流程中是否满足对用户的承诺。测试通过公开 API 执行写入、更新、删除和查询，覆盖索引滞后、checkpoint、compaction、重启与崩溃恢复。每个用例都要说明用户执行了什么操作、实际覆盖了哪条路径，以及什么结果符合契约。

参考模型按已提交的写入计算预期状态。并发查询可以读到契约允许的不同 revision。测试检查每次查询的完整结果和结束状态。内部观测用于确认路径覆盖和定位失败。一次证据完整的违约就足以记录缺陷；组件级定向测试负责稳定触发缺陷并验证修复。修复完成后，还应通过触发问题的用户操作验证结果。

## golden 报告失败后的处理顺序

1. 先核实产生该失败的测试用例。检查实际提交的输入、API 或 SQL、可见性、参考模型和断言。用独立预期或简单对照核实有疑问的环节。若发现测试缺陷，保留原报告，修正 golden 后重新判断原问题。
2. 判据可信后，按产品契约判断用户可见的结果。若行为符合契约，说明依据，并核对 workload 的配置或成功预期；若契约未定义，明确需要决定的语义。报告中的一次 FAIL 可以确定本轮 workload 失败，但产品缺陷归属需要这一步。
3. 若实际行为违反已确定的契约，直接推进对应组件的修复。用定向用例记录修复前的失败，再从原用户路径验证修复后的完整结果。版本归因只在需要回答“此版本是否引入退化”时取证。

## 架构判断与分工

现有行为以对应版本的源码为准。接手者从实际入口追到负责决策的组件，用测试和运行报告核实执行结果。设计文档用于理解设计意图和历史取舍。用户确认的目标和仓库工程契约约束后续决定。若实现偏离目标，记录触发条件、用户可见后果和证据，分别说明当前行为与目标行为。

接手者提交证据和有理由的首选方案。负责交接的 session 核对方案与整体架构，作出任务范围内的技术决定，并把结论写入下一轮 prompt。涉及产品范围或既有契约变更时，向用户提交明确的建议及其影响，按已有授权推进。

## 本次交接入口

当前分支为 `docs/readme-product`。本次交接基于提交 `996593e` 及当前工作区的 Delete、同步 Update 和自动安装观测改动。接手时核对 git status，包括未跟踪的 src/engine/write/install_window.rs。历史修复前基线为 `bd705a8`。

阶段 1 的历史完整 workload 已判失败：60 份报告中 6 份 PASS、54 份 FAIL；L2 的 42 项维护覆盖中 22 项 COVERAGE-MISSED。T-1～T-4 和 N2 专项通过。现行 §3.2 下阶段 1 仍待判定。最新验收表及证据从进度文件第 385 行起，条款草案从第 407 行起。原始报告和专项结果继续有效。

本次架构评审采纳草案对执行、覆盖、版本归属的区分。R01 保留普通查询必须成功的 workload 断言。产品继续按既有硬额度准入；默认配置对特定数据和未索引增量的额外容量承诺尚未确立。有关该场景容量的诊断归 N3 跟踪，R01 的具体根因保持未定。自动 compaction 按对外完成结果及规定观察窗口内的维护进度验收。内部尝试错误保留为诊断证据；一旦调用失败、必测进度缺失或存在已约定的禁止状态，分别按相应断言处理。产品不新增每次内部尝试成功、额外重试期限或等待上限的承诺。

K1、K2 已通过两表 L1 专项。12 份报告全部通过。原 600 次失败查询和 120 次失败写入全部通过。逐项配对见 `tmp/unified-fix/stage-4/k2/matrix.log`。

N4、N5 专项通过。七条原 SQL 各实际通过 120/120，to_char 通过 120/120。旧 checkpoint 与 WAL 的历史极值经新版恢复、再发布和重开后可读。B3 修复前，六份 readings L1 均为 FAIL。剩余 14 次是七个普通写入位置在两个 profile 上各被拒一次。原报告的同位置也有相同维度的拒绝。明细见 `tmp/unified-fix/stage-4/readings/matrix.log`。

K5 已收口。六份 static_cols 报告全部 PASS，每份覆盖 12/12、BLOCKED=0。B3 的 Put、Delete 已通过定向验收。最新 readings 为 2 PASS、4 FAIL，原 14 次拒绝中 10 次转为成功、4 次 Update 仍被拒绝；在改变后的提交前缀上，另有 6 次 Put 被拒绝。阶段 1 仍待判定。

E1 的原版受控反例已成立。同 history 和跨 history 的首次 checkpoint 发布均在 compaction 持有唯一槽位时失败。L3 的 base/17 恢复专项已通过，14 个崩溃点全部命中，56 个 F18 原失败全部通过。N7 另案。L2 的 seed 101 确有编码槽位耗尽，307 次普通写入均通过；seed 17 的 81 次拒绝发生在本 history 的 Q retained 准入。历史持有者及两组现象之间的因果关系仍无证据。

E1 已获批准、完成实现并通过专项验收。关闭编码排队的反向对照恢复原失败。200 个竞争进程全部通过，三轮自然 L2 均无编码槽位拒绝，每轮只有 1/14 份报告通过。阶段 3 未通过，阶段 1 仍待判定。三轮共 11 次 close 超时。seed 17 的独立诊断捕获了一条 N6 等待环；其他超时的逐次持有者仍未知。

N6 已证实的等待环通过修复验收。发布使用已预留的 handoff workspace。原 ticket 安装成功，C=1、Q=I=2，旧视图和新视图均正确。N6 修复后、C2 实施前的 L2 中， 14 份报告均完成最终和续写查询，8 次关闭均成功，只有 1/14 份报告全过。阶段 3 未通过，阶段 1 待判定。424 次普通写入均因 Q retained 被拒，13 份报告各缺两项 compaction 覆盖。明细见 `tmp/unified-fix/stage-3/n6/l2-1/`。

C2 的自动调度已获批准并通过定向验收。真实选择、同 C 安装和后续 checkpoint 推进均已验证。C2 当轮完整 L2 为 1/14 PASS。14 份报告全部完成 checkpoint 推进和 compaction 检查；12 份未采样到文件数下降。419 次普通写入均被 Q retained 拒绝。阶段 3 未通过，阶段 1 待判定。原报告在 `tmp/unified-fix/stage-3/c2/l2-1/`。

### 下一轮任务（L2 观测边界、双表额度和可承载的正确性用例）

在当前工作区连续完成下面三块。先读 AGENTS.md、.agents/engineering-contracts.md 和本节涉及的源码。先核对 `tmp/unified-fix/stage-3/update-and-install/` 下的 `l2-1/audit.log`、`current-capacity.log`、`windows.tsv`、`put-final.log` 及 `install.log`。上轮定向 Update、自动合并和旧视图释放实验已经完成。正式 L2 首轮为 0/14。348 次普通写入被拒，单 history 253 次，全局 95 次。按拟议的安装判据重算也只有 3/14 全过。阶段 3 未通过，阶段 1 待判定。正式 §9 的替换仍需产品确认。

1. **校准维护观测的窗口。** 从 src/golden/continuous.rs、src/engine/write/install_window.rs 和实际计数器所有者核对三项计数的起止。当前 checkpoint 比较以 0 为起点，compaction.checks 取累计值且在关闭安装窗口后读取。用公开写入建立窗口前已有推进或检查的反例，确认能否误计。若成立，修正测试侧窗口基线和结束读数。覆盖窗口内无进展、一次和两次推进、窗口内外检查；保持运行中的安装观测有界。对现有报告列出能由样本证明的进展和无法追溯的边界。沿用原 §9 的下降要求，继续并列报告真实重写与净减。对六份零安装报告，先查已有候选、选择和窗口证据；证据不足时，只选一份做能区分无候选、未调度和选中后尚未安装的定向对照。只有在候选和调度条件均已证实且出现违约时才修产品。

2. **查清双表写入时两维额度的来源。** 两份单表 control 的普通写入都成功。新出现的 95 次全局拒绝都在双表运行。按完整输入各选一个全局和单 history 拒绝，优先取同输入有成功对照者。先查生产 index_revision_cost、实际创建索引版本的组件、checkpoint 安装及读视图释放路径。把拒绝时的申请、两表各自持有、在途预留、当前及旧代际用同一份账本配平。对共享身份去重。区分额度模型计费和实际分配。沿用上轮探针，用真实写入和视图在同一前缀做保留／释放或先后顺序对照，记录拒绝后的状态、最后持有者及释放后同一操作的结果。控制租约如有使用，单列金额；历史时序未知就保留未知。若发现重复扣费、漏释放或可证明的过宽上界，先建立失败对照，再修复所有者并走公开读写验证。若账本正确，给出受控前缀首次失败的容量边界、峰值组成与持有期。改变硬上限、持久树计费模型或同步准入语义须另行提交设计依据。

3. **用同一公开工作流验证容量内的正确性和超额拒绝。** 选用上一步可重建的双表写入前缀。复用 golden 的真实操作、参考模型、原资源上限及自动维护。先构造一组有证据能承载的并发写入，按两表逐笔验收回执、affected_rows、连续 revision、完整查询和正常关闭。再只改变已定位的一项持有条件，跨过同一额度边界。验证明确的资源错误、失败请求无可见效果、释放资源后同一输入可提交且只生效一次。将两组作为定向结果。按原配置逐份列出正式 L2 的失败及覆盖缺项。若证据指向普通写入的容量承诺与 workload 不匹配，在进度文件提出可执行条款，列出适用配置、压力条件、预期结果和保留的原压力场景；产品确认前保持正式判据。任何一个样本的缺口只适用于其当时的提交前缀。

每块把触发条件、源码入口、对照、结果、分类和清理写入 tmp/unified-fix-progress.md，新证据放在 tmp/unified-fix/stage-3/window-and-capacity/。按仓库规范执行受影响的定向及工程检查。只改观测或新建定向用例时，用定向证据验收。若完成可影响正式结果的生产修复，按原配置、原窗口、原门槛运行一轮完整 L2；首轮全过才继续同版本后两轮。保留旧报告、当前工作区和各专项证据。

### 备选产品诊断：两版受控定向对照

第 278 行起的最小观测方案已评审。若另行启动产品诊断，先做同输入、同外部事件顺序的定向对照。四次 continuous_writers 自然运行不列入本轮。此前用户限定只读分析。以下实验仅在用户明确授权“两版受控定向对照及必要的测试诊断和构建”后执行。

1. 使用隔离的 `bd705a8` 与 `bb36b94` 源码副本，把相同的测试诊断施加于两版。保留当前分支、原报告和 golden 判定。先记录两个提交和测试诊断差异。只构建定向实验所需目标，执行对应的仓库代码检查。测试诊断不改变生产资源策略、SQL、配置上限或资源持有期。
2. 告警 2 先做空池对照。使用 seed 17 的 ledger/shredded、原 R01 SQL、相同的有序提交前缀和相同 Q/I。优先从当前报告的成功写入日志取得顺序，用原生成器还原类型化批次，核对操作、字段类型、行内容、提交结果与读取状态。报告只给出 Q=54、I∈[128,130]；将可重建的候选 I 分别标记，不把某一值假定为历史事实。保持配置和查询入口一致，记录本次准入的实例数、最低额度、增量额度、上限、实际分支和返回结果；仅在需要区分多个查询或重捕获时按现有 QueryId 关联。若无法重建可比的输入，标明缺口。若有证据表明等待可能改变结论，复用现有释放/重捕获屏障，只增做能区分该解释的一组对照。
3. 告警 12、18 分别核对 base 和 shredded。每对使用同一逻辑输入、checkpoint 边界及维护配置。复用可暂停的构建读取器，让 ledger 的真实构建持有 workspace，在锁外放行 telemetry 的真实选择；另从相同起点令 ledger 先归还再放行选择。记录实际借用、拒绝、归还和选择结果。使用测试作用域及必要的有界事件标识配对；能由屏障确认的事件无需在通用资源池或 golden 报告中增加永久追踪。保留原有租约和调度语义。受控顺序只验证该持有者假设，尤其不能据此指定历史第二组的持有者。
4. 在进度文件追加“两版受控定向对照结果”。逐项给出输入、固定条件、实际观测、两版差异和证据路径。区分“基线可复现同一机制”“当前版本改变同条件下的结果”“发生频率是否变化”“能否对应历史失败”。稳定的版本差异要定位到实际分支；对不具备归属证据的项继续记待判定。记录实际检查、退出码和清理结果，保留可复核的诊断差异与报告。到阶段 1 判定为止。

## 1 任务契约

### 1.1 基线

- 修复前的代码基线为 `bd705a8`（“Add golden workload end-to-end correctness tests”）。当前工作版本见“本次交接入口”。
- 未跟踪的文件：`golden-workload-test-design.md`、`untrack_docs/`。不要修改它们，设计文档的例外见 1.4 节。

开始前运行 `git rev-parse --short HEAD` 和 `git status --short`，并把输出写进进度文件。续做时核对进度文件中已有的源码改动和后续用户决定。若 HEAD 或工作区变化导致基线无法确认，记录差异。

### 1.2 任务

- 第 4 节列出阶段 0 到阶段 6 的总体计划。续做时从“本次交接入口”指定的阶段开始。
- **正确性问题必须解决。** "解决"是指找到根因并修复，并且有一个测试证明它：没有修复时这个测试失败，有修复时通过。
- **golden 自身的问题先解决**（阶段 1），因为 golden 是判定后续修复的标准。

### 1.3 输出

- 修复代码和新增的测试。
- 进度文件 `tmp/unified-fix-progress.md`。
- 每个阶段的 golden 报告和日志，放在 `tmp/unified-fix/stage-<N>/`。
- 最终报告：写在进度文件末尾，并在回复中给出。

### 1.4 范围

- 可以修改 `src/` 和 `src/golden/`。
- 阶段 4 的 N4 可以修改 `Cargo.toml` 和 `Cargo.lock`，用户已经授权打开 DataFusion 的 feature。
- 设计文档 `golden-workload-test-design.md` 只能更新两处：§13.2 的"状态"列，以及阶段 4 的 N5 要求改动的 §4.5 时间戳边界值。其他设计文档（`docs/`）不要修改。
- 第三方依赖的源码只读。包括 DataFusion、Arrow、Vortex 及其传递依赖。

### 1.5 限制

- 不要提交，也不要 push，除非用户要求。
- 一个问题的修复需要改变设计或契约时，先停下来，向用户提出方案和证据，得到同意以后再实现。第 4 节列出了已知的停止点。
- 一个阶段的验收不通过时，不要进入下一个阶段。记录测得的结果、已经尝试的方法和下一步，然后向用户报告。

## 2 必须遵守的规则

- 写或改 Rust 代码之前，加载项目 skill `kivodb-rust-style`。改 `src/` 之前，读 `.agents/engineering-contracts.md`。
- 遵守 `AGENTS.md` 和 `CLAUDE.md`：
  - 进度文件写明任务契约。
  - 每个阶段先跑基线。
  - 每个阶段结束时更新进度文件。
- **不允许修改 golden 的判定来让测试通过。** 只有阶段 1 可以修改 golden，并且只能修 §13.2 列出的测试缺陷 T-1 到 T-4。之后的阶段中，如果你认为 golden 的判定有错，停下来向用户报告，不要自行修改。
- 每个修复都要有反向检查：去掉修复，对应的测试必须失败；再恢复修复。
- 每个 `.rs` 文件不超过约 1000 行。
- 不要把失败变成空结果、默认值或者成功。每种结果都必须能区分（见 `AGENTS.md` 的工程原则）。
- 完成后删除构建产物和临时文件，保留日志和报告，并在进度文件中记录清理结果。

## 3 通用的验收方法

### 3.1 golden 的运行

```sh
KIVODB_GOLDEN_RESULT_DIR=$PWD/tmp/unified-fix/stage-<N>/run-<k> cargo test --locked --lib golden::
```

- 一次完整运行约 10 分钟，生成 60 份报告。
- 单个表可以只跑对应的测试，例如 `golden::stages::staged_readings`。
- `KIVODB_GOLDEN_SEED=<seed>` 可以只跑一个种子，用于调试。阶段的验收必须跑全部 3 个种子。

### 3.2 跨版本比较与阶段判定

每轮保留原始报告、退出码和全部 FAIL。单次运行按设计 §2 判定。跨版本比较使用指定基线、同名报告和独立的输出目录。记录源码、入口、profile、seed、配置和并发条件。固定 seed 只固定输入生成规则。

1. L1/L3 按报告、阶段、可见性、操作身份和完整 SQL 配对。原 PASS 变差、原检查消失或未经批准的 SQL 替换均阻塞验收。已批准的等价替换逐条注明。已有 FAIL 的错误类别改变时，单独审查。解释超出本阶段目标的改善。
2. L2 按操作或查询身份记录计划次数（如有）、实际执行数、失败数、失败类别和覆盖状态。两侧都应执行的固定检查缺失时记为覆盖缺失。基线没有执行的检查记为“基线无观测”。并发循环的执行次数可变。每条区间查询仍须匹配窗口内某个完整 revision。
3. 单轮失败数增加、错误类别变化和维护覆盖变化触发调查。给每个差异记录证据和判定：已确认退化、既有问题、覆盖变化或待判定。覆盖变化仍须列出实际失败。调查重大差异时固定运行入口和配置，用受控复现或同条件前后对照区分代码影响与调度影响。保留每轮结果。
4. 阶段通过需要完成专项验收、必测覆盖、可比项零已确认退化，并处理所有影响本阶段的重大待判定项。已有基线缺口可按原任务编号跟踪，须说明归属依据。缺少证据时阶段记为待判定。阶段 3 和阶段 6 的绝对正确性条件仍单独执行。
5. 使用 `tmp/unified-fix/compare.py` 生成差异。工具结果与人工归因分别保存。工具产生告警时，验收者须给出原报告和可复查依据。不得挑选有利轮次替换指定基线。

### 3.3 每个阶段结束时必须运行

```sh
cargo build --locked
cargo fmt --check
cargo clippy --locked --all-targets -- -D warnings
cargo test --locked          # golden 以外的测试必须全部通过
make e2e                     # 阶段 1 不改生产代码，可以不跑；其他阶段都要跑
```

## 4 阶段

每个阶段写明：要做的事、已经核实的代码事实、验收标准。证据来自 `tmp/golden-workload-test/round2/final/` 和 `tmp/golden-acceptance/` 中的报告。

### 阶段 0：基线

- 按 1.1 节确认工作区。
- 完整运行一次 golden，报告放在 `tmp/unified-fix/stage-0/run-1/`。
- 写对比脚本（3.2 节），用这次运行和 `tmp/golden-acceptance/run-1/` 对比。

**验收：**
1. 生成 60 份报告，其中 6 份 PASS。
2. 除了 `L1-readings-*`（它的差异来自 N2）以外，所有 L1 和 L3 报告的 summary 都与 `tmp/golden-acceptance/run-1/` 逐字相同。

### 阶段 1：golden 的测试缺陷（只改 `src/golden/`）

| 编号 | 问题 | 要做的事 |
| --- | --- | --- |
| T-1 | F14 对 Binary 调用 `octet_length`，DataFusion 在规划时拒绝 | 改用当前 DataFusion 支持的、能对 Binary 求字节长度的写法。先在参考模型的 `SessionContext` 中确认这种写法可用 |
| T-2 | E04 依赖数据中的最大值，有的阶段数据中没有最大值，所以不溢出 | 用固定的字面值构造整数溢出，不依赖表中的数据 |
| T-3 | F11 使用了 `sign`，DataFusion 中这个函数叫 `signum` | 改用 `signum` |
| T-4 | `dyn_types` 用客户端的 `json_to_variant` 构造 JSON 小数，把客户端编码器的行为当作 KivoDB 的行为（§13.2 K3） | 直接构造 Variant decimal（Decimal4、Decimal8、Decimal16）写入，检查类型和值的往返（§4.6）。删除 `known-gap=K3` 标记 |

另外，预期失败查询（E01–E05）的判定条件，要与设计文档 §10.4 一致：
- KivoDB 返回错误，并且不返回任何行。
- 错误不是 `Corruption`，也不是 `Unavailable`。
- 报告中记录错误的类别。

现在代码只接受 `InvalidInput` 和 `Unsupported`，比设计更严格。如果改为按设计判定后，出现了其他错误类别（例如 `ComponentFailed`），把它作为一个发现报告给用户，由用户决定是否需要修改错误分类。

**验收：**
1. T-1、T-2、T-3：F14、E04、F11 在所有阶段、两个 profile、3 个种子下都通过；F11 不再有 `sign` 的 function-skip。
2. T-4：所有报告中 `known-gaps` 的 K3 计数为 0；`dyn_types` 中 Variant decimal 的 `variant_to_json` 往返检查全部通过；DECIMAL 提取仍然按 K1 失败。
3. 按 §3.2 对比阶段 0 的报告，说明 T-1～T-4 和单独批准的 N2 等变化。

### 阶段 2：正确性缺陷

| 编号 | 问题 | 已知事实 |
| --- | --- | --- |
| N1 | shredded profile 下，数据 checkpoint 以后，查询 Dynamic 的数组路径和嵌套路径（Q19、Q20、T03）返回 `Corruption`："invalid storage input: ... use StructArray::try_new_with_length or StructArray::new_empty_fields to create a struct array with no fields" | 只出现在 shredded profile，从阶段 C（第一次 checkpoint）开始。错误类型定义在 `src/engine/storage/vortex_file.rs:25`。证据：`tmp/golden-workload-test/round2/final/run-1/L1-dyn_types-shredded-101.result:1573` |
| A1 | 资源不足时，无效的 Update（只有 key 列）返回 `ReservationRejected`（Q retained），而不是 `InvalidInput` | 校验在 `src/engine/write/input.rs:731`；资源申请在校验之前。证据：`run-1/L1-readings-base-17.result:20847`。Put 和 Delete 的无效输入也要检查是否有同样的顺序问题 |
| N2 | 对 struct 值求 min、max、count distinct 或排序（readings 的 F20、F23），结果与参考模型不同；F20 在相同的数据上，不同轮次的结果不同 | 证据：`run-1/L1-readings-base-101.result:9073`、`:11661`；F20 在 `tmp/golden-workload-test/round2/final/run-1` 中通过，在 `run-3` 中失败（`L1-readings-base-17`，阶段 C）。参考模型和 KivoDB 使用同一个 DataFusion，所以如果两边的输入数据相同，结果应该相同 |
| N3 | 没有并发时，一个普通的聚合查询返回 `ResourceExhausted { resource: "query memory grant" }` | 证据：`run-1/L1-ledger-base-65537.result:644`（阶段 B，R05）。L2 中还有 225 项 "query memory" 失败 |
| N7 | 在 Darwin 上成功 close 后立即重开偶发文件锁错误 | 见进度文件的 file lock 诊断；保留原失败和未执行的检查。阶段 2 核对关闭契约、复现与修复。 |

要做的事：
1. N1、A1 已经确认是缺陷。找到根因，修复，并加一个专门的测试。这个测试放在缺陷所在的模块，没有修复时必须失败。
2. N2、N3 先诊断。
   - N2：比较 KivoDB 和参考模型在失败阶段的 `value.loc` 数据，例如 struct 子字段的 NULL 和空字符串是否被区分，以及 NULL struct 下面的子值。
   - N3：确认是哪个算子、在什么条件下申请内存失败。
   - 诊断结果写进进度文件，附上证据。
   - 是 KivoDB 的缺陷，就修复，并加测试。
   - 如果证据指向第三方依赖的行为，停下来，向用户报告最小的复现方法。第三方源码只读。

**验收：**
1. N1：shredded profile 的 Q19、Q20、T03 在所有阶段、3 个种子下都通过；shredded 与 base 两个 profile 在 `telemetry` 和 `dyn_types` 上的失败数相同。新测试有反向检查。
2. A1：新测试在 Q retained 额度耗尽的条件下，提交无效的 Update、Put、Delete，都返回 `InvalidInput`；有反向检查。所有 golden 报告中，`[invalid]` 项都返回输入错误。
3. N2：`golden::stages::staged_readings` 连续运行 3 次，F20、F23 在所有阶段、两个 profile、3 个种子下都通过，并且 3 次的 `L1-readings-*` summary 逐字相同。
4. N3：`L1-ledger-*-65537` 报告通过。根因写在进度文件中。
5. 按 §3.2 对比阶段 1 的报告并记录判定。

### 阶段 3：编码额度和维护链路

| 编号 | 问题 | 已知事实 |
| --- | --- | --- |
| E1 | `file encoding jobs` 是全局额度，上限 1，申请失败立即拒绝。checkpoint 和 compaction 的编码会因此失败 | `src/engine/storage/analytics/file_write/encode.rs:86`、`:194`、`:480` 使用 `Claim::global("file encoding jobs", 1, jobs)`。`jobs` 的默认值是 1，但配置注释写的是"per history"（`src/common/config/file_write.rs:19-20`、`:39`）。<br>执行证据一：`analytics_checkpoint_tests::compaction` 测试组在 8 个进程并行负载下运行 200 次，失败 31 次（`compaction_lifecycle.rs:139`）。<br>执行证据二：L2 中自动 checkpoint 失败，`failure=ReservationRejected{dimension:"file encoding jobs"}`，之后 Q retained 涨到 731 MB（`run-1/L2-telemetry-base-101.result:109`） |
| C1 | 持续写入时自动维护停滞，写入随后被拒绝 | 种子 17：双表时 `ledger` 写入通过 228/294，单表 294/294；双表时 51/120 个样本在等待 workspace，单表时 0/132 |
| C2 | 持续写入期间，自动 compaction 几乎不运行 | 所有 L2 报告中，"base file count decreases"、"compaction checks >= 1" 未达到 |
| C3 | 维护跟不上时，写入直接被拒绝，不等待；反压（backlog）默认关闭 | 每轮 2758 项 `ReservationRejected`（Q retained） |
| N6 | L2 结束时，checkpoint 停在 Build 阶段超过 30 秒，关闭时有未解决的操作 | `run-1/L2-ledger-base-101.result:3352` |
| B3 | Q retained 的申请量与数据量不成比例（每行约 1.6 MB） | L2 报告的 `required` 字段；L1 `readings` 在没有并发时也被拒绝 |

要做的事：
1. **E1 的原审批点已完成。** 用户已批准实例级编码准入方案，专项结果见进度文件第 976 行起。原审批要求为先提交方案和证据，经批准后实现。这是资源契约的改变。方案要回答以下问题：
   - 额度按历史还是全局分配。
   - 申请不到时是等待还是拒绝，等待的上限是多少。
   - checkpoint 和 compaction 之间如何分配额度。
   - 已经接受的维护工作，如何保证在实际完成以前一直持有资源（契约："Accepted work keeps its resources and its completion responsibility until it actually completes"）。
2. 实现 E1。然后连续运行 L2 3 次（`golden::continuous::`），重新评估 C1、C3、N6、C2、B3：
   - 消失的项：给出 3 次运行的证据。
   - 仍然存在的项：诊断根因。修复如果需要改设计（例如默认打开反压、修改资源估算、修改 compaction 的调度），按停止点处理，先向用户提出。

**验收：**
1. E1 有一个确定性的测试：让一次 compaction 的编码停住，同时发布 checkpoint。调用方看不到 `ReservationRejected`；compaction 结束以后 C 能推进；`file encoding jobs` 的使用量回到 0。没有修复时这个测试失败。
2. `write::analytics_checkpoint_tests::compaction` 在 8 个进程并行 × 25 轮的负载下，失败 0 次（基线是 200 次中失败 31 次）。
3. 连续 3 次 L2 运行：没有 "file encoding jobs" 失败；所有 L2 报告的覆盖检查全部通过；除了 K1 查询以外，写入、查询和区间判定都没有失败。
4. 按 §3.2 对比阶段 2 的 L1 和 L3 报告。

### 阶段 4：约束和功能缺口

| 编号 | 要做的事 | 已知事实 |
| --- | --- | --- |
| K1 | Dynamic 提取支持 `DECIMAL(p,s)` 目标类型。`variant_get` 转换失败时报错，`try_variant_get` 转换失败时返回 NULL | 白名单在 `src/engine/query/dynamic.rs:287-301`。arrow-rs 59.3 的 `variant_get` 已经支持 Decimal 目标（`parquet-variant-compute` 的 `variant_to_arrow.rs:466-472`） |
| K2 | Dynamic 列接受任意合法 precision（1–38）的 Decimal128 输入，按值的范围存为 Variant Decimal4、Decimal8 或 Decimal16。写入、存储、检索的类型一致（V18） | `src/engine/storage/dynamic.rs:222`、`:434-451` 只接受 precision 9、18、38 |
| K5 | 去掉 R2：静态列不需要属于任何 key。不属于 key 的静态列可以为空，可以是任何支持的类型。key 字段的约束 R1 不变 | `src/catalog/spec.rs:239-246`。要检查依赖"所有静态列都是 key 类型、非空"这一假设的下游代码：存储、zonemap、布局、写入准入、查询 |
| N4 | 打开 DataFusion 的 feature，使 `substr`、`EXTRACT`、`array_element`、`array_has`、`cardinality`、`make_array`、`sha256` 可用。只打开需要的最小集合，并记录每个 feature 的作用 | `Cargo.toml:55` 现在是 `default-features = false, features = ["sql"]`。DataFusion 55.2 的相关 feature 包括 `crypto_expressions`、`datetime_expressions`、`nested_expressions`、`unicode_expressions` 等，以它的 `Cargo.toml` 为准。确认 `vortex-datafusion` 仍然兼容 |
| N5 | 时间戳范围改为与 DataFusion 一致，即纳秒能表示的范围（1677-09-21 到 2262-04-11）。范围以外的 Put 返回 `InvalidInput` | `LogicalType::TIMESTAMP_MICROS` 在 `src/common/schema/mod.rs:60`；现有测试 `admission_type_tests::w4_timestamp_domain_rejects_before_revision_and_bounds_checkpoint` 断言的是旧范围，要按新范围更新；golden 中时间戳的边界值随之更新 |

**验收：**
1. K1：所有报告中 K1 的计数为 0；F18、T02、T03、T05 中的 DECIMAL 查询通过。新的单元测试覆盖 `DECIMAL(p,s)` 的解析，包括非法写法（例如 precision 超过 38，scale 大于 precision）。
2. K2：K2 的计数为 0；precision 为 1、5、12、20、30 的 Decimal128 写入成功，读出的类型和值与写入的一致。
3. K5：`static_cols` 在所有阶段（A–J）、两个 profile、3 个种子下通过，`BLOCKED` 为 0。断言 R2 错误的现有测试按新规则更新。
4. N4：这 7 个函数不再有 function-skip，也不再返回 `Unsupported "SQL feature"`；F10、F13、F14、F16 中相关的查询通过。
5. N5：F13 在边界值上通过；新范围以外的时间戳写入作为无效写入通过；更新后的 w4 测试有反向检查。
6. 按 §3.2 对比阶段 3 的报告并记录判定。

### 阶段 5：nested 准入规整（B5）

**停止点：** 开始前，向用户确认规整的范围。建议的范围是：
- 数据中没有 NULL 时，不要求 Arrow 字段的 nullable 标记与声明相同。
- 不要求字段的 metadata 与声明相同。
- 不要求 list 元素名与声明相同。

以上三种情况，都改写为声明的规范形式。

struct 子字段的顺序不同、时间戳时区写成 `+00:00` 或没有时区，这两种情况仍然拒绝。

依据：
- 2026-11-08 的决定见 `tmp/read-path-scan/planning/read-path-scan-plan.md` §5.11。
- 规则在 `src/engine/write/input.rs:359-395`、`426-444`。
- 测试是 `admission_type_tests::w1_nested_noncanonical_types_reject_before_revision`。

**验收：**
1. 更新后的 w1 测试：
   - 规整范围内的写法被接受，存储的 schema 是声明的规范形式。
   - 范围外的写法仍然返回 `InvalidInput`。
   - 声明为非空的字段中真的有 NULL 时，仍然返回 `InvalidInput`。
2. 回归场景：两次 Put 使用不同的、被接受的写法，然后 checkpoint 成功，查询结果正确。这正是 2026-11-08 宽松准入导致 `Corruption` 的场景。如果没有改写成规范形式，这个测试必须失败，用反向检查证明。
3. 按 §3.2 对比阶段 4 的报告并记录判定。

### 阶段 6：最终回归

1. 运行 3.3 节的全部命令。
2. 连续运行完整 golden 3 次：
   - 所有 L1 和 L3 报告的 summary 在 3 次之间逐字相同。
   - 所有报告 PASS。如果还有 FAIL，每一项都要列出原因，并得到用户确认。
3. 稳定性：在 8 个进程并行的负载下运行完整 golden。一轮约 10 分钟，所以先和用户确定轮数，建议 3 轮。失败数必须为 0。
4. 真实 S3：
   ```sh
   make e2e-up
   KIVODB_E2E_S3_ADDR=127.0.0.1:18334 KIVODB_GOLDEN_RESULT_DIR=$PWD/tmp/unified-fix/stage-6/s3 cargo test --locked --lib golden::s3 -- --ignored --test-threads=1
   ```
   全部通过以后：
   - 清空报告中记录的 S3 前缀。
   - 运行 `make e2e-down`。
   - 保留原有的数据卷。
5. 更新设计文档 §13.2 的"状态"列。

## 5 最终报告

最终报告写在进度文件末尾，并在回复中给出：

1. 每个清单编号（T-1 到 T-4、N1 到 N7、A1、E1、C1、C2、C3、B3、K1、K2、K5、N4、N5、B5）一行：

   | 编号 | 根因 | 修复（文件和行） | 新增或修改的测试 | 反向检查结果 | 验收结果 |
   | --- | --- | --- | --- | --- | --- |

2. 每个阶段的验收表：

   | 要求 | 判定（通过 / 不通过 / 未解决） | 证据（路径、命令输出） | 修正 |
   | --- | --- | --- | --- |

   每个"通过"都要引用一个实际运行过的检查。

3. 每个阶段前后的 golden 对比结果：已确认退化、既有问题、覆盖变化、待判定项、FAIL 变成 PASS 的项数，以及它们所属的编号。
4. 停止点上向用户提出的方案，以及用户的决定。
5. 仍然没有解决的项，以及原因。
6. 清理结果。
