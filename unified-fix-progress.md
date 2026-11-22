# Golden 统一修复进度

任务依据为 `tmp/unified-fix-prompt.md` 和 `golden-workload-test-design.md` §13.1–13.3。目标为依次通过阶段 0–6。每阶段先取基线。每项修复须有反向检查。阶段失败或需要改变契约时停止。E1、B5 和最终稳定性轮数需要用户决定。

修改范围为交接文档指定的 `src/`、N4 的 Cargo 文件，以及设计文档中指定的两处。阶段 1 只修复 golden 测试缺陷。第三方代码只读。禁止提交和推送。输出为修复、测试、本文件和 `tmp/unified-fix/stage-<N>/` 下的报告及日志。比较工具为 `tmp/unified-fix/compare.py`。验收采用各阶段的 golden、逐项比较、build、fmt、clippy、完整 test 和 e2e（阶段 1 可免 e2e）。

## 阶段 0

工作分支为 `docs/readme-product`。开始时的实际命令输出如下。

```text
$ git rev-parse --short HEAD
bd705a8
$ git status --short
?? golden-workload-test-design.md
?? untrack_docs/
```

阶段目标为 60 份报告中 6 份 PASS。除 L1-readings 外，L1 和 L3 summary 须与历史验收报告逐字相同。原有 target/ 和历史报告须保留。

已执行 `cargo build --locked`、`cargo fmt --check` 和 `cargo clippy --locked --all-targets -- -D warnings`，三个命令均返回 0。日志位于 `tmp/unified-fix/stage-0/{build,fmt,clippy}.log`。历史报告自比得到 60 份、6 份 PASS、0 项变化。合成样例交换同一标签下两条查询的结果，比较工具报告双向变化各 1 项并返回 1。证据见 `compare-self.log` 和 `compare-probe.log`。

阶段 0 的完整 golden 用时 538.95 秒。两项测试函数通过，九项因已知 workload 失败，一项 S3 测试按默认配置忽略。比较脚本的 --baseline 检查返回 0。60 份报告中有 6 份 PASS，38 份要求逐字相同的 L1/L3 summary 均匹配。与历史报告相比，确定性项有 13 项 PASS→FAIL，29 项 FAIL→PASS，42 项全部为 readings 的 F20（40 项）或 F23（2 项）。依据为 `stage-0/golden.log` 和 `stage-0/compare.log`。L2 各报告的失败数、覆盖和失败类别单独列在比较日志中。

首次 e2e 在构建 s3-check 时中止。Docker Hub 的 HEAD 请求返回 EOF。该轮未执行 Rust S3 测试。Docker 已清理该轮创建的容器、卷及网络。docker image inspect 确认本机缺少项目指定的 curlimages/curl:8.12.1。证据见 `stage-0/e2e.log`。

| 阶段 0 要求 | 判定 | 执行证据 | 修正 |
| --- | --- | --- | --- |
| 工作区符合交接要求 | 通过 | 上述 git 输出 | 无 |
| 60 份报告，6 份 PASS | 通过 | compare.log 末尾 | 无 |
| 指定 L1/L3 summary 逐字匹配 | 通过 | compare.log，protected summary differences 0 | 无 |
| build、fmt、clippy | 通过 | build.log、fmt.log、clippy.log，均为退出 0 | 无 |
| golden 以外的测试全部通过 | 通过 | full-test.log 的 9 项失败均为 golden。620 个非 golden 库测试通过。bin-integration-loopback.log 为 1 项通过，doctest.log 为 3 项通过 | 单独运行集成测试时回环端口绑定被沙箱拒绝。在支持回环的环境补验通过 |
| make e2e | 通过 | e2e-recovered.log 中两个测试组分别 13/13 和 11/11 通过 | 拉取项目指定镜像后重跑 |
| 清理及复核 | 通过 | 与运行前文件清单相比，target/ 新增文件为 0。Docker 的两次环境均已清理容器、网络和临时卷，见 e2e 日志 | 保留对比脚本、报告、日志和已有 target/。未调用独立 reviewer |

## 阶段 1

范围为 T-1 至 T-4 及 §10.4 的错误查询测试。阶段开始时生产代码和 golden 源码与 bd705a8 相同。固定完整基线存放在 stage-0/run-1。阶段 1 先对未修复的 workload 重新运行受影响的测试，再用定向测试验证修复，最后以全量结果对比阶段 0。

阶段 1 先运行未修改的 `golden::stages::`。四项定向回归测试在原实现上均失败（fixture-before.log），候选 Binary 表达式在参考 SessionContext 上通过，输入对应长度为 0、1、2。原 E04 在阶段 A 即便匹配到 24 行最大整数，也返回了 24 个 1；原参考模型在空表上成功返回空结果。修正后的 E04 使用两个 INT 字面量做最小有符号数除以负一，独立于表内容。F11 使用 signum。直接运行保留的无修复测试二进制，再次复现四个失败（reverse.log）。

价格用例直接写入 Decimal4、Decimal8、Decimal16。每个批次使用两个 key，分别保存价格对象和根 decimal。这样原 T03/T05 的 $.price 检查可以继续执行，T02 也能检查根 decimal。模型使用实际写入的 Variant 作为预期输入。T01 继续独立比较 SQL 文本和类型化输出。错误查询要求参考模型也出错，KivoDB 返回错误且行数为 0，并排除 Corruption 和 Unavailable；现有查询指标把对象存储 Transient 分类为 Unavailable。

发现一：固定整数溢出触发 KivoDB 的 ComponentFailed，component 为 query execution，原因为 Arrow 的 Arithmetic overflow，返回行数为 0。证据：stage-1/run-1/L1-readings-base-17.result 的阶段 A、E04。§10.4 判定该项 PASS。生产错误分类由用户决定。
发现二：直接构造 Decimal4(120, 2)，Arrow 在写入前将其序列化为 JSON 1.2。严格文本 1.20 的断言失败（fixture-after.log）。已向用户确认 §4.6 的文本判定。未经决定不放宽该断言。定向检查现已把输入的类型、系数及 scale 与真实 checkpoint 后的 SQL JSON 文本分别验证。

用户已确认 T-4 按写入前后均为 1.2 验收，并单独检查 Decimal 类型、系数和 scale。用户允许在阶段 1 内提前诊断和修复 N2，要求保留 T-1 至 T-4，沿用 N2 的五轮验收，随后重新验收阶段 1。E04 分类保持现状，到 A1 阶段处理。未修改源码的两次基线在 F20/F23 上已有 25 项 PASS→FAIL、19 项 FAIL→PASS（stage-1/n2-baseline.log）。

### N2 提前诊断

实际输入检查在种子 17 的 C、E 阶段分别读取 69、86 行。两个 profile 和两种 visibility 均按 id 比较 parent/loc 有效位、lat 位值、zone 有效位及文本。8 组比较均为 0 行可见差异。以 C 为例，20 行 loc 为 NULL，另有 29 行 zone 为 NULL，20 行 zone 为 z，空字符串为 0 行。NULL loc 下的 lat 在参考模型中为 NULL，KivoDB 读出 0.0；这只发生在父 struct 为 NULL 的行。原始逐行记录在 stage-1/n2/capture/，汇总在 stage-1/n2/input-summary.log。诊断插桩已从 src/ 移除。

独立复现只向 DataFusion 55.2 的 MemTable 注册 Arrow RecordBatch。它没有调用 KivoDB 或 golden 参考模型。两个 loc 都非 NULL，lat 都是 2.25。id=0 的 zone 为 NULL，id=1 的 zone 为 z。因此实际负载中 NULL struct 下面的物理差异不是复现条件。
- F20：输入顺序为 [0,1] 时，min 和 max 都选择 zone=NULL。输入顺序为 [1,0] 时，两者都选择 z。count 和 count distinct 两次都是 2。DataFusion 的 partial_cmp_struct 只在 Arrow 比较的结果有效时判小于或大于。比较 NULL 与 z 会产生无效比较，剩余字段相等时函数返回 Equal。依赖源码证据为 datafusion-common-55.2.0/src/scalar/mod.rs 的 partial_cmp_struct。
- F23：对 [0,1] 执行同一条 ORDER BY loc ASC NULLS LAST,id LIMIT 1。一个 batch 返回 id=1，两个单行 batch 返回 id=0。原 golden 的 LIMIT 7 OFFSET 1 在 12 行上也随 batch 边界返回不同的 id。F23 已定位到第三方执行路径；具体内部修正未验证。
- 最小复现命令：从仓库根目录运行 `python3 tmp/unified-fix/stage-1/n2/run-repro.py`。它使用 Cargo.lock 中的依赖，编译 `repro.rs`。实际结果见 `stage-1/n2/verified.log`。第一次扩大 F23 诊断矩阵时，样例从各 batch 的实际 NULL 值推断了不同的 schema，MemTable 拒绝注册。固定声明 schema 后得到上述稳定复现。

归因：DataFusion 的查询结果会随逻辑上无关的输入顺序或 batch 边界改变。KivoDB 和参考模型都使用此依赖。参考模型输入的行序可变，可以触发 F20。两侧可见数据相同，简单地固定参考模型行序仍不能保证 SQL 极值或排序正确。交接指令规定发现第三方行为后停止并提交最小复现。本轮没有修改依赖、查询判定或生产代码。N2 保持未解决，五轮全通过验收尚无可验收的修复。

### 清单状态（第三方停止点）

下表中，文件路径均相对于仓库根目录。阶段 1 日志位于 `tmp/unified-fix/stage-1/`。

| 编号 | 根因或诊断状态 | 修复位置 | 定向测试或复现 | 反向检查 | 验收 |
| --- | --- | --- | --- | --- | --- |
| T-1 | DataFusion 的 octet_length 不接收 Binary | src/golden/queries.rs:376 | fixture_tests.rs:28，参考 SessionContext 验证含非 UTF-8 的字节 | reverse.log 在规划时拒绝 Binary | 通过，audit.log 中 120/120 |
| T-2 | 原查询依赖行，乘法有环绕行为 | src/golden/queries.rs:500 | fixture_tests.rs:37，空表上的固定整数除法溢出 | reverse.log 的原查询返回空结果 | 通过，audit.log 中 120/120 |
| T-3 | sign 不在标量函数注册表中 | src/golden/queries.rs:342，src/golden/stages.rs 的函数检查使用 signum | fixture_tests.rs:51 | reverse.log 的参考模型找不到 sign | 通过，audit.log 中 120/120 |
| T-4 | 测试客户端先把价格编码为 Double | src/golden/model.rs:649、src/golden/oracle.rs 的 variant_input、src/golden/queries.rs:199 | fixture_tests.rs:70 和 :92 分别检查三种 Variant decimal 和 checkpoint 前后 JSON | reverse.log 显示旧输入为 Double(1.2) | 通过，fixture-approved.log 为 6/6；audit.log 的 JSON 和类型各 120/120 |
| §10.4 | 原白名单拒绝 ComponentFailed | src/golden/stages.rs:91 | fixture_tests.rs 的 expected_errors_exclude_corruption_and_unavailable_storage | reverse-error-class.log 的旧规则在 ComponentFailed 断言失败，恢复后通过 | 通过，E04 的 120 次 ComponentFailed 均为 0 行，分类按用户决定保留 |
| N1 | 等待阶段 2 诊断 | — | 未运行专项测试 | 未运行 | 未解决 |
| N2 | DataFusion 55.2 在相同逻辑输入上随行序改变 struct 极值，随 batch 边界改变 Top-K 输出 | 停在第三方依赖边界 | stage-1/n2/repro.rs 与两组实际 workload 逐行记录 | 独立 MemTable 的两行对照可复现，详见 verified.log | 未解决，未满足五轮验收 |
| N3 | 等待阶段 2 诊断 | — | 未运行专项测试 | 未运行 | 未解决 |
| A1 | 等待阶段 2 诊断，E04 的分类决定也留在该阶段 | — | 未运行专项测试 | 未运行 | 未解决 |
| E1 | 尚未进入资源契约评审 | — | 未运行专项测试 | 未运行 | 未解决 |
| C1 | 等待 E1 后三轮 L2 评估 | — | 未执行阶段 3 | 未运行 | 未解决 |
| C2 | 等待 E1 后三轮 L2 评估 | — | 未执行阶段 3 | 未运行 | 未解决 |
| C3 | 等待 E1 后三轮 L2 评估 | — | 未执行阶段 3 | 未运行 | 未解决 |
| N6 | 等待 E1 后三轮 L2 评估 | — | 未执行阶段 3 | 未运行 | 未解决 |
| B3 | 等待 E1 后三轮 L2 评估 | — | 未执行阶段 3 | 未运行 | 未解决 |
| K1 | 阶段 4 尚未开始 | — | stage-1/audit.log 保留 DECIMAL 提取失败 | 未运行 | 未解决 |
| K2 | 阶段 4 尚未开始 | — | 未执行阶段 4 | 未运行 | 未解决 |
| K5 | 阶段 4 尚未开始 | — | 未执行阶段 4 | 未运行 | 未解决 |
| N4 | 阶段 4 尚未开始 | — | 未执行阶段 4 | 未运行 | 未解决 |
| N5 | 阶段 4 尚未开始 | — | 未执行阶段 4 | 未运行 | 未解决 |
| B5 | 尚未进入 nested 准入契约确认点 | — | 未执行阶段 5 | 未运行 | 未解决 |

阶段 6 尚未开始。最终三次 golden、八进程稳定性和真实 S3 golden 均未运行。阶段 0 的 make e2e 使用真实隔离 S3，该项与阶段 6 的 golden::s3 是不同的测试。

### 当前阶段验收

| 要求 | 判定 | 证据 | 修正或剩余工作 |
| --- | --- | --- | --- |
| T-1、T-2、T-3 跨 A–J、两种 visibility、两个 profile、三个种子 | 通过 | approved-audit.log 中 binary length、E04、signum 各覆盖 120/120；F11/F14 的其他已执行查询也全部通过 | sign 的跳过记录已消失；sha256 属于 N4 |
| T-4 按用户确认的 JSON 文本标准检查 | 定向通过 | fixture-approved.log：六项通过，包括三种 decimal 的系数和 scale、checkpoint 前后六个根或嵌套文本；audit.log：K3 标记为 0，T01 的 JSON、原类型各 120/120，K1 提取 480 项 FAIL | 最终整套测试另见下方的覆盖说明 |
| §10.4 记录类别、错误且零行 | 通过 | approved-audit.log，E04 共 120 次 ComponentFailed，其余实际执行的预期错误均为 InvalidInput | E04 分类维持现状 |
| 阶段 1 相对阶段 0 的逐项零退化 | 不通过 | approved-compare.log：29 项 PASS→FAIL，F20 为 27 项，F23 为 2 项 | N2 第三方复现已交付 |
| 最终源码 build、fmt、严格 clippy | 通过 | build-approved.log、fmt-approved.log、clippy-approved.log 均返回 0 | 无 |
| golden 以外全部通过 | 通过 | approved-full-test.log：620 个非 golden 库测试、1 个集成测试、3 个 doctest 通过；库目标合计 628 passed、9 failed、31 ignored，失败项全是 golden | 完整 cargo test 退出 101。阶段 1 仅改 golden，按约定免 e2e |
| 最终整套测试的 workload 完整性 | 不通过 | approved-run/L1-dyn_types-base-17.result:3985。阶段 I 的 Database::open 返回 Raft Engine 文件锁错误，os error 35，后续 I/J 查询未执行 | 本轮单表 T01 的 JSON 和类型各覆盖 116/120；其余结果保留原状 |

阶段 1 初次逐项比较（compare.log）有 49 项 PASS→FAIL，47 项为 F20，2 项为 F23。609 项 FAIL→PASS，包括 T-1 的 120 项、T-2 的 120 项、T-4 的 350 项和 N2 波动的 19 项。F11 原先的 120 条 function-skip 变为 120 次实际执行通过，新加入的根 DECIMAL 提取有 120 项按 K1 失败。该轮比较未包含最终确认的独立 JSON 文本测试。

用户确认后的最终版本，完整回归 `cargo test --locked --no-fail-fast` 写出 60 份报告，其中 6 份 PASS。相对阶段 0 有 608 项 FAIL→PASS：T-1 的 120 项、T-2 的 120 项、T-4 的 340 项和 F20 自身波动的 28 项。29 项 PASS→FAIL 全部属于 N2。该轮移除 sign 的 120 条 function-skip，新增 120 次 signum 通过。另有 96 项原 PASS 和 22 项原 FAIL 在 dyn_types 的 I/J 因 reopen 中止而未执行；新记录 1 项 reopen 失败。全部 60 份报告的 K3 计数均为零。L2 按报告记录写入、查询、区间、覆盖及失败类别，见 approved-compare.log 的 L2 行。没有把任一轮报告替换或合并。复核采用自查和可执行对照，没有独立 reviewer。

隔离运行 `cargo test --locked --lib golden::stages::staged_dyn_types -- --exact` 后，两个 profile、三个种子共生成 6 份报告。stage-1/approved-dyn-audit.log 证实 T01 的 JSON 和原类型检查各 120/120，invalid 写后的 T01 为 110/110。K1 的 480 项 DECIMAL 提取均仍然 FAIL。该次未出现 reopen 锁错误；首次锁错误的根因仍未确定。

### 停止报告

阶段 0 通过。T-1 至 T-4 和 §10.4 已按用户决定修正，定向反向检查和三种子覆盖均有证据。阶段 1 的零退化验收未通过。N2 的两个现象都已在纯 DataFusion 上用两行数据复现，实际失败阶段的可见数据一致。完整回归另观察到一次 reopen 锁错误。N2 还没有修复，不能声明五次 staged_readings 通过。已执行交接文档的第三方停止点。后续处理需要决定 DataFusion 修复来源，或单独评审 KivoDB 和参考模型的 struct 查询语义与实现。阶段 2 的其余工作及阶段 3–6 均未开始。

清理结果见 stage-1/scratch-cleanup.log、stage-1/build-cleanup.log 和 stage-0/docker-cleanup.log。本轮生成的两个诊断二进制、Python 缓存、1792 个临时目标文件、528 个增量编译文件和 4 个空目录均已删除。与清理清单相比，target/ 新增文件为 0。原有构建目录保留。两次 e2e 的隔离容器、网络、临时卷均已清理，并已移除本轮构建的镜像和新增的 curl 标签。保留日志、报告、比较脚本和可重新编译的最小复现。最后核对工作区，源码修改仅涉及 src/golden/。HEAD 仍为 bd705a8，无提交或推送。

## 阶段 1 复核 · 依赖升级、关闭契约与逐项分类

本节更正前一节对 29 项 PASS→FAIL 的归因。比较以完整 SQL 为准。旧报告中 27 项是 F20 的 value.loc。另 2 项是 L1-readings-base-65537 的 F23，在阶段 E 的两个 visibility 上对 value.f64 排序。这 2 项是普通退化。原报告位置为 stage-1/approved-run/L1-readings-base-65537.result 的第 11497 和 12665 行。第三方原因本身不构成排除条件。以下实验的源代码、锁文件与输出都保存在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-1/followup/。

### N2 依赖升级决策

crates.io 的 DataFusion 发布索引中最高的非撤回版本是 55.3.0。两个独立 Cargo 工程分别测试 DataFusion 55.3.0 + Arrow 59.3.0 和 55.3.0 + Arrow 59.3.3。探针使用纯 MemTable 和 SQL。F20 的独立条件要求两个不同的 struct 产生不同的极值，顺序互换后极值相同，并要求 count 和 count distinct 都等于 2。两个组合中，两项计数都正确，min 和 max 均选择了同一个先出现的 struct，顺序互换后结果改变。F23 检查四种 NULL/方向组合和三种分批方式。每个版本都有 4/12 次 Top-K 与相同 ORDER BY 的全量排序切片不同。probe.log 和 probe-current-arrow.log 的最终判定均为 F20=false、F23=false。主项目保持 DataFusion 55.2.0 和 Arrow 59.3.0。

原因属于 KivoDB 和参考模型共用的 DataFusion 执行路径。KivoDB 扫描与参考模型在捕获的失败阶段给出的可见输入一致。参考模型使用同一实现，因此单独运行它也不能为此类顺序产生独立的正确答案。证据为前节的 n2/input-summary.log、n2/verified.log 及本节的两个版本探针。

替代设计保留调用方的 struct SQL 和 golden 原始比较。查询规划按 struct 的字段声明顺序构造标量排序键，先用父 struct 的有效位区分 NULL struct 和所有字段都为 NULL 的有效 struct，再比较有效子字段，最后保留原 SQL 的 id tie-breaker。F23 保留方向、NULL 位置、LIMIT 与 OFFSET。F20 保留两个 count 的原义；min/max 跳过 NULL struct，按约定的升序和逆序选择完整的原 struct。当前探针对极值使用升序子 NULL 最后，对 max 使用完全逆序。独立预期由显式值和 id 序列给出。生产实现还须证明聚合仅保留有界候选，并在多分区合并时得到同一极值。探针的 first_value 仅验证语义，没有测量它的资源成本。设计已写入 golden-workload-test-design.md §13.2 的 N2 状态，主项目没有部署该执行规则。N2 关闭条件仍是三种子、两个 profile、全部阶段连续五轮通过并且六份对应 summary 逐字相同。

design-probe.log 记录当前锁定版本的最小替代实验，F20 4/4、F23 12/12。design-validity.log 另外使用 NULL 父 struct（含隐藏子值）、有效的全 NULL struct、空串、相等键及混合分批，覆盖正序和逆序输入。F20 验证父和子字段的有效位，区分空串与 NULL。

### file lock 诊断

golden 在每个 workload 使用独立临时目录。阶段 H/I 等待 Database::close() 返回，再对同一目录调用 Database::open()。外部 close 观察者等待运行时退出。WalStore::close 的契约要求释放后端与目录锁。HistoryLog::close 先 join 读线程，再 drop Raft Engine，随后显式释放 KivoDB 的目录锁。Raft Engine 0.4.2 用 try_lock_exclusive 锁住每个 history 的 LOCK，并依赖文件描述符析构释放它。失败位置在 Raft Engine 的加锁调用，早先的 KivoDB 根锁与 history 锁都已取得。

- KivoDB 公开 WAL API 的对照只用一个数据库、一个 history。无子进程时 close→open 连续 2000/2000 通过。有四个线程并发执行 Command::new("/usr/bin/true") 时，第 1 次 close 返回 Ok，紧接的 open 返回相同的后端文件锁错误。kivo-control.log、kivo-spawn.log。
- 纯 Raft Engine 对照使用四个独占目录，每个线程只访问自己的目录。无子进程时 20000/20000 通过。加入相同的并发进程启动后，四个目录均复现 pipe_builder.rs 第 622 行的 os error 35。raft-lock.log、raft-spawn.log。
- Darwin 的受控系统调用实验设置 FD_CLOEXEC。父进程持有 flock，子进程在 exec 前等待管道。父进程关闭文件后立即重新加锁，结果为 EWOULDBLOCK（35）。子进程 exec/退出后重新加锁成功。父进程先显式 LOCK_UN 再关闭的对照在子进程仍等待时立即成功。flock.log。

分类为 KivoDB 对外的关闭/立即重开契约缺陷，直接触发机制在 Raft Engine 0.4.2 与 Darwin 的文件描述符生命周期。golden API 使用正确。原始运行没有记录导致短时引用的子进程 PID，本次用相同 API、相同后端错误和受控实验验证了触发机制。原始失败及缺失的 I/J 工作量保留在旧报告。本次没有更改生产关闭逻辑，也没有向 golden 加入等待或重试。

### 零退化比较规则

只有返回了可比较行的 readings.value.loc 查询差异可以标记 known-gap=N2。F20 还要求 count、count distinct 和列名相同；F23 要求结果行数与列名相同。报告的 query 成功计数、逐项 verdict 与总 verdict 仍按真实结果计算。比较脚本分别汇总 N2 FAIL 和其余退化；缺少原有检查、非 struct 查询或执行错误会使门禁失败。对旧报告可按原 SQL、结果形状和 diff 追溯分类；新报告使用运行时标记。compare-test.log 的七个正反向控制全部通过。T-3 的 sign skip 替换及 T-4 新增的根 DECIMAL 提取单独识别，原有检查消失仍会报错。L2 按同名报告检查写入、查询、区间、无效写的失败数、覆盖项和失败类别。比较不把并发波动解释成确定的源码缺陷，同样也不把恶化计成通过。

对既有失败报告的反向检查见 compare-negative.log。除 N2 外，脚本识别 121 项：2 条 value.f64 排序差异、96 条原 PASS 缺失、22 条原 FAIL 缺失、1 个新增 reopen FAIL。f64-probe.log 用纯 DataFusion 和同一批正负零复现了分批/Top-K 差异，10 个用例中 4 个与全排序切片不同；这个现象未纳入 N2。阶段 0 的两个既有不同入口运行本身就有 L2 数量、类别和覆盖波动，见 baseline-variability.log。该对照只用于分析，验收仍使用原阶段 0 基线。

完整 cargo test --locked --no-fail-fast（full-test.log）输出 60 份报告，6 份 PASS；9 个失败的库测试均为 golden。620 个非 golden 库测试、1 个集成测试和 3 个 doctest 通过。full-audit.log 显示 T-1～T-4 全覆盖，Decimal 的 JSON、原类型检查和 E04 各 120/120；E04 的实际类别均为 ComponentFailed。full-compare.log 对比阶段 0 的指定基线，F20 有 42 个 N2 FAIL，F23 有 28 个 N2 FAIL。普通 L1/L3 退化 2 个，均为上述 value.f64；L2 有 27 个不利比较（12 个失败计数增加，15 个同名报告新出现的失败类别）。本轮 file lock 未复现。使用相同全套入口的阶段 0 完整报告作补充对比，见 full-matched-compare.log；该对比不替换指定基线。

指定入口 cargo test --locked --lib golden:: 独立运行完成。golden.log 记录 542.94 秒，60 份报告中有 6 份 PASS。golden-audit.log 的定向审计全通过。golden-compare.log 显示 49 个 F20 和 28 个 F23 标记为 known-gap=N2，全部保留 FAIL；其中 28 项从原 PASS 变为 FAIL，20 项从旧 N2 FAIL 变为 PASS。其余 L1/L3 有 2 项 PASS→FAIL，均为 L1-readings-base-65537 在阶段 E 的 value.f64，RealTime 和 Indexed 各 1 项。L2 有 19 个不利比较，包含 7 个失败计数增加、1 个覆盖项退化和 11 个同名报告新出现的错误类别。DataFusion 的 signed-zero 探针在关闭 Top-K 动态过滤下仍有 4/10 个差异，见 f64-no-pushdown.log。两次新的完整运行均未出现 file lock。本轮阶段 1 零退化验收不通过，阶段 2 的其余任务没有启动。N2 目前只有替代设计和语义探针，尚未满足产品实现的连续五轮验收。

cargo build --locked、cargo fmt --check、严格 clippy 和 git diff --check 均通过。清理记录为 followup/probe-cleanup.log 和 followup/build-cleanup.log。此次探针的 Cargo 构建目录、临时数据库、探针二进制、锁文件和本轮新增的主项目目标文件均已清理。探针源代码、依赖锁文件、报告和日志保留。仓库原有构建目录保留。

## N2 实现与验收

用户确认 struct 极值的字段顺序与子 NULL 规则。范围为生产 SQL 的 struct 排序和极值、独立的 golden 字段比较，以及五轮 F20/F23 和阶段 1 比较。已确认的 signed-zero 排序另行验证。基线采用上一轮同一工作区的 followup/golden 及其反向探针。当前 HEAD 为 bd705a8。工作区另有未跟踪的 .openrouter_key_env，与本任务无关。

生产规划仅替换 struct 的 min/max 聚合实现，以及相关排序键。极值用 Arrow RowConverter 按字段声明顺序编码，升序子 NULL 排最后，父 NULL 保持为 SQL NULL。DataFusion 的字节极值累加器和滑动窗口累加器执行选择；普通累加器每个组仅保留一个候选值。部分聚合与最终合并使用相同顺序。排序对普通平面 struct 依次比较父有效位和各子字段。嵌套或易变的 struct 表达式使用一个整体排序键。浮点排序将原始位模式映射到单调的无符号整数，保留两个零和 NaN 的总序。F23 的 value.f64 仍按普通项目验收。

参考模型单独对原始 id、lat、zone 行做 Rust 字段比较和 id 决胜，独立计算非 NULL 数、不同值数、极值和排序切片。原 SQL 继续提交给 KivoDB。新增 4 个模块测试覆盖多批次 Top-K、部分聚合合并、全 NULL 输入、过滤和滑动窗口。最终实现 4/4 通过；同样输入绕过修复时 3 项失败，见 n2-implementation/final/ordering-tests.log 和 reverse-tests.log。

运行第一个实现时，3 次 staged_readings 使用整体字节排序键。它们保存在 n2-implementation/readings-1 至 readings-3，未并入最终验收。独立计时显示整体编码的 struct Top-K 成本显著高于按字段排序，因此改用后者。最终的五次 staged_readings 在 n2-implementation/final/ 下重新连续执行。计时使用 65,536 行、每批 1,024 行、一个分区，交替执行原路径和新路径，各取 7 个热样本的中位数。测量来自本机 dev 配置的 MemTable，包括规划和收集，不代表生产吞吐。初版及最终计时见 measurement.log 和 final/measurement.log。

字段排序初版暴露了之前两行探针未覆盖的情况。对多个 NULL 父 struct，物理子数组可以保留不同的隐藏值。DataFusion 55.2.0 的 get_field 直接返回子数组。在初版的前两轮，每轮有 64 个 F23 NULLS FIRST 差异，ASC 与 DESC 各 32 个。例如 seed 101、阶段 D 的 NULL 行实际返回 id=35，参考顺序为 id=5。相关原始报告保存在 n2-implementation/flat-unmasked/，保留 FAIL。

生产排序现在仅在父值有效时读取子字段作为比较键。所有 NULL 父值的子键都是 SQL NULL，原查询的 id 键可以正确决胜。新增定向测试用两个隐藏值不同的 NULL struct 直接验证。该测试在旧字段实现失败，见 flat-unmasked/reverse-mask.log。修复后的五个模块测试均通过，见 masked-tests.log。seed 101 的两个 profile 定向各通过 F20 280/280、F23 1160/1160，见 masked-pilot/。最终验收的五轮全部从零计数，路径为 n2-implementation/final/acceptance/；前两种实现的轮次均不参与最终判定。

用户将 N2 验收次数从连续五轮调整为连续三轮。三轮使用相同最终源码、两个 profile、三个种子、十个阶段和两种 visibility。每轮 F20 为 1680/1680，F23 为 6960/6960。三轮合计为 5040/5040 和 20880/20880。六份同名报告的 summary 逐字节相同（含行尾）。证据为 n2-implementation/final/acceptance/readings-verification.log 和 summary-bytes.log。第四轮在用户指令到达时已启动，随后中止，部分报告保存在 interrupted-fourth/，未参与验收。原始报告的其他 FAIL 保留。N2 的三轮验收通过。

### 阶段 1 最终复验

| 要求 | 判定 | 证据（相对 n2-implementation/） | 结果 |
| --- | --- | --- | --- |
| N2 连续三轮通过 | 通过 | final/acceptance/readings-verification.log、final/acceptance/summary-bytes.log | F20 5040/5040，F23 20880/20880，六份对应 summary 三轮完全相同 |
| 原因归属及反向测试 | 通过 | final/reverse-tests.log、flat-unmasked/reverse-mask.log、masked-tests.log | KivoDB 和原参考模型共用 DataFusion 的不一致比较。生产端实现总序，参考模型独立计算；5 项定向测试通过 |
| T-1～T-4、§10.4 | 通过 | final/golden-audit.log | Binary 长度、signum、Decimal JSON、Decimal 原类型与 E04 各覆盖 120 次；E04 120 次均为 ComponentFailed。原有 K1 失败保留 |
| 阶段 1 的 L1/L3 逐项比较 | 通过 | final/golden-compare.log | 60 份完整报告，6 份总判定 PASS。L1/L3 普通退化 0；N2 的 69 项旧 FAIL 转 PASS，现有 N2 FAIL 为 0。其余 630 项 FAIL 转 PASS，包括 F14 120、E04 120、T01 350、单独核算的 value.f64 F23 40。另 120 项 sign skip 替换为真实执行，120 项新增根 Decimal 提取保留 K1 FAIL |
| 阶段 1 的 L2 零退化 | 不通过 | final/golden-compare.log、final/l2-detail.log | 20 个按报告比较的不利结果：11 个失败计数增加、1 个覆盖检查退化、8 个失败类别在对应报告中新出现。该数是比较条目数。telemetry/base/17 有 81 次普通写入因 Q retained 被拒绝，阶段 0 指定基线为 0。三轮 N2 通过没有抵扣这些失败 |
| 构建、格式、严格 clippy、S3 e2e | 通过 | final/build.log、final/fmt.log、final/clippy.log、final/e2e-verified.log | Cargo 使用锁文件。S3 库测试 13 项、集成测试 11 项通过。Docker fixture 已清理专用容器、网络、卷和镜像标签 |

本轮 60 份报告中没有 reopen 文件锁错误。独立复现确认的关闭契约问题保留原诊断。阶段 1 因 L2 未达到零退化而停在原验收门槛，阶段 2 其余任务没有开始。L2 失败发生时，报告记录了 Q retained 的所需字节数和当时可用字节数。后续诊断可以用同一 seed 对照双表和单表的写入、checkpoint 进度与额度释放顺序；本轮比较不能单独证明排序改动导致额度耗尽。

其余 Cargo 回归采用 cargo test --locked --no-fail-fast -- --skip golden::，以免再次执行已完成的整套 golden。625 个非 golden 库测试、1 个集成测试和 3 个 doctest 全部通过。完整 golden 命令的原始退出码为 101，9 个失败的 golden 测试均保留在日志中。逐项比较退出 1，T-1～T-4 定向审计退出 0。没有提交或推送。HEAD 仍为 bd705a8。

清理记录位于 final/build-cleanup.log、docker-cleanup.log 和 interrupted-fixture-cleanup.log。本次移除了 3367 个新建的对象或元数据文件、2221 个增量编译文件和 41 个空构建目录。与开工清单相比，target/ 新增文件剩余 0。中断的第四轮 fixture 通过报告的 WAL history 身份匹配并确认锁已释放，清理 2124 KiB。报告、复现代码和日志均保留。

## L2 写入拒绝与本轮交接

本轮根据用户要求修订 `tmp/unified-fix-prompt.md` §3.2，使用已有报告分析。原比较器仍保留旧判定。阶段 1 原验收为不通过；按新规则的综合判定尚未完成。T-1～T-4 和 N2 专项结果沿用最终复验。其余阶段 2 任务尚未进入实施。

- 指定报告 `stage-1/n2-implementation/final/golden/L2-telemetry-base-17.result`（本节报告路径相对 `tmp/unified-fix/`）记录普通写入 294 次，213 次通过，81 次在 submit 阶段返回同一 history 的 Q retained 额度不足。Put 46、Delete 22、Update 13，共含 829 行输入。输入行数不代表丢失已提交行。另有 4 次无效 Update 预期 InvalidInput，实际先被额度检查拒绝。报告中第一条普通拒绝在第 207 行：required 19,981,184、available 13,060,608、limit 1,073,741,824 字节。
- `src/engine/write/table/admission.rs` 先申请全局与 history 的 Q retained，再创建 accepted 对象。错误携带 history，匹配单个 history 的额度。采样读取的是该 history 的已占额度。当前 136 个 telemetry 样本中 74 个显示等待 checkpoint workspace，指定基线是 33/136；已占额度峰值分别是 1,072,855,808 和 860,702,976 字节。当前单表 control 的同一 seed 普通写入是 294/294。采样支持维护推进和额度积累有关的解释。报告将 writer 日志按 revision 后排，无法恢复每一次拒绝与某个维护事件的精确时间顺序，也无法从这些样本证明额度泄漏或资源调度的唯一根因。
- 在 N2 实现前，`tmp/golden-workload-test/round2/final/run-{1,2,3}/L2-telemetry-base-17.result` 的普通写入中已经分别有 87、84、85 次 Q retained 拒绝。这些计数直接取自 write 项的错误类别。N2 前的 `stage-1/followup/run/L2-telemetry-base-17.result` 也有 87 次。指定基线 `stage-0/run-1/` 中 telemetry 是 0 次，同行运行的 ledger 却有 126 次；当前 ledger 有 63 次。可确认相同输入场景的拒绝现象早已存在。不同运行无法据此估计版本对拒绝概率的影响。
- 接续工作按新 §3.2 复核其余 L2 条目。保留完整的 20 项告警。举例：`telemetry/shredded/65537` 的最终精确查询从 0 次到 136 次（其中 12 次失败），必须记录基线无观测；`telemetry/base/17` 的 4 次无效写入拒绝单列为 A1 症状。新的 compaction workspace 错误须核对对应维护样本。重大待判定项仍须记录证据缺口。
- 本轮只读取既有日志和源码，编辑交接 prompt 和本进度文件。没有执行 workload、构建、测试或基准。没有生成需清理的构建产物、测试数据或临时 fixture。

## 阶段 1 按修订规则复核 L2 的 20 项告警

用户要求先提交本次代码，再分析已有结果。当前分支 `docs/readme-product` 已提交 `bb36b94f2705db42f6cf832b1d50dfb794d7aee6`，父提交为 `bd705a8`。提交仅包含 13 个 Rust 源文件，包含生产查询排序、golden 参考模型、用例修正和定向测试。提交前 `git diff --cached --check` 通过。提交后 `git status --short -- src` 没有输出。本轮未推送。

**阶段判定：待判定。** 20 个原始告警中，8 项的错误现象在同场景已有证据，9 项反映覆盖变化，3 项仍需区分版本影响和运行条件。现有证据确认的新增版本退化为 0 项。归类为既有问题只确认同一症状已出现；这些报告不能估计版本对发生概率的影响。T-1～T-4 和 N2 专项通过。历史 L1/L3 比较记录普通退化 0；本节的核查对象为 L2。阶段 2 其余任务尚未启动。

下表使用指定对照。每个报告名均对应 `L2-<报告名>.result`。`B` 指 `tmp/unified-fix/stage-0/run-1/`，`F` 指 `tmp/unified-fix/stage-1/n2-implementation/final/golden/`。每个数对按“实际执行数 / 失败数”记录。对维护状态，数对表示“采样数 / 观察到错误的样本数”。样本可能重复观察同一次错误。coverage 计数按“检查数 / 未覆盖数”记录。证据栏给出同名原始报告行号，编号沿用原比较日志的顺序（第 1122 至 1155 行）。所有原始 FAIL 保留。

| 项 | 报告名 | 检查与判定对象 | 基线 → 当前 | 归属与依据 | 证据 |
| --- | --- | --- | --- | --- | --- |
| 1 | ledger-shredded-17 | 普通写入 | 293/141 → 293/143 | 既有问题。Q retained 为 120→118，query memory 为 21→25。按操作分组，Put 为 65→65、Update 为 31→31、Delete 为 45→47。两种资源错误在基线均已出现。 | B:124、184；F:112、172 |
| 2 | ledger-shredded-17 | 区间查询的 query memory grant | 60/6 → 48/7 | 待判定。R05 两侧各失败 2 次，R02/R03/R04/R06 各失败 1 次；新增 R01 RealTime 一次。R01 两种可见性合计 10/0→8/1。当次窗口为 [128,130]。同类资源错误已知，但没有该窗口的可用额度和并发占用明细。 | B:2589；F:2507、2542 |
| 3 | telemetry-base-101 | 精确查询 F18 的 DECIMAL 提取 | 全部 68/2 → 136/4；该 SQL 2/2 → 4/4 | 覆盖变化。两侧 L2-final 的两种可见性均遇到 K1。当前 L2-continue 另执行同一 SQL 两次，两次均失败。 | B:4352；F:4117 及 L2-continue |
| 4 | telemetry-base-101 | compaction workspace 采样错误 | 136/0 → 136/4 | 既有问题。N2 前同表/profile/seed 第三轮有 7 个同错误样本。当前三项维护覆盖均通过，仍保留错误。 | F:102；round2/final/run-3 同名报告:110 |
| 5 | telemetry-base-17 | 普通写入 | 294/0 → 294/81 | 既有问题。Put 46、Delete 22、Update 13 次被 Q retained 准入拒绝。N2 前同名三轮为 87、84、85 次。 | B、F summary；F:205；上节历史证据 |
| 6 | telemetry-base-17 | 无效 Update | 16/0 → 16/4 | 既有问题。预期 InvalidInput，实际 Q retained。N2 前三份同名报告中该错误各 4 次，符合 A1 的错误优先级问题。 | F:520；round2/final/run-1 至 run-3 |
| 7 | telemetry-base-17 | automatic compaction checks >= 1 | 1/0 → 1/1 | 覆盖变化。检查值 1→0，本轮确实漏测。阶段 0 full-test 同名报告和 N2 前三轮同名报告的值也为 0。按 C2 跟踪。 | F:155；stage-0/full-test 同名 coverage |
| 8 | telemetry-base-17 | 新类别：无效 Update 的 Q retained | 16/0 → 16/4 | 既有问题。此项与第 6 项共用 4 个事件。 | F:520；同第 6 项 |
| 9 | telemetry-base-17 | 新类别：普通写入的 Q retained | 294/0 → 294/81 | 既有问题。此项与第 5 项共用 81 个事件。 | F:205；同第 5 项 |
| 10 | telemetry-base-65537 | 精确查询 | 0/0 → 136/4 | 覆盖变化。基线在 queryability barrier 中止，精确查询无观测。当前 F18 DECIMAL 在 final、continue 和两种可见性下各失败一次，均为 K1。 | B:3151；F:4002 |
| 11 | telemetry-base-65537 | 区间查询 | 68/2 → 136/4 | 覆盖变化。两侧唯一失败的 SQL 是 F18 DECIMAL，该 SQL 2/2→4/4。 | B:2952；F:3315 |
| 12 | telemetry-base-65537 | compaction workspace 采样错误 | 68/0 → 136/4 | 待判定。当前确有 ResourceExhausted；本 seed 旧样本未见该错误。基线的 compaction 检查数为 0，当前为 7。没有等量维护尝试或失败时的 workspace 占用可供对照。 | F:104；两侧 coverage |
| 13 | telemetry-base-65537 | 新类别：精确查询 Unsupported/Dynamic target type | F18 DECIMAL 0/0 → 4/4 | 覆盖变化。基线无精确查询观测，基线的区间查询已暴露同一 K1 错误。 | B:2952、3151；F:4002 |
| 14 | telemetry-shredded-17 | 普通写入 | 293/105 → 293/107 | 既有问题。Q retained 为 65→70，query memory 为 40→37。失败的 Put 为 42→42、Update 为 26→27、Delete 为 37→38。两侧均未完成后续固定查询。 | B:200、275；F:127、207 |
| 15 | telemetry-shredded-17 | 无效 Update | 16/3 → 16/4 | 既有问题。全部为 A1 的 Q retained 错误。阶段 0 full-test 同名报告也有 4 次。 | B:640；F:577；stage-0/full-test |
| 16 | telemetry-shredded-65537 | 精确查询 | 0/0 → 136/12 | 覆盖变化。基线在 queryability barrier 中止。当前 F18 DECIMAL 失败 4 次；Q19、Q20 各失败 4 次。分别匹配 K1、N1。 | B:3161；F:3947、4009 |
| 17 | telemetry-shredded-65537 | 区间查询 | 68/6 → 136/12 | 覆盖变化。F18 DECIMAL、Q19、Q20 各由 2/2 变为 4/4。错误类别分别为 Unsupported、Corruption、Corruption。 | B:2912、2962；F:3265、3315 |
| 18 | telemetry-shredded-65537 | compaction workspace 采样错误 | 68/0 → 136/8 | 待判定。基线 compaction 检查数为 0，当前为 12。样本既有 checks=0，也有文件数下降后 checks=1 的记录。错误样本未标识独立尝试或额度持有者。 | F:100、125；两侧 coverage |
| 19 | telemetry-shredded-65537 | 新类别：精确查询 Unsupported/Dynamic target type | F18 DECIMAL 0/0 → 4/4 | 覆盖变化。基线无精确查询观测；区间查询中已有 K1。N2 前 followup/golden 同名精确查询也有 2 次同错误。 | B:2962；F:4009 |
| 20 | telemetry-shredded-65537 | 新类别：精确查询 Corruption | Q19、Q20 合计 0/0 → 8/8 | 覆盖变化。基线无精确查询观测；基线区间查询已有这两条 SQL 的 Corruption。当前的具体错误是空字段 StructArray 长度，符合 N1。N2 前 followup/golden 同名精确查询也有 4 次同错误。 | B:2912；F:3947；followup/golden 同名报告 |

历史证据中的 `round2/final` 位于 `tmp/golden-workload-test/`。对第 2、12、18 项，读取 `tmp/` 留存的同名候选报告（排除 N2 实现目录和可覆盖的 golden-results）后，第 2 项在 20 份同名文件中均无 R01 对应的 query memory grant；后两项各在 16 份同名文件中均无对应 compaction workspace 样本。这是按文件核对，其中可能有重复归档，不能把文件数当作独立试验次数。seed 101 的历史错误证明该资源症状早已存在；它无法解释 seed 65537 在两种 profile 下的发生条件。当前证据不足以判断这三项的版本归属。

本轮仅核读既有报告、日志与源码，未运行 workload、构建、测试或基准。既有比较器和报告保持原状；没有生成需清理的构建产物、测试数据或 fixture。

## 阶段 1 交接复核：L2 告警 2、12、18

本轮按“本次交接入口”核查三个问题。验收条件是用指定报告和源码确定每项能证明的触发条件，并判定证据是否足以改变版本归属。本轮只更新本进度文件。下文沿用上表的 B（阶段 0）和 F（阶段 1）报告目录。工作区起点如下。

```text
$ git branch --show-current
docs/readme-product
$ git rev-parse --short HEAD
bb36b94
$ git status --short
?? .openrouter_key_env
?? golden-workload-test-design.md
?? untrack_docs/
```

F 报告生成于提交前。B、F 报告头均记录当时的 HEAD `bd705a8`。报告只读取 HEAD，不记录未提交差异（`src/golden/report.rs:29`）。本轮沿用交接指定的报告对。两个提交间的源码差异涉及查询规划和 golden。查询额度计算、compaction 额度池和 L2 采样循环在两个提交间相同。

### 2 · ledger/shredded/17 的 R01 RealTime

| 同一条 R01 SQL | RealTime 执行 / 失败 | 最接近的 I 窗口与判定 | 前后相邻 Indexed 查询的 Q | 查询结束后该表的 `q_retained_bytes` |
| --- | --- | --- | --- | --- |
| B | 5 / 0 | [126,131]，PASS（2624–2628 行） | 55（2619、2654 行） | 905814304（57 行） |
| F | 4 / 1 | [128,130]，FAIL，零行并返回 `query memory grant`（2542–2546 行） | 54（2537、2572 行） | 895195360（45 行） |

L2 在每次查询前后读取 watermark，随后记录一个维护样本。循环结束后，L2 按原顺序输出区间查询（`src/golden/continuous.rs:32`、`:83`、`:106`、`:199`）。因此上表能按序号配对。Q 在同一表历史中单调推进。两侧相邻的 Indexed 查询分别将当次 Q 限定在 55 和 54。RealTime 捕获尚未索引的记录区间 (Q,I]（`src/engine/write/table.rs:349`）。据此，B 的捕获窗口允许 71–76 个 revision，F 允许 74–76 个。报告没有记录实际捕获的 I。相交的窗口不能给出相同的输入记录或申请字节数。

源码限定了直接触发条件。R01 使用默认查询额度。单查询上限为 512 MiB，共享查询池为 1024 MiB，每个算子实例的最低额度为 16 MiB（`src/golden/queries.rs:13`、`src/golden/mod.rs:47`、`src/engine/write/publication_tests.rs:296`、`src/engine/write/tests/fixtures.rs:60`、`src/common/config/query.rs:178`、`src/engine/query/request.rs:86`）。准入先检查算子最低额度之和，再加上所捕获记录各自的 `q_workspace` 和 `Q retained`。申请超过硬上限时，准入返回报告中的错误。其他查询占用共享池而使剩余额度暂时不足时，准入等待释放后重试（`src/engine/query/memory.rs:67`、`:90`、`:98`、`:114`、`:135`，`src/engine/query/snapshot.rs:181`）。因此可推断 F 当次所需额度超过 512 MiB。报告中的 `q_retained_bytes` 来自写入资源账本，统计整张表的历史用量（`src/engine/write/index_tests.rs:30`）。它不能量出捕获区间的申请额或共享查询池的剩余额度。

**归属仍为待判定。** B 中 R05 已出现同类错误（2589 行），F 中 R05 也出现该错误（2507 行）。B 的 R01 在重叠窗口成功。R01 的三个排序键为 Binary、时间戳和 Int32，均保留原排序表达式（`src/golden/mod.rs:95`、`src/engine/query/ordering/sort.rs:15`）。两侧缺少准入时实际捕获的 I、算子实例数、增量申请字节数及同时刻共享池的占用。这些数据才能比较 R01 距离上限的差额，以及并发等待是否改变了捕获时点。

### 12、18 · telemetry/65537 的 compaction workspace

| 告警 | B 维护样本 | F 首组错误（checks=0） | F 第二组错误（checks=1） | F 最终完成的选择检查 |
| --- | --- | --- | --- | --- |
| 12 · base | 68 个，0 个错误。最后一次采样的 checkpoint 为 24，2 个 base 文件 | 104 行，6 个文件。105 行错误清除 | 126–128 行，1 个文件。129 行错误清除 | 7（157 行） |
| 18 · shredded | 68 个，0 个错误。最后一次采样的 checkpoint 为 26，2 个 base 文件 | 100–103 行，5 个文件。104 行错误清除 | 125–128 行，1 个文件。129 行错误清除 | 12（157 行） |

两个 F 报告各有 136 个维护样本。全部 workspace 错误样本都在 checkpoint 293。每个 profile 至少发生两次失败，依据是两组样本之间有已清除的错误状态。文件数随后下降一次。B 的两个 profile 到覆盖检查时均为 `checks=0`（各 89 行），随后停在 queryability barrier（base 3151 行，shredded 3161 行）。B 没有采到与 F 两组错误对应的维护状态。

配置和调用路径还能限定额度占用。四份报告第 3 行均给出 `compaction.workers=1`、`compaction.memory_bytes=67108864`。该服务按两者乘积建立专用池，选择候选和构建候选均一次借走 64 MiB。池内余量小于申请额时，`try_borrow` 立即返回 `ResourceExhausted`（`src/common/config/maintenance.rs:41`、`src/engine/write/table/service.rs:94`、`src/engine/write/analytics.rs:316`、`src/engine/resources.rs:334`）。由此可推断，每次这类借用失败时，另一个借用占用整池，余量为 0。这个数来自配置和源码，报告没有直接测量余额。

首组还可以缩小持有者范围。两份 F 报告中，telemetry 尚未完成首次选择（`checks=0`），因此还没有可调度的本表构建。选择过程先取得全服务唯一的 `maintenance_cpu` 许可，再短暂借用 workspace，并在释放许可前归还 workspace。构建路径单独借用同一个池。该 L2 数据库只运行 telemetry 和 ledger 两张表。据此推断，首组中 telemetry 的选择与 ledger 构建借出的 workspace 重叠。报告没有记录该次 ledger 构建的身份或租约起止时间（`src/engine/write/table/service.rs:139`、`src/engine/write/compaction.rs:542`、`:588`、`src/engine/write/compaction/schedule.rs:47`、`src/engine/write/checkpoint_build/build.rs:46`、`src/golden/continuous.rs:323`）。

`checks` 在完成候选选择后才递增，同时清除上次错误。选择阶段的 workspace 拒绝发生在递增之前。后续样本可以反复读取同一个错误（`src/engine/write/compaction.rs:549`、`:590`、`:780`、`src/engine/write/compaction/schedule.rs:98`）。样本中的 `attempts`、`builds` 和 `waiting_for_workspace` 均来自 checkpoint（`src/golden/continuous.rs:88`）。两个表也分别在自己的查询结束后采样。报告行号不能跨表对齐到同一个借用时刻。

**12 和 18 均保留待判定。** 现有证据给出了池占用和失败次数下界。两侧仍缺少可逐次配对的维护尝试、每次选择或构建的身份、同一时刻的持有者与释放记录。现有资料无法确定每组内的失败次数，也无法把第二组的样本逐项归给具体任务。

**阶段 1 仍为待判定。** 20 项告警的归属为 8 项既有问题、9 项覆盖变化、3 项待判定，已确认新增退化为 0 项。T-1～T-4 和 N2 的已有专项判定仍为通过。只读 Python 核查已对六份报告的 R01 窗口、对应样本、workspace 错误行段和覆盖计数逐项断言，退出码为 0。本轮采用自查。工作停在阶段 1。本轮未修改代码，未重跑 workload、构建、测试或基准。核查没有产生需要清理的文件。

## 阶段 1 最小观测方案

**评审目标。** 在相同输入和受控事件顺序下，判断版本是否改变了 R01 的准入结果，或改变了 telemetry 的 workspace 借用结果。第 229 行起的六份历史报告是调查起点。报告不能提供过去的逐次准入决定或租约事件。以下字段和对照均为拟议工作。

本轮开工记录如下。B 指基线代码，F 指当前代码。未来对照分别使用 `bd705a8` 和 `bb36b94`。

```text
$ git branch --show-current
docs/readme-product
$ git rev-parse --short HEAD
bb36b94
$ git status --short
?? .openrouter_key_env
?? golden-workload-test-design.md
?? untrack_docs/
```

### 告警 2 · 关联一次 R01 的全部准入决定

**复用现有观测。** L2 已记录表、完整 SQL、可见性、外层 I 窗口和最终判定（`src/golden/continuous.rs:83`、`:218`）。B 的 R01 在 [126,131] 通过，F 在 [128,130] 返回 `query memory grant`。写入账本的 `q_retained_bytes` 无法给出这次 grant。查询注册已有数据库内唯一的 `QueryId`，规划已有实际算子实例数（`src/engine/query/mod.rs:178`、`:281`）。

| 观测位置 | 拟记录的最少数据 |
| --- | --- |
| 一次 R01 调用 | L2 为本表每次 R01 RealTime 调用编号。查询注册时把调用编号、history 和 `QueryId` 关联，覆盖返回 cursor 前的拒绝。完整 SQL、profile、seed 和配置每轮只记录一次。 |
| 捕获视图 | `WriteTable::pin_active_write` 在同一 publication 锁内取得 Q 和 I（`src/engine/write/table.rs:384`）。诊断从本次已捕获的 snapshot 取 Q 和增量终点 I；空增量记 I=Q（`src/engine/query/snapshot.rs:74`、`src/engine/storage/runs.rs:25`）。每次准入循环按 `QueryId` 编号。未捕获的分支将 I/Q 留空。 |
| 计算并执行准入 | `QueryMemory::admit` 记录实例数、每实例最低字节数、增量字节数及单查询和共享池两个上限（`src/engine/query/memory.rs:67`、`:97`）。最低额度 M = 实例数 × 每实例最低字节数。增量 D 来自现有 `Increment::grant_bytes` 对 (Q,I] 的计算（`src/engine/query/snapshot.rs:181`）。复用该计算结果即可。总申请 G = M + D，单位为字节。若 M 已超限，保留提前拒绝分支，D 留空。 |
| 等待与结果 | 同一查询依序记录进入 FIFO、取得队首、每次容量检查读到的共享池已用量、本查询已用量、`try_grow` 的实际结果、内存等待及唤醒、最终准入或拒绝分支。记录稳定递增的事件序号。`QueryMemoryView::try_grow` 能区分本查询额度检查失败与下层共享池拒绝（`src/engine/query/memory.rs:90`、`:114`、`:135`、`:212`）。池余额是读取瞬间的值；并发更新时以实际分支判定原因。 |

**可推翻的解释。** 若 M 或 G 超过适用硬上限且命中对应拒绝分支，则该次申请即使独占共享池也无法成功。若两项均在上限内，轨迹却将同一请求标为硬上限拒绝，则该解释与记录冲突，须先核对事件关联。单查询恰好等于上限时，该分支允许继续申请。

共享池占用还可能推迟捕获。直接证据是 R01 因余额不足而等待，或释放前一次 snapshot 后等待，随后在另一 I/Q 上计算了超限的 grant。受控对照还须证明：去掉该次共享池占用后，R01 在较早的视图成功。若 R01 取得队首后首次捕获即超限，且空池对照在同一视图也超限，则可排除本次准入循环因共享池等待而改变结果。若延迟只出现在 FIFO 队首之前，须关联前序队首的内存等待与释放；仅凭排队时长无法归因。

**最小前后对照。** 两版均用 ledger/shredded/17 的原 R01，通过真实查询入口执行。两侧回放同一有序写入前缀，核对批次内容、schema、顺序和提交结果。用屏障固定索引推进到 Q 的位置，再将相同的后续写入推进到 I。固定查询线程数和配置（每实例 16 MiB、单查询 512 MiB、共享池 1024 MiB）。保持实例数和 G 为观测结果，避免预先固定版本可能改变的量。

1. 先从新轨迹选取一次能代表失败的实际捕获状态；两版各执行一次空池 R01，核对 I/Q、M、D、G、拒绝分支和 golden 判定。若输入无法配对，此对照保留待判定。
2. 若轨迹出现内存等待，再从同一个较早视图做成对干预。两版都在一次运行中让 R01 先于后续写入执行，在另一次运行中让同一受控持有者占用相同字节，确认 R01 进入内存等待，再推进相同写入并释放占用。复用 `src/engine/write/admission_query_tests.rs:316` 的等待和释放方法。过限时保留真实错误，等待时保留每次重捕获的 I/Q。

| 版本归属 | 支持该判定的观测 |
| --- | --- |
| 本次改动引入退化 | 相同输入、外部顺序和配置下，B 通过、F 稳定失败。轨迹定位到相同捕获状态下 M、D 或准入分支的差异，或定位到相同外部占用下仅 F 发生的等待与重捕获，并能在控制该环节后消除结果差异。 |
| 既有问题 | B 也在可比的 R01 状态命中相同超限分支，F 复现同一机制。此结果确认症状已存在。发生频率的变化需要另外的证据。 |
| 待判定 | 仅外层 revision 窗口重叠、写入前缀不同、两侧都未触发，或只观测到一次未解释的时序差异。 |

### 告警 12、18 · 关联两张表的 workspace 借用和归还

**复用现有观测。** 两个 profile 的 F 报告都在 checkpoint 293 采到两组错误。base 有 4 个错误样本，shredded 有 8 个，两组之间错误已清除。每个 profile 至少有两次失败。B 的最后采样 checkpoint 分别是 24 和 26，完成的选择检查均为 0。继续使用报告中的 checkpoint、文件数、`compaction.checks` 和 `compaction.failure` 定位阶段。样本的 `attempts` 属于 checkpoint。两个表各自的采样序号不能确定跨表借还顺序。

| 观测位置 | 拟记录的最少数据 |
| --- | --- |
| 接受一次维护尝试 | 在 `Idle → Checking` 时给本 history 分配递增的尝试编号，记录表、history 和目标 checkpoint。已有尝试返回同一 ticket 时沿用原编号（`src/engine/write/compaction/work.rs:161`）。调度器把编号带入选择和后续构建。配对输入时记录目录 generation；已选出候选时复用其输入文件集合或等价的布局摘要。 |
| 试借及实际归还 | 选择在 `src/engine/write/compaction.rs:549` 借用；构建在 `src/engine/write/checkpoint_build/build.rs:46` 借用。两者均经过 `src/engine/write/analytics.rs:316`。只对该专用池，在 `ReservedPool::try_borrow` 的锁内记录池内事件序号、history、尝试编号、选择或构建、所需字节、借前可用字节、成功或错误。成功事件的序号兼作租约编号。`Loan::drop` 在同一锁内合回字节时记录归还序号和租约编号（`src/engine/resources.rs:334`、`:378`）。 |
| 错误采样 | 将被拒绝的借用事件序号与该次错误一起写入诊断状态。选择失败发布于 `src/engine/write/compaction/schedule.rs:98`；构建结果经 `src/engine/write/compaction/work.rs:242` 和 `src/engine/write/compaction.rs:658` 发布。错误清除或替换时同步清除或替换序号。L2 的 `maintenance_sample` 在读取同一错误状态时取出该序号，写入相应样本（`src/engine/write/compaction.rs:780`、`src/golden/continuous.rs:88`）。 |

每个数据库按池内序号合并两张表的事件。一次成功借用至对应归还之间，租约持有者就是该 history、尝试和阶段。在 1 worker、64 MiB 整池借用的配置下，拒绝时应能找到唯一尚未归还的租约。若找不到，先检查轨迹完整性。相邻或不相邻的样本只要引用同一拒绝序号，就只计一次拒绝。不同拒绝序号分别计借用失败，再按不同尝试编号计独立维护尝试。事件流也保留两次查询采样之间发生并清除的错误。

**最小前后对照。** 两版都保留 telemetry 和 ledger 两张表、seed 65537 及相同维护配置。base 和 shredded 分别配对。每对使用相同有序写入及 checkpoint 边界，核对两表的布局、输入文件内容、候选条件和 workspace 容量。跨版本按表名、逻辑输入和受控步骤配对。随机 history ID 和租约编号只用于一次数据库运行内部的关联。

1. 按首组假设，让 ledger 构建在成功借出 workspace 后暂停，再让 telemetry 的真实选择路径试借一次。测试可复用 `src/engine/write/analytics_checkpoint_tests/compaction_lifecycle.rs:99` 中可暂停的读取器。在两版各自的轨迹中核对持有者、拒绝及最终归还。若自然轨迹显示第二组的持有者或阶段不同，仅为该组合另做配对。
2. 从同一初始状态执行释放在先的对照。等同一 ledger 租约实际归还后，再放行 telemetry 的试借。两版都应记录借前余额与结果。屏障必须位于资源锁外，不能阻断归还。仅在重叠时复现失败，可验证竞争机制；发生频率仍取决于自然调度。

| 版本归属 | 支持该判定的观测 |
| --- | --- |
| 本次改动引入退化 | 在相同维护输入和外部放行顺序下，B 的对应尝试成功、F 稳定失败。完整借还链将差异定位到 F 新增的申请、变化的需求或持有期，或在相同余额下改变的借用结果。若外部屏障强制两侧均重叠，该对照本身不能证明 F 更容易产生重叠。 |
| 既有问题 | 同一 profile 的 B、F 均在相同持有者和尝试阶段重叠时出现同一拒绝，释放在先时均借用成功。该结论只覆盖已与历史告警对应的失败机制。 |
| 待判定 | 基线未到相应维护状态、第二组无可配对尝试、只看到样本数变化，或两版的自然运行恰好出现不同重叠顺序。两个 profile 分别判定，未解释的错误组单独保留。 |

### 拟议实施与评审停止点

实施时，两版需要同一份仅测试时启用的诊断改动。改动包括 R01 调用与准入事件关联、compaction 尝试与专用池租约关联，以及上述屏障。事件先写入有界内存，运行结束后单独导出。若缓冲区溢出或借还序列不完整，该轮保留并标为证据不足。事件采集不在锁内格式化或写文件，golden 的原判定继续记录全部结果。

拟先在两版分别对 seed 17、65537 各运行一次现有双表入口 `cargo test --locked --lib golden::continuous::continuous_writers -- --exact`。通过现有 `KIVODB_GOLDEN_SEED` 选择 seed。该入口本身遍历两个 profile（`src/golden/continuous.rs:317`）；采集只针对上述场景。四次运行分目录保留代码提交、诊断差异、锁文件、配置、输入顺序、原报告、退出码和事件。随后仅对已辨认的状态执行上面的成对复现；出现 B/F 分歧时用相同屏障重复该对照。若没有捕获到可比状态，记录缺口，不以未复现作通过判定，也不以新报告替换历史报告。

本轮只读核对了两版源码位置、现有观测和测试入口。本轮仅追加本方案，未修改代码，未运行 workload、构建、测试或基准，也未生成需清理的产物。**当前停止点为方案评审。** 三项告警及阶段 1 综合判定继续保留待判定。

## 最小观测方案的架构评审决定

采用两版受控定向对照，调整第 278 行方案的顺序。四次 continuous_writers 自然运行各自遍历两个 profile，无法固定查询捕获视图或两表资源借还顺序，本轮不以此为先决条件。两版的 query/memory.rs、query/snapshot.rs、resources.rs、compaction 选择与构建、golden/continuous.rs 对应代码一致。查询规划入口有差异，R01 仍需经真实入口取得实际实例数。

R01 优先比较同一有序写入前缀、同一 Q/I、空共享池时的准入决定；区分捕获前最低额度超限、捕获后总额度超限和临时容量不足等待。compaction 使用真实选择/构建和锁外屏障，分别比较占用期间与实际归还之后的借用。该实验可验证两版的机制；它不能恢复历史第二组的持有者，也不能推断自然发生频率。诊断限于测试路径，按定向实验所需程度增加观测。新 session 的输入与验收条件已写入统一修复 prompt 的“两版受控定向对照”。

评审仅核对源码、提交差异和已有方案，更新两份本地任务记录。未实施诊断或运行构建、测试、workload、基准。阶段 1 与三项告警仍待判定。定向实验待用户授权。

## 阶段 1 验收表与 golden 正确性验收边界（待评审）

**本次指定 workload 未满足约定。阶段 1 按现行 §3.2 仍为待判定。** 前者已有查询错误和必测路径未覆盖的直接证据。后者还涉及阶段专项、允许跟踪的基线缺口，以及三项 L2 告警的版本归属。本节沿用第 194 行的 20 项复核表和第 229 行的六份报告复核，不改原始判定。

```text
$ git branch --show-current
docs/readme-product
$ git rev-parse --short HEAD
bb36b94
$ git status --short
?? .openrouter_key_env
?? golden-workload-test-design.md
?? untrack_docs/
```

下文 B 为 `tmp/unified-fix/stage-0/run-1/`，F 为 `tmp/unified-fix/stage-1/n2-implementation/final/golden/`。阶段 1 验证日志在 F 的上级目录。设计依据为 `golden-workload-test-design.md` §2、§9、§10.4。

### 三个入口实际检查什么

| 层级与触发条件 | 可重复构造的部分 | 每次执行的正确性判据及证据 |
| --- | --- | --- |
| L1 阶段结束后的精确比较 | `staged_table → staged → compare` 按表、profile 和 seed 生成操作，逐个阶段建立目标状态。例如 B 阶段暂停索引，让 Q<I，比较完成后恢复索引。检查使用没有前台写入穿插的比较窗口。 | I 表示已摄取的 revision，Q 表示 Indexed 查询可见的 revision，C 表示已完成 checkpoint 的 revision。测试先检查阶段条件，再用一次读取的 I/Q 分别构造 RealTime 的 model@I 和 Indexed 的 model@Q。普通查询须无错误且列名和全部有序行相同。E01–E05 须符合 §10.4 的错误类别、零行及参考模型错误条件。例见 F 的 `L1-ledger-base-17.result:624`。源码见 `src/golden/stages.rs:99`、`:225`、`:555`、`:645`、`:709`。 |
| L2 两张表并发读写及自动维护 | `continuous_writers` 固定两个表、每表两个 writer、输入生成规则和配置。运行时决定写入提交顺序、查询次数、捕获视图和维护借还顺序。 | 测试按各表实际提交的 revision 回放成功写入并检查 affected_rows。普通区间查询须无错误，且全部输出匹配 [lo,hi] 内**同一个** model@r。RealTime 取 I 窗口，Indexed 取 Q 窗口。测试另检查自动维护覆盖，等待 Q 追上 I 后精确比较，继续写入并等待 checkpoint 后再精确比较。源码见 `src/golden/continuous.rs:32`、`:119`、`:135`、`:199`、`:232`、`:265`、`:317`。 |
| L3 崩溃与恢复 | `recovery → scenario` 对 history、checkpoint、compaction、reclaim、reopen 的命名点启动子进程；`mid_write` 在写入意图和已接受操作的 ID 记入客户端日志后直接退出。两条入口均取首个 seed 和 base profile。父进程检查退出码 86。 | 对有 operation ID 的操作，已确认项必须解析为原结果，身份必须一致；未确认项允许 Committed 或 NotCommitted，Pending 失败。测试只按 revision 回放 Committed 项，核对 affected_rows、恢复后的查询、续写和 checkpoint 后的查询。固定崩溃点容许未确认操作有不同的合法结果。源码见 `src/common/test_support.rs:5`、`src/golden/crash.rs:43`、`:75`、`:147`、`:173`、`:203`、`:238`、`:254`。 |

### 阶段 1 验收表

| 验收问题 | 判定 | 指定运行或专项的证据 |
| --- | --- | --- |
| 整次 workload 是否满足设计 §2 | **未满足** | F 有 60 份最终报告，6 PASS、54 FAIL。按层级为 L1 4/30 PASS、L2 0/14、L3 0/14、anchor 2/2。`golden.exit` 为 101；`golden.log` 记录 9 个测试函数失败。 |
| T-1～T-4、§10.4 和 N2 专项 | **通过** | `golden-audit.log` 中 Binary 长度、signum、E04、Decimal JSON 和原类型各 120/120。E04 的 120 次 ComponentFailed 符合已决定的本阶段规则；60 份报告的 K3 计数均为 0，K1 的 480 个 DECIMAL 提取 FAIL 保留。N2 指定的前三轮每轮 F20 1680/1680、F23 6960/6960，6 份同名 summary 三轮逐字节相同。见 `acceptance/readings-verification.log`、`acceptance/summary-bytes.log`。 |
| L1/L3 的比较与覆盖 | **可比项普通退化 0，仍有已知缺口** | `golden-compare.log:1159` 给出比较结果。F 的 L1 已执行的 coverage 行 336/336 通过；K5 阻止 static_cols 建表，后续检查仍为 BLOCKED（例见 `L1-static_cols-base-17.result:776`）。L3 的退出码覆盖 14/14，resolve 476/476 通过。14 份 L3 报告仍为 FAIL。例如 `L3-mid_write-mid_write-base-17.result:1329` 的 resolve 为 44/44，普通查询为 136/132（执行数/通过数）。 |
| L2 必测维护路径 | **未全部覆盖** | F 的 14 份 L2 报告含两个单表对照。42 项维护覆盖中 20 PASS、22 COVERAGE-MISSED。漏测分别为 checkpoint 推进次数不足 2 项、文件数未下降 10 项、compaction 检查不足 10 项。B 为 13 PASS、29 COVERAGE-MISSED。第 7 项中 telemetry/base/17 的 compaction 检查从 B 的 1 变为 F 的 0（同名报告 155–159 行）。整体覆盖增加不能补足这一项。 |
| 跨版本 L2 告警及本阶段状态 | **现行 §3.2：待判定** | 比较器退出 1，报告 20 项告警。第 194 行起已逐项审查：8 项既有问题、9 项覆盖变化、3 项版本归属待判定，已确认新增退化 0 项。下面三项沿用原编号和归属。 |

### 三项告警的实际判定

以下维护覆盖按“checkpoint 推进次数 / base 文件数下降次数 / 已完成的 compaction 选择检查数”列出。三个门槛依次为 ≥2、≥1、≥1。比较器出处均指 F 上级目录的 `golden-compare.log`。

| 告警 | 用户可见结果、原始 verdict 与比较器来源 | 必测覆盖、维护采样与产品诊断 |
| --- | --- | --- |
| 2 · ledger/shredded/17 | F 的 R01 RealTime 在 [128,130] 返回零行和 `ResourceExhausted { resource: "query memory grant" }`。参考模型匹配到 128，但普通查询要求成功结束，因此该条 **FAIL**（F:2542–2546）。B 的同条 SQL 在 [126,131] PASS（B:2624–2628）。比较器第 1123 行告警来自全部区间查询失败数 6→7；实际执行数 60→48。R01 RealTime 自身为 5 次全过→4 次中失败 1 次。 | B、F 维护覆盖均为 0/0/0，各有 3 项 COVERAGE-MISSED；两侧 queryability barrier 均未完成，固定精确查询无观测（B:2687–2692，F:2605–2610）。查询后的写入资源样本无法说明准入时的查询池余额。产品允许超出硬上限时显式拒绝；共享池暂时不足时准入可以等待并重捕获。工作负载要求这条普通查询成功。错误已足以判该次执行失败；N3 相关产品诊断另查本配置下的申请额和承载目标。见 `docs/read-path.md:59`、`src/engine/query/memory.rs:67` 和第 246 行起复核。 |
| 12 · telemetry/base/65537 | F 在 136 个样本中有 4 个 `compaction.failure=ResourceExhausted/compaction workspace`（F:104、126–128）；B 的 68 个样本均无此状态。比较器第 1141 行从样本中识别出同名报告新增的错误类别。该字段没有独立的 `[operation] FAIL`。F 报告末尾为 **FAIL**；区间及精确查询各有 4 个 K1 失败，operations 294/294 通过（F:4833–4834）。 | B 覆盖 2/0/0，后两项 COVERAGE-MISSED；barrier 中止。F 覆盖 6/1/7，三项 PASS，final、continue 精确查询均执行。F 的两组错误之间状态已清除，至少两次失败。B 没有到达对应状态，无法逐次比较。证据见 B:78–91、3151，F:146–159。 |
| 18 · telemetry/shredded/65537 | F 在 136 个样本中有 8 个同类错误（F:100–103、125–128）；B 的 68 个样本均无此状态。比较器第 1153 行也是样本类别告警。workspace 字段没有独立操作 verdict。F 报告末尾为 **FAIL**；区间及精确查询各有 12 个失败，分别涉及 F18 的 K1 和 Q19、Q20 的 N1。operations 294/294 通过（F:4861–4862）。 | B 覆盖 2/0/0，后两项 COVERAGE-MISSED；barrier 中止。F 覆盖 5/1/12，三项 PASS，final、continue 均执行。两组样本至少对应两次失败。历史第二组的持有者及独立尝试总数仍未知。证据见 B:78–91、3161，F:146–159。 |

**12、18 的契约边界。** 现实现允许一次自动选择或构建在 64 MiB 专用池已借出时立即返回资源错误。自动调度器提交请求后不等待该 ticket；状态 API 暴露上次尝试的错误。L2 打印 `sample.compaction.failure`，并另对顶层 `sample.failure` 生成失败项。调用方明确等待的维护操作若返回错误，适用设计 §2 第 7 项；自动维护还必须达到 §9 进度门槛。这里的样本证明维护尝试确实失败过，但无法证明前台调用收到同一错误。若 §2 第 7 项还要求每次内部自动尝试都成功，当前实现缺少对此字段的独立 verdict。这是验收契约需要决定的边界。见 `src/engine/write/maintenance.rs:286`、`:299`、`:759`，`src/engine/write/compaction/schedule.rs:98`，`src/engine/resources.rs:334`，`src/golden/continuous.rs:88`，`tmp/unified-fix/compare.py:114`、`:177`、`:185`。

### §3.2 跨版本比较与阶段判定（替换文案草案）

1. **保全每轮证据。** 按设计 §2 和本阶段书面目标验收。保留指定基线、所有原报告、退出码、FAIL、COVERAGE-MISSED、BLOCKED 和跳过项。记录提交、入口、配置、profile、seed 和并发条件；各轮使用独立目录。固定 seed 约束输入生成规则，自然调度决定提交、捕获、借用和释放的实际顺序。
2. **判定本次执行。** 对有完整证据的实际操作逐项判定。普通读写和要求成功的维护调用必须成功；预期错误按该用例的类别、输出行数及状态不变量判定。L1 比较相应 watermark 的完整结果。L2 每次成功查询都必须匹配自身窗口内某一个完整模型状态。L3 必须到达指定崩溃点，并满足客户端日志所允许的恢复结果及恢复后的精确比较。一次明确违约就足以判该项及本轮 workload 失败。之后的成功执行不能抵消该失败。产品在硬额度下允许的资源错误仍可能违反该 workload 的成功预期。
3. **逐项判覆盖和可判定性。** 列出必测路径、构造条件、实际次数和观察值。固定路径缺失或规定门槛未达到时，判该轮覆盖不通过，并保留未覆盖路径。中途返回产品错误或触发规定超时时，该步骤按原契约判失败，后续未执行的检查标明无观测。若参考模型失效、输入或日志损坏、报告缺失，导致缺少可靠的预期或实际结果，则对应产品正确性记为无法判定，阶段不能据此通过；保留工具原 verdict 和其他已证实的失败。自然并发循环可有不同执行次数。
4. **解释维护样本。** 分别记录调用返回值、后台尝试状态和必测覆盖。重复读取上次错误只证明出现过该状态。仅在证据能区分独立尝试时报告次数或下界。若契约禁止某项状态，一次可信观察即可判该断言失败。若契约只规定调用结果和维护进度，按实际返回值和门槛判定，并保留后台错误用于产品诊断。尚未约定的内部错误另列契约缺口，并保留其对已约定行为的实际影响。
5. **做指定版本比较。** 使用 `tmp/unified-fix/compare.py` 生成差异，将工具输出与人工归属分开。L1/L3 按报告、阶段、可见性、操作身份及完整 SQL 配对；审查原 PASS 变差、固定项消失、已有 FAIL 类别变化以及 SQL 替换，逐条注明获准的等价替换。L2 按操作或 SQL 身份分别记录应执行次数（如有）、实际执行数、失败数、类别及覆盖。基线未执行时记“基线无观测”。对每项差异标明已确认退化、既有问题、覆盖变化或待判定，并引原报告。比较器告警、失败样本数和一次自然运行的发生率差异都不能单独证明版本因果。
6. **分别作出阶段决定和产品决定。** 阶段通过要求其专项和必测覆盖通过，固定可比项无未经批准的变差，且影响阶段目标的正确性问题已处理。已有基线缺口按原任务编号及批准范围跟踪。凡本阶段仍要求成功的操作或覆盖，已知失败仍阻塞阶段通过。若可靠报告已决定执行结果，只有版本归属未明，保留产品诊断项；仅当归属会改变本阶段验收结论时，阶段继续待判定。未确认的契约或失效的判据若影响验收，阶段也继续待判定。
7. **按声明选择复现要求。** 修复具体缺陷须说明触发条件，并按修复任务做去掉修复失败、恢复修复通过的反向检查。声称版本引入退化时须有同条件对照或能定位到变更的等效因果证据。通用 golden 验收不要求自然并发错误达到 100% 重现率。明确指定的连续轮数、稳定性和零失败目标仍分别执行，包括 N2 的前三轮和阶段 3、6 的绝对条件。

### 草案对阶段 1 的影响与待决契约

**若采用草案，首先变化的是阻塞理由。** R01 的本次 FAIL 已定；12、18 的必测维护覆盖已通过，后台失败及其版本归属单列。三项无需先完成两版复现才能判定这轮 workload。T-1～T-4 与 N2 的专项结论仍为通过。若阶段 1 要求本轮所有 L2 必测覆盖达标，22 项 COVERAGE-MISSED 已足以判覆盖不通过。若阶段 1 按 golden 修正及批准的 N2 专项收口，则须明确哪些产品和覆盖缺口可转入后续阶段，尤其是原本通过而本轮漏测的第 7 项（C2）。只有阶段内的固定项、必测覆盖、可比项和已批准缺口全部核清后，才能单列阶段通过。本轮不将该条件判为已满足。两种范围下，原始 workload 都是 FAIL。

| 待用户决定 | 首选方案及对验收的影响 |
| --- | --- |
| 告警 2：默认配置对这条合法 R01 有何承载保证？ | 保留硬额度及显式资源错误，保留本 workload 的普通查询成功预期。建议在 N3 诊断中决定此数据规模和未索引增量是否属于必须承载的范围。若属于，就须修正超限原因并验证该容量承诺；本轮 FAIL 有效。 |
| 告警 12、18：自动 compaction 的成功单位是每次尝试，还是一次对外完成及规定窗口内的进度？ | 建议对外等待的维护调用要求成功，自动维护以规定窗口内的可验证进度验收，并记录每次可确认的资源拒绝。若产品要求每次内部尝试均成功，须将可识别的尝试失败纳入独立断言。若允许暂时拒绝，须明确后续调度或等待的界限，以及达到何种条件应向调用方报告失败。两种选择均保留本轮的 4 和 8 个错误样本。 |

本轮自查重新统计了已有 B、F 报告的最终 verdict 和逐条 coverage，并核对了 F 的 14 个崩溃场景覆盖、476 个 resolve 结果、三项告警来源和三份历史退出码。以上统计均为读取旧文件所得。本轮只追加本节，未修改源码、比较器、设计文档或正式 §3.2，未启动两版复现、workload、构建、测试或基准。没有生成需清理的产物。工作停在条款和产品契约评审。

## 验收草案的架构评审与交接

采纳第 407 行草案对单轮执行、必测覆盖和版本归属的区分。正式 §3.2 的阶段退出条件保持现状，直到阶段 1 的范围取舍得到确认。本次 workload 已失败，阶段 1 仍待判定，T-1～T-4 和 N2 专项通过。

R01 在该 fixture 中仍须成功；错误结束即使匹配空行也判 FAIL。产品保留硬额度准入及显式资源错误。若要承诺这一数据规模和未索引增量在默认配置中必定可运行，须另立有边界的容量目标并验证，N3 负责相关诊断。自动 compaction 的 golden 判定采用外部调用完成结果、显式失败项和规定窗口内的进度与覆盖；内部 workspace 尝试失败仍完整记录。没有增加调度重试保证，也没有删除已有断言。两个 seed 65537 报告各自的三项覆盖通过，查询失败仍计 FAIL。

建议按阶段 1 原任务交付测试修正，将已确认的产品缺口留给对应阶段。第 7 项的覆盖由基线 PASS 变为 COVERAGE-MISSED；将它转入 C2 并允许阶段 1 收口需要明确范围决定。另有可在现有材料内核清的固定项证据：比较器按出现顺序配对未匹配语句，且在普通项目同为 FAIL 时跳过错误变化。下一轮只读核对 L1/L3 固定检查的身份、次数、判定和错误类别，保留批准替换及所有缺口。此评审仅更新本地 prompt 和进度文件，无构建或测试产物。

## N1 · 单独核实并修复 checkpoint 后的 Dynamic 路径读取

本轮仅处理用户单独放行的 N1。目标是在相同已提交数据上，Q19 数组分组和 Q20 深层求和在 checkpoint 前后、两种可见性及两个 profile 下均返回完整预期。验收使用独立列出的字面预期、模块回归和定向 L1 报告。阶段 1 仍待判定。诊断日志位于 `tmp/unified-fix/stage-2/n1/`；原报告保留在阶段 1 的 final/golden 目录。

```text
$ git branch --show-current
docs/readme-product
$ git rev-parse --short HEAD
bb36b94
$ git status --short
?? .openrouter_key_env
?? golden-workload-test-design.md
?? untrack_docs/
```

**判据与产品契约。** 原入口在 `src/golden/queries.rs:91` 定义 Q19，在第 100 行定义 Q20。阶段比较按 RealTime 的 I 或 Indexed 的 Q 选择参考快照，要求 SQL 无错误且完整有序输出一致（`src/golden/stages.rs:108`、`:239`）。参考端把模型快照注册为 MemTable（`src/golden/oracle.rs:191`）。本轮另用 Python 从两份 telemetry/17 报告读取成功 Put、Update 和 Delete，按实际 revision 和批内行序回放。脚本逐笔断言 affected_rows，并独立遍历 JSON。在 C 阶段，两份报告均为 I=Q=C=124、284 行。Q19 的 (tenant,item,count) 依次为 (t0,NULL,69)、(t0,a,38)、(t1,NULL,51)、(t1,a,32)、(t2,NULL,61)、(t2,a,33)。Q20 没有正值，SUM 返回一行 NULL。base 在两种可见性都通过，shredded 在两种可见性都返回 Corruption。详见 `historical-oracle.log` 和原 shredded 报告 1811、1822、2056、2067 行。读取契约规定 checkpoint 文件只改变 Dynamic 的物理布局，未拆分的值从残余数据重建（`docs/read-path.md:35`）。同一快照应返回相同逻辑结果。原判据可信，产品违约。

**最小复现。** 四行共用 tenant=t，主键 ts 依次为 1–4。前三行都有可拆分的标量 hot。前两行的 tags 均为 ["x"]，a.b.c.d.e 分别为 7、-3。第三行的 tags 是空数组，第四行的 value 是 SQL NULL。独立预期为 Q19 两组 (t,NULL,2)、(t,x,2)，Q20 一行 7。新 fixture 从原用例取完整 SQL，先校验参考输出，再经公开 Put 和 query/cursor 检查两个 profile、checkpoint 前后和两种可见性。修复前，base 和 checkpoint 前的检查通过，shredded 在 checkpoint 后返回原错误（`before.log`）。

**首次失败边界与修复。** 该 fixture 的数组和深层数值均留在残余 value 中。查询的路径投影保留 metadata、value 和 object_present；当文件中没有命中的 typed 子列时，typed_value 投影为零字段 struct（`src/engine/query/path_projection.rs` 的 node）。Vortex 的投影批次经 Arrow 适配后交给 `conform::column_to`；KivoDB 的 `shredding::decode → unpack → node` 在为这个对象恢复有效位时调用 `StructArray::try_new`。该构造器从第一个子数组推断长度，零字段时立即返回 InvalidArgument。模块回归直接给 unpack 输入 3 行、零字段的合法 Arrow struct，绕过 Vortex 和 SQL，也得到同一错误（`before-with-storage.log`）。修复只改 KivoDB 构造 struct 的位置。node 调用带显式长度的 `StructArray::try_new_with_length`，每层传入对应对象或数组的真实行数。原 object_present 有效位和残余 value 继续按既有路径重建，构造器继续校验子数组及有效位的长度。修复后的同一投影、适配器、SQL 和依赖均可返回预期值。测试同时断言三行有效位为 true、false、true。实现见 `src/engine/storage/shredding/mod.rs:35`，定向用例见同目录 `tests.rs:8` 和 `src/golden/fixture_tests.rs:19`。

**反向检查。** `cargo test --locked --lib residual_path_` 在生产修复前 0/3 通过（退出 101），修复后 3/3 通过（退出 0）。另保留过未含修复、含相同三个用例的测试可执行文件；再次执行同一过滤器，三个用例均重现原错误（退出 101）。对应日志为 `before-with-storage.log`、`after.log`、`reverse.log`。公开路径只新增测试；现有 golden 的 SQL、参考模型、断言及资源上限没有改动。

**定向矩阵。** 本轮执行以下命令。两张表各自覆盖 A–J、三个 seed（17、101、65537）、base/shredded 和 RealTime/Indexed。核对程序按表、profile、seed、阶段、可见性、查询编号和完整请求逐项配对新旧报告。

```sh
KIVODB_GOLDEN_RESULT_DIR="$PWD/tmp/unified-fix/stage-2/n1/golden" cargo test --locked --lib -- --exact golden::stages::staged_telemetry golden::stages::staged_dyn_types
```

| 查询 | 修复后通过 / 执行 | 其中原 N1 FAIL 转 PASS | 其余结果 |
| --- | ---: | ---: | --- |
| Q19 数组元素分组 | 120 / 120 | 48 | 全部匹配参考行 |
| Q20 深层数值求和 | 120 / 120 | 48 | 全部匹配参考行 |
| T03 的 `$.x` 和 `$[0]` | 240 / 240 | 48 | 全部匹配参考行 |
| T03 的 `$.price` 转 `DECIMAL(18,4)` | 0 / 120 | 0 | 120 项仍返回既有 K1 的 Unsupported |

N1 专项通过。原 144 项 N1 全部转为 PASS。每张表的每个 seed 均获得相同的 base 和 shredded 失败数。12 份新报告的所有剩余 FAIL 共计 K1 600 项、K2 120 项；所有报告的覆盖项均通过，blocked=0。两项 L1 测试的总判定仍为 FAIL，命令退出 101。阶段 2 验收条目所写的“T03 全部通过”仍受 K1 阻塞。本轮止于 N1，阶段 1 仍待判定。逐项计数见 `matrix.log`，命令结果见 `golden.log`。本轮未运行完整 golden、L2、全库测试或 S3 e2e。

**相关检查。** `cargo fmt --check`、`git diff --check`、`cargo build --locked` 和 `cargo clippy --locked --all-targets -- -D warnings` 均退出 0。以下两次定向测试也退出 0。

| 命令 | 结果 | 日志 |
| --- | --- | --- |
| `cargo test --locked --lib -- write::dynamic_query_tests:: storage::tests::data_write:: storage::shredding::tests::` | 实际选中 10 个存储测试，全部通过 | `related.log` |
| `cargo test --locked --lib query_plan_tests::dynamic_query_tests::` | 11 个 Dynamic 查询测试通过，包含投影与全列读取对照及 checkpoint 后重启 | `dynamic.log` |

**报告保留与清理。** 本轮将新报告写入独立目录。SHA-256 校验确认两张表的 12 份阶段 1 原始报告均与修复前一致（`original.sha256`、`preserved.log`）。本轮按构建前路径清单移除了本轮新增的 1,844 个构建文件（逻辑大小 10,131,565,440 字节）和 12 个目录，并删除了反向检查用的旧二进制副本和临时路径清单。清理检查确认 12 个 workload fixture 临时目录均已释放。结果见 `cleanup.log`。

## N1 架构评审与 A1 交接

N1 专项通过。根因为 KivoDB 文件布局转换的实现错误：合法的零字段 typed struct 仍有行数和有效位，原 node 使用只能从子列推断长度的构造方式。生产差异在 shredding 模块的构造边界显式传入父数组长度；SQL 和依赖均保持原状。反向用例 3 项全部失败、正向 3 项通过；在 12 份定向报告中 Q19、Q20、T03 分别有 48 项原 N1 FAIL 转为 PASS。T03 的 DECIMAL 分支保留 K1 的 120 项 FAIL。N1 修复与测试目前位于工作区，HEAD 为 bb36b94。本次评审只核对源码和已有日志，未新增构建或测试产物。

下一项建议单独放行 A1：先验证 golden 的非法输入，再用同一无效请求和有效对照隔离 Q retained 的错误优先级。该任务处理写入参数校验，不处理 81 次普通请求的资源可用性。阶段 1 综合判定仍为待判定。

## A1 · 写入结构错误与 Q retained 准入

本轮以公开写入 API 对照相同数据在 Q retained 足额与不足时的返回值、I 和可见数据。A1 完成后继续 N3 的 R05 定向诊断。阶段 1 仍待判定。仅在已有契约能判定实现缺陷时修改生产代码。本轮不执行完整 golden 或 L2。日志分别放在 `tmp/unified-fix/stage-2/a1/` 和 `tmp/unified-fix/stage-2/n3/`。开始时 HEAD 为 bb36b94，分支为 docs/readme-product，git status --short 如下。

```text
 M src/engine/storage/shredding/mod.rs
 M src/golden/fixture_tests.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? untrack_docs/
```

**A1 判据与根因。** 对应阶段 1 的 L2-telemetry-base-17.result 第 520 行。表的主键是 tenant、device、ts。该批 12 行只有主键，Update 没有替换列，应返回 InvalidInput。其他三个同类批分别有 4、16、2 行（第 545、580、615 行）。该报告另有 81 个普通写入被 Q retained 拒绝，两类计数见 original-counts.log。新用例按原顺序重建第 520 行全部 12 个键。Put 对照缺少 ts，Delete 对照额外携带 site。三项均违反各自的列契约。此前 submit 先申请 Q retained，Put 的列绑定在 worker 中执行，Update/Delete 的列检查在 mutation::prepare 调用的 input::partial 中执行。资源错误因此掩盖了三类输入错误。

**A1 修复。** WriteTable::submit 在检查表可用、输入大小和行数后，通过 input::Columns::bind 按表声明绑定顶层列。绑定同时检查缺失、重复、未知列和主键根列，以及 Delete/Update 的列集合。映射的最大长度等于表的声明列数。绑定不遍历行或复制 payload。准入后，worker 和 mutation 复用这份列号映射，避免重复按名称查找。Arrow 完整性、嵌套值、类型转换、逐行主键编码和摘要仍在取得额度后执行。本轮自查保留了原速率计费。首版在返回结构错误时漏计一个 batch token，已有 admission_invalid_rows_and_exact_group_suffix 抓到此回归（after.log）。最终版对符合基本输入限制的结构错误执行同一个速率检查。合法请求继续经过原有成本计算、准入锁和资源预留。主要位置为 src/engine/write/table/admission.rs:62、src/engine/write/input.rs:166。新公开用例在 src/golden/admission_tests.rs；资源组件用例也覆盖真实索引累积造成的低额度。

| A1 验收项 | 判定 | 实测证据 |
| --- | --- | --- |
| 三种无效请求的稳定前后对照 | 通过 | before.log、reverse.log 均退出 101。额度充足时三项均为 InvalidInput；可用 16,384 字节时三项均被 Q retained 拒绝。原 Update 请求 15,987,200 字节，与历史记录相同。修复后两组全部返回 InvalidInput。 |
| 合法写入、可见性和资源释放 | 通过 | final-tests.log。低额度时，合法的 Put/Update/Delete 均保留 Q retained 拒绝。拒绝前后 I 未变，公开查询计数为 0；释放测试租约后 Q retained 回到 0。同表同批三次合法操作各影响 12 行，查询依次读到 12、12、0 行。 |
| 受影响用例 | 通过 | `cargo test --locked --lib -- structural_write_errors_under_q_retained_pressure admission_type_tests resource_tests mutation_tests write::tests::`：33 通过，1 个预先标记的性能 profile 忽略。N1 的同一测试二进制用 residual_path_ 过滤后 3/3 通过（n1-regression.log）。 |
| 构建与代码检查 | 通过 | cargo build --locked、cargo fmt --check、cargo clippy --locked --all-targets -- -D warnings、git diff --check 均退出 0。新用例第一次编译时将 EngineError 与 None 作相等比较，改为检查 is_none 后完成了修复前测量。 |
| 原始材料与清理 | 通过 | 60 份原报告和 N1 的 3 个原始工作区文件均通过 SHA-256 校验。cleanup.log 记录按开始清单移除本块新增构建文件 1,844 个、目录 12 个（文件逻辑大小 10,233,552,158 字节），以及反向测试二进制副本和临时清单。 |

A1 专项通过。本轮没有重跑 L2，81 个普通写入拒绝不计入 A1 修复数。全矩阵的 invalid 项未重新验收。

## N3 · ledger R05 的查询内存准入

本项以阶段 1 的 L1-ledger-base-65537.result 第 644 行为起点，核对历史模型、实际输入和准入分支。在同一历史快照上比较算子最低额度、增量额度、单查询硬上限和共享池占用。查询预算或等待契约发生变化时须交由用户决定。

**原查询与独立预期。** R05 无参数，使用默认线程数和内存。SQL 为 `SELECT account,count(*),sum(amount),min(at),max(at) FROM ledger GROUP BY account ORDER BY account`。阶段 B 固定 I=95、Q=61、C=0。RealTime 比较 revision 95，Indexed 比较 revision 61。原报告中 RealTime 返回资源错误，Indexed 通过。独立脚本按主键 (account,at,seq) 和批内顺序回放 95 次成功提交，逐次核对 affected_rows，并用定点十进制计算 SUM。61 时可见 128 行，95 时可见 238 行；完整有序结果的 SHA-256 均匹配原报告的模型摘要。95 时三组的行数和金额分别为 (00,74,-281.87)、(01,82,-312.14)、(02,82,-313.75)。含 MIN/MAX 和输入前缀摘要的结果在 n3/oracle.log。

**实际拒绝位置。** 在当前工作树上，定向用例复用原 ledger 生成器和公开写入、查询入口。用例只提交 A、B 的成功前缀，按原顺序执行批内行，先让 Q 到达 61，再暂停索引直到 I=95。阶段 A 和 B 的输入前缀摘要都与旧报告相同；摘要包含 revision、操作种类、完整行及实际 affected_rows。五个读 worker 的 R05 计划有两层 AggregateExec（各 5 个实例）、SortExec（5 个）和 SortPreservingMergeExec（1 个）。准入为 16 个实例各申请 16,777,216 字节。捕获 34 个未索引 revision 时，Increment::grant_bytes 还需累计 14,795,171 字节 q_workspace 和 256,763,488 字节 Q retained。下表数字均为此次受控回放实测的准入字节。原历史报告记录了 SQL、快照和返回错误，未记录字节明细。

| R05 对照 | 算子最低额度 | 增量额度 | 合计 / 单查询上限 | 实际结果 |
| --- | ---: | ---: | --- | --- |
| Indexed，Q=61，默认配置 | 268,435,456 | 0 | 268,435,456 / 536,870,912 | 准入，完整匹配 revision 61 |
| 同一 Indexed，将请求上限降至 16 MiB | 268,435,456 | 尚未捕获 | 最低额度已超过 16,777,216 | 首次硬上限检查拒绝 |
| RealTime，I=95，Q=61，默认配置 | 268,435,456 | 271,558,659 | 539,994,115 / 536,870,912 | 捕获增量后的总额检查拒绝，超出 3,123,203 |
| 同一 RealTime，仅将请求线程数设为 1 | 33,554,432 | 271,558,659 | 305,113,091 / 536,870,912 | 准入，完整匹配 revision 95 |
| 同一 RealTime，五线程，仅将隔离测试库的单查询上限设为本次申请值 | 268,435,456 | 271,558,659 | 539,994,115 / 539,994,115 | 准入，完整匹配 revision 95 |
| 索引追平后的 RealTime，默认配置，I=Q=95 | 268,435,456 | 0 | 268,435,456 / 536,870,912 | 准入，完整匹配 revision 95 |

各 R05 的共享池大小均为 1,073,741,824 字节，开始准入时占用均为 0。失败发生在 QueryMemory::admit 的合计硬上限检查，尚未调用共享池 try_grow，也没有启动聚合执行或 spill。既有的三个分支对照（t9_fifo_and_release_between_check_and_wait、t11_public_cancel_close_and_drop_drain_waiters、stateful_query_is_budgeted_before_snapshot_or_object_reads）全部通过。受控占池时实际进入 wait-for-shared-pool，释放、重新捕获或取消按各用例的断言完成。日志为 replay.log、cap-control.log、branch-controls.log。源码边界见 src/engine/query/session.rs:135、snapshot.rs:181、memory.rs:60。全部数字都是逻辑预留，未测量进程 RSS。

**N3 判定与取舍。** docs/read-path.md 第 59 行规定执行前预留内存，工作无法容纳时返回资源错误。队头捕获的总额超过单查询硬上限时直接拒绝，共享池暂时不足时才等待。本用例符合现行契约。原 golden 仍要求这条普通查询成功，本轮保留 FAIL。建议保留默认 512 MiB 上限；调用方可以只给这条 R05 指定一个读线程，在同一 revision 得到完整结果。此对照未测量吞吐或延迟。若要求五线程、默认请求在这类索引滞后时也必须成功，需要先约定支持的 worker 数、未索引数据范围和并发预算，再选择调整单查询上限或改变计划并行度。539,994,115 字节只验证了本次固定输入的准入边界。该证据不覆盖 L2 的 R01 或其他内存错误。产品默认额度、等待策略和 golden 成功条件均保持原值。

诊断命令为 `cargo test --locked --lib ledger_r05_grant_replay -- --nocapture`，上限对照使用同一测试二进制加 `N3_TEST_CAP=539994115`，两次均退出 0。复现用例保存在 n3/r05-replay.rs（测试时作为 golden 的子模块），观测差异保存在 n3/trace.patch。首次观测代码因 MemoryLimit 没有 Debug 实现而未编译，改为打印有限池的整数大小后完成测量。临时观测和诊断模块已经移出 src；git diff --exit-code -- src/engine/query 核实了查询实现。

| N3 验收项 | 判定 | 实测证据 |
| --- | --- | --- |
| 原输入、独立预期、拒绝分支与正向对照 | 诊断通过 | oracle.log、replay.log、cap-control.log 确认相同的提交序列、可见水位和有序输出。原配置直接触发合计硬上限；同一快照的单线程与隔离测试库上限对照均返回完整结果。 |
| 清除探针后的定向回归 | 通过 | `cargo test --locked --lib -- admission_query_tests:: structural_write_errors_under_q_retained_pressure residual_path_` 通过 15/15（final-tests.log）。格式和差异检查通过。 |
| 两份 L1-ledger-*-65537 报告 | 未通过 | `KIVODB_GOLDEN_SEED=65537 KIVODB_GOLDEN_RESULT_DIR="$PWD/tmp/unified-fix/stage-2/n3/golden" cargo test --locked --lib golden::stages::staged_ledger -- --exact` 退出 101。base、shredded 各有 134 次查询，133 次通过，唯一失败均为阶段 B 的 RealTime R05。两种可见性的 R05 请求、快照、输出、预期和判定与原报告逐行相同。两份报告的 14/14 个无效写入和 14/14 个覆盖项均通过。见 golden.log、targeted-reports.log。 |
| 原材料、清理、执行边界 | 通过 | 60 份旧报告及 N1 的 3 个源码文件均通过原 SHA-256 校验（preserved.log）。清理检查确认两份新报告记录的 fixture 目录均已释放。cleanup.log 记录已移除本块新增的 1,032 个构建文件和 3 个目录，文件逻辑大小 7,341,371,826 字节。保留报告、定向复现源码和观测差异。本轮未执行完整 golden、L2、S3 e2e 或全库测试。 |

本轮完成 A1 修复及 N3 诊断，采用源码自查和可执行对照。N3 的默认容量承诺留待产品决定，阶段 1 仍待判定。

## A1 / N3 架构评审与下一组工作

核对 A1 的 submit → Columns::bind → worker/mutation 差异及定向结果。A1 属于实现顺序缺陷，顶层结构错误在 Q retained 准入前可知；映射按声明顺序绑定并传递，后续仍负责逐行处理。测试已验证三种请求在 Q 额度不足时的错误类别、I、可见状态和合法对照。速率检查仍有自己的错误语义。A1 专项通过，未声称每种压力下所有非法值均优先返回 InvalidInput。N1、A1 均在当前工作区，尚未提交。

N3 的 R05 在空共享池的原快照上申请 539994115 字节，比单查询硬上限 536870912 多 3123203 字节。单线程及只在隔离测试中令上限等于申请值的两个正向对照均通过。评审决定沿用现有硬上限和普通查询成功判据。判定为已解释的产品容量边界，当前没有准入算法违约证据。原两份 R05 报告保留 FAIL，L2 的 R01 仍待独立归因。阶段 1 保持待判定。

下一组建议单独放行 K1/K2 的 Dynamic 十进制读写往返。两项已有明确产品决定，在 N1 的 12 份定向报告中分别留下 600 和 120 个 FAIL。新 session 使用类型化值和独立预期核实 golden，分别落实读端提取、写端编码和一次组合验收。本次评审只读源码与旧日志，运行 git diff --check，更新本地任务记录；未运行构建、测试或 workload，未生成清理项。

## K1 · Dynamic 十进制目标类型

本轮单独执行 K1 和 K2。目标是让已有公开 SQL 和 Put 在合法十进制输入上返回精确的类型和值，并通过 checkpoint 前后对照。新报告使用 stage-4/k1 和 stage-4/k2。工作区初始 HEAD 和状态如下。

```text
 M src/engine/storage/shredding/mod.rs
 M src/engine/write/input.rs
 M src/engine/write/mutation.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? src/golden/admission_tests.rs
?? untrack_docs/
bb36b94
```

**判据。** stage-2/n1/golden/L1-dyn_types-shredded-17.result 第 179 行提交 id=1000034，Arrow Decimal128(1,1)，系数 +1，值 0.1。期望一次成功提交并影响一行。旧写入口返回 Unsupported，I 停在 34。第 799 行的 T02 调用 variant_get(value,'$','DECIMAL(38,2)')，按 id 排序。旧版在 Q=I=89 的已提交快照中应返回 12 行，实际在规划时返回 Unsupported，未返回任何行。独立检查按整数系数和 scale 推导精确字符串并核对原报告的参考摘要。新增精度成功提交后，同一 SQL 应有 32 行；两套字面结果、摘要及嵌套 price 和 SUM 的预期见 stage-4/k1/oracle.log。原报告的拒绝不能用来证明提取成功。契约依据为 golden-workload-test-design.md §4.6、§13.1 和现有旧精度标签测试。原参考模型直接使用 Arrow Variant 十进制内核并单独为非标准精度构造 Variant，生产白名单不参与该预期。

**修复前与反向对照。** 新用例通过输入绑定、标量函数和公开 Put/查询游标检验上述规则。修复前五项全部失败；基于同一旧二进制的反向执行再次得到相同的五项失败（k1/before.log、k1/reverse.log）。读侧报 Dynamic target type，写侧报 Dynamic input type。首次编译新用例时选错了既有测试数据库适配器；更正后完成了上述基线。修复前日志另含失败退出时的测试后台任务取消信息。

**K1 实现。** SQL 的目标类型解析器原先仅识别固定名称。target_type 现在读取 DECIMAL 的两个常量整数参数，检查 precision 为 1–38、scale 为 0–precision，并向规划和执行返回同一 Decimal128(p,s)。未提供完整合法规格时返回 InvalidInput。既有 Variant 内核处理路径、空值、类型转换和 rescale。仅开放解析器时，两个组件测试通过，公开混合批仍失败（k1/parser-only.log）。锁定的 parquet-variant-compute 59.3.0 将字符串和浮点值转为系数时检查了原生整数范围，可能生成超出 SQL precision 的系数。KivoDB 在十进制结果出口调用 Arrow 的精度校验；严格转换在超限时返回 InvalidInput，容错转换只清空超限行，并保留目标字段的 precision/scale。测试使用 DECIMAL(5,2) 的字符串 1000 和浮点 1250.5 检查这一路径。

**K1 检查与清理。** query/dynamic.rs 的 target_type 和 VariantFunction 是本次读端改动。k1/after.log 的 4 项测试通过，包括已有标量转换矩阵、新的标量广播、参数边界及公开读写和 checkpoint 前后严格/容错转换。cargo fmt --check、git diff --check、cargo build --locked、cargo clippy --locked --all-targets -- -D warnings 均退出 0。K1 清理了新增的 1,844 个构建文件、12 个目录及反向检查用旧二进制副本（k1/cleanup.log）。公开接受新增精度的组合验收随 K2 进行。

## K2 · Dynamic Decimal128 写入与 checkpoint 往返

旧输入绑定仅接受恰好为 9、18、38 的 precision。第 179 行原 Put 及组件和公开 API 反向证据显示，合法值在绑定阶段被拒绝，未进入 WAL。修复须通过三种既有物理标签、所有合法精度、SQL NULL、明确的越界错误以及同一公开读写路径上的 checkpoint 对照。

**K2 实现。** storage/dynamic.rs 的 bind 接受 1–38 的 precision，保留非负 scale 不超过 precision 的限制。scalar 根据系数的十进制位数检查声明精度。原有 9、18、38 分别继续使用 Decimal4、Decimal8、Decimal16。其他 precision 取系数位数和 scale 的较大值，按 9 位和 18 位两个边界选择最窄表示。编码使用现有 Variant 构造器，将原始有符号系数和 scale 一并写入。这个选择既保留尾随零，也能处理系数很小而 scale 很大的值。输入数组和嵌套字段使用同一编码路径。该修复未改动文件格式。

**K2 定向验证。** 组件测试逐一覆盖 precision 1–38，检查正负最大合法系数、零、SQL NULL 及 scale 的两端。高 scale 的小系数也按能保存原 scale 的宽度编码。负 scale 在整列为 NULL 时仍由输入绑定拒绝。公开测试先对根值和嵌套字段各调用一次 Put，每次实际提交 3 行。两种存储配置分别在 checkpoint 前后查询同一批记录。两次查询均按 id 返回 Decimal128(12,2) 的系数 120、−999999999999、NULL。另一次 Put 输入 precision=2 的系数 10 和 100。写入返回 InvalidInput，整批的 ingested 水位保持原值。新旧对照的批次及 SQL 保存在 src/engine/write/decimal_tests.rs，旧二进制的结果保存在 stage-4/k1/reverse.log。

### K1、K2 公开路径组合验收

原报告和本次报告按表、profile、seed、阶段、可见性和完整 SQL 或写入输入逐条配对。下表的分数是通过数/执行数，括号内是原 FAIL 转 PASS 的次数。每个 K2 成功回执均确认 affected_rows=1。

| L1 报告 | K1 十进制查询 | K2 新精度写入 | 本次报告剩余失败 |
| --- | ---: | ---: | ---: |
| L1-dyn_types-base-17.result | 80/80（80） | 20/20（20） | 0 |
| L1-dyn_types-shredded-17.result | 80/80（80） | 20/20（20） | 0 |
| L1-dyn_types-base-101.result | 80/80（80） | 20/20（20） | 0 |
| L1-dyn_types-shredded-101.result | 80/80（80） | 20/20（20） | 0 |
| L1-dyn_types-base-65537.result | 80/80（80） | 20/20（20） | 0 |
| L1-dyn_types-shredded-65537.result | 80/80（80） | 20/20（20） | 0 |
| L1-telemetry-base-17.result | 20/20（20） | 无此输入 | 0 |
| L1-telemetry-shredded-17.result | 20/20（20） | 无此输入 | 0 |
| L1-telemetry-base-101.result | 20/20（20） | 无此输入 | 0 |
| L1-telemetry-shredded-101.result | 20/20（20） | 无此输入 | 0 |
| L1-telemetry-base-65537.result | 20/20（20） | 无此输入 | 0 |
| L1-telemetry-shredded-65537.result | 20/20（20） | 无此输入 | 0 |

K1 的 F18 通过 120/120，T02 通过 240/240，T03 的十进制 SQL 通过 120/120，T05 通过 120/120。共 600 次原 FAIL 转 PASS。根路径 T02 每次返回 32 行，按 id 排序后的完整摘要与独立系数计算相同。嵌套结果和过滤后的 SUM 也与预期一致。K2 五种新增精度每种实际提交 24 行，共 120/120 次原 FAIL 转 PASS。T01 的标签与 JSON 对照通过 240/240。N1 对照中，Q19、Q20 各通过 120/120，T03 的两条原有整数/数组 SQL 通过 240/240。12 份报告均为 PASS；报告覆盖 A–J 与 Indexed、RealTime。stage-4/k2/matrix.log 保存逐报告分项计数与全表分母。

最终 12 项定向测试全部通过，含 N1 的 residual_path 用例和 A1 的压力下结构错误用例。cargo fmt --check、git diff --check、cargo build --locked、cargo clippy --locked --all-targets -- -D warnings 均退出 0。macOS 链接器对测试二进制报告 __eh_frame 大小警告。原 N1、A1 相关的 10 份源码及 12 份既有 L1 报告的 SHA-256 均与开工前一致（stage-4/k2/preserved.log）。本轮仅验收上述两表的 L1 和相关定向测试。阶段 1 仍待判定；本轮未运行完整 golden 或 L2，也未提交或推送。

**K2 清理。** 测试结束后，本轮删除了该项新建的 1,848 个构建文件和 13 个目录。清理程序按开工清单保留原有路径，并确认新增路径已清空。12 份 L1 报告对应的临时数据库目录均已释放。原始失败报告、定向测试源码、复核脚本和本轮日志已保留。清理明细见 stage-4/k2/cleanup.log。

### K1、K2 架构复核与下一轮交接

本次复核接受 K1、K2 专项。K1 缺少 DECIMAL(p,s) 目标解析，且转换结果需要校验声明精度。查询组件通过既有 Variant 接口转换，并由 Arrow 校验系数；严格模式报错，容错模式只清空越界行。K2 的输入绑定限制了合法 precision。存储组件按系数位数及 scale 编码，并保留 9、18、38 的既有标签。公开写入测试包含同批合法值和越界值，核对了错误类别与 ingested 水位。两项均归为产品实现未覆盖已确定的十进制契约。修复保留了原有查询、存储和提交组件的职责。

本次执行 `python3 -B tmp/unified-fix/stage-4/k2/check-reports.py`，退出 0。脚本按请求配对 12 份新报告与 12 份原报告。原 F18 120 项、T02 240 项、T03 的十进制 SQL 120 项、T05 120 项全部通过。五种新增精度共 120 次 Put 均返回 affected_rows=1。根路径的 32 行摘要与 stage-4/k1/oracle.log 的独立计算一致。N1 在同批报告中的 Q19、Q20 和 T03 既有项也均通过。阶段 1 的历史判定保持待定。

下一轮连续处理 N4、N5 与 readings 定向验收。设计 §13.2 已记录两项产品决定。按 stage-1/n2-implementation/final/golden 下六份 L1-readings 原报告计数，substr、EXTRACT 和 to_char 各有 120 次 FAIL，另有五条 SQL 各跳过 120 次。EXTRACT 失败发生在规划时；to_char 失败发生在执行时。现有 golden 边界输入和 w4 测试均使用生产常量，下一轮用独立端点检查写入范围。新 session 的执行入口已更新到 `tmp/unified-fix-prompt.md`。本次只核查源码、测试和已有报告，未重跑 workload、构建或 Rust 测试。本次没有产生待清理的构建产物或测试数据。

## N4、N5 与 readings L1 专项

本轮以七条 SQL 实际返回独立预期、新写入的时间边界和六份完整 readings 报告为验收条件。沿用现有额度。开工状态如下。
~~~
bb36b94
 M src/engine/query/dynamic.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/input.rs
 M src/engine/write/mutation.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/golden/admission_tests.rs
?? untrack_docs/
~~~

### N4 · readings 公开 SQL

历史报告目录为 stage-1/n2-implementation/final/golden。base/17 在第 912、1062 行记录了 F10 的 substr 和 F13 的 EXTRACT 的 Unsupported。参考规划器也失败。F14、F16 的五种函数只检查了默认注册表中的缺失，原 PASS 表示跳过。新小用例在真实 readings 表写入三个普通时间的样本，对七条原 SQL 逐条调用 Reader，读取有类型的 Arrow 列直到正常结束。旧二进制在同一输入上得到两个 Unsupported 和五个明确的未注册函数错误（stage-4/n4/baseline.log、reverse.log）。

| 表达式 | 独立预期（按 id 0、1、10） | Arrow 类型及 NULL 行为 |
| --- | --- | --- |
| substr(name,1,2) | 空字符串、中文、🛰 | Utf8，输入 NULL 时返回 NULL |
| EXTRACT(MONTH FROM at) | 12、1、12 | Int32，输入 NULL 时返回 NULL |
| sha256(raw) | 对空字节串、00、ff01 的三组字面 32 字节摘要，测试存有完整十六进制值 | Binary，输入 NULL 时返回 NULL |
| cardinality(value.tags) | 0、2、NULL | UInt64，NULL 列表返回 NULL |
| array_element(value.tags,1) | NULL、x、NULL | Utf8，空列表和 NULL 列表都返回 NULL |
| array_has(value.tags,'x') | false、true、NULL | Boolean，NULL 列表返回 NULL |
| make_array(id,id) | [0,0]、[1,1]、[10,10] | List<Int64>，两个有类型的 NULL 生成含两个 NULL 的有效列表 |

根因在 DataFusion 的构建功能选择。KivoDB 打开 unicode_expressions 和 datetime_expressions，让默认会话装载 Unicode 和日期表达式规划器；打开 crypto_expressions 和 nested_expressions，让默认注册表提供 SHA 和列表函数。DataFusion 保持 55.2.0，Vortex 和 vortex-datafusion 保持 0.90.0，Arrow 保持 59.3.0。逐包核对 Cargo.lock 后，旧版本集合全部保留，新增 11 个传递依赖。依赖记录见 stage-4/n4/dependencies.log、features.log。编译使用锁文件。原 golden 判定、SQL 和额度保持原样。

首次编译小用例时遗漏 RecordCursor trait，随后补齐。定向校准时，显式 CAST(NULL AS VARCHAR) 的 Arrow 表示为 Utf8View。测试改用 NULLIF(name,name)，在原 Utf8 列的类型上检查 NULL 传播。七条原 SQL 的预期值不变。最终小用例通过，见 stage-4/n5/focused.log。源码在 src/golden/queries/readings_sql_tests.rs。N4 的专项测试数据库随 TempDir 释放；原测试二进制路径在开工前已经存在，按清单保留。三块共用的新编译产物在组合验收后清理。

### N5 · 新时间戳准入与旧库恢复

原 F13 的 to_char(at,'YYYY') 在执行阶段将 −377705023201000000 µs 转为 i64 纳秒，用户游标返回 ComponentFailed，参考执行也失败。产品将新写入的类型化 UTC 微秒值限制在乘 1000 后可用 i64 表示的闭区间。对负数向零整除得到下界 −9223372036854775；上界为 9223372036854775。测试使用独立的字面端点。原二进制将含 0 和下界外 1 µs 的批次整体提交为 revision 2、affected_rows=2（stage-4/n5/reverse.log）。

时间域由 LogicalType 定义。Put 在原有逻辑摘要遍历中按新时间域校验类型化时间戳，嵌套结构使用同一条路径。WAL 重放仍在旧存储时间域内校验，并核对原始摘要和键。Update 对提供的新值使用新域；已有行的定位键及从已存行复制的字段保留旧域。实现复用同一个值遍历，不增加全批扫描。checkpoint 编码和查询读取原有微秒。设计 §4.5 已同步。

w4 从公开 Put 写入两端点。标量键和嵌套值都覆盖上下界外 1 µs 的混合批：返回 InvalidInput、ingested 未变、随后的有序查询里没有混入的行。checkpoint 前后，游标读回相同 UTC 微秒与年份 1677、2262。DataFusion 对 to_char 使用 Chrono 格式；原 SQL 的 'YYYY' 是字面文本。w4 另用 '%Y' 核对实际年份。stage-4/n5/focused.log 记录此项通过。

旧二进制以公开 Put 实际提交了原两端点，将第一条发布到 checkpoint，第二条留在 WAL（I=2、C=1）。新二进制打开同一目录，读回两条原始微秒；随后发布 checkpoint 并再次重开，I=C=2，两值仍逐个相同。三份日志为 stage-4/n5/old-write.log、new-open.log 和 new-reopen.log。探针源码保存在 stage-4/n5/legacy-probe.rs。N5 完成后删除了该临时数据库、WAL 和 checkpoint；清理前文件逻辑长度共 8590334712 字节。临时跨版本测试模块已从 crate 移出。保留探针的注册行曾导致一次编译失败，删除该行后测试成功启动；这次编译没有运行 workload。相关日志为 stage-4/readings/probe-removal-compile.log。

### readings L1 · 组合验收

一次完整的 staged_readings 执行用时 480.11 秒，生成六份新报告，命令退出 101。逐份比较脚本 stage-4/readings/audit.py 按完整 SQL、阶段 A–J 和 Indexed/RealTime 配对。旧 function-skip 条目没有阶段和可见性字段，脚本使用同一串行查询组的位置复原这两项，再与新报告的显式字段配对。脚本核对查询正常结束、非空目标结果及相同模型 revision 的完整行数和摘要；对时间戳 min/max 另查两个字面 UTC 端点。

| 项目 | 原判定 | 实际执行通过 | 本项剩余失败 |
| --- | --- | ---: | ---: |
| N4 F10 substr | FAIL | 120/120 | 0 |
| N4 F13 EXTRACT | FAIL | 120/120 | 0 |
| N4 F14 sha256 | function-skip | 120/120 | 0 |
| N4 F16 cardinality | function-skip | 120/120 | 0 |
| N4 F16 array_element | function-skip | 120/120 | 0 |
| N4 F16 array_has | function-skip | 120/120 | 0 |
| N4 F16 make_array | function-skip | 120/120 | 0 |
| N5 F13 to_char | FAIL | 120/120 | 0 |
| N2 F20 | PASS | 1680/1680 | 0 |
| N2 F23 | PASS | 6960/6960 | 0 |

| 报告 | 原 FAIL 转查询 PASS | 原跳过转查询 PASS | 普通查询通过 | 剩余普通写入 FAIL | 跳过 / 覆盖缺失 |
| --- | ---: | ---: | ---: | --- | ---: |
| base/17 | 60 | 100 | 4609/4609 | 4（C 的 Put 118、119；I 的 Put 333、Delete 335） | 0 / 0 |
| shredded/17 | 60 | 100 | 4609/4609 | 4（同上） | 0 / 0 |
| base/101 | 60 | 100 | 4603/4603 | 1（I 的 Put 347） | 0 / 0 |
| shredded/101 | 60 | 100 | 4603/4603 | 1（同上） | 0 / 0 |
| base/65537 | 60 | 100 | 4601/4601 | 2（C 的 Update 126、128） | 0 / 0 |
| shredded/65537 | 60 | 100 | 4601/4601 | 2（同上） | 0 / 0 |

六份报告均为 FAIL。14 次普通写入在 submit 时收到 Q retained 的 ReservationRejected，每次 required 都大于 available，硬上限为 1073741824 字节。原报告的相同 seed、阶段、操作序号与操作类型也失败。新的时间边界会改变数据内容；这里比较的是同一操作位置及失败类别。base/17 的 C/118 需要 40018048 字节，实际可用 34690528 字节。各次请求的数字见 stage-4/readings/matrix.log。各报告覆盖均为 12/12，blocked=0。全部无效写入按预期通过。旧报告中 seed 17 的两个 profile 各有一次无效 Update 得到错误的拒绝类别，这两项本轮通过。工作区中的 A1 已生效。这些额度结果继续按原 workload 判定，阶段 1 保持待判定。

**工程、Rust 和性能复核。** 本轮执行自查。SQL 会话复用上游规划与注册入口；cargo tree --locked -d、feature 树和锁文件差集已核对。新的 crypto 依赖来自上游 feature。写入组件在原有的逐值校验与散列遍历内检查时间范围，按列选择范围，没有另建时间戳数组或增加一次全批扫描。原 WAL 重放仍核对 mutation 和 digest。已提交旧数据和新批次出错后的水位由独立公开测试验证。此轮未测吞吐或延迟。cargo fmt --check、git diff --check、cargo build --locked 和严格 Clippy 全部退出 0。17 项定向回归全部通过，覆盖类型化写入、N1、A1 和十进制路径。macOS 链接器对测试二进制报告了 __eh_frame 大小警告。阶段 1 原始报告及先前改动已按开工 SHA-256 核对；三份与 A1 共用的文件在内存中扣除本次 N5 差异后也匹配原 SHA-256。见 stage-4/readings/preserved.log。

**交付与清理。** stage-4/readings/golden 保留本轮六份原样报告。阶段 1 的六份对照报告保留在原目录。两份专项测试的预期与源码说明分别见上述 N4、N5 记录。stage-4/readings 下保留 matrix.log、regression.log、build.log、clippy.log 和 cleanup.log。六个临时数据库目录均已释放。本轮按开工清单清除了 5171 个新增构建文件及 257 个目录，共 22733853762 逻辑字节。设计 §13.2 的 N4、N5 状态已同步。此次专项未运行完整 golden 或 L2，未提交或推送。

### N4、N5 架构复核与 readings 写入拒绝分析

本次接受 N4、N5 专项。Cargo.toml 为锁定的 DataFusion 55.2.0 启用了四项功能。七条 SQL 复用上游规划与注册路径。类型化时间戳的新增值沿原有逐值遍历检查新域。恢复路径沿原有摘要校验检查旧域。旧版创建的数据在 I=2、C=1 时包含 checkpoint 和 WAL 各一个极值；新版重新发布并重开后 I=C=2，两值相同。证据为 stage-4/n5/old-write.log、new-open.log、new-reopen.log。原 to_char(at,'YYYY') 验证极值可执行；w4 使用 '%Y' 另验年份。两项修复符合已决定的 SQL 能力与新写入时间域，并保留了历史值。

本次执行只读脚本 `python3 -B tmp/unified-fix/stage-4/readings/audit.py`，退出 0。另按两组各六份原始报告的写入头和错误维度配对。七个操作位置在两个 profile 各出现一次。seed 17 的四个位置是 C/118、C/119、I/333、I/335；seed 101 是 I/347；seed 65537 是 C/126、C/128。合计 8 次 Put、2 次 Delete、4 次 Update。六份报告的七条 N4 SQL 和一条 N5 SQL 各通过 120/120。普通查询全部成功，普通写入的成功断言仍失败。两组报告所处阶段和失败维度相同；时间戳输入已按新契约变动。

B3 的首个定向用例取自 `stage-4/readings/golden/L1-readings-base-17.result:20710`。I/335 是十个不同 id 的 Delete。提交入口要求 26,278,784 字节，该 history 当时可用 19,352,333 字节，上限 1,073,741,824 字节。账本在修改计数前拒绝请求。readings 声明八个单字段 key。按提交入口与 index_revision_cost 的参数，10 行、8 个不同键字段、8 个键、路径深度 1、层数 9；即使去掉全部键字节项，公式仍计入 24,414,720 字节树路径预留、1,351,680 字节页预留和 4,096 字节固定项，共 25,770,496 字节。仅这三项就超过当时余额。Delete 物化分支按实际命中主键计数，使用 0 个索引字段与 0 条键路径。该请求止于 submit，原报告没有这一步的实测值。两种计算口径是可检验的原因；要确认过量预留，还需证明收紧后的额度能覆盖该写入直至索引发布，并核对已有租约。现有证据不能把其余 Put、Update 或 L2 telemetry 的 81 次拒绝归为同一根因。

下一轮 prompt 指定 B3 定向归因、已证实且符合现行契约的实现修复，以及独立的 K5 静态列工作。设计 §13.1 已决定取消 R2。六份历史 static_cols 报告各有 152 项阻塞。B3 如需改变估算模型或资源契约，按原停止点给出方案并继续 K5。阶段 1 保持待判定。本次未运行 workload、构建、Rust 测试或基准。仅更新进度与交接文件，没有产生待清理的测试数据或构建产物。

## B3 与 K5 专项

本轮以相同写入和额度下的定向对照验证 B3，以公开读写和六份 static_cols 报告验收 K5。保留已有工作区改动与额度。开工状态如下。
~~~
bb36b94
 M Cargo.lock
 M Cargo.toml
 M src/common/schema/mod.rs
 M src/engine/query/dynamic.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/admission_type_tests.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/input.rs
 M src/engine/write/mutation.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
 M src/golden/queries.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/golden/admission_tests.rs
?? src/golden/queries/
?? untrack_docs/
~~~

### B3 · readings 写入准入和索引额度

**原判据和已提交前缀。** 旧 workload 要求每次普通写入提交成功，成功回执的 affected_rows 与当时已提交行一致。stage-3/b3/prefix.py 从六份 stage-4/readings/golden 原报告逐条读取完整输入，只按成功回执更新主键行集，并核对每一次成功提交的 revision 和 affected_rows。七个失败位置的前一项检查 I after rejected write 全部通过。下表的 required、history 余额和 I 来自原 base 报告。最后一列是按原前缀、键编码和当时代码重算的物化后上界；原失败没有到达物化。两个 profile 的独立数值见 stage-3/b3/original.log。

| seed / 阶段 / 操作 | 原 I | 输入行 / 不同主键 / 已存在主键 | 所需 / history 可用（字节） | 物化后上界（字节） |
| --- | ---: | --- | --- | ---: |
| 17 C/118 Put | 117 | 14 / 1 / 1 | 40018048 / 34690528 | 2853440 |
| 17 C/119 Put | 117 | 16 / 11 / 9 | 45392384 / 34690528 | 28630656 |
| 17 I/333 Put | 330 | 15 / 10 / 10 | 41973056 / 32266477 | 25982752 |
| 17 I/335 Delete | 331 | 10 / 10 / 7 | 26278784 / 19352333 | 981184 |
| 101 I/347 Put | 346 | 16 / 13 / 12 | 46131584 / 42845613 | 33849728 |
| 65537 C/126 Update | 125 | 10 / 1 / 1 | 26675840 / 13304960 | 2636736 |
| 65537 C/128 Update | 126 | 13 / 12 / 8 | 34756352 / 8137024 | 20666336 |

原报告记录了单 history 拒绝时的余额。此 workload 只有一个 history，Q retained 的全局和单 history 按同一金额配对登记，因此从全局上限 2 GiB 和单 history 上限 1 GiB 可推算同刻全局余额为表内余额加 1073741824。I/335 base 即 1093094157 字节。报告没有采样进程实际分配或逐笔持有者。接受的预留在 prepare 时按实际键收紧，WAL 提交后由 RawRecord 和不可变索引根共享同一份租约；旧视图可继续引用它。checkpoint 安装后，最后一个持有者释放时额度归还。重开时目录也从这两个维度预留。q_capacity_rejects_before_accepted_and_checkpoint_releases_generation 验证了旧视图仍在时的拒绝以及释放后的下一次提交。此次检查没有发现同一租约随视图克隆重复收费或漏释放。

**已修复的两个准入分支。** I/335 的十个 Int64 主键各编码为 10 字节。旧提交公式以 8 个键字段、8 条路径计费。新提交沿用 index_revision_cost，按最多 10 个无 payload 的墓碑、零字段和零条命名路径计费。原有键字节保守界仍在，提交上界为 1864064 字节。匹配后，live 和 WAL replay 共用按真实主键长度计算的 delete_index_cost；原 live 计算把 mutation 元数据的每行 128 字节同时算作编码键字节，现仅在 raw 中保留该开销。7 行最终上界为 952512 字节。

Put 的旧 fallback 只检查配置上限。即使当前余额不足，也可能按整批（包括非键 value）的 expanded 字节和全部行申请，未使用已有的 index_cost。现在入口检查同一账本中的全局和单 history 余额；粗估会拒绝时，入口释放账本锁，调用原键编码与去重计价，再持锁执行整组原子预留。C/118 的 14 行最终只编辑一个主键，实际各行键编码总长为 8522 字节。该路径保留既有 workspace 检查、批次语义和资源上限。

**定向验证。** stage-3/b3/before.log 和 reverse.log 均记录旧实现在固定余额 9281504 字节时拒绝两种输入。新用例在相同初始数据下改变余额。Delete 命中 7 个、跳过 3 个，推进 Q 后剩余行数为 0，账本增加 952512 字节，索引 estimated_bytes 从 41048 变为 4144。十行同主键 Put 返回 affected_rows=10，表仍有 7 行，账本增加 3942336 字节，索引估值变为 73688。单 history 余额 860128 时两者均明确拒绝，I、可见行数和原额度保持原值。跨 history 对照中当前表可用 1055637472 而全局只剩 9297888，Put 仍能按实际键预留并完成。以上是小用例实测；索引自身的 estimated_bytes 和租约金额均不等于进程 RSS。

**Update 的原停止点。** 原 C/126 只改变非键 value；C/128 包含未命中键。物化需要 commit owner 解析当前已提交行并带回补丁未提供的既有键列。受控实验使用同一份三行补丁，空表、含短键和含长键各得 affected_rows=0、2、2，最终额度为 4096、2591936、2853056 字节。同一局部输入无法直接交给要求全列的 Put 键编码器，也无法确定旧键长度。原 C/126 的物化后上界能容纳，不能据此向未解析的 Update 出售对应额度。C/128 在原前缀物化后的 20666336 字节也超过 8137024 余额。最小待评方案是为局部 Update 明确定义提交时获准的是准备工作还是完整索引额度；若允许分段准入，commit owner 在唯一前缀上物化后，须先取得完整索引租约再提交 WAL，并定义额度不足时已发 ticket 的行为。该方案影响同 history 的排序、并发在途更新和背压语义。已有的 index_revision_cost 也按各代路径分配保守持有；变更此模型或提前释放固定由旧视图持有的额度均需另行设计。本轮未改 Update 的准入契约。L2 中的 81 次拒绝另案跟踪。

**B3 workload 验收。** 使用新目录执行一次 staged_readings（494.53 秒，退出 101）。stage-3/b3/audit.py 按完整输入、操作种类、阶段、序号、profile 和 seed 逐写配对。两个 profile 在每个 seed 的结果相同。7 个原位置中，4 个 Put 和 1 个 Delete 全部提交成功，共 10 次旧 FAIL 转 PASS；C/126、C/128 两个 Update 在两个 profile 仍被拒绝，共 4 次旧 FAIL。I/335 的回执实际影响 7 行。C/118、C/119、I/333、I/347 的回执分别影响 14、16、15、16 行。

| seed（base 与 shredded 各一份） | 每份普通写入通过 | 每份查询通过 | 每份剩余拒绝 | 整份判定 |
| --- | ---: | ---: | --- | --- |
| 17 | 368/371 | 4609/4609 | C/120、C/121、I/334 的 Put | FAIL |
| 101 | 382/382 | 4603/4603 | 0 | PASS |
| 65537 | 375/377 | 4601/4601 | C/126、C/128 的 Update | FAIL |

seed 17 的三个位置原先成功，本轮在两个 profile 合计新增 6 次 FAIL。先前拒绝的请求成功进入同一代后，占用了后续写入的余额。三笔 Put 按真实键重算的申请分别为 10397696、12985536、12914144 字节。base 当时的 history 余额分别为 3517728、3517728、11864813 字节。独立前缀计算与每次拒绝的 required 均相同。若单独验证容量边界，可固定已提交数据和相同 Put，在新 fixture 用租约把 history 或全局余额分别控制在键上界两侧，保持总上限并记录 I 和 Q；同法已用于重复键小用例。对 C/128，即使按这次前缀的命中行计价也无法容纳。对 C/126，调整 Update 的提交承诺仍待评审。原普通写入失败数由 14 变为 10；2 份报告 PASS，4 份 FAIL。六份报告均无查询失败、覆盖缺失和函数跳过。证据为 stage-3/b3/matrix.log、final-prefix.log 和六份新报告。已有原报告未改动。

B3 的 6 项定向检查通过，包含拒绝无副作用、真实耗尽、旧视图释放、WAL replay 和 Update 对照。cargo fmt --check、git diff --check、cargo build --locked、cargo clippy --locked --all-targets -- -D warnings 全部通过。六个 B3 workload 临时库均已释放（stage-3/b3/cleanup.log）；同一 crate 的构建目录由随后运行的 K5 共用，其清理计数随 K5 记录。

### K5 · static_cols 的非键静态列

设计 §4.7、§13.1 允许静态列不参加 key。原六份报告均在公开建表时失败，每份有 152 项 BLOCKED。修复前的独立建表用例收到 `InvalidInput("invalid schema: declared column is not referenced by a key")`。证据在 stage-4/k5/before.log。原始报告保存在 stage-1/n2-implementation/final/golden/。

`TableSpec::compile` 用集合收集 key 引用的列名，再拒绝集合之外的所有静态列（R2）。本轮删除了这个集合及拒绝分支。编译器仍解析每个 key 的字段。schema 校验仍要求 key 字段非空且类型支持有序编码（R1）。键编码只绑定已声明的 key。写入按表 schema 处理记录，Dynamic 转换作用于 value，文件布局和统计按各自支持的字段处理。检查这些使用方后，K5 的生产改动仅涉及 src/catalog/spec.rs。

公开小用例提交 3 次 Put，将 id=2 的 price 更新为 0.06，再删除 id=3。每次回执的 affected_rows 均为 1。测试在 checkpoint 前、发布后及 Database::open 重开后逐行核对同一组固定期望。id=1 返回 NULL price、NULL note 和 Dynamic status=alarm；id=2 返回 0.06、s2 和 status=ok。score IS NULL 只返回 id=1；总行数为 2，非空 price 数为 1，SUM(price) 为 0.06。反向用例确认可空 key 和 Float64 key 均被拒绝。修复后两项测试均通过。证据在 stage-4/k5/after.log 及 src/golden/static_column_tests.rs。

本轮向 stage-4/k5/golden/ 执行一次 staged_static_cols（49.49 秒，退出 0）。下表中的计数适用于对应 seed 的每份报告。stage-4/k5/audit.py 逐份配对旧报告，核对新报告的实际建表回执、普通写入回执，以及 S01–S05 查询的实际行数和摘要与期望一致。每份报告在 A–J 的 RealTime 与 Indexed 视图各执行 5 个专项查询，共 100 项；六份合计 600 项。

| seed | profile（各一份） | Put / Update / Delete | 普通写入 | 全部查询 | 非法写入按预期拒绝 | resolve | 覆盖 | BLOCKED | verdict |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 17 | base、shredded | 230 / 74 / 70 | 374/374 | 122/122 | 22/22 | 29/29 | 12/12 | 0 | PASS、PASS |
| 101 | base、shredded | 217 / 78 / 90 | 385/385 | 116/116 | 16/16 | 30/30 | 12/12 | 0 | PASS、PASS |
| 65537 | base、shredded | 224 / 83 / 73 | 380/380 | 114/114 | 14/14 | 30/30 | 12/12 | 0 | PASS、PASS |

每份报告的建表操作均为 1/1，函数跳过均为 0。逐份验收见 stage-4/k5/matrix.log。相关回归另通过 43 项，1 项标为 ignored（stage-4/k5/regression.log）。本轮最终源码通过 cargo build --locked、cargo fmt --check、严格 Clippy 及 git diff --check。六个 K5 临时库均已释放。本轮共清理 target 中新增的 5143 个文件和 254 个目录，逐路径复核确认新增条目剩余 0。清理明细见 stage-4/k5/cleanup.log。

本轮 K5 通过验收。B3 的 Put 与 Delete 修复通过定向对照，readings 的六份报告中仍有四份 FAIL。Update 的提交额度方案停在评审。设计 §13.2 的两个状态已同步。阶段 1 仍待判定；L2 的 81 次拒绝仍待单独归因。本轮保留原始失败报告、原额度和 golden 判据。

### B3、K5 架构复核与下一轮交接

本次只读执行 stage-3/b3/audit.py 与 stage-4/k5/audit.py。两份脚本各核对六份新报告，均退出 0，标准输出与各自的 matrix.log 逐字节相同。K5 的生产改动局限于 catalog 编译时对未被 key 引用的静态列的拒绝分支。现有 schema 仍校验 key 类型和非空约束。六份报告各实际执行 S01–S05 共 100 项，建表成功、覆盖 12/12、BLOCKED=0。接受 K5 专项。

接受 B3 的 Delete 和 Put 修复。Delete 按墓碑数量预留，live 与 WAL replay 共用实际主键计价。Put 在粗估可能超过全局或单 history 余额时，释放资源锁后复用键编码与去重计价；最终 reserve 在同一个账本事务内重新检查全部维度。I/335 提交上界由 26,278,784 降至 1,864,064 字节，命中 7 个主键后计费 952,512 字节。stage-3/b3/after.log 同时给出了真耗尽对照。额度账本的金额是模型计费。

B3 整体验收仍未通过。原 14 次拒绝有 10 次转为成功；seed 65537 的两个 Update 在两个 profile 上均失败。新前缀中 C/126 的 history 余额为 13,665,408 字节，按该前缀补齐旧行后计算的上界为 2,636,736 字节；C/128 对应数值为 8,497,472 与 20,666,336。前者说明提交前估算可以继续研究，后者即使得知命中集合也超出现行余额。seed 17 的 C/120、C/121、I/334 各在两个 profile 上由 PASS 转 FAIL。它们的申请与按真实键重算的上界一致；修复使较早的 Put 成功，后续操作面对的提交前缀与可用额度随之改变。保留六次新增 FAIL。同一状态下的产品退化需要额外证据。

本次决定沿用 Update 的现有准入语义。现有样本不足以引入分段 ticket 或在唯一提交前缀之外读取旧行来承诺容量。可在原契约下研究独立于旧行内容的安全上界。若要改变已接受工作的资源承诺，应先评审并发排序及失败语义。本轮未批准调整硬上限或改动 golden 断言。

下一轮实施入口为 tmp/unified-fix-prompt.md 的“E1 与 L2 维护链路取证、L3 恢复验收”。E1 以 round2/final/run-1/L2-telemetry-base-101.result 第 108–111 行和 FileWriter 的三处全局 job claim 为起点。首选方向是保留实例级硬上限，并对已接受的维护工作实行有界协调。具体 history 公平性、等待上限与 close 语义随受控用例提交评审。L2 的 81 次拒绝继续单独归因。L3 的 14 个场景可独立验收。阶段 1 仍待判定。本次未改源码，未运行 Rust 测试、构建或 workload，没有新增待清理的构建产物。

## 本轮任务契约 · E1、L2 与 L3

本轮保存真实编码竞争用例与两组 L2 历史证据，提交资源契约方案供评审。L3 用 base/17 原入口各运行一次，按 14 份报告和 56 个 F18 原失败逐项验收。生产额度、golden 判据、历史报告和现有改动须保留。证据目录为 `tmp/unified-fix/stage-3/e1/` 和 `tmp/unified-fix/l3-post-k1/`。阶段 3 实现与自然并发验收等待批准。

开工命令 `git rev-parse --short HEAD`、`git status --short` 均退出 0。

```text
bb36b94
 M Cargo.lock
 M Cargo.toml
 M src/catalog/spec.rs
 M src/common/schema/mod.rs
 M src/engine/query/dynamic.rs
 M src/engine/resources.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/admission_type_tests.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/input.rs
 M src/engine/write/mutation.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
 M src/golden/queries.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/golden/admission_tests.rs
?? src/golden/queries/
?? src/golden/static_column_tests.rs
?? src/golden/write_budget_tests.rs
?? untrack_docs/
```

### 第一块 · E1 争用位置和原版反例

**验收结果。** 已确认同一实例内的真实 compaction 编码可使一次已发 ticket 的 checkpoint 发布失败。同一 history 和跨 history 均能复现。历史 seed 101 的持有者仍未知。此项关闭了取证任务。产品成功判据在当前实现上仍失败。

原始证据为 `tmp/golden-workload-test/round2/final/run-1/L2-telemetry-base-101.result:108–113`。报告给出全局维度 `file encoding jobs`，required=1、available=0、limit=1、history=None，申请阶段为 `binary artifact encoding`。`WriteService` 为每个实例创建一个 Ledger（`src/engine/write/table/service.rs:74`）。`bind_analytics_checkpoint` 将同一个 Ledger 注入 checkpoint writer 和 compaction writer，并通过 `with_objects` 为 compaction 发布复用 Ledger 和 Registry（`src/engine/write/analytics.rs:189–254`）。flush 通过 `Builder::build → data::encode → encode_block` 写数据。compaction 通过 `Builder::compact → Output::emit → encode_block` 写数据。发布冻结和目录打包等调用可进 `encode_artifact`。错误中的 phase 只定位到共用方法，原日志不能区分具体 artifact。

三处准入都先申请同一个全局 job。原文件 `src/engine/storage/analytics/file_write/encode.rs:86、194、480` 对应 `encode_artifact`、`encode`、`take_encoded_file`。`FileWriter::reserve` 调用 Ledger 的整组检查（`src/engine/resources.rs:108–146`）。第一项不满足即返回。成功后才更新各维度。编码工作实际退出时归还 job。已完成的本地文件可以继续持有 temporary 和 metadata。

**受控顺序。** 用生产 Database 入口建立两个 2 行 checkpoint 文件，给待发布表增加一次 Put 并取得 LocalReady。在 compaction 的 Vortex 文件 sync_all 完成、摘要尚未计算时暂停阻塞线程。诊断只匹配本例的 compaction-files 临时目录，回传真实 writer 的 history，再从发布方的服务 Ledger 取数。每组均实测 job=1、scratch=536870912、temporary=1058148 字节。空槽对照使用相同的同表输入和相同的配置，先放行并等待 compaction ticket，再发布。日志保留 table_id、history_epoch 和 publication ID。

| 调度 | 首次调用与 C | 释放、恢复与 close |
| --- | --- | --- |
| 同 history | `publish_checkpoint()` 发出 ticket，`wait()` 返回原报告同字段的 ReservationRejected。C 保持 2，目标 3。 | compaction 2 文件变为 1 个本地产物，job、scratch 归零，temporary 仍有 17432 字节。同一 proposal 再次 publish 即返回 `ResourceExhausted("checkpoint publication owner")`。显式 discard、重建并发布新 proposal 后 C=3。db.close 完成。 |
| 跨 history | compaction 的表和 checkpoint 的表有不同的实际 history_epoch。首次 ticket 同样被拒。C 保持 0，目标 1。 | 持有方 table.close 在屏障内 poll 为 Pending，close_done 为空，job 仍为 1。放行后 compaction ticket 返回 LocalReady，close 返回空 failures 和空 unresolved_publications。job、scratch 归零，temporary 仍有 8312 字节。另一表对原 proposal 再次 publish 被拒。显式重建后 C=1，db.close 完成。 |
| 同 history 先释放 | compaction 成功返回 LocalReady，job=0 后才发布。首次 ticket 成功，C 从 2 到 3。 | db.close 返回 unresolved_operation=None。 |

三例均在数据库关闭后读到 job、scratch、temporary 为 0。保留表句柄时 metadata 仍有 81961 或 162377 字节。释放末个表和数据库句柄后 metadata 为 0。测试中显式重建仅说明新 proposal 可成功，首次调用的 FAIL 继续保留。当前 `check_publishable` 只允许尚未尝试的 Ready 开始发布（`src/engine/write/checkpointing.rs:340–365`）。

**命令和证据。** 本节路径相对 `tmp/unified-fix/stage-3/e1/`。`reproduce.patch` 是完整测试诊断，含一个 test-only 屏障。可从本轮工作区运行 `git apply tmp/unified-fix/stage-3/e1/reproduce.patch`，再运行 `cargo test --locked --lib write::encoding_contention_tests:: -- --nocapture --test-threads=1`。原版输出见 `original.log`、`original.exit`。退出 101，两个竞争用例都在最终的首次发布成功断言上失败，先释放对照通过。此诊断用于复验原版的返回顺序。设计获批后的正向测试须在 owner 已登记等待时释放屏障。测试适配器起初缺少 compaction reader（`fixture-no-readers.log`，101），改用生产 Database；一次导入错误见 `imports.log`（101）。早期诊断错误地假定原 proposal 能再发、metadata 在仍持表句柄时即清零。`retry-and-metadata.log`（101）和最终日志记录了实际边界。临时 fixture 由 TempDir 释放。共享编译目录在本轮验证结束后统一核对清理。

### 第二块 · 两份 L2 原报告和待批的 E1 资源契约

**历史核对。** `python3 tmp/unified-fix/stage-3/e1/history.py` 退出 0。`history.log` 列出原报告行号、C 变化、Q retained 已用字节和余额、首次错误、写入计数及覆盖。C 表示已经远程发布并在本地安装的 checkpoint revision。Q retained 是索引保留额度。golden 的采样读当前 history 的已用值（`src/engine/write/index_tests.rs:30`）。下表的采样余额按该 history 的上限 1,073,741,824 字节计算。每次实际准入以错误中的 available 为准。

| 项目 | 原始 round2/final/run-1 · telemetry/base/101 | stage-1/n2-implementation/final/golden · telemetry/base/17 |
| --- | --- | --- |
| 首个可见维护错误 | 第 108 行，LocalReady、目标 281。第 107 行仍为 Upload 且 failure=None。首次错误的额度与第一块一致。37 个样本读到该状态，报告不能给出 37 次独立失败。compaction.failure 与 last_remote_error 全程未采到错误。 | 136 个维护样本均无 checkpoint failure、last_remote_error 或 compaction.failure。74 个样本显示等待 checkpoint workspace。报告没有首个 E1 错误可配对。 |
| C 和维护进度 | 窗口内 C 为 0→1→26→83→194。第 4147 行精确查询 I=Q=306、C=194。续写成功，await_checkpoint 屏障后 workload 返回同一编码错误（4633–4650 行）。close 单独通过。覆盖计数为 4/0/0，文件数下降和 compaction checks 均漏测。 | 窗口内 C 为 0→1→111。第 144 行仍在构建目标 212。第 3442 行精确查询 I=Q=C=212，续写后的精确查询 I=Q=C=213（3935 行），close 通过。观察窗口覆盖计数为 2/0/0。 |
| Q retained 和普通写入 | 峰值已用 1,008,366,080，出现在第 92 行，余额 65,375,744。第 101 行已用查到 731,965,440，早于第 108 行首次错误。错误样本的余额为 341,776,384。307 次普通写入全部通过。 | 第 102 行采到峰值 1,072,855,808，余额 886,016。第 128 行 C 已到 111，已用 488,033,792，余额 585,708,032。294 次普通写入中 213 次通过，81 次在 submit 被本 history 的 Q retained 额度拒绝。Put 46、Delete 22、Update 13，涉及 829 个输入行。另有 4 次无效 Update 遇到同类拒绝。 |
| 直接判断 | 原报告证明 checkpoint 的发布路径遇到全实例槽位耗尽。该 history 的 compaction_active 在首错样本为 false；报告没有原子化的 encoder owner、history、文件或归还事件。本轮实验仅证明 compaction 能产生该故障。 | 第 207 行是报告顺序中的首条普通拒绝。Delete 需要 19,981,184 字节，当时可用 13,060,608。原版本 `bd705a8:src/engine/write/table/admission.rs:155–165` 同时申请实例和 history 额度。以上 81 个返回值均指定了 history、维度及 submit。拒绝的直接原因已经确认。 |

写入日志由两个 writer 合并，再按已提交 revision 排序；失败项的排序键为 0（`src/golden/continuous.rs:142`）。每次查询结束后才取维护样本。两份报告均缺少逐次额度占用与归还的时间线、每个保留视图的字节，以及与拒绝同步的 checkpoint 等待者和持有者。对于 seed 17，维护推进较慢和额度预留可能共同促成压力。已有证据无法分配这两项的贡献，也无法把 81 次拒绝归到 E1、B3 或某个版本改动。对于 seed 101，报告已用字节在首错前即达到 731,965,440。这组数据无法证明 E1 导致该数值或导致普通写入失败。

**待批方案。** 建议由 WriteService 的一个编码准入所有者协调共享 Ledger 上的三个编码入口。生产策略修改止于本次评审。以下限制、调度顺序和超时语义均为提案。

1. 实例继续以 `analytics_write.jobs` 限制并发编码作业，默认 1。Ledger 继续原子校验 job、input、scratch、footer、temporary、metadata 及各自的现有字节界限。多个 history 共享同一总量。history 继续用同一配置值限制按需创建的 registry 数。`src/engine/write/analytics.rs:37、68` 检查的是 `file_writers` 列表长度，包含 tree scheduler；内建 checkpoint/compaction 等 registry 另存于 `checkpoint_writers`，不会经此 gate。现有 `FileWriteConfig::jobs` 的 per-history 注释混合了两种范围。批准后分别说明这两个含义。沿同一 Ledger 的 GC 和按需 writer 也须经过同一个槽位决策。保持它们已有的同步拒绝接口。
2. 已取得维护执行资格的 checkpoint 或 compaction 可为下一次编码排队。单个 owner 同时只登记一次，后续编码回队尾。队列按登记次序授予下一个可用槽位。正在编码的作业运行至实际释放。较晚到达的 checkpoint、compaction 和即试即返调用均不能插队。这给不同 history 和两类维护同样的排队机会。现有同 history 发布协议仍决定哪个 proposal 可以安装。持有发布资格不会抢占运行中的 compaction。
3. 以现有 checkpoint 或 compaction 目录/工作许可作为队列节点的所有权凭据。该许可随 build、LocalReady、发布或交接延续。每张许可最多附一个等待项，队列长度上界为 `checkpoint.workers + compaction.workers`（默认 2）。尚未取得凭据的请求留在原调度器。等待项只保存 owner、所需额度、截止点与唤醒状态。输入及已构建的产物继续记在原任务的预算内。同一 ticket 的多个观察者共享等待项。新的等待不增加独立线程、未计费输入副本或重试循环。
4. 先校验单项 shape 和硬上限。即使整个池空闲也容纳不了的申请，立即返回现有容量错误，保留维度和 phase。如果可容纳的任务仅因 job 被占用而等待，则在归还通知后由同一个 owner 重新原子校验全部维度。槽位空闲时若 retained 文件、metadata 或其他字节仍不足，立即返回对应字节维度的真实错误。正在写的 FileSink 需要扩展 temporary 时也保留即时容量检查。在 job 内等待别人删文件，可能造成相互等待。
5. 等待使用该维护轮次的绝对截止点。checkpoint 传入已有 `round_deadline`，compaction build 传入已有 build deadline。两者使用 `checkpoint.retry_round_timeout`（默认 30 秒）。每次排队只使用剩余时间。构建、发布和远程结果解析各自遵守原协议的轮次，不对 Close 或整项维护新增 30 秒完成承诺。若本次申请在发给 worker 前到期，owner 移除等待项，让 ticket 和维护状态可见 `MaintenanceDeadline` 及编码阶段。已可能发生远程 CAS 时，现有解析 owner 保留 publication identity 并报告未知结果。编码等待不能消除这一状态。
6. 持有关系决定可以等待的位置。`checkpointing::kick_checkpoint` 和 `compaction::work::turn` 给两类 build 使用独立目录许可；compaction 在实际 merge 时保留 workspace 和预取输入。checkpoint Ready 保留本地文件、temporary、metadata、读视图和目录许可。目录 pack 也可先持有 metadata（`pack.rs:148–166`）。当前 freeze 在 proposal 私有 Mutex 内推进。建议等待时不持有 Ledger、registry、publication 或两方共享的状态锁；若等待要越过 freeze 锁，先登记私有阶段，再放锁，恢复时校验同一 proposal。排队方不预扣此次 job/scratch。实际 encoder 只需其已入账的输入、编码额度和磁盘工作，FileSink 增长可直接失败，job 在本地编码结束时释放，无需等对方发布、交还 workspace、删除 retained 文件或再次编码。本轮同表对照在 checkpoint 持有 LocalReady 状态时让 compaction 达到 LocalReady，验证了这条顺序。所有字节压力、关闭和取消分支仍须在实现后单测。
7. 取消 ticket 观察只移除接收方。已接受的维护 owner 保留执行或返回终态错误的责任。Close 封住新请求。原调度器中尚未开始的工作沿用 `Closed`；正在 build 或发布的任务可继续用其资格和剩余期限。已启动的阻塞编码始终持有 Active 和 Lease，FileWriter 的 owner 等待真实的 blocking join 并归还额度。表 Close 依次等待维护所有者与 Registry，再报告未决发布或清理失败。等待时限约束至授予槽位；已经开始的工作必须有所有者等其结束。Close 完成前不得提前清零正在用的额度。

**代价和批准后的验收。** 空槽暂时不足会把即时拒绝变为排队延迟。队首等待期间，上层维护可保持 workspace 和已有文件更久，Q retained 压力仍可能出现。验收需比较排队深度、各维度峰值、等待终态、C 和关闭时的在途数。先用同表、跨表和先释放对照测得首次 ticket 在截止前成功、C 覆盖原目标、无须调用方重建、job=0。另测单项超限、残留文件占满字节、同请求不重复入队、截止与授予竞态、取消观察、Close 在真实 worker 退出前保持 Pending，以及两个 history 连续申请时的顺序。然后按阶段 3 原门槛执行 8 进程 × 25 次 compaction 组（交接记录的历史失败为 31/200，目标 0/200），连续三轮自然并发 L2 并逐项验收覆盖、写入、区间查询和结束状态；阶段比较保留指定基线。只有用户批准方案并启动后续范围才执行。本块取证和设计交付通过，阶段 3 产品验收待办。本块只读处理两份原报告，未产生测试数据。

### 第三块 · base/17 的 L3 恢复验收

**结果。** 14/14 份报告 PASS。14 次子进程均命中规定的退出点，退出码均为 86。原 56 个 F18 的 K1 失败全部返回与模型一致的完整结果。两组入口各实际执行一次，测试没有改变 SQL、配置上限、恢复规则或断言。本轮未发现新的 L3 契约缺陷。

**运行条件。** 当前工作区为 bb36b94 加开工清单内的未提交修复。独立输出目录为 `tmp/unified-fix/l3-post-k1/`。两次命令均设置 `KIVODB_GOLDEN_RESULT_DIR="$PWD/tmp/unified-fix/l3-post-k1"` 和 `KIVODB_GOLDEN_SEED=17`。`cargo test --locked --lib golden::crash::recovery -- --exact` 退出 0，完成 13 个场景。`cargo test --locked --lib golden::crash::mid_write -- --exact` 退出 0，完成 1 个场景。mid_write 第一次构建受同期 E1 测试导入错误影响，Cargo 退出 101，未运行测试或生成报告。更正导入后才执行该入口。原构建日志保留为 `mid_write-compile.log`。两个 golden 入口均未安装 E1 的暂停条件。

**判据和比较。** `crash.rs::scenario` 通过客户端已同步的 journal 区分 confirmed 和 unconfirmed。它核对已提交操作的 ID、history 和客户端已确认的原结果，按 revision 回放并验证 affected_rows。每个场景恢复后先对 RealTime 和 Indexed 执行精确比较，再提交 4 次写入、发布 checkpoint 并重做精确比较。普通查询断言比较完整结果并要求正常结束（`src/golden/stages.rs:238`）。报告摘要提供行数、列和 SHA-256 供复核。`matrix.log` 按报告、恢复点、可见性、完整 SQL 和参数配对，逐项列出旧、新行号与 56 个结果摘要。所有 14 份报告各有 140 项查询模型预期相同，包含预期错误查询。

| 验收项 | 实测 | 结果 |
| --- | --- | --- |
| 崩溃覆盖 | history 发布前后 2 次；checkpoint 和 compaction 的 before_cas、after_cas、after_install 各 3 次；WAL reclaim 前后 2 次；reopen 的 during_replay、before_finish、after_finish 共 3 次；mid_write 主动退出 1 次。各报告 coverage=1/1、output=Some(86)。 | 通过 |
| 操作归属 | 476/476 项 resolve 通过。mid_write 的 33 个已确认与 11 个未确认操作均解析为 Committed。未确认项为 journal index 32、34–43，逐项状态和 revision 见 matrix.log。本次实际恢复 I=Q=44、C=0，续写并 checkpoint 后 I=Q=C=48。恢复契约允许无客户端确认的 ID 解析为 NotCommitted；Pending 会使命中该项的测试失败。 | 通过 |
| 恢复、续写和已发布读数 | 532/532 项写入检查通过，含按恢复 revision 回放的 476 项和续写的 56 项。普通查询 1904/1904，预期错误查询 56/56。每个场景的两个阶段各验证了两种可见性。 | 通过 |
| 历史 F18 与旧 PASS | 14 × 2 阶段 × 2 可见性，共 56 个 `variant_get(value,'$.voltage','DECIMAL(12,2)')` 原失败转为 PASS。所有固定检查保留。比较器报告其他 L1/L3 退化 0，本次比较集为 L3。 | 通过 |

比较命令为 `python3 tmp/unified-fix/compare.py <仅含14份指定旧L3的临时链接目录> tmp/unified-fix/l3-post-k1` 和 `python3 tmp/unified-fix/l3-post-k1/audit.py`。两者均退出 0。工具输出分别为 `compare.log` 和 `matrix.log`。旧报告来自 `tmp/unified-fix/stage-1/n2-implementation/final/golden/`。14 份 summary 的变化均伴随原失败修复，比较器报告 56 个 FAIL→PASS。临时比较目录已释放，保留原始新报告、日志和逐项核对脚本。Darwin N7 涉及 Close 后立即重开时偶发的文件锁错误。此次 base/17 场景全部完成；N7 的并发文件描述符条件、反向用例和修复验收仍单列。L3 专项通过不改变阶段 1 的待判定状态。

### 本轮验证与清理

本轮采用自查和可执行验收。带诊断的工作区通过 `cargo build --locked`、`cargo fmt --check` 和 `cargo clippy --locked --all-targets -- -D warnings`。初次格式检查退出 1，修正两处测试诊断格式后退出 0。对已归档的诊断再次运行 E1，`recheck.log` 再现原版的两个指定失败和一个通过对照（退出 101）。`cargo test --locked --lib write::analytics_checkpoint_tests::compaction_lifecycle:: -- --test-threads=1` 的 7 项现有回归全部通过。`cargo test --locked --lib storage::analytics::file_write::tests::cancellation_drains_encoding_and_source_mutation_is_detected_before_network -- --exact` 通过。两组回归退出码均为 0。macOS 链接器在测试二进制链接时报告 __eh_frame 大小警告。

测试侧诊断已从 src 移至可重放的 reproduce.patch。撤下后 `git apply --check` 验证补丁可重新施加，`git diff --check` 通过。最终源码的构建、格式和严格 Clippy 均再次退出 0，见 e1/final-*.log。与开工清单逐路径比对后，清理了本轮新增的 5443 个构建文件及 262 个目录。target 新增和缺失条目均为 0。另核对了 E1 日志内的 9 个临时目录和 14 个 L3 history，均无对应 fixture 残留。已移除盘点用临时清单。清理证据为 `tmp/unified-fix/stage-3/e1/cleanup.log`。HEAD 和工作区状态与开工记录相同。

本轮交付 E1 原版反例、实例级有界协调方案、两组 L2 的独立归因，以及 L3 通过结果。待用户决定是否批准第二块的资源契约。阶段 3 实现、200 次负载验收、三轮自然并发 L2 与完整 golden 均未启动。阶段 1、seed 17 的压力成因与 Darwin N7 保持各自原状态。

### E1 资源契约的架构评审与实施交接

本次架构评审通过第 892 行起的 E1 方案，建议用户批准实施。原有实例 Ledger、三处全局编码 claim 和默认 jobs=1 已在源码核对。受控用例证明暂时占用可使已经发出的 checkpoint ticket 失败，同一 proposal 随后也不能直接再次发布。先释放槽位的对照首次发布成功。E1 归为维护资源协调设计缺陷。seed 101 历史报告只证明槽位耗尽，未记录当时持有者。

实例继续控制并发与字节总量。仅已取得执行资格的维护工作对暂时占用的编码槽位有界排队，按登记顺序取得槽位并原子校验整组字节。实例服务已分别按 checkpoint.workers 和 compaction.workers 建立目录许可。每张执行许可至多登记一次；等待使用已有轮次的绝对期限。实现须保证即试即返调用不插队、过期项不妨碍后续授予、已运行的阻塞工作在退出前持有额度。首次发布成功必须使用原 ticket 和原 proposal。以上是下一轮的目标契约，生产实现等待用户批准。

本次只读执行 e1/history.py 与 l3-post-k1/audit.py，两份输出分别与 history.log、matrix.log 逐字节一致。git apply --check 确认原复现补丁可应用。L2 seed 17 的 81 次普通写入拒绝全部发生在本 history 的 Q retained 准入；136 个维护样本未记录 E1。L3 的 base/17 专项通过，14/14 个崩溃点、476/476 个操作解析、1904/1904 个普通查询及原 56 个 F18 均通过。阶段 1、Darwin N7 和 seed 17 的压力来源仍单独跟踪。

实施 prompt 已更新。用户发出明确批准的启动指令后，新 session 可连续执行 E1 实现、8 进程 × 25 轮 compaction 验收与三轮自然并发 L2。本次仅更新交接和进度文件，未执行生产改动、构建、Rust 测试或 workload，没有新增待清理的产物。

## E1 已批准实施、200 次竞争验收和三轮 L2

本轮保持实例槽位和字节上限，验证原 ticket 和 C，执行 8 进程 × 25 轮及三轮自然并发 L2。证据目录为 `tmp/unified-fix/stage-3/e1-implementation/`。保留既有工作区和成功判据。开工时 git rev-parse --short HEAD 与 git status --short 均退出 0。

```text
bb36b94
 M Cargo.lock
 M Cargo.toml
 M src/catalog/spec.rs
 M src/common/schema/mod.rs
 M src/engine/query/dynamic.rs
 M src/engine/resources.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/admission_type_tests.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/input.rs
 M src/engine/write/mutation.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
 M src/golden/queries.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/golden/admission_tests.rs
?? src/golden/queries/
?? src/golden/static_column_tests.rs
?? src/golden/write_budget_tests.rs
?? untrack_docs/
```

### 实现块 · 实例编码准入

用户已批准 E1 生产契约。本轮新证据位于 `tmp/unified-fix/stage-3/e1-implementation/`。开工时的三例原版测试来自上一轮保存的 reproduce.patch。`cargo test --locked --lib write::encoding_contention_tests:: -- --nocapture --test-threads=1` 退出 101。baseline.log 记录两次竞争均因 file encoding jobs 被拒，先释放对照通过。已有失败日志和补丁保持原样。

WriteService 在创建 Ledger 时传入 checkpoint.workers 与 compaction.workers 的和。Ledger 的编码队列和维度计数使用同一个事务锁。每个维护目录的 build 与后续 publication 共用编码资格。授予前一次核对全部 claim。既有 GC 和按需 writer 没有该资格，遇到等待队列时立即返回。队首放弃、超时、获得槽位或字节不足退出，以及已运行作业归还槽位，都会让后继者有机会再检查。单项申请超过硬上限时保留具体维度。FileSink 的增长仍按实际字节准入。

checkpoint 把已有 round_deadline 传给 build；compaction 使用已有 build deadline。freeze 采用该次 publication 的绝对期限。每次等待保留一份截止点，登记后无法续期。freeze 取出该 proposal 的私有状态，在等待中释放状态锁。工作结束后 RAII 将状态归还。发布方在写远程 manifest 前复核阶段、proposal 身份和 publication ID。Registry 的 Active 和阻塞任务仍由 FileWriter 的实际完成 owner 持有。现行 CAS 未知结果解析未改动。

首轮 `cargo test --locked --lib encoding -- --nocapture` 退出 0，13/13 通过。focused.log 确认先前两个错误均由首次发布成功取代。同表 C 从 2 到 3，跨表 C 从 0 到 1。保留原有实例 jobs、所有文件字节上限和 golden 断言。较早完成的功能验证不作为后续竞争负载和自然 L2 的代替。测试临时数据库使用 TempDir 清理，构建产物供下一块复用。

### 定向块 · 原 ticket、排队和关闭边界

最终定向命令 `cargo test --locked --lib encoding -- --nocapture` 退出 0（focused-final.log，13/13）。真实竞争用例先观测一个等待者已经登记，再取消一个 ticket 副本的观察，队列仍有同一等待项。两个首次 ticket 的 publication ID 均等于原 LocalReady ID，返回的 revision 均覆盖原 Put。先释放对照也通过。跨表 close 在实际阻塞工作结束前为 Pending，随后返回空失败和空未决发布。三例关闭后 job、scratch、temporary 用量均为 0；释放表句柄后 metadata 为 0。

两个 Ledger 定向测试使用暂停时钟。它们覆盖连续两个资格的 FIFO、同一资格不能重复登记、队列满、同步调用不能插队、单项超限时立即拒绝、槽位已空而字节仍不足、取消登记、期限与释放同时就绪及已授予作业继续持有额度。既有 FileWriter 回归另验证真实文件保留 temporary 费用和取消观察后 Close 排空。历史失败与本轮通过独立保留。定向验收通过，负载和 L2 尚待实测。定向 fixture 已结束，复用同一测试二进制进行负载验收。

### 负载块 · 8 进程 × 25 轮

`python3 tmp/unified-fix/stage-3/e1-implementation/load.py` 启动 focused-final.log 所列的同一个测试二进制。每轮同时启动 8 个独立进程，每个进程执行完整 `write::analytics_checkpoint_tests::compaction` 前缀，使用 libtest 默认并发。入口列出的 30 个测试见 load/cases.log。每轮等待 8 个进程全部退出后再开始下一轮。load/processes.tsv 保存所有 PID、退出码、通过数、失败数和忽略数。load/round-*/process-*.log 保存原始输出。

200 个进程中 200 个完整通过，0 个未达到预期。目标是 0/200 失败。本项判定为**通过**。逐个异常见 load/failures.log。该项独立于三轮自然 L2。各测试管理自己的 TempDir，保留逐进程日志和共享二进制供后续验证。


### 自然 L2 第 1 轮

工作区和 workload 配置同上。`cargo test --locked --lib golden::continuous::` 退出 101。独立结果目录为 `/Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/e1-implementation/l2-run-1`。共 14 份报告，1 份 PASS。含 file encoding jobs 的原始行共 0 行。以下普通写入、无效写入、精确查询、预期错误查询、区间查询及覆盖均按失败数/执行数列出。最后三项维护数值依次为采样窗口内的 C 推进次数、文件数下降次数和 compaction 检查次数。

| 报告 | 写入 | 无效 | 精确 | 预期错误 | 区间 | 覆盖 | 维护 | close |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 100/293 | 0/16 | 0/0 | 0/0 | 6/60 | 2/3 | 2/0/0 | FAIL |
| L2-control-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 5/0/0 | PASS |
| L2-ledger-base-101.result | 60/307 | 0/13 | 0/12 | 0/0 | 0/60 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-17.result | 42/294 | 0/16 | 0/24 | 0/0 | 0/72 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-65537.result | 154/293 | 0/16 | 0/0 | 0/0 | 7/36 | 3/3 | 0/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-101.result | 64/307 | 0/13 | 0/12 | 0/0 | 0/48 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-17.result | 143/293 | 0/16 | 0/0 | 0/0 | 9/48 | 3/3 | 1/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-65537.result | 130/293 | 0/16 | 0/0 | 0/0 | 3/36 | 3/3 | 0/0/0 | 同库 telemetry 记录 |
| L2-telemetry-base-101.result | 0/307 | 0/13 | 0/68 | 0/2 | 0/68 | 2/3 | 4/0/0 | FAIL |
| L2-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/136 | 0/3 | 5/1/10 | PASS |
| L2-telemetry-base-65537.result | 118/293 | 0/16 | 0/0 | 0/0 | 7/68 | 3/3 | 0/0/0 | FAIL |
| L2-telemetry-shredded-101.result | 0/307 | 0/13 | 0/68 | 0/2 | 0/68 | 2/3 | 4/0/0 | FAIL |
| L2-telemetry-shredded-17.result | 109/293 | 0/16 | 0/0 | 0/0 | 4/68 | 3/3 | 0/0/0 | FAIL |
| L2-telemetry-shredded-65537.result | 102/293 | 0/16 | 0/0 | 0/0 | 5/68 | 3/3 | 1/0/0 | FAIL |

本轮失败类别及计数为 {"coverage base file count decreases": 13, "coverage automatic compaction checks >= 1": 13, "write reservation: Q retained": 737, "write capacity: query memory": 285, "interval capacity: query memory grant": 41, "operation close timed out": 6, "operation queryability barrier unresolved": 7, "operation continuation checkpoint barrier unresolved": 4, "coverage automatic checkpoint advances >= 2": 6}。维护错误样本计数为 {}。重复样本可能来自同一尝试。
seed 101 的 telemetry/base 普通写入失败/执行为 0/307，C 采样序列为 [0, 1, 29, 116, 228]，本 history 的 Q retained 已用字节峰值为 927804032。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [306, 306, 228]}。
seed 17 的 telemetry/base 普通写入失败/执行为 0/294，C 采样序列为 [0, 1, 33, 117, 223, 293]，本 history 的 Q retained 已用字节峰值为 992641920。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [293, 293, 293], 'L2-continue': [294, 294, 294]}。

原始报告保留所有失败。audit/failures.tsv 给出每个 FAIL 或 COVERAGE-MISSED 的报告、行号、身份及原因，audit/queries.tsv 保存完整 SQL、可见性及各判定次数。audit/reports.json 记录逐表的水位、关库和维护错误样本。compare.log 使用阶段 1 最后一次完整 L2 的同名报告，工具退出码见 compare.exit。固定精确阶段缺失可从 watermarks 与 queries.tsv 核实。数据库实例只关闭一次。双表的 close 记录在 telemetry 报告中。每轮临时对照链接已清理，原始报告保留。

### 自然 L2 第 2 轮

工作区和 workload 配置同上。`cargo test --locked --lib golden::continuous::` 退出 101。独立结果目录为 `/Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/e1-implementation/l2-run-2`。共 14 份报告，1 份 PASS。含 file encoding jobs 的原始行共 0 行。以下普通写入、无效写入、精确查询、预期错误查询、区间查询及覆盖均按失败数/执行数列出。最后三项维护数值依次为采样窗口内的 C 推进次数、文件数下降次数和 compaction 检查次数。

| 报告 | 写入 | 无效 | 精确 | 预期错误 | 区间 | 覆盖 | 维护 | close |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 0/294 | 0/16 | 0/24 | 0/0 | 0/84 | 2/3 | 6/0/0 | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 5/0/0 | PASS |
| L2-ledger-base-101.result | 71/307 | 0/13 | 0/12 | 0/0 | 0/60 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-17.result | 61/294 | 0/16 | 0/24 | 0/0 | 0/72 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-65537.result | 46/294 | 0/16 | 0/12 | 0/0 | 0/60 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-101.result | 52/307 | 0/13 | 0/24 | 0/0 | 0/60 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-17.result | 86/294 | 0/16 | 0/12 | 0/0 | 0/48 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-65537.result | 109/293 | 0/16 | 0/0 | 0/0 | 1/48 | 3/3 | 1/0/0 | 同库 telemetry 记录 |
| L2-telemetry-base-101.result | 0/307 | 0/13 | 0/68 | 0/2 | 0/68 | 2/3 | 4/0/0 | FAIL |
| L2-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/136 | 0/3 | 5/1/10 | PASS |
| L2-telemetry-base-65537.result | 0/294 | 0/16 | 0/68 | 0/2 | 0/68 | 2/3 | 4/0/0 | FAIL |
| L2-telemetry-shredded-101.result | 46/307 | 0/13 | 0/136 | 0/4 | 0/68 | 2/3 | 4/0/0 | PASS |
| L2-telemetry-shredded-17.result | 0/294 | 0/16 | 0/68 | 0/2 | 0/68 | 2/3 | 3/0/0 | FAIL |
| L2-telemetry-shredded-65537.result | 85/293 | 0/16 | 0/0 | 0/0 | 0/68 | 3/3 | 1/0/0 | FAIL |

本轮失败类别及计数为 {"coverage base file count decreases": 13, "coverage automatic compaction checks >= 1": 13, "write reservation: Q retained": 535, "operation continuation checkpoint barrier unresolved": 6, "coverage automatic checkpoint advances >= 2": 2, "write capacity: query memory": 21, "interval capacity: query memory grant": 1, "operation queryability barrier unresolved": 2, "operation close timed out": 4}。维护错误样本计数为 {}。重复样本可能来自同一尝试。
seed 101 的 telemetry/base 普通写入失败/执行为 0/307，C 采样序列为 [0, 1, 29, 115, 229]，本 history 的 Q retained 已用字节峰值为 964414208。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [306, 306, 229]}。
seed 17 的 telemetry/base 普通写入失败/执行为 0/294，C 采样序列为 [0, 1, 34, 121, 221, 293]，本 history 的 Q retained 已用字节峰值为 980158080。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [293, 293, 293], 'L2-continue': [294, 294, 294]}。

原始报告保留所有失败。audit/failures.tsv 给出每个 FAIL 或 COVERAGE-MISSED 的报告、行号、身份及原因，audit/queries.tsv 保存完整 SQL、可见性及各判定次数。audit/reports.json 记录逐表的水位、关库和维护错误样本。compare.log 使用阶段 1 最后一次完整 L2 的同名报告，工具退出码见 compare.exit。固定精确阶段缺失可从 watermarks 与 queries.tsv 核实。数据库实例只关闭一次。双表的 close 记录在 telemetry 报告中。每轮临时对照链接已清理，原始报告保留。

### 自然 L2 第 3 轮

工作区和 workload 配置同上。`cargo test --locked --lib golden::continuous::` 退出 101。独立结果目录为 `/Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/e1-implementation/l2-run-3`。共 14 份报告，1 份 PASS。含 file encoding jobs 的原始行共 0 行。以下普通写入、无效写入、精确查询、预期错误查询、区间查询及覆盖均按失败数/执行数列出。最后三项维护数值依次为采样窗口内的 C 推进次数、文件数下降次数和 compaction 检查次数。

| 报告 | 写入 | 无效 | 精确 | 预期错误 | 区间 | 覆盖 | 维护 | close |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 0/294 | 0/16 | 0/24 | 0/0 | 0/84 | 2/3 | 6/0/0 | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 5/0/0 | PASS |
| L2-ledger-base-101.result | 57/307 | 0/13 | 0/24 | 0/0 | 0/60 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-17.result | 63/294 | 0/16 | 0/24 | 0/0 | 0/72 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-ledger-base-65537.result | 11/294 | 0/16 | 0/24 | 0/0 | 0/60 | 2/3 | 3/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-101.result | 122/306 | 0/13 | 0/0 | 0/0 | 0/48 | 3/3 | 1/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-17.result | 81/294 | 0/16 | 0/24 | 0/0 | 0/60 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-ledger-shredded-65537.result | 54/294 | 0/16 | 0/24 | 0/0 | 0/60 | 2/3 | 2/0/0 | 同库 telemetry 记录 |
| L2-telemetry-base-101.result | 0/307 | 0/13 | 0/136 | 0/4 | 0/68 | 2/3 | 4/0/0 | PASS |
| L2-telemetry-base-17.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/136 | 0/3 | 5/1/10 | PASS |
| L2-telemetry-base-65537.result | 6/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 3/0/0 | PASS |
| L2-telemetry-shredded-101.result | 54/306 | 0/13 | 0/0 | 0/0 | 0/68 | 2/3 | 2/0/0 | FAIL |
| L2-telemetry-shredded-17.result | 47/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 4/0/0 | PASS |
| L2-telemetry-shredded-65537.result | 0/294 | 0/16 | 0/136 | 0/4 | 0/68 | 2/3 | 3/0/0 | PASS |

本轮失败类别及计数为 {"coverage base file count decreases": 13, "coverage automatic compaction checks >= 1": 13, "write reservation: Q retained": 495, "coverage automatic checkpoint advances >= 2": 1, "operation queryability barrier unresolved": 2, "operation close timed out": 1}。维护错误样本计数为 {}。重复样本可能来自同一尝试。
seed 101 的 telemetry/base 普通写入失败/执行为 0/307，C 采样序列为 [0, 1, 31, 112, 231]，本 history 的 Q retained 已用字节峰值为 1051915520。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [306, 306, 306], 'L2-continue': [307, 307, 307]}。
seed 17 的 telemetry/base 普通写入失败/执行为 0/294，C 采样序列为 [0, 1, 33, 117, 227, 293]，本 history 的 Q retained 已用字节峰值为 991445888。最终/续写阶段实测的 I/Q/C 为 {'L2-final': [293, 293, 293], 'L2-continue': [294, 294, 294]}。

原始报告保留所有失败。audit/failures.tsv 给出每个 FAIL 或 COVERAGE-MISSED 的报告、行号、身份及原因，audit/queries.tsv 保存完整 SQL、可见性及各判定次数。audit/reports.json 记录逐表的水位、关库和维护错误样本。compare.log 使用阶段 1 最后一次完整 L2 的同名报告，工具退出码见 compare.exit。固定精确阶段缺失可从 watermarks 与 queries.tsv 核实。数据库实例只关闭一次。双表的 close 记录在 telemetry 报告中。每轮临时对照链接已清理，原始报告保留。

### 三轮 L2 合并核对与按编号归因

三轮使用同一产品代码。每轮有 12 份双表报告和 2 份单表报告。每轮只有 telemetry/base/17 的双表报告通过。每个样本和每个阶段的原始结果仍保存在所属轮次。三轮的绝对验收均未通过。以下分子是失败或缺失次数。

| 指标 | 第 1 轮 | 第 2 轮 | 第 3 轮 |
| --- | --- | --- | --- |
| 普通写入 | 1,022/4,161 | 556/4,166 | 495/4,166 |
| 无效输入断言 | 0/212 | 0/212 | 0/212 |
| 区间查询 | 41/904 | 1/976 | 0/988 |
| 已执行的精确查询，含预期错误查询 | 0/468 | 0/738 | 0/984 |
| 实际执行 L2-final／L2-continue 的表数（各应 14） | 7／3 | 12／6 | 12／12 |
| C 推进至少两次的覆盖缺失 | 6/14 | 2/14 | 1/14 |
| 文件数下降／完成 compaction 检查的覆盖缺失 | 13/14、13/14 | 13/14、13/14 | 13/14、13/14 |
| Q 到达 I 的 30 秒等待超时／续写 checkpoint 的 30 秒等待超时 | 7／4 | 2／6 | 2／0 |
| 45 秒数据库 close 超时 | 6/8 | 4/8 | 1/8 |

三个独立目录的 audit/intervals.tsv 用原始行号核查了窗口、模型 revision 和结束状态。三轮分别有 863、975、988 个查询正常结束并匹配闭区间内的完整 revision。第一轮 41 个失败全部报告 query memory grant，其中 10 个已匹配模型但流以错误结束。第二轮唯一失败是 R05，流以同类错误结束。第三轮区间全部通过。已执行的精确查询全部通过，但前序屏障超时会取消该表余下的精确检查。每轮 audit/comparison-queries.tsv 记录比较双方的完整 SQL、检查身份、执行和失败次数。按指定基线，各轮分别缺少 434、328、82 个原有查询身份。这些固定阶段未执行，不能计为 PASS。audit/comparison-operations.tsv 记录普通、无效写入与操作的对应变化。官方比较器分别给出 55、34、23 条 L2 告警。查询覆盖缺口、既有失败数量波动和改善全部保留。

- E1。三轮原始报告均没有 file encoding jobs 拒绝、encoding waiters 拒绝或 file encoding admission 超时。受控首次发布与 200 次竞争负载均通过。此结果只支持 E1 专项。
- C1、C3、B3。三轮维护采样分别有 376/904、374/976、378/988 次观察到 checkpoint 等待 workspace。普通写入分别有 737、535、495 次因 Q retained 不足被拒。其中每 history／实例全局拒绝分别为 582／155、480／55、438／57。实际申请、可用字节、行数和采样水位见每轮 audit/maintenance.tsv。对被拒批次按原始 JSON 行数复算，各轮每行预留范围均为 90,129 至 1,752,704 字节。table/admission.rs 同时检查全局和 history 的额度。write_reservation.rs 的 index_revision_cost 按行数、索引路径、树深及工作页计算保守上界。该数值是准入预留，实际常驻用量未逐请求测量。backlog 默认关闭，剩余额度不足的写入会返回拒绝。维护推进速度和申请大小对每次拒绝的相对贡献仍待测。单表也出现拒绝。三轮 telemetry/base/17 的 294 次普通写入均全部通过，但该 seed 的历史 81 次 Q retained 拒绝不能因此归到 E1。telemetry/base/101 三轮 307 次写入均全部通过，前两轮的续写 checkpoint 超时。历史编码错误出现之前该 history 已用 731,965,440 字节，持有方未知。
- C2。每轮只有双表 telemetry/base/17 在窗口内既观察到文件数下降，又完成了 compaction 检查。其余 13 份报告这两项均缺失。maintenance.rs 的维护轮在工作进行中直接返回，主动选择 compaction 还要求 checkpoint 没有在驱动且 C 大于 0。compaction.rs 只在完成选择后递增 checks。已有样本可解释为什么写入窗口内缺少机会，样本不能逐次区分没有启动、启动未完成和未选出可改写的文件。调整两类维护的调度需要单独批准。
- N3。另有 285、21、0 次普通写入报告 query memory。前两轮分别来自 114／171、7／14 次 Update／Delete。区间查询的 query memory grant 错误分别为 41、1、0。该容量错误在指定基线已有记录。三轮波动不能证明 E1 改变了准入容量。Update 准入方案仍待独立评审。
- N6。24 次关闭调用中，13 次在时限内返回 unresolved_operation=None，11 次超时。超时没有返回 CloseReport，无法据此断言存在已识别的未决发布。各轮 audit/barriers.tsv 给出最后观测的 I/Q/C、阶段和目标。快照包含等待 workspace 的 Build、Upload，以及已暂停 Q 超过 30 秒的 PrepareInstall。源码显示 index 与 publication 都从同一 Q workspace 取额；publication 持有该工作区后会等待 index_idle。后续 seed 17 受控对照会核查这个等待关系。单张快照不能确定实际持有者。

### 反向对照与 N6 等待取证

reverse.py 在独立源码副本中对 seed 17 做了一次有等待和一次立即拒绝的受控 L2 对照。两边各使用原有双表、单表与两个 profile，共 6 份报告。两边的诊断点相同，只记录 history、池地址、可用字节、申请字节和 index_idle。立即拒绝版只禁止槽位竞争时登记等待。两个版本继续检查真实字节和绝对期限。三轮自然报告均未安装这些诊断点。本对照不计入三轮验收。

- 使用最终版的同一原 ticket 断言，关闭排队后，竞争两例均以 file encoding jobs 拒绝提前结束。先释放对照通过。reverse.log 中的测试退出 101，1 项通过、2 项按预期失败。reverse-control.exit 为 0。与原版 baseline.log、正向 focused-final.log 合在一起，首次发布的因果对照通过。
- 保留排队时，对照报告没有编码错误；有 172 次普通写入失败、10 项覆盖缺失、2 次关闭超时。立即拒绝时，报告记录 61 条重复编码拒绝采样及 62 项自动维护失败，普通写入失败 394 次，覆盖缺失 14 项。该版另有 2 次关闭超时及 1 次明确的 RecoveryRequired（maintenance round deadline before file encoding admission）。重复采样不能换算成独立故障数。两组均重现维护、提交或关闭失败，一对运行不能估计 E1 对拒绝频率的贡献。
- 两种策略都在 telemetry 单表对照中重现同一等待环。diagnostic-wait/cargo.log 第 1766–1769 行和 diagnostic-immediate/cargo.log 第 1566–1569 行分别记录完整顺序。publication 取得 67,108,864 字节后，池余额为 0。该 history 的索引 worker 向同一池申请 67,108,864 字节。publication 随后等待 index_idle=true；索引 worker 在获得 workspace 前不能完成。直到该轮测试结束，两侧都没有记录相应 grant 或 idle。两份 control-telemetry 报告都记录 queryability 等待和 close 超时。各自的 audit/traces.tsv 将最终事件关联到原报告和源码事件。立即拒绝版还在 shredded/17 的 ledger 上出现同样的环。N6 的这个触发条件独立于 E1 排队。其余自然超时仅有阶段快照，逐次持有方仍未证实。
- 现有 WriteService 在启动时单列预留 handoff workspace，analytics 发布实际借用 index 的 q_workspace。建议 N6 后续单独评审让发布使用已有的 handoff workspace，并明确 checkpoint 与 compaction 的并发借用上限及持有者。可用上述同表等待顺序验收，要求索引和发布各自走到终态，close 返回结果。本轮没有改变 workspace 所有权、默认反压、compaction 调度或 Update 准入。反向源码副本已由 TemporaryDirectory 清理。

### 工程回归块

cargo build --locked、cargo fmt --check 和 cargo clippy --locked --all-targets -- -D warnings 均退出 0。最终日志为 build-final.log、fmt-final.log 和 clippy-final.log。第一次非 golden 检查使用了反向源码副本留在共享 target 中的同名 libtest，日志出现仅诊断副本含有的 N6TRACE。此次沙箱也拒绝了 HTTP 测试绑定回环端口。regression.log 保存全部失败。强制 Cargo 重编工作区源码后，同一个 encoding 过滤器通过 13/13，见 focused-after-reverse.log。reverse-as-run.py 保留本次反向实验原脚本。后续复现脚本 reverse.py 使用私有 target，避免污染工作区测试产物。三轮自然 L2 和 200 次负载都先于反向构建。

在允许回环的环境中，regression-verified.log 仍有一个可复现的主键 fixture 错误。pk_types.rs 的 timestamp_pk_columns_use_declared_type 使用历史存储时间域作新写入，Put 返回 timestamp out of range，测试在进入 checkpoint 前失败。N5 已批准的新写入范围为 LogicalType::TIMESTAMP_MICROS。本次仅将这个非 golden 测试的两个输入改为该范围的上下界，保留跨零顺序、声明主键类型、checkpoint 及更新断言。该修订没有进入自然 L2 的生产路径。修订后该测试退出 0。
 
最终命令 cargo test --locked --no-fail-fast -- --skip golden:: 使用真实工作区及本机回环。regression-final.exit 为 0。库测试 636 项通过，30 项按原定义 ignored。该命令还运行集成和文档测试，详见 regression-final.log。所有执行的测试均通过。真实 S3 的 ignored 验收单独使用 make e2e。

### 最终判定、真实 S3 与清理

第一次 make e2e 因沙箱不能连接 Docker socket 退出 2，原日志见 e2e.log。允许访问本机 Docker 后，make e2e 退出 0。真实适配器通过 13/13 项 analytics 和 11/11 项 catalog 验收。e2e-verified.log 包含测试清单的逐项验证、S3 条件写入，以及容器、卷、网络的删除记录。Docker 已移除本轮唯一的检查镜像标签，见 docker-cleanup.log。macOS 链接器对大型测试二进制报告 __eh_frame 警告，所有最终工程检查均成功。

cleanup.log 核对开工清单后，清除了 8,359 个新增构建文件和 278 个目录，合计 30,180,175,823 个逻辑字节。新增 target 路径剩余 0，开工前已有的路径缺失 0。32 个可识别的 L2 临时数据库目录及 15 个定向目录都已释放，临时源码副本剩余 0。原始报告、原始及最终失败日志、竞争进程的退出码和复核脚本保留。git diff --check 通过。工作区中其他来源的改动均已保留。

E1 的实例编码准入、首次 ticket 的正反对照和 0/200 竞争进程失败均达到专项门槛。阶段 3 的绝对 L2 条件未达到，判定未通过。C1/C3/B3 的写入压力、C2 的窗口覆盖、N3 的内存错误和 N6 的维护等待按各自证据跟踪。N6 的一条确定等待环已有两种策略的同条件证据。阶段 1 继续按 §3.2 待判定。本轮依批准范围没有重跑全套 golden 或阶段 2 的全套 L1/L3 跨版本比较。N7 和 Update 准入仍按原记录跟踪。本轮没有提交或推送。

### E1 验收复核与 N6 架构决定

本次按 load/processes.tsv 的轮次和进程序号核对了全部 200 个不同的负载进程，每个进程 30 个测试全部通过。按 42 份原始 L2 报告的 item verdict 重新计数：三轮均为 1/14 份通过；普通写入失败 1022、556、495，区间查询失败 41、1、0，覆盖缺失 32、28、27，关闭超时 6、4、1。接受 E1 专项。阶段 3 仍未通过，阶段 1 仍待判定。自然运行间的计数变化无法单独解释原因。

N6 的 seed 17 受控日志显示，同一个 history 和池中，发布取得 67,108,864 字节后余额为零；索引轮次等待这份容量，发布等待 index_idle。diagnostic-wait/cargo.log 第 1766 行与 diagnostic-immediate/cargo.log 第 1566 行起的顺序一致。量化日志来自附加诊断运行。11 次自然关闭超时没有逐项配对的持有者。各轮 13/14 份报告缺失的 compaction 覆盖也需独立诊断。

服务启动已为 handoff workspace 预留 index_workspace_bytes × checkpoint.workers，总维护预算校验已包含此项。该租约当前留在 _completion。publication/analytics.rs 的安装准备却从 q_workspace 借用一个 worker 的全额；indexing.rs 的在途轮次需要同一个池。分类为发布路径的资源所有权实现缺陷。本次决定优先将已有 handoff 租约作为 checkpoint 与 compaction 发布共享的工作池，保持现有总预算。用于接管索引代际的 index handoff 独立计费。验收要求按原触发顺序检验索引和发布均能完成、逻辑行与水位正确、close 获得终态；另查池已满时的期限、并发和退出路径。

交接入口已更新为 N6 修复、定向 L2 和 C2 维护覆盖归因。E1 保留为已验收。其他关闭超时、Q retained 和查询内存拒绝按各自证据跟踪。本次仅检查源码和既有日志，未更改生产代码、执行构建或运行 workload。没有新增需清理的产物。

## N6 发布与索引互等修复、L2 维护覆盖归因

本轮验收以原观察顺序、相同发布身份、现有预算和完整逻辑行为准。工作区 HEAD 为 bb36b94。开工状态如下。

```
 M Cargo.lock
 M Cargo.toml
M  README.md
 M src/catalog/spec.rs
 M src/common/config/file_write.rs
 M src/common/schema/mod.rs
 M src/engine/query/dynamic.rs
 M src/engine/resources.rs
 M src/engine/storage/analytics/file_write.rs
 M src/engine/storage/analytics/file_write/encode.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/admission_type_tests.rs
 M src/engine/write/analytics_checkpoint_tests/pk_types.rs
 M src/engine/write/checkpoint_build/build.rs
 M src/engine/write/checkpoint_build/mod.rs
 M src/engine/write/checkpointing.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/input.rs
 M src/engine/write/mod.rs
 M src/engine/write/mutation.rs
 M src/engine/write/publication/analytics.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/table/service.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
 M src/golden/queries.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/resources/
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/engine/write/encoding_contention_tests.rs
?? src/golden/admission_tests.rs
?? src/golden/queries/
?? src/golden/static_column_tests.rs
?? src/golden/write_budget_tests.rs
?? untrack_docs/
```

### N6 第一块 · 原顺序的反向证据

两份 E1 诊断原日志中，各自同一 history 的 publication 拿到 67,108,864 字节，索引申请同一池中同样多的字节。publication 随后观察到 index_idle=false。此次用真实索引在捕获新写入后、申请 workspace 前设置单次屏障。先启动已完成本地构建的原 publication，等到 index_idle 的实际订阅者出现，再放行索引。原版的 Q 池余额为 0，3 秒有界观测之后，仍有一个索引借用等待者、一个 idle 订阅者，idle=false。原 ticket 未完成。reverse.log 记录预期的退出码 101。该测试保留原编码排队策略。较早使用不支持的 CAST 查询时未到达等待点，日志单存为 reverse-query-fixture.log；同一正反对照随后采用受支持的 variant_to_json 检查完整行。

反向源码和 Cargo target 位于独立目录，reverse-binary.log 记录实际二进制的绝对路径和 SHA-256。reverse-routing.patch 与 reverse-handoff-tests.rs 分别保存未修复的资源路由与受控测试。原异常成立。该块已删除独立构建和临时源码，保留原始日志。

### N6 第二块 · 发布的 workspace 所有权与确定性验收

WriteService 将已在启动时预留的 handoff workspace 租约交给独立 ReservedPool。每次 analytics 发布借用 index_workspace_bytes，checkpoint 与 compaction 的发布共享总量 index_workspace_bytes × checkpoint.workers。索引轮次继续使用 Q workspace。发布在设置 index.pause 前等待 handoff 额度，并使用当前维护轮的绝对截止时间。获得该工作区后才申请持久代际的 index handoff。各维度的上限、总预算、pause、CAS、未知结果解析和 close owner 均沿用原契约。

源码核查显示，survivor rebase 的索引构建及 resolve_base 在同一 Loan 上工作。分块目录查询的 PkRequest.lease 克隆该 Loan，页读取继续传递此租约。relocation 把 Loan 移入实际的 spawn_blocking 闭包，外层等待 join。上述路径都没有再次借用发布或索引 workspace。退出等待不会取得租约，已取得的工作区随最后实际持有者归还。安装后的索引根按原有 index handoff 单独计费。

handoff-verified.log 中 3/3 项通过。第一例复用第一块的捕获、发布等待 idle、放行索引顺序。现在发布等待时 Q workspace 可用 67,108,864 字节。原 publication ID 与本地就绪的 ID 相同，原 ticket 安装目标 C=1；索引随后达到 Q=I=2。测试读取固定旧视图的两行和新视图的三行，逐项检查主键、完整逻辑值与正常流结束。close 在界限内返回 unresolved_operation=None。

跨表例由真实 compaction publication 占满 handoff 池。另一个 history 的 checkpoint publication 已登记借用等待；同一 history 随后仍能将新写入推进到 Q。取消一个 ticket 副本没有清除已接受的工作。原 compaction 的 C 保持 2，generation 从 3 到 4，旧、新视图行值一致。第二个原 checkpoint ticket 覆盖其目标，续写满足 C≤Q=I。关闭后两池的 67,108,864 字节均已归还。第三例持满 handoff 池至期限，原 ticket 返回 MaintenanceDeadline(analytics prepare)，池中等待者为 0，Q 无暂停，C 保持 0。归还持有租约后，close 按既有契约报告对应的 RecoveryRequired。最初测试误期望失败后的 close 返回干净成功，原失败保存在 focused.log。

本块专项通过。fixture 使用 TempDir。工作区构建产物供随后的发布、恢复及 L2 验收复用。原确定性反例的只读构建已单独清理。

本块相关回归已完成。publication 组 13/13、analytics checkpoint 组 80/80、E1 三例和 recovery_tests 三例均通过。analytics 原沙箱运行因故障代理无法绑定回环端口失败 1 项；允许本机回环后整组退出 0。实际 S3 的 ignored 入口留给独立 fixture。targeted.exit 为 0，开始按原入口执行单表及完整矩阵。

### N6 实际 L2 · 固定单表 base/17

命令 `cargo test --locked --lib golden::continuous::single_table_controls -- --exact` 退出 101。原始报告及失败行索引在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/n6/controls。PASS 报告 0/2。下表写入、区间、精确查询均为失败数/执行数。C／文件下降／检查是窗口内实际观测次数。最终和续写各列的顺序为 I/Q/C。

| 表、profile 和 seed | 写入 | 区间 | 精确含预期错误 | C／文件下降／检查 | 最终 | 续写 | close |
| --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 0/294 | 0/60 | 0/24 | 5/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/68 | 0/140 | 5/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |

各类失败为 {'coverage base file count decreases': 2, 'coverage automatic compaction checks >= 1': 2}。完整 FAIL、COVERAGE-MISSED、查询区间匹配和结束状态记录在 audit/failures.tsv、intervals.tsv 和 queries.tsv。维护和屏障快照分别在 audit/maintenance.tsv 和 barriers.tsv。与 E1 三轮的同名报告比较依次见 compare-e1-1.log 至 compare-e1-3.log。临时对照链接已删除。

### N6 实际 L2 · l2-1

命令 `cargo test --locked --lib golden::continuous::` 退出 101。原始报告及失败行索引在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/n6/l2-1。PASS 报告 1/14。下表写入、区间、精确查询均为失败数/执行数。C／文件下降／检查是窗口内实际观测次数。最终和续写各列的顺序为 I/Q/C。

| 表、profile 和 seed | 写入 | 区间 | 精确含预期错误 | C／文件下降／检查 | 最终 | 续写 | close |
| --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 0/294 | 0/84 | 0/24 | 6/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/68 | 0/140 | 5/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-ledger-base-101.result | 37/307 | 0/60 | 0/24 | 3/0/0 | [269, 269, 269] | [270, 270, 270] | 同库 telemetry |
| L2-ledger-base-17.result | 48/294 | 0/72 | 0/24 | 2/0/0 | [245, 245, 245] | [246, 246, 246] | 同库 telemetry |
| L2-ledger-base-65537.result | 52/294 | 0/60 | 0/24 | 3/0/0 | [241, 241, 241] | [242, 242, 242] | 同库 telemetry |
| L2-ledger-shredded-101.result | 53/307 | 0/60 | 0/24 | 2/0/0 | [253, 253, 253] | [254, 254, 254] | 同库 telemetry |
| L2-ledger-shredded-17.result | 89/294 | 0/48 | 0/24 | 2/0/0 | [204, 204, 204] | [205, 205, 205] | 同库 telemetry |
| L2-ledger-shredded-65537.result | 62/294 | 0/48 | 0/24 | 3/0/0 | [231, 231, 231] | [232, 232, 232] | 同库 telemetry |
| L2-telemetry-base-101.result | 38/307 | 0/68 | 0/140 | 3/0/0 | [268, 268, 268] | [269, 269, 269] | PASS |
| L2-telemetry-base-17.result | 0/294 | 0/136 | 0/140 | 6/1/2 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-telemetry-base-65537.result | 0/294 | 0/68 | 0/140 | 4/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-telemetry-shredded-101.result | 45/307 | 0/68 | 0/140 | 4/0/0 | [261, 261, 261] | [262, 262, 262] | PASS |
| L2-telemetry-shredded-17.result | 0/294 | 0/68 | 0/140 | 4/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-telemetry-shredded-65537.result | 0/294 | 0/68 | 0/140 | 3/0/0 | [293, 293, 293] | [294, 294, 294] | PASS |

各类失败为 {'coverage base file count decreases': 13, 'coverage automatic compaction checks >= 1': 13, 'write reservation: Q retained': 424}。完整 FAIL、COVERAGE-MISSED、查询区间匹配和结束状态记录在 audit/failures.tsv、intervals.tsv 和 queries.tsv。维护和屏障快照分别在 audit/maintenance.tsv 和 barriers.tsv。与 E1 三轮的同名报告比较依次见 compare-e1-1.log 至 compare-e1-3.log。临时对照链接已删除。

### N6 完整矩阵与 E1 三轮的差异

14 份报告中只有双表 telemetry/base/17 通过。全部 14 张表完成了 L2-final 和 L2-continue 的精确检查。普通查询 1,120/1,120、预期错误查询 28/28 均符合预期。976 个区间查询均正常结束且匹配窗口内一个完整 revision；212 个无效输入均得到预期拒绝。三轮 E1 的查询屏障超时为 7/2/2，续写 checkpoint 超时为 4/6/0，关闭超时为 6/4/1。本次三种超时均为 0。8 次 close 全部返回 unresolved_operation=None。11 次历史关闭超时的实际持有者仍未逐次证实。

普通写入失败 424/4,168，均因 Q retained 不足，其中 history 限额 393 次、全局限额 31 次。query memory、query memory grant 和 file encoding jobs 失败均为 0。双表 telemetry/base/17 的 294 次普通写入全部成功。telemetry/base/101 此次有 38/307 次普通写入失败，其 history 的采样峰值为 1,073,429,632 字节。三轮 E1 中相同报告均为 0/307。官方比较器对三轮分别发出 5、5、5 条告警，均涉及 Q retained 拒绝次数或某份报告首次出现的类别。这是可复查的计数变化。自然窗口无法单独确定版本影响。每轮比较的命令输出及 audit/comparison-{1,2,3}-{queries,operations}.tsv 保留同名操作、完整 SQL 和错误类别的双方计数。每个剩余 FAIL 或 COVERAGE-MISSED 的原始位置见 l2-1/audit/failures.tsv。

全部 14 张表均观察到 C 至少推进两次。13 张表的文件数下降和完成 compaction 检查两项均缺失。绝对 L2 门槛未达到，按本轮入口止于第一轮完整矩阵，继续追踪 C2。N6 仅对第一块证明的等待环判定修复通过。阶段 3 未通过，阶段 1 继续待判定。

### C2 定向观测 · 选择、安装及采样窗口

C2 使用修复后源码的独立诊断副本。seed 17 按原入口运行两种表和 profile。诊断只读记录每个自然样本、真实选择开始和完成、实际安装的 publication ID、generation 和 C。窗口结束后发生的工作单独记录。c2-probe.patch 给出观测差异，c2-seed17/cargo.log 保留全部事件。windows.json 按 history 配对，诊断副本和独立构建已经清理；增加观测可能影响调度，计数不替换正式矩阵。

同一 telemetry/base/17 的双表报告在样本 105 观测到 C=293，6 个文件，fanout=6，阈值 4；generation 7 的真实选择已返回候选。第 426 行记录同一 C 安装 generation 8。样本 121 观测到 1 个文件。整个窗口共 136 个样本，7 次真实选择开始并完成，1 次同 C 安装，1 次文件数下降。两个覆盖断言均通过。

单表 telemetry/base/17 共有 68 个样本。样本 7、18、29、43、58 依次观测到 1、2、3、4、5 个文件。在工作进入调度选择判断的 11 次事件中，checkpoint 均在驱动。窗口内没有启动真实选择、完成检查或安装 compaction。第 779 行关闭测量窗口。第 794 行安装下一次 checkpoint 到 C=293，第 803 行首次选择到候选，第 844 行才在同一 C 安装 compaction。文件数已增长并不证明窗口内存在实际已选中的候选。该窗口的在线 policy.catalog 尚为空，后续诊断将从被固定的目录还原候选。正式覆盖仍记缺失。

### C2 定向补证 · 用窗口中的不可变目录判定是否有候选

另一份独立 seed 17 诊断在已有采样点固定每个新 generation 的目录、选择策略和采样时钟。窗口关闭且原 coverage 计数已确定后，诊断通过原目录读取器加载对应的 Catalog，再调用同一个 select::choose。每次使用当时的 fan-in、预算、排除规则与 moved rows 上界。诊断没有向维护调度器提请求，也没有增加其 checks。目录引用和监测会影响该次实验的开销；这组数据只用于检验候选与调度的关系。完整诊断差异保存在 c2-replay.patch，输入、策略结果及窗口事件保存在 c2-replay/cargo.log 和 windows.json。

单表 telemetry/base/17 的原始窗口为第 592–808 行。目录复核见第 809–814 行。样本 1、7、19 对应的 generation 1–3 均无候选。样本 30、44、58 对应的 generation 4–6 分别含 3、4、5 个文件，实际选择算法三次均返回候选。窗口内进入选择判断的 11 次事件全部是 checkpoint driving=true，实际选择开始、完成和 compaction 安装均为 0。双表 telemetry/base/17 使用同一 seed 与 profile，样本 104 的 generation 7 有 6 个文件，算法返回候选，真实选择和安装也在窗口内完成。样本 123 已观测到 generation 8 仅剩 1 个文件。该成功窗口的实际完成检查数为 6。两份独立观测支持同一触发机制：在有可选文件时，持续的 checkpoint 驱动仍可让 compaction 越过规定观察窗口。此次证据可归因这对样本；其余 13 份覆盖缺失不逐份套用该持有者或调度时序。

自然 telemetry/base/101 的 38 次拒绝分布为 24 Put、11 Update、3 Delete，其中 history／全局各 11／27 次。实际申请 544,256 至 20,680,704 字节。下一项 C2 设计评审可固定 generation 和输入，用持续 checkpoint 的同一顺序比较一次有界选择机会对两个维护水位的影响。B3 和 C3 应另查这些申请时点的活跃租约；预算、默认反压、公开 Update 准入和调度规则仍沿用原契约。

handoff-installed.log 补验了实际安装 head 中的 publication ID。三项确定性用例全部通过。构建、格式和严格 Clippy 的退出码均为 0。make e2e 退出 0，真实 S3 的 analytics 测试 13/13、catalog 测试 11/11。日志还记录了隔离容器、卷和网络的回收。两次 C2 诊断的独立源码与独立 target 均已随运行结束清理。macOS 链接器报告大型测试二进制的 __eh_frame 警告。

### N6 交付、最终工程检查与清理

允许本机回环的 cargo test --locked --no-fail-fast -- --skip golden:: 退出 0。库测试 639 项通过、30 项按原定义 ignored；集成测试及文档测试全部通过。S3 另行运行的 24 项均通过。verified.log 已独立核对最终工程退出码、2 份单表与 14 份矩阵原始报告、失败行计数，以及两组各 6 份附加诊断。各组原始失败和比较告警继续保留。用于复核原版的独立源码可应用 reverse-routing.patch，并将 handoff_tests.rs 替换为 reverse-with-final-hooks.rs 单独运行原顺序测试。该补丁经 git apply --check 验证，原版实测证据见 reverse.log。

清理移除本轮新增的 6,230 个构建文件和 266 个目录，共 24,361,022,762 个逻辑字节。开工清单内的路径缺失 0，新增 target 路径剩余 0。报告可识别的 18 个数据库临时目录均已释放，独立源码和 target 剩余 0。Docker 已移除本轮 S3 检查镜像标签。工作区 git diff --check 通过。本任务未提交或推送。工作期间其他任务使 HEAD 从 bb36b94 前进到 8df4bd4；两端之间只有 README.md 发生变化，生产和测试源码不在这段提交差异内。

最终判定为 N6 已证实的同 history 互等修复通过。完整矩阵无剩余关闭超时。C2 在定向样本中确认了有候选但未获得选择机会的触发条件。424 次 Q retained 写入拒绝及 26 项覆盖缺失仍阻塞阶段 3。阶段 1 继续待判定。

### N6 验收复核与 C2 架构决定

本次接受 N6 已证实的同 history 等待环修复。publication/analytics.rs 在暂停索引前按原维护期限借 handoff workspace，索引可以继续使用 Q workspace。stage-3/n6/handoff-installed.log 的受控场景确认原 publication ID 已安装，C/Q/I=1/2/2，旧视图、新视图及 close 均满足契约。跨表的 compaction 在同一 C 安装新 generation，handoff 池满时另一表索引仍能前进。运行只读脚本 stage-3/n6/validate.py 退出 0。本次另按原始请求和错误维度核对 14 份完整 L2 报告，只有 1 份 PASS。424 次拒绝中 ledger 341、telemetry 83，单 history 393、全局 31。本轮 0/8 关闭超时；以前 11 次超时仍保留各自的归因边界。阶段 3 未通过，阶段 1 待判定。

C2 配对样本确定了一个调度问题。单表 telemetry/base/17 在固定的 generation 4、5、6 上各有候选，原选择器以当时的目录和预算均可选出。窗口内的 11 次判断均观察到 driving=true，选择未启动。双表同配置在窗口内从 6 个文件降至 1 个。源码 maintenance.rs 让 driving 屏蔽新 compaction 选择。一次安装后 driving 即使被清除，下一次自动判断也可能重新触发。其余缺失覆盖的报告仍要基于各自的目录和事件判断。

建议批准 C2 的有限调度调整：每 history 的普通 checkpoint 已安装且 C 推进后，在下一次普通 checkpoint 开始前，允许一次已到期的 compaction 选择。检查消耗这次机会，后续 checkpoint 仍能推进；保持显式水位、已有发布、清理、退避及紧急反压路径。候选选择与实际安装继续由已有组件决定。此策略可能延后一个普通 checkpoint，增长积压与额度压力，须用同输入的正反对照检验双方进展。424 次写入拒绝另做请求上界和存量租约归因。新 prompt 已写入 C2 批准条件、两个工作块及矩阵验收口径。

交接时 HEAD 为 8df4bd4，bb36b94..HEAD 的已提交差异仅涉及 README.md。此前专项和工作区源码仍按各次证据归属。本次只读核查既有源码、报告和验收日志，更新交接与进度文件；没有运行构建或 workload，没有新增待清理产物。

## C2 有界调度与 Q retained 专项

开工 HEAD 8df4bd4

```
 M Cargo.lock
 M Cargo.toml
 M src/catalog/spec.rs
 M src/common/config/file_write.rs
 M src/common/schema/mod.rs
 M src/engine/query/dynamic.rs
 M src/engine/resources.rs
 M src/engine/storage/analytics/file_write.rs
 M src/engine/storage/analytics/file_write/encode.rs
 M src/engine/storage/dynamic.rs
 M src/engine/storage/shredding/mod.rs
 M src/engine/storage/tests/dynamic.rs
 M src/engine/write/admission_type_tests.rs
 M src/engine/write/analytics_checkpoint_tests/pk_types.rs
 M src/engine/write/checkpoint_build/build.rs
 M src/engine/write/checkpoint_build/mod.rs
 M src/engine/write/checkpointing.rs
 M src/engine/write/dynamic_query_tests.rs
 M src/engine/write/index_tests.rs
 M src/engine/write/indexing.rs
 M src/engine/write/input.rs
 M src/engine/write/mod.rs
 M src/engine/write/mutation.rs
 M src/engine/write/publication/analytics.rs
 M src/engine/write/publication_tests.rs
 M src/engine/write/resource_tests.rs
 M src/engine/write/table.rs
 M src/engine/write/table/admission.rs
 M src/engine/write/table/service.rs
 M src/engine/write/worker.rs
 M src/golden/fixture_tests.rs
 M src/golden/mod.rs
 M src/golden/queries.rs
?? .openrouter_key_env
?? golden-workload-test-design.md
?? src/engine/resources/
?? src/engine/storage/shredding/tests.rs
?? src/engine/write/decimal_tests.rs
?? src/engine/write/encoding_contention_tests.rs
?? src/engine/write/handoff_tests.rs
?? src/golden/admission_tests.rs
?? src/golden/queries/
?? src/golden/static_column_tests.rs
?? src/golden/write_budget_tests.rs
?? untrack_docs/
```

### C2 实现块

原始 N6 目录重放第 809–814 行显示，单表 telemetry/base/17 在 generation 4、5、6 已有候选。原 scheduler 在 driving=true 时不启动选择。新代码在每个 history 的既有维护状态内区分普通 checkpoint 正在等待安装、安装后可让出一次选择机会，以及下一次竞争由 checkpoint 优先。实际建立普通自动构建时登记；仅当本次安装使 C 前进才授予机会。compaction 请求从 Idle 进入 Checking 时消耗机会，无候选也不能重复消费。已有工作或已就绪 proposal 各自继续完成，显式水位与 backlog 紧急推进沿用原优先级。选择间隔、脏标记、预算、退避和目录选择算法沿用原实现。实现没有增加后台任务或扫描目录。正反构建使用独立目录，实际门槛由下一块的固定顺序测试判断。

### C2 定向正反验收

独立 reverse-work 用原生产代码与相同公开写入、原始选择器和 Upload 屏障。固定写入批次每次增加两个键，上一发布仍在 Upload 时让下一批写入到达 Q。旧版连续 8 次均先选了 checkpoint，采样从 C=0 到 7、文件数从 0 到 7，检查始终为 0。reverse.log 中普通竞争断言按预期失败，显式水位对照通过，退出 101。独立二进制摘要在 reverse-binary.log。新版在相同的 generation 3、C=2、两个文件上实际完成第 2 次选择，同 C 安装 generation 4，文件数由 2 降至 1。接下来的发布选择了目标 C=3，原等待者确认覆盖该目标。测试在重写前和后续 checkpoint 完成后逐行比较同一组逻辑键、值及流结束。首个单文件检查没有候选，下一次竞争即推进 checkpoint，未出现循环空查。显式目标场景在 C=1 直接启动目标 2，检查仍为 0。以上来自真实发布边界；golden 的窗口采样另列。focused.log 中 2/2 通过。E1 与 N6 原版专项各 3/3 通过。定向临时数据库由 TempDir 释放，独立 target 继续用于只读额度实验。

### C2 实际 L2 · 固定单表 base/17

命令 `cargo test --locked --lib golden::continuous::single_table_controls -- --exact` 退出 101。原始报告及失败行索引在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/controls。PASS 报告 0/2。下表写入、区间、精确查询均为失败数/执行数。C／文件下降／检查是窗口内实际观测次数。最终和续写各列的顺序为 I/Q/C。

| 表、profile 和 seed | 写入 | 区间 | 精确含预期错误 | C／文件下降／检查 | 最终 | 续写 | close |
| --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 2/294 | 0/60 | 0/24 | 4/0/4 | [291, 291, 291] | [292, 292, 292] | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/68 | 0/140 | 4/0/4 | [293, 293, 293] | [294, 294, 294] | PASS |

各类失败为 {'coverage base file count decreases': 2, 'write reservation: Q retained': 2}。完整 FAIL、COVERAGE-MISSED、查询区间匹配和结束状态记录在 audit/failures.tsv、intervals.tsv 和 queries.tsv。维护和屏障快照分别在 audit/maintenance.tsv 和 barriers.tsv。与 N6 同名报告逐项比较见 compare-n6.log。

### C2 实际 L2 · l2-1

命令 `cargo test --locked --lib golden::continuous::` 退出 101。原始报告及失败行索引在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/l2-1。PASS 报告 1/14。下表写入、区间、精确查询均为失败数/执行数。C／文件下降／检查是窗口内实际观测次数。最终和续写各列的顺序为 I/Q/C。

| 表、profile 和 seed | 写入 | 区间 | 精确含预期错误 | C／文件下降／检查 | 最终 | 续写 | close |
| --- | --- | --- | --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 35/294 | 0/60 | 0/24 | 3/0/3 | [258, 258, 258] | [259, 259, 259] | PASS |
| L2-control-telemetry-base-17.result | 0/294 | 0/68 | 0/140 | 4/0/4 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-ledger-base-101.result | 62/307 | 0/60 | 0/24 | 2/0/2 | [244, 244, 244] | [245, 245, 245] | 同库 telemetry |
| L2-ledger-base-17.result | 61/294 | 0/72 | 0/24 | 2/0/2 | [232, 232, 232] | [233, 233, 233] | 同库 telemetry |
| L2-ledger-base-65537.result | 53/294 | 0/60 | 0/24 | 2/0/2 | [240, 240, 240] | [241, 241, 241] | 同库 telemetry |
| L2-ledger-shredded-101.result | 64/307 | 0/60 | 0/24 | 2/0/2 | [242, 242, 242] | [243, 243, 243] | 同库 telemetry |
| L2-ledger-shredded-17.result | 57/294 | 0/60 | 0/24 | 2/0/2 | [236, 236, 236] | [237, 237, 237] | 同库 telemetry |
| L2-ledger-shredded-65537.result | 52/294 | 0/60 | 0/24 | 2/0/2 | [241, 241, 166] | [242, 242, 242] | 同库 telemetry |
| L2-telemetry-base-101.result | 1/307 | 0/136 | 0/140 | 5/1/6 | [305, 305, 305] | [306, 306, 306] | PASS |
| L2-telemetry-base-17.result | 0/294 | 0/136 | 0/140 | 5/0/7 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-telemetry-base-65537.result | 0/294 | 0/68 | 0/140 | 3/0/3 | [293, 293, 293] | [294, 294, 294] | PASS |
| L2-telemetry-shredded-101.result | 1/307 | 0/68 | 0/140 | 3/0/3 | [305, 305, 305] | [306, 306, 306] | PASS |
| L2-telemetry-shredded-17.result | 33/294 | 0/68 | 0/140 | 3/0/3 | [260, 260, 260] | [261, 261, 261] | PASS |
| L2-telemetry-shredded-65537.result | 0/294 | 0/136 | 0/140 | 5/1/6 | [293, 293, 293] | [294, 294, 294] | PASS |

各类失败为 {'coverage base file count decreases': 12, 'write reservation: Q retained': 419}。完整 FAIL、COVERAGE-MISSED、查询区间匹配和结束状态记录在 audit/failures.tsv、intervals.tsv 和 queries.tsv。维护和屏障快照分别在 audit/maintenance.tsv 和 barriers.tsv。与 N6 同名报告逐项比较见 compare-n6.log。

### C2 独立归因 · Q retained

N6 的 424 次拒绝中，ledger 占 341 次，telemetry 占 83 次。单 history 额度拒绝 393 次，全局额度拒绝 31 次。诊断从 ledger/shredded/17 第 124 行和 telemetry/base/101 第 144 行还原两个 writer 的输入流。测试核对了每笔成功提交的原始操作、revision 与受影响行数。目标操作分别来自 writer 的第 90、137 个位置。ledger 的本 writer 前驱是 revision 167，该原报告共记录 204 笔成功的普通提交。并发日志不能确定拒绝瞬间另一 writer 的精确位置。telemetry 的前驱是 revision 268。

| 受控实测（bytes） | ledger 单 history | telemetry 双 history |
| --- | ---: | ---: |
| 回放提交数／Update 行数／不同键数 | 167／12／1 | 268／3／3 |
| 旧读视图在 checkpoint 前后各持有 | 148415680 | 25862144 |
| 释放最后一个旧视图后计量值 | 0 | 0 |
| 控制租约占用，本表／其他表 | 1066617504／0 | 1072107808／1072107808 |
| 原申请／受限维度可用 | 20480512／7124320 | 4160896／3268032 |
| 清空控制租约后，同输入受影响行数／实际新增持有 | 12／1653760 | 1／1296384 |
| 申请与本次决定后持有量之差 | 18826752 | 2864512 |

两次实验均复现原申请量、可用量和拒绝维度。双表实验只释放外表租约后，全局申请可通过，本表可用 1634016 bytes，仍不足以承接 4160896 bytes。释放本表租约后，同一 Update 成功。旧视图实验单独证明真实保留及释放条件。回放每 24 次提交驱动 checkpoint；控制租约复现额度边界。历史现场没有逐租约持有人快照，无法据此指定每个历史持有者或推算当时的精确保留量。实验度量为资源账本字节。

**待单独评审的首选方案。** 保留写入 owner，在解析旧行和有序重复键的过程中给暂存数据设定并取得安全上界，然后以已决定的变更申请保留额度，成功后再接受写入。两个样本表明决定前后的额度可差 18826752 和 2864512 bytes。实测差值只适用于对应输入。实施前须证明暂存上界、两个额度维度的转移以及已接受写入的完成责任，覆盖并发取消和结果未知路径。本轮保留现有 Update 准入和额度。

诊断退出 0，1 个测试通过。首次配置缺少有效 checkpoint 触发器，在运行负载前终止。原报告行、输入还原、隔离测试源码、两个输入和完整输出均已保留在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2（q-inputs.log、q-inputs.py、q-hook.rs、q-probe.rs、ledger-input.json、telemetry-input.json、q-config-failure.log、q.log）。

### C2 公开路径比较及判定

单独 controls 两份均完成两次以上自动 C 推进和至少一次检查；两份均缺窗口文件下降。两次单 history 写入拒绝均在 ledger。完整 L2 首轮的 14 份均观察到 C 推进和 compaction 检查。telemetry/base/101 在第 122 个样本、telemetry/shredded/65537 在第 129 个样本首次观察到文件数下降，均采到 2 个文件。这是查询窗口的观测序号；实际安装发生在相邻观测之间。固定顺序的 upload 3 和 upload 4 分别界定选择及同 C 安装。每份报告的变化样本见对应 audit/sample-transitions.tsv。

完整 L2 的覆盖缺项从 N6 的 26/42 降到 12/42。原始写入拒绝从 424/4168 变为 419/4168（单 history 418，全局 1）。1112/1112 次窗口区间查询匹配；1120 次正常精确查询和 28 次预期错误均符合判据。14 份最终查询与续写均通过，8 次数据库关闭均通过。逐报告比较有 10 项不利比较（同一报告的计数和类别可能分别计入），见 compare-n6.log。只有 telemetry/shredded/65537 整份 PASS。阶段 3 首轮未达门槛，按交接条件结束 L2。阶段 1 的跨阶段退化判定仍待定。

telemetry/base/17 单独 controls 的采样最大 checkpoint lag（revision 数）由 141 到 174，Q retained 峰值从 804853760 到 1027730560 bytes。完整 L2 内单表的两项从 142 到 170、815587584 到 953945088；双表从 185 到 187、975708800 到 1023839744。完整 L2 的单表／双表检查计数分别从 0／2 到 4／7，两份均未采到文件下降。这三组 telemetry 写入拒绝均为零。相同 workload、窗口和规则下，采样仍受并发时序和每轮接受的写入影响。上述峰值不能单独证明 C2 导致额度或延迟回归。逐表对照保存在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/l2-1/audit/n6-delta.tsv 和 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/controls/audit/n6-delta.tsv。

Q 证据补注：write/table/admission.rs 的 submit 路径以输入行数、展开字节及索引字段求上界，对 global 和 history 同额申请。Update 在此处使用保守上界。write/mutation.rs 在持有写入所有权并决定匹配行后，用实际 batch 调用 index_cost，再以 decided mutation 缩减已接受工作的租约。受控实验的 delta 是写入达到 Q 后的新增持有量；测试没有测出解析旧行时的瞬时峰值，也没有证明可以直接用 delta 替代 submit 上界。

### C2 工程验收与清理

- cargo fmt --check、cargo build --locked、cargo clippy --locked --all-targets -- -D warnings、git diff --check 均通过。首次严格 Clippy 发现定向测试的 i32 到 i64 使用可失败转换；改为 i64::from 后重新执行格式、构建、Clippy 和定向测试。两项定向测试均通过。首次与最终日志均保留。
- cargo test --locked --no-fail-fast -- --skip golden:: 的各个测试目标均通过，库测试 641 通过、30 忽略、26 被筛除；其他目标合计 4 通过。make e2e 退出 0，真实 S3 的 analytics 13/13、catalog 11/11。S3 日志在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/e2e.log。
- 清理脚本按本轮开始前的 target 路径清单移除 5462 个新增文件及 266 个目录，逻辑大小 20300278797 bytes。复核新增残留 0、原路径缺失 0。10 个 workload 临时目录均已释放，隔离源码和 target 已删除。reverse-routing.patch 保留反向差异。S3 脚本移除了专用容器、卷和网络，本轮专用检查镜像已删除。清理日志见 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/cleanup.log 和 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/c2/docker-cleanup.log。HEAD 为 8df4bd4，本轮未提交或推送。

### C2 调度验收复核与下一轮架构决定

接受 C2 有界调度专项。固定顺序下，原实现连续八次选择 checkpoint；新实现在 C=2 完成一次真实选择并安装新 generation，将两个文件合为一个，随后覆盖目标 C=3。无候选与显式水位对照通过。源码只在普通自动 checkpoint 安装并推进 C 后提供一次机会，真实请求进入 Checking 后消费该机会。本次核对 focused-final.log、q.log、失败索引及原始报告，未启动测试或 workload。

本次按 14 份 c2/l2-1 原始报告的逐项 verdict 和拒绝维度复算：一份报告通过，419 次 Q retained 拒绝包含 Put 254、Update 109、Delete 56。其中 ledger 229/103/52，telemetry 25/6/4；418 次触及单 history、1 次触及全局。全部 12 个缺失项都是 base file count decreases。所有表均达到 checkpoint 推进及 compaction 检查门槛。阶段 3 未通过，阶段 1 待判定。

本次决定保留 C2 调度，不因 12 项缺失再改调度优先级。golden::continuous 在相邻查询采样之间比较 base_files；需要以正式窗口内的候选、实际安装事件和采样顺序区分未发生与未观测。原规则和报告继续有效。若确有安装但采样遗漏，提交事件判据及反向测试供评审。

两阶段 Update 暂不进入生产实现。两个旧输入的受控对照证实提交申请与成功后新增持有量有差距，未测出物化峰值。submit_update 同步返回已接受工作的 ticket，解析旧行依赖 commit owner 当前的提交前缀。调整接受时点需要安全暂存上界、原子额度转移及可核查的取消、失败、恢复语义。下一轮先核对 254 次 Put 和 56 次 Delete 对应的主要计费路径，同时验证 Update 原型、诊断覆盖缺失。发现现行契约内的实现错误即修复。最新交接已写入 tmp/unified-fix-prompt.md。本次只更新两份任务记录，没有新增待清理产物。

### 新一轮工作前的代码提交

当前分支 docs/readme-product 已将截至 C2 验收的源码、测试、Cargo.toml 和 Cargo.lock 合并为一个本地提交 996593e6719d5e0d45ef631ee1931bd1c4ed7be5，父提交为 8df4bd4。共 45 个文件。提交正文记录了已通过的专项、最近一轮工程验证、L2 的 419 次写入拒绝和 12 项覆盖缺失，以及两个阶段的实际判定。本次核对了暂存清单、提交差异空白检查及提交后的工作区；src 和 Cargo 文件均已提交。未重跑测试、未推送。交接文件已指向新提交。

## Q retained 写入计费与 compaction 安装覆盖

本轮从 996593e 开始。git status --short 仅列出已有的 ?? golden-workload-test-design.md 和 ?? untrack_docs/。本轮使用隔离源码和 target 做测试侧观测，原始报告、配置和正式判据作为对照。证据目录为 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction。

### 1 · Put、Delete 的准入和代际账本

C2 原始 L2 的 ledger/base/101 第 109、139 行和 telemetry/shredded/101 第 117 行均为普通写。诊断按完整输入匹配 seed 101 两条生成流；每个目标均仅匹配一个位置。诊断重建该 writer 的前驱，并对全表截至该 revision 的每笔成功提交核对操作、revision 和 affected_rows。报告按提交结果排序，未记录另一 writer 在拒绝瞬间的精确位置。回放每 24 笔提交驱动 checkpoint，用受控已有租约复现原余额。

| 实测，金额为 bytes | ledger Put | ledger Delete | telemetry Put |
| --- | ---: | ---: | ---: |
| writer 位置／前驱 revision／输入行／不同 PK | 109／226／15／15 | 121／240／12／12 | 119／245／14／14 |
| 原始 submit 申请／余额 | 23962848／22502464 | 2254592／2208864 | 18096128／17531008 |
| 受限维度／差额 | history／1460384 | history／45728 | global／565120 |
| 实验原有租约，本 history／外表 | 1051239360／0 | 1071532960／0 | 1064976320／1064976320 |
| 旧视图跨 checkpoint 的真实租约／释放最后旧视图后 | 117319328／0 | 136011488／0 | 34163200／0 |
| 准备完毕，raw 租约／WAL envelope／Q workspace 预留 | 17162／9008／1333114 | 2195／1314／15555 | 16733／8295／1002845 |
| 索引树编辑／builder 计量工作字节／发布后索引估值 | 15／15728／56264 | 1／1126／664 | 14／15408／41224 |
| 终态索引代际 Q 租约／最后旧视图释放后 | 23962848／0 | 139872／0 | 18096128／0 |

两个 Put 在额度紧张时已经按实际键走精确路径。两个申请值都与既有 index_revision_cost 对该次生效索引的计费一致。全局样本单独释放外表租约后仍因 history 余额 8765504 而拒绝；两者均释放后提交成功。拒绝时 I、Q 与原账本占用保持原值。prepare 阶段同时保留输入、物化数据和 envelope。WAL 前 worker 将 raw 和 Q 租约转移到待发布的 revision。索引构建同时持有旧根、raw pin、可写根及 dirty 页，发布后 roots.charges 分享原 Arc 租约。checkpoint 的新根与被旧视图 pin 的根独立释放。这里的 builder 计数、索引估值和模型租约分别衡量不同对象，不能相互替代。实验没有发现重复扣同一份 Arc 租约；既有模型逐 revision 保留树路径上界，和实际树编辑存在量级差距。历史余额的精确持有人无法还原。

**确定错误与修复。** Delete 只产生输入主键的墓碑。旧 submit 在余额不足时仍用所有键字段和输入扩展量粗估。原锚点的 12 个 PK 即使全部命中，也只需 1633504 bytes，余额有 2208864。修复在原资源锁外逐行复用 PK 编码，按所有输入行和实际主键字节调用既有费用模型。最终 reserve 仍原子检查 global 与 history。每次测量只持有一个编码键。无法完成测量时使用原先的保守路径。Update 的准入路径沿用原协议。

公开请求反向用例在独立 target 以旧版运行，2254592 > 2208864，退出 101。新版用相同余额完成 12 个不同键的全部删除，退出 0。原报告的输入和受控提交前缀在新版同余额提交成功，实际命中 1 个键，Q 代际费用 139872。余额降至 1633503 后，准入在修改 I 和资源账本前明确拒绝。三项实验的临时数据库已释放，诊断源码及 target 继续供本轮其余实验复用。证据位于 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction，详见 probe.log、fixed-probe.log、delete-before.log、delete-after.log 及三个锚点的输入 JSON。

两项 Put 若要在原余额内成功，当前模型至少须分别少计 1460384 和 565120 bytes，或在提交前有等量租约释放。可另行评审按不可变分配所有者记账的方案：构建时保留旧根、raw、临时副本和新根的并存上界；发布时仅转移新增可达分配的保守金额，共享对象由最后一个持有人归还。验收须覆盖旧视图、共享节点、节点分裂、长键和 checkpoint 幸存根，并在两次原余额下重试。当前索引 estimated_bytes 不含完整持久树分配，用该值直接替换租约会失去上界。本轮保留 Put 和此前代际的计费模型。

### 2 · Update 的同步准入、安全上界与完成责任

C2 两份原 Update 在真实 commit owner 上重建了 ledger 的 167 笔和 telemetry 的 268 笔提交。下表记录同一输入从查找、物化到索引的阶段账本。生产路径与只在隔离测试中启用的原型各运行一次。

| 阶段（bytes，行数除外） | ledger/shredded/17 | telemetry/base/101 |
| --- | ---: | ---: |
| 补丁行／不同 PK／命中 PK／受影响行数 | 12／1／1／12 | 3／3／1／1 |
| 当前 submit 的 accepted bytes／Q retained | 1034118／20480512 | 352016／4160896 |
| 查找后补丁／旧 batch 保留估值 | 12114／2232 | 12263／2099 |
| 重复键和旧行匹配后，选取字节／单元数 | 1788／96 | 186／7 |
| 物化前 accepted bytes／物化 batch | 2365150／12804 | 540683／12217 |
| WAL 前 Q／raw／envelope | 1653760／16616／8563 | 1296384／14413／3843 |
| 实际 index builder 计量工作／工作预留 | 14851／135080 | 12484／88653 |
| 事前全命中的 Q retained／索引 scratch 上界 | 1653760／118464 | 3880960／214528 |
| 事前物化 accepted bytes 上界，含 65536 的旧 batch 转交容量 | 2428454 | 780664 |

**上界的适用条件。** 对这两种具体补丁，所有变长索引字段均随输入提供，ledger 缺少的两个索引字段为定宽 Decimal128 和 Boolean。测试在查找前用输入键和定宽列构造全命中模板，并调用生产 index_cost。模板保留输入次序，按生产编码统计所有行，覆盖后续使用相同索引键的匹配子序列。测试分别穷举 4096 和 8 个位置子集，核实 retained 与 scratch 均在上界内。对物化暂存，原型用规范化补丁、全匹配行和 65536 bytes 旧 batch 转交上限提前计算 WriteShape.reservation，加上补丁初始预留，并在实际 gather 前检查上限。旧行查找另外受 536870912 bytes 查询池约束。该转交上限是实验参数。超出上限的读视图、未提供的变长键和任意 schema 尚不能使用这两组数字。即使同一个补丁，零命中、短旧键和长旧键的决定后 Q 分别为 4096、2591936、2853056。

**原型判定。** 同步 submit 保留原 ticket、ID 和资源事务。ledger 在原余额 7124320 下取得 1653760，完成 12 行并推进 Q。telemetry 的全命中上界 3880960 高于原全局余额 3268032，短缺 612928；原型维持全局拒绝。两次单 history 少 1 byte 对照均被拒绝。真实源行解析与有序重复键仍由 commit owner 处理。生产测试覆盖无效行、批内最后写入的值、零命中、重开后用原 ID 取得原回执。

**接口决定。** 当前 submit_update 成功立即返回操作 ID。暂停观察或丢弃 ticket 不撤销服务已接受的写入。实验把 accepted bytes 可用量分别限制到 1034118 和 352016。两次 submit 均返回 ID，随后 owner 在 WAL 前按 update materialization 明确拒绝。原 ID 解析为 NotCommitted，I 保持原值，Q 租约归零，close 无未决操作。WAL 结果未知时，调用方保留原 ID，故障状态下 resolve 可以返回错误；恢复后依据 WAL 的原记录解析。进程内未知结果、observer 取消、close 与恢复的执行证据分别见 returned_unknown_replays_original.log、close_drains_canceled_observers.log、api--ticket--tests.log 和 write--mutation_tests.log。

首选待评审协议为同步路径只在具备上述类型和宽度证明时，用全命中上界原子取得 global 和 history 额度。无法给出此证明时继续走原协议。通用边界可用输入行数 N、每元组编码硬上限 K、不同索引字段数 F、声明键数 P，对成功物化的总索引键字节取上界 N×(2+F+P)×K，再按 N 行调用既有 index_revision_cost。该界通常过宽。若改为先接受较小额度、读完旧行后再争取 Q，原来同步失败的请求将先得到 ID，随后可能在 WAL 前失败；这需要单独批准。把 65536 bytes 转交上限用于生产也会改变较大旧行的行为。本轮 Update 代码仅在隔离测试原型中改变准入金额。

完整探针、输入、类型条件及用例见 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/prototype-final.log。临时数据库和租约随用例释放。原型测试首次编译因测试侧 Ordering 导入缺失退出；修正后通过。

### 3 · 原 12 项缺失与自动安装覆盖

C2 的历史样本只记录 C、文件数、累计检查、忙闲和阶段。历史 active 包含 Checking、Building、Ready 及已交接的工作，不能唯一识别候选或确认安装。下表历史列给出采样数／最终检查数／active 采样数。诊断列来自 996593e 的独立只读观测，保留两条 writer 原种子、生成规则和原窗口。每份报告逐次记录选择结果、history、C、generation、发布 ID、安装前后文件数、相邻采样序号和穿插的普通 checkpoint。不同运行有独立并发时序。原 12 项均保留 COVERAGE-MISSED；这些历史样本对具体安装归因的证据均不足。

| C2 缺失报告 | 历史采样／检查／active | 新诊断检查／选中 | 窗口内重写 generation | 新诊断分类 |
| --- | --- | --- | --- | --- |
| L2-control-ledger-base-17.result | 60／3／7 | 4／2 | 5,7 | 已安装，文件数未降；另有窗口后安装 |
| L2-control-telemetry-base-17.result | 68／4／17 | 4／2 | 5,7 | 已安装，文件数未降；另有窗口后安装 |
| L2-ledger-base-101.result | 60／2／0 | 3／1 | 5 | 已安装，文件数未降；另有窗口后安装 |
| L2-ledger-base-17.result | 72／2／0 | 2／0 | 无 | 窗口内无候选；另有窗口后安装 |
| L2-ledger-base-65537.result | 60／2／0 | 2／0 | 无 | 窗口内无候选；另有窗口后安装 |
| L2-ledger-shredded-101.result | 60／2／0 | 3／1 | 无 | 已选、窗口内尚未全部安装；另有窗口后安装 |
| L2-ledger-shredded-17.result | 60／2／0 | 2／0 | 无 | 窗口内无候选；另有窗口后安装 |
| L2-ledger-shredded-65537.result | 60／2／0 | 2／0 | 无 | 窗口内无候选；另有窗口后安装 |
| L2-telemetry-base-17.result | 136／7／54 | 6／4 | 5,7,9 | 已选、窗口内尚未全部安装；已安装，文件数未降；另有窗口后安装 |
| L2-telemetry-base-65537.result | 68／3／13 | 3／1 | 5 | 已安装，文件数未降；另有窗口后安装 |
| L2-telemetry-shredded-101.result | 68／3／11 | 3／1 | 无 | 已选、窗口内尚未全部安装；另有窗口后安装 |
| L2-telemetry-shredded-17.result | 68／3／11 | 3／1 | 5 | 已安装，文件数未降；另有窗口后安装 |

历史阳性对照 telemetry/base/101 在第 121 至 122 个样本间从 5 个文件降到 2 个，C 保持 305。另一个阳性是 telemetry/shredded/65537 的第 129 个样本。诊断中的 telemetry/base/101 在原窗口结束后才安装 generation 5（3→3），后续 generation 7 从 4→1。诊断中的 telemetry/base/17 在 C=108、272、293 分别安装 generation 5、7、9，三个相邻采样对分别为 71→72、102→103、133→134。三次选择均为单文件，按 select 的单文件规则清除死行，文件数分别保持 3、4、5。该窗口没有发现实际文件数下降被穿插 checkpoint 抵消的事件。

**反向检验与 §9 建议。** 测试用例逐次检查同 history、同 C、相邻 generation 和不同 publication 的真实安装记录。原采样规则计算下降为 0，安装用例命中全部三次。移除重写安装记录、保留 checkpoint 后，该用例检测到的安装变为 0。建议独立记录自动重写安装及安装前后文件数。若 workload 要求净减文件，则继续保留净减判据并使用确有可合并输入的场景。正式 §9 判据和 C2 历史结论沿用原版。已有证据支持合法单文件重写及窗口外安装，未证实新的 compaction 产品错误。

证据在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction。historical-windows.tsv 给出逐份历史原报告行，observed.log 保留选择与发布原始顺序，observed-windows.tsv 和 installations.tsv 给出逐窗口判断，window-control.py 与 window-control.log 保留安装事件反向检查。诊断运行与正式 L2 分目录保存，临时数据库已由测试释放。

**Update 分阶段峰值补证。** 隔离测试在查询池每次成功增长时记录该次 lookup 的持有量，在 WAL 完成且尚未发布 I 时记录同一笔请求。ledger／telemetry 的 lookup 池高水位分别为 8805／6274 bytes，查找完成后留下的行租约为 1274／1862。WAL 的实际编码字节为 5110／3010，WAL 完成时 accepted bytes 仍为 2365150／540683。此时 staged revision 已持有 raw 和 Q；随后 I 发布，原 lease 进入索引代际。两个样本的 worker、构建和最后读视图释放都已在同一运行中核对。上述峰值是对应账本的实测，不是进程内存总峰值。证据在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/peaks.log 与 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/phase-peaks.tsv。

### 公开 L2 首轮

原样执行 cargo test --locked --lib golden::continuous::，退出 101。14 份报告中 0 份全过。14 份均观察到至少两次自动 checkpoint 推进和一次 compaction 检查；14 份均未采到文件数下降。4168 次普通写中，380 次因本 history 的 Q retained 拒绝（Put 234、Update 108、Delete 38），全局拒绝 0。1000 次窗口查询、1120 次正常精确查询、28 次预期查询错误和 8 次数据库关闭符合判据。C2 对照为 1/14、419 次拒绝、12 项未采到文件下降。本次原两个历史阳性报告也均缺文件数下降。并发执行改变了提交前缀及采样数量。

按完整输入配对，两次原 Put 在本轮 L2 提交成功。原 Delete 在本轮的申请确已降至 1633504 bytes，当次只余 1225696，按全命中上界仍短缺 407808，所以原始写入判据仍失败。在原余额重放时该输入已成功。阶段 3 未通过，阶段 1 待判定；依门槛未开启后两轮。逐份判据、原始失败索引和两版对照在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/l2-1，逐锚点输入配对在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/anchor-comparison.log。

只读诊断的 14 个窗口合计执行 43 次选择，28 次明确没有候选，15 次有候选。逐次按 history 和原 generation 配对，15 次均有对应的新 publication；10 次在窗口内安装，5 次在窗口后安装。10 次窗口内重写的文件数全部持平。逐次选择与安装行号在 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/selections.tsv。

### 工程验收与清理

cargo fmt --check、cargo build --locked、严格 Clippy（所有 targets，warnings 作错误）和 git diff --check 全部通过。公开写入预算专项 4/4、mutation 专项 2/2、Delete replay 专项 3/3 通过。非 golden 完整回归退出 0，库测试 641 通过、30 忽略、27 被筛除，其他目标合计 4 通过。真实 S3 回归退出 0，analytics 13/13、catalog 11/11。构建器输出 macOS 链接器 compact unwind 大小提示。生产改动在 src/engine/domain/key.rs:104、src/engine/write/input.rs:66、src/engine/write/table/admission.rs:135；公开入口回归在 src/golden/write_budget_tests.rs:194。

清理脚本核对了启动时的 target 清单，移除本轮新增的 4946 个文件和 265 个目录，共 16647843363 逻辑字节。新增路径残留 0，原路径缺失 0。16 个 workload 临时数据库均已释放。隔离源码与 target 已删除，测试侧差异保存在 final-test-instrumentation.patch。S3 专用容器、卷、网络及检查镜像均已清理。原报告及本轮诊断、验收日志已保留。详情见 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/cleanup.log 和 /Users/pangzhenzhou/workspace/rust/kivodb-rs/tmp/unified-fix/stage-3/retained-and-compaction/docker-cleanup.log。HEAD 仍为 996593e，本轮未提交或推送。

### Delete 专项复核与下一轮架构决定

本次复核读取了 Delete 生产差异、同步准入和 index_revision_cost 源码，以及 retained-and-compaction 的输入对照、Update 原型日志、安装事件反向对照和 L2 审计。四个 Delete 相关源码文件位于 996593e 之上的工作区。原输入在原余额下成功。最新自然运行中，同一输入只有 1,225,696 字节余额，距离全命中上界还差 407,808 字节。接受原误拒的定向修复。两次 Put 在最新运行中均提交成功。证据不足以从两轮拒绝总数之差推算修复效果。

阶段 3 未通过，阶段 1 待判定。正式结果为 0/14。五份报告只缺净减覆盖。另九份还发生了写入拒绝。350/380 次拒绝来自双表 workload 的 ledger。下轮允许在原同步接口内对可证明的 Update 输入收紧申请，保持原物化、WAL 与额度契约。同时核查 Put 存量租约。golden 增补真实自动安装的测试侧观测，并以可合并输入验证净减文件。历史报告和正式 §9 保留原判据。详细任务在 tmp/unified-fix-prompt.md 的“下一轮任务”一节。本次仅更新交接和进度文件，未启动 workload、测试或构建，没有生成临时资源。

## 同步 Update、自动安装与 Put 存量额度
本轮基线为 996593e。git status --short 在启动时输出如下。
```
 M src/engine/domain/key.rs
 M src/engine/write/input.rs
 M src/engine/write/table/admission.rs
 M src/golden/write_budget_tests.rs
?? golden-workload-test-design.md
?? untrack_docs/
```
本轮按交接第 47–59 行执行。证据目录为 tmp/unified-fix/stage-3/update-and-install/。正式 L2 保留原配置、窗口和 §9 判据。首轮通过才继续后两轮。

### 第一块 · 同步 Update 准入
分类为可证明的 Q retained 上界过宽。旧版公开 submit 对同一 ledger 补丁申请 20,480,512 bytes，原余额为 7,124,320，测试失败。新版在相同余额取得 ticket，12 个补丁位置全部生效。完整 SELECT * 与独立模型一致。checkpoint 后最后一个旧视图释放了该代际的全部 Q 租约。原输入来自 writer 17 的位置 90，定向用例用一行建立同一匹配主键。

生产入口为 write/table/admission.rs。在粗估会排除申请时，入口释放资源锁。domain/key.rs 的 bind_update_sizes 绑定补丁，write/input.rs 的 bound_index_cost 复用日常索引计费。最后的事务在同一把锁内同时预留两维额度。补丁提供的叶由真实编码器测量。缺失定宽非 PK 叶按编码器类型标记及载荷宽度占位。Bool 与 Decimal 分别为 2 与 17 bytes，再由元组写入共同的一个头字节。编码器分别生成 primary、timeline、每个 named 和每个独立叶元组。重复出现的路径逐次计入。匹配子序列只能减少这些字节、行数和连续 PK 段数；若全输入能完成有界 distinct 计数，则任一子集也能完成或可直接按有序段计数。index_revision_cost 对各输入单调，scratch 还保留每个输入位置 64 bytes。空匹配的固定费用也在上界内。未知变长键、嵌套索引或无法编码的空值回退。嵌套 PK 的根取自旧行，补丁不能给同根内其他索引叶定界。整个过程没有读取旧行或构造模板批次。

验收日志为 update-before.log、update-after.log、update-final.log。公开专项 7/7。原 telemetry 申请的新上界为 3,880,960，原全局余额 3,268,032 仍同步拒绝。history 与 global 各验证上界少 1 byte 拒绝、等额成功、失败前后 I/Q 和租约相同；等额用例为空匹配。第一次测试把本表余额设为全局余额的一半，正例因另一维不足失败；修正测试资金分布后通过。七行非连续重复 PK 穷举 128 个位置子集，生产 retained 与 scratch 均在界内。缺失 site 时走原申请 1,390,208。普通路径额外键扫描 0，压力路径为 12 个位置、1 个 PK 段；debug 单次同步 submit 分别为 216.209 与 397.5 微秒。两次时间包含整个提交入口。ticket、mutation、unknown outcome 和恢复检查另存同目录。每个定向数据库由 TempDir 释放。共享构建缓存将在最后一块按启动清单统一清理。

第一块追加检查：update-materialization.log 的 7 项全部通过。ledger 只给 accepted bytes 留出原补丁的 1,034,118 bytes。submit 返回 ticket，commit owner 在 update materialization 明确拒绝，原 ID 解析为 NotCommitted。I 保持在上一笔提交，Q retained 只剩原控制租约。原 ticket 取消、mutation/restart、WAL 未知结果及重放检查均退出 0。

### 第二块 · 自动安装与文件合并
分类为 golden 的观测能力。正式 §9 和原判定保留。write/publication/install.rs 在真实视图替换处以 cfg(test) 记录物理重写。起止捕获与安装使用同一 history 的 publication、checkpoint 锁和相同锁序。观察器累计所有重写与净减，最多保留 16 对 generation、publication、文件数。golden/continuous.rs 的窗口内没有手动 compaction。每份报告同时写入原采样下降数和新安装计数。

maintenance_competition_tests 的公开写入在后台上传期间继续提交。安装前后，查询完整消费 id 与 value 并核对每行。install.log 的 3 个用例全部通过。单文件对照在安装屏障前结束窗口：普通 checkpoint 与已选未装均计 0；下一窗口 generation 3→4、1→1 文件，安装 1、净减 0。已结束的前窗口保持 0。多文件对照在 generation 3→4 从 2→1，安装 1、净减 1。随后的普通 checkpoint 把窗口末端文件数恢复为 2。merge-reverse.log 在替换视图之前屏蔽净减安装后，专项退出 101。反向分支已经撤除，临时数据库随用例释放。

提交产品确认的 §9 第 4 项替换条款：“查询任务继续逐轮记录 checkpoint、base_files 和 compaction.checks。每份 L2 报告在原并发查询窗口内须观察到至少两次自动 checkpoint 推进、至少一次 compaction 检查，以及本 history 至少一次自动物理重写安装。安装证据须关联同一 checkpoint、相邻 generation 和不同 publication，记录安装前后文件数。通用报告单列采样下降次数及安装净减次数。独立多文件合并用例须在同一次自动安装前后观察到文件数严格减少，并核对前后查询的完整值与成功结束。”
影响：合法单文件重写可满足通用安装覆盖；窗口内只有选择、普通 checkpoint 或窗口外安装仍缺覆盖。多文件专项独立约束合并能力。既有报告按当时采样判据保留。自然 L2 的逐报告对照随后追加。

### 第三块 · 最新高拒绝 ledger 的 Put
分类为当前模型下已用容量，证据只覆盖本样本。retained-and-compaction/l2-1/L2-ledger-shredded-101.result 第 97 行来自发生 82 次拒绝的报告。公用生成器在两条 writer 流中唯一匹配 writer 101 的位置 106。受控回放逐笔核对通过的 217 次提交及 affected_rows。另一 writer 在历史拒绝瞬间的位置、各读者的 pin 时刻和释放时刻未知。put-input.json 保留完整输入与提交顺序。

申请 4,795,872 bytes，history 原余额 663,104，当场至少差 4,132,768。受控 checkpoint 边界为 C=192，Q=217；generation 9 的 25 份 revision 租约合计 147,542,080。相邻两个视图共享前 24 个 Arc 身份，合计 133,162,528。两个视图并存时账本为 147,542,080。探针核实每个视图内的身份唯一，并把每笔 revision 的账本增量与根租约总计配平。另用显式控制租约 925,536,640 对齐原余额。拒绝不改变 I 或余额。checkpoint 安装后，旧视图仍持有全额；释放两个旧引用中的第一个，余额不变。释放最后一个后余额到 148,205,184。同一 Put 成功提交 revision 218，影响 3 行，新增 Q 租约正好 4,795,872。下一 checkpoint 后，当前代际的最后一个旧视图释放时全额归还。受控样本从目标 submit 至最后释放为 167.067208 ms。这个持有期包含测试驱动的 checkpoint。

资源所有者位于 index/snapshot.rs 的 raw.q_lease、IndexSnapshot.charges，resources.rs 的 Lease 归还最终持有者。此样本没有发现同一租约重复扣款或漏归还。若要在该历史时刻按当前模型兑现该 Put，至少需额外 4,132,768 bytes，或提前释放等量存量。生产须能承接此次完整租约，直至其最后一个持有人释放。历史缺口的持续时间及整轮容量需求未知。改变每个持久树分配的计费归属需要另作设计决定，本轮没有改变模型。

诊断第一次编译缺少测试侧 Arc 导入；修正后 latest_put_prefix 通过（put-final.log）。用例关闭数据库并释放租约。临时诊断已从源码树移除；put-probe.rs、put-edit.py 和输入日志支持复核。正式 L2 与工程检查另行记录。

### 正式 L2 首轮及横向比较
原配置、原时间窗口和原 §9 判据运行 golden::continuous::，退出 101，14 份报告 0 PASS。14 份均达到两次 checkpoint 推进和一次 compaction 检查，14 份均缺采样文件净减。4,168 次普通写中 348 次因 Q retained 拒绝，Put 220、Update 89、Delete 39。history 253、global 95。1,012 次窗口查询、1,120 次精确查询、28 次预期错误及 8 次关闭通过。阶段 3 未通过，阶段 1 待判定，未启动后两轮。

windows.tsv 逐报告并排比较两种判据。8/14 份记录了共 12 次重写安装，12 次安装均保持文件数。若仅替换通用安装覆盖，3/14 份其余断言也会全部通过。多文件净减专项单独通过，正式报告仍为 0/14。新的 ledger/shredded/17 原 Update 输入申请 1,653,760，余额只有 1,278,304；ledger/base/17 的相同输入成功。原高拒绝 Put 在本轮同表同输入成功，历史差额与受控验收仍各自有效。

逐份审计见 l2-1/audit.log，失败索引见 l2-1/audit/。上轮 380 拒绝、本轮 348。比较器列出 8 个不利差异，来自 5 份报告：ledger/shredded/65537 从 48 到 50；telemetry/base 三个种子从 0 变为 32、26、12；telemetry/shredded/17 从 5 到 26。后三份 base 对照的新增错误类别均为原有 Q retained。两份单表 controls 的普通写全部成功。write-transitions.log 按完整输入核对了每份报告的普通写集合和次数；歧义输入单列。旧版与新版均被拒的唯一输入按费用变化另列。新的全局拒绝均在双表运行。不同提交前缀和观测窗口中的维护进度使占用不同；自然轮次不足以把拒绝总数、跨表分布或变差频率归因于本次修改。以上不利差异保留为 workload 实测失败，版本归属待判定。

original-capacity.log 对上轮 234 次 Put 拒绝逐项核对即时缺口，范围 57,088 至 24,971,712 bytes。最大差额出现在 ledger/base/17 第 251 行。它是固定原现场下该请求的缺口。让更早拒绝的写改为成功会改变后续状态，因此整轮所需总容量和持有期不能用这些差额求和或直接取最大值。控制实验追踪的是 Q 租约的内存身份；持久树每次编辑按保守路径模型收费，探针没有测量每个 imbl 节点的实际分配尺寸。

### 工程验收和清理
本轮自审核对了生产入口、费用模型、commit owner、安装锁序和租约释放。新增 codec 对照证明一个真实可编码的嵌套 PK 拒绝 Update 细算，带 NULL 的输入也回退。codec.log 的 4 项全部通过。公开专项末版见 update-drained.log，7/7 通过。一次工程复跑在物化错误后立即调用 resolve_operation，尚未观察到 NotCommitted。table.rs 的 Accepted::finish 先通知 ticket，Accepted::drop 随后移除 pending 和归还租约。该用例现以公开 close 等待 owner 退出，检查剩余租约，再重开并按原 ID 确认 NotCommitted 与原 I。变更只涉及定向用例。

| 验收项 | 判定 | 实际证据 |
| --- | --- | --- |
| Update 压力、边界、完整值及失败恢复 | 通过 | update-before.log 旧版反例，update-drained.log 7/7，codec.log 4/4 |
| 同 history 自动安装和多文件净减 | 通过 | install.log 3/3，merge-reverse.log 确认屏蔽实际安装后失败 |
| Put 原请求与旧视图配对 | 通过 | put-final.log 1/1，217 笔前缀，25 个不同租约 |
| 完整 L2 第一轮 | 不通过 | l2-1/cargo.exit 为 101，l2-1/audit.log，windows.tsv；l2-1/compare.exit 因 8 项不利比较为 1 |
| 格式、构建、全 targets 严格 Clippy、差异空白 | 通过 | fmt-final.log、build-final.log、clippy-final.log、diff-check.log；各命令退出 0 |
| 非 golden 回归 | 通过 | 沙箱中 4 个监听用例遇到 PermissionDenied；允许回环端口后 regression-loopback.log 退出 0，库测试 643 通过、30 忽略，其他目标共 4 通过 |
| 真实 S3 工程验收 | 通过 | e2e.log 记录沙箱 Docker socket 拒绝；e2e-docker.log 退出 0，analytics 13/13、catalog 11/11 |

清理按启动清单删除本轮新增的 7,258 个 target 文件和 267 个目录，共 30,014,747,574 逻辑字节。新增路径残留 0，原路径缺失 0。8 个 L2 临时数据库目录均已释放。临时源码、编辑模板、测试缓存与反向分支已清理。S3 夹具已删除其容器、卷和网络；docker-cleanup.log 记录了专用检查镜像的删除。源码、原工作区改动、用于复核的探针和日志保留。HEAD 为 996593e，本轮未提交或推送。

### 同步 Update 专项后的架构复核与下一轮决定

本次复核读取了 update-and-install 的正式审计、逐报告窗口表、额度统计、Put 回放、Update 专项及维护观测源码。正式首轮为 0/14。单 history 拒绝 253 次，全局拒绝 95 次。两份单表对照没有普通写入失败。安装对照中，8 份报告合计 12 次窗口内安装，6 份没有安装。按拟议判据仅 3 份整份通过。阶段 3 未通过，阶段 1 待判定。受控 Put 的 925,536,640 字节控制租约用来对齐历史余额。该实验验证了共享旧视图的释放条件，历史双表真实持有者仍需独立证据。

架构复核接受同步 Update 的定向结果。建议通用覆盖采用真实自动安装，并保留多文件自动净减的独立硬断言。正式 §9 等待产品确认。continuous.rs 当前用 0 初始化 checkpoint 比较值，并在安装窗口结束后取累计检查数。下一轮用窗口前已有维护的反例核实计数边界，同时定位双表两维额度的真实组成，验证容量内写入成功及容量不足时拒绝的公开语义。具体任务以 tmp/unified-fix-prompt.md 的“下一轮任务”为准。本次只更新两份交接文件，未运行 workload、构建或测试，无新增临时产物。
