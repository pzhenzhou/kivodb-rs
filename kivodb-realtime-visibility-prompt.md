任务：按已批准的详细设计 kivodb-realtime-visibility-plan.md（项目根目录）实现"实时可见（增量解析）"。这个 plan 已经冻结：不要修改它。实现中发现 plan 的前提不成立、缺少接口，或者预检不成立时，停止并报告证据，由用户决定是否修改 plan。

开始时核对：
- HEAD 是最后修改 plan 或本 prompt 的提交：`git log -1 --format=%H -- kivodb-realtime-visibility-plan.md kivodb-realtime-visibility-prompt.md` 的输出等于 `git rev-parse HEAD`。
- 代码基线是 46eadd6（PK 列按声明的 Arrow 类型导出，见 plan 状态行 2026-11-14 关于 P4 的修订）：`git diff --stat 46eadd6 HEAD` 只包含 kivodb-realtime-visibility-plan.md 和 kivodb-realtime-visibility-prompt.md 两个文件。
- 工作区干净：`git status --short` 只允许一行 `?? kivodb-product-principle.md`。这个文件属于用户的其他工作：不要读取它作为本任务的依据，不要修改、暂存或删除它。
不一致时停止并报告。

前四次运行都停止了：
- 第一次在预检之前停止，原因是 T5 与代码矛盾，plan 已经修订。
- 第二次在预检 P2 停止，原因是恢复时 Delete 记录的预留不够，120287b 已经修复。
- 第三次在预检 P4 停止，原因是 PK 列被导出为 view 类型，46eadd6 已经修复；plan 的 D7 和 6.4 也已修订：`pk_columns::projection` 同时给出 Arrow 目标类型。
- 第四次在实现中停止：P1–P4 在 46eadd6 上全部通过；6.4 中 `projection` 的返回类型写成了 `Expression`，Vortex 要求 `BoundExpression`。plan 已经修订为 `(BoundExpression, Field)`。

预检不再重跑：第四次运行的 P1–P4 结果有效，因为之后只修改了 plan 和本 prompt，代码基线仍然是 46eadd6。本次的步骤：
- 开始前把 tmp/realtime-visibility/ 中除 run-2026-11-14-p2/ 和 run-2026-11-14-p4/ 以外的文件移到 tmp/realtime-visibility/run-2026-11-14-interface/ 保留。
- 重新写 tmp/realtime-visibility/progress.md 和 callers.md。在"预检结果"中引用 run-2026-11-14-interface/prechecks-p1-p4-final.log 和那次的需求复核表，写明 P1–P4 沿用第四次运行的结果及其理由。
- 执行第 0 步（基线，构建产物已经清理，所以要重新运行），跳过第 1 步，从第 2 步（实现）继续。可以参考 run-2026-11-14-interface/implementation-stopped.patch，但以修订后的 plan 为准。
- 第 4 步的检查和需求复核表中，P1–P4 一行引用第四次运行的证据。

P4 的 timestamp 边界使用 0001-01-01T00:00:00Z、9999-12-30T22:00:00.999999Z 和 -1、0、1 微秒（用户决定，2026-11-14）。超出 jiff 范围的 timestamp 使 checkpoint 失败，这是另一个已记录的缺陷（tmp/pk-columns-arrow-type/progress.md 的遗留项），不在本任务中，也不是停止的理由。

第三方库的精确类型名（用户决定，2026-11-14）：plan 中第三方库（Vortex、Arrow、DataFusion、Tokio）的类型名与依赖的实际签名不一致时，可以使用实际的类型，不需要停止。条件是这个接口的职责、行为、调用方和错误分类都不变。在进度记录的"决定"中写明 plan 的写法、实际的类型和依赖源码的位置，并在最后的报告中列为偏离。其他前提不成立或缺少接口的情况，仍然停止并报告。

必须先读：
- plan 全文，特别是：第 5 节（决定 D1–D8）、第 6 节（详细设计）、第 7 节（文件范围）、第 8 节（推进方式）、第 9 节（测试）、第 10 节（预检 P1–P4）。
- HLD kivodb-read-path-hld.md：3.3–3.5（V1–V10）、4.3（M2、M5）、7.5、7.6、K6、K9。
- CLAUDE.md 的"How to run a task"；AGENTS.md；.agents/engineering-contracts.md。写代码和评审时使用 kivodb-rust-style 技能。
- plan 第 4 节列出的代码位置，以及：
  - src/engine/query/{snapshot,memory,mod,source,scan,tail,objects}.rs、src/engine/query/cache.rs；
  - src/engine/index/snapshot.rs（只读，不修改，D1）；
  - src/engine/storage/{runs,pk_columns}.rs；
  - src/engine/write/table.rs 的 pin 和 capture；
  - src/engine/write/query_tests.rs:228（暂停 index 的写法：publication.index.pause）。

输出：
- 代码：只修改 plan 第 7 节列出的文件。
- 进度：tmp/realtime-visibility/progress.md。按 CLAUDE.md 写以下内容：
  - 任务契约；
  - 基线；
  - 预检结果；
  - 决定；
  - 检查；
  - 需求复核表（| Requirement | Verdict | Evidence | Correction |，pass 必须引用可执行的检查）；
  - 清理结果。
  日志和证据放在 tmp/realtime-visibility/ 下。
- 调用者表：tmp/realtime-visibility/callers.md。每个新接口项写一行：Delta、Increment::grant_bytes、QuerySnapshot::resolve、resolution_budget、Hidden、RunPin::extend、BaseScan::covered、pk_columns::projection。

步骤（plan 第 8 节）：
0. 基线：
   - 运行 cargo build --locked、cargo fmt --check、cargo clippy --locked --all-targets -- -D warnings、cargo test --locked，保存输出。
   - B1-4 测试要使用本地 socket，所以全量测试在沙箱外运行。
   - 记录 target 目录的初始文件清单。rust-analyzer 可能也在使用同一个 target 目录，在进度记录中写明；清理时不删除它产生的文件。
1. 预检 P1–P4：
   - 方法和"结果不符时"的处理见 plan 第 10 节。
   - 只核对能力，不测量性能。
   - 临时测试完成后删除，用 SHA-256 确认源文件恢复。
   - 任何一项不成立时停止并报告，不要继续实现。
2. 实现：
   - 先实现增量解析（6.2、6.3），再实现隐藏 base 中被覆盖的行（6.4）。
   - 不修改 index/snapshot.rs：用 resolution_budget 调用现有的 build，调用后检查 through == I（D1）。
   - plan 6.3 中 `prepare` 的示例调用 `snapshot.resolve(&self.read, cancel_probe)` 少了 `write` 参数。以 6.3 的接口签名 `resolve(self, read, write, cancelled)` 为准，`write` 传入 `&self.config.write`（`QueryService` 持有 `config: KivoConfig`，见 `src/engine/query/mod.rs:88`）。这是示例的笔误，不是前提不成立，不需要停止。
3. 测试：
   - T1–T8 写在 plan 第 7 节指定的文件中。
   - T1–T7 中标有反向检查的项，都要做反向检查：去掉对应的机制时，测试必须在目标断言处失败（编译失败或准备步骤失败的反向检查无效，修正后重做）；恢复后用 SHA-256 确认文件与修改前相同。
   - T8 是对现有测试的修改。
4. 检查：
   - 运行 build、fmt、clippy、cargo test --locked、make e2e。
   - make e2e 运行后，只删除这次运行创建的 Docker 资源：运行前后比较容器、卷、网络和镜像的清单。不要运行全局的 docker prune。
   - 用 git diff --stat 确认没有修改 src/engine/wal/、src/engine/domain/record.rs、test/bench/。
   - 完成需求复核表。
5. 不提交：完成后报告，由用户决定提交。

约束：
- 测试范围（用户的规则）：只为新增或修改的机制，以及与它们有调用关系的代码写测试和反向检查。已有的机制（Tail 扫描、base 扫描、缓存、E7）只通过完整的 cargo test 回归，不重新做反向检查。make e2e 必须运行。
- 不运行 wal_prepare，不新增 benchmark。只报告实际测量的数字，不声称没有测量过的性能结果。
- 不修改 plan、HLD、docs/。不修改 index 和写路径的生产代码。不增加依赖，不修改工具链。所有 cargo 命令都加 --locked。
- query 模块以外只允许两处修改：RunPin::extend（新增方法）和 pk_columns::projection（从 decode 中抽出，decode 的结果不变）。
- 错误必须能区分：不可用、冲突、损坏、无效输入、资源耗尽、取消。失败不能变成空结果或流的正常结束。解析期间取消时返回 Cancelled（plan 6.5）。
- 测试：
  - 期望结果由测试中的模型计算（按 PK 保留最后一次 Put），不手写。
  - 用 publication.index.pause 制造 Q < I。
  - 并发和取消用屏障或钩子控制顺序，用 Tokio 暂停时钟控制时间。不用 sleep，不断言墙钟时间。
- 每个 Rust 文件约 1000 行以内，新测试放在新文件中。
- 不暂存，不提交。保留工作区中与本任务无关的文件。不修改 kivodb-realtime-visibility-plan.md 和本 prompt 文件。
- 完成后删除本任务新增的构建产物、临时测试和临时文件（只删除不在初始清单中的文件），保留测试代码、日志和进度文件。初始清单中的旧增量缓存文件可能在构建期间被编译器替换，这种情况单独记录，不要重建。

最后用中文报告：
- 先用 2–5 行写结论。
- 然后写：
  - 预检 P1–P4 的结果和证据；
  - 修改的文件；
  - 运行过的检查和结果（测试数量、e2e 结果）；
  - T1–T8 和反向检查的结果；
  - 偏离和遗留项；
  - 清理结果；
  - 进度文件的位置。
