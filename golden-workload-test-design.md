# KivoDB 端到端正确性测试设计（golden workload + 参考模型）

## 0 结论

- 这是一套站在用户视角的端到端正确性测试。它不是单元测试，也不是性能测试。测试像用户一样建表、持续写入、更新、删除和查询，并经历 checkpoint、compaction、重启和进程崩溃。
- 统一的判定标准是一个独立的参考模型（test oracle）。参考模型按公共 API 文档规定的语义执行同一串写操作，然后把模型状态装进 DataFusion `MemTable`，执行与 KivoDB 相同的 SQL。两边的结果必须逐行相同。
- 测试分三层。L1：分阶段的确定性测试，在静止状态下精确比较。L2：持续写入测试，多个 writer、两个表、自动维护和查询同时运行，用 revision 区间判定结果。L3：崩溃恢复测试，在写入、发布和恢复的协议边界上让进程直接退出，然后重新打开并比较。
- 测试覆盖 KivoDB 支持的全部数据类型（bool、int32、int64、uint64、float64、utf8、binary、timestamp、decimal、json、struct、list、Dynamic），以及按类别组织的 SQL 函数矩阵。函数同时出现在投影和过滤中，并分别经过下推路径和残余过滤路径。
- 工作负载由固定种子生成（golden workload），失败可以复现。
- 每次运行都输出一个 `.result` 报告。报告逐项写出输入、实际输出、预期输出和判定。

## 1 定位、原则和名词

### 1.1 用户视角原则

| 编号 | 原则 |
| --- | --- |
| P1 | 输入只通过用户使用的接口：`Database`、`Catalog::create_table`、`Writer`、`Reader`、`OperationTracker`、`QueryableTracker`、`CheckpointTracker`，以及 `WriteTable` 的维护控制方法 |
| P2 | 判定只使用用户能看到的输出：查询结果、`CommitResult`、写入错误、`resolve_operation`、`progress()` 的 watermark |
| P3 | 内部 hook 只用来构造用户实际会遇到的状态，例如索引滞后、进程崩溃，不参与判定 |
| P4 | 内部计数器（文件数、`scan_files`、spill 文件数）只作为"覆盖观察"写进报告，证明某个状态或路径确实出现了。它们不作为性能判定 |
| P5 | 不做任何时间或吞吐量的断言 |

### 1.2 名词

| 名词 | 定义 |
| --- | --- |
| golden test | 通常指把一次输出记录成文件、人工确认后作为标准答案的测试。本设计只在 anchor 用例（第 12 节）中使用这种方式 |
| golden workload | 固定种子生成的操作序列和固定的查询集。同一种子每次生成相同的序列 |
| 参考模型（oracle） | 一个小型的内存实现。它按 API 语义执行 Put、Update、Delete，并给出每个 revision 之后的表状态 |
| 差分比较 | 同一条 SQL 分别在 KivoDB 和参考模型的 `MemTable` 上执行，然后比较结果 |
| model@r | 参考模型执行完 revision r（含）以前所有操作后的表状态 |
| I / Q / C | ingested、queryable、checkpoint 三个 watermark，满足 C ≤ Q ≤ I |
| 静态列 | 建表时在 `columns` 中声明的列。类型固定，必须出现在某个 key 中，不能为空。与它相对的是 `value` 列中的值（Dynamic 或 nested）。不叫"索引列"，因为"索引"在 KivoDB 中已经指 Q watermark（indexed）、`Visibility::Indexed` 和 PK 目录、zonemap 等索引结构 |
| 覆盖观察 | 报告中记录的事实，用来证明某个阶段或路径确实被触发了（P4） |

命名说明：预期结果由参考模型实时算出，不是记录下来的文件，所以这套测试属于 model-based / differential testing。用户所说的"golden test"，在本设计中对应"golden workload + 参考模型"。

## 2 目标和验收标准

目标：在接近真实使用的场景下，检查核心读写流程有没有正确性缺陷，并给出统一的判定标准。

验收标准：

1. L1 的每个阶段中，每条查询在两种可见性下的结果都与参考模型相同：`RealTime` 对应 model@I，`Indexed` 对应 model@Q。
2. 每个成功的写操作，返回的 `affected_rows` 等于参考模型对同一操作计算出的值。
3. 每个无效的写操作都返回错误，并且不改变 I，也不改变任何查询结果。
4. 重启和崩溃以后，`resolve_operation` 对已确认的操作返回原始结果。对未确认的操作，它返回 `Committed` 或 `NotCommitted`。参考模型只执行 `Committed` 的操作，然后所有查询结果都与参考模型相同。
5. L2 中，每个查询结果都等于区间 [lo, hi] 内某个 r 的 model@r。lo 是查询开始前读到的 watermark，hi 是查询结束后读到的 watermark。
6. L2 和 L3 结束后，系统进入静止状态，最终的精确比较通过，并且系统还能继续写入和 checkpoint。
7. 除了 §5.2 的无效写入和 §10.4 的预期失败查询以外，任何写入、查询或维护操作返回错误，都判为失败。测试不重试，也不跳过。
8. 每个阶段的覆盖观察都达到第 7、8、9 节和 Q21 中写明的条件。没有达到时，报告标记 `COVERAGE-MISSED`，测试判为失败，因为这表示该阶段没有测到它要测的东西。
9. 每次运行都生成 `.result` 报告（第 14 节）。

## 3 被检查的不变量

| 编号 | 不变量 | 检查方法 |
| --- | --- | --- |
| V1 | 已确认的写入可见：`CommitResult` 返回以后，`RealTime` 查询能看到它 | L1 各阶段比较 model@I |
| V2 | `Indexed` 查询只看到 Q 以前的数据 | 阶段 B 比较 model@Q |
| V3 | 删除的行不出现，包括删除发生在 base 文件之后、checkpoint 之后、compaction 之后 | 所有查询；删除 key 的点查 |
| V4 | 同一 key 只出现一次，并且是最新版本 | 全表投影；按 key 计数 |
| V5 | 删除后重新写入的 key 可见，并且值为新值 | 工作负载中的重新写入 |
| V6 | Update 只替换提供的列（静态列，或者整个 `value` 列），其他列保持不变 | 更新以后的全表投影 |
| V7 | checkpoint、compaction、重启和崩溃都不改变查询结果 | 每个阶段的比较 |
| V8 | 聚合结果与行级结果一致 | Q08–Q13 |
| V9 | PK 点查、部分 key 过滤、剪枝和下推不丢行，也不多行 | Q01–Q07、Q12、Q14、Q17 |
| V10 | Dynamic 值写入后原样读出；路径提取、数组、深层嵌套、类型不匹配、缺失路径的结果与参考模型相同 | Q10、Q11、Q15、Q16、Q19、Q20 |
| V11 | 无效写入被拒绝，并且不改变状态、不消耗 revision | 工作负载中的无效操作 |
| V12 | 多个 writer 并发提交时，结果等于按 revision 顺序串行执行的结果 | L2 |
| V13 | 一个操作要么全部生效，要么全部不生效；已确认的操作在崩溃后不丢失 | L3 |
| V14 | 多个表共享一个数据库时互不影响 | L2 的两个表 |
| V15 | 每种数据类型的值（包括边界值）写入后原样读出，经过 checkpoint、compaction 和重启也不变 | `readings` 表的全表投影（F01） |
| V16 | 同一个谓词，不论它被下推到存储层、用于剪枝，还是留在残余过滤中执行，结果都相同 | §10.3 的过滤矩阵 |
| V17 | 应该失败的查询返回错误，不会变成空结果或错误的结果 | §10.4 |
| V18 | Dynamic 值写入时的类型、存储的类型、被检索到的类型一致，包括通过 JSON 写入的值 | §4.6、§10.6 |

## 4 场景模型

### 4.1 设备遥测表 `telemetry`（主表）

这是 KivoDB 的目标场景：设备内嵌，时序分析，持续写入。

| 列 | 类型 | 角色 |
| --- | --- | --- |
| `tenant` | utf8 | PK 第 1 列；分区 key |
| `device` | utf8 | PK 第 2 列 |
| `ts` | int64 | PK 第 3 列 |
| `site` | utf8 | 非主键的 key 列（`by_site`）。它可以被 Update 替换 |
| `value` | Dynamic | 业务属性 |

```json
{"name":"telemetry",
 "columns":{"tenant":{"type":"utf8"},"device":{"type":"utf8"},"ts":{"type":"int64"},"site":{"type":"utf8"}},
 "keys":{"pk":["tenant","device","ts"],"part":["tenant"],"by_site":["site"]},
 "primary_key":"pk","partition_key":"part","value":{"mode":"dynamic","nullable":true}}
```

代码要求每个声明的列都属于某个 key（`catalog/spec.rs` 中的 "declared column is not referenced by a key"）。所以非 key 的业务属性都放在 `value` 中，`site` 放在 `by_site` key 中。

### 4.2 类型化 key 表 `ledger`（第二个表）

这个表覆盖其他 PK 类型和不同于 PK 的 sort key（G7）。它在 L1 中用自己的工作负载单独跑一遍全部阶段（A–J），查询集用 R01–R06。在 L2 中，它与 `telemetry` 共享一个数据库（G5）。

| 列 | 类型 | 角色 |
| --- | --- | --- |
| `account` | binary | PK 第 1 列 |
| `at` | timestamp_us_utc | PK 第 2 列；sort key `by_time` 的第 1 列 |
| `seq` | int32 | PK 第 3 列 |
| `amount` | decimal(12,2) | 非主键的 key 列（`by_amount`） |
| `flag` | bool | 非主键的 key 列（`by_flag`） |
| `value` | Dynamic | 业务属性 |

```json
{"name":"ledger",
 "columns":{"account":{"type":"binary"},"at":{"type":"timestamp_us_utc"},"seq":{"type":"int32"},
            "amount":{"type":"decimal","precision":12,"scale":2},"flag":{"type":"bool"}},
 "keys":{"pk":["account","at","seq"],"by_time":["at","seq"],"by_amount":["amount"],"by_flag":["flag"]},
 "primary_key":"pk","sort_key":"by_time","value":{"mode":"dynamic","nullable":true}}
```

写入时，部分批次的 `account` 列使用 dictionary 编码的 Arrow 数组。

### 4.3 数据形状

- **时间窗口**：`ts`（以及 `ledger.at`）随阶段推进。每个阶段的新写入使用新的时间窗口，更新和删除可以落在任何旧窗口上。这与真实的时序写入一致。
- **冷窗口**：每个表在阶段 A 写入一个冷时间窗口。这个窗口写入以后不再被更新或删除，就像已经归档的旧数据。更新会把旧 key 的整行写进新文件，使新文件也覆盖旧的时间范围，所以只有冷窗口能保证只出现在最早的文件中。Q17 和 R03 的范围落在冷窗口内，使剪枝有东西可以跳过（G3）。
- **key 空间**：3 个 tenant × 6 个 device × 每个阶段 24 个 ts。写操作集中在部分热点 key 上，所以同一个 key 会被多次覆盖、更新、删除和重新写入。
- **Dynamic 形状**：形状随阶段变化，所以不同文件的 Dynamic 结构不同（G6）。

| 形状 | 示例 | 出现的阶段 | 目的 |
| --- | --- | --- | --- |
| 常规 | `{"status":"ok","temp":21,"fw":"1.2"}`（`fw` 是字符串；`telemetry` 的 JSON 不含小数，小数的检查在 `dyn_types` 中） | 全部 | 基本路径提取 |
| 可选字段 | 多一个 `"battery":87` | 从阶段 D 开始 | 缺失路径返回 NULL；结构随时间变化 |
| 嵌套 | `{"geo":{"zone":"z1"}}` | 全部 | 嵌套路径 |
| 数组 | `"tags":["a","b"]` | 从阶段 C 开始 | 数组下标路径 |
| 深层嵌套 | `{"a":{"b":{"c":{"d":{"e":1}}}}}` | 从阶段 E 开始 | 超过 shredding 深度（3） |
| 类型不匹配 | `"temp":"hot"` | 从阶段 F 开始，部分 device | `try_variant_get` 返回 NULL |
| JSON null | `null` | 全部 | Variant null 与 SQL NULL 的区别 |
| SQL NULL | 整个 `value` 为 NULL | 全部 | 可空列 |

### 4.4 数据类型表 `readings`（第三个表）

这个表覆盖 KivoDB 支持的全部非 Dynamic 类型（G9）。代码要求静态列都属于某个 key，所以可以下推的标量类型放在静态列中（每列有自己的 key），float64、json、struct、list 放在 nested 模式的 `value` 中。

```json
{"name":"readings",
 "columns":{"id":{"type":"int64"},"b":{"type":"bool"},"i32":{"type":"int32"},
            "u64":{"type":"uint64"},"dec":{"type":"decimal","precision":18,"scale":4},
            "at":{"type":"timestamp_us_utc"},"raw":{"type":"binary"},"name":{"type":"utf8"}},
 "keys":{"pk":["id"],"k_b":["b"],"k_i32":["i32"],"k_u64":["u64"],"k_dec":["dec"],"k_at":["at"],"k_raw":["raw"],"k_name":["name"]},
 "primary_key":"pk",
 "value":{"mode":"nested","nullable":true,"fields":{
   "f64":{"type":"float64","nullable":true},"i64":{"type":"int64","nullable":true},
   "doc":{"type":"json","nullable":true},
   "tags":{"type":"list","nullable":true,"element":{"type":"utf8","nullable":true}},
   "nums":{"type":"list","nullable":true,"element":{"type":"int64"}},
   "loc":{"type":"struct","nullable":true,"fields":{"lat":{"type":"float64"},"zone":{"type":"utf8","nullable":true}}}}}}
```

代码要求每个静态列都属于某个 key（R2），而 key 字段不能为空（R1）。`readings` 按当前代码建表，所以它的静态列都声明为非空，NULL 的覆盖由 `value` 中的可空字段承担。去掉 R2 以后的行为由 §4.7 单独检查，这样 R2 的修复之前，`readings` 的其他检查不受影响。§4.5 静态列类型（bool、int32、uint64、decimal、timestamp、binary、utf8）的 NULL 取值，改为对应的无效写入（§5.2 "Update 的非空 key 列中有 NULL"）。

`readings` 在 L1 中用自己的工作负载跑全部阶段（A–J），在两个 profile 下都运行。它的查询集是 §10.3 和 §10.4。

### 4.5 每种类型的取值

生成器从下表中取值。每个取值在工作负载中至少出现一次，并且至少有一次经过 checkpoint 和 compaction。

| 类型 | 必须出现的取值 |
| --- | --- |
| bool | true、false、NULL |
| int32 | `i32::MIN`、-1、0、1、`i32::MAX`、NULL |
| int64（`value.i64`） | `i64::MIN`、-1、0、`i64::MAX`、NULL |
| uint64 | 0、1、`2^63`、`u64::MAX`、NULL |
| float64（`value.f64`） | 0.0、-0.0、`f64::MIN_POSITIVE`、1e300、k/4 形式的普通值、NULL。NaN、+inf、-inf 是无效写入（§5.2） |
| decimal(18,4) | 负数、0、最小正数 0.0001、最大值 99999999999999.9999、NULL |
| timestamp_us_utc | 1970 年以前、epoch、2038 年以后、闭区间端点 −9223372036854775 和 9223372036854775 µs、NULL。新写入的 UTC 微秒乘以 1000 后必须能用 i64 纳秒表示。两端点外 1 µs 的写入应失败 |
| binary | 空值、`0x00`、`0xFF` 开头、长度 1 KiB 的值、NULL |
| utf8 | 空字符串、中文、emoji、大小写变体、含 `%` 和 `_`、首尾空格、长度 1 KiB 的值、NULL |
| json | 对象、数组、标量、嵌套对象的文本、NULL |
| list | 空列表、含 NULL 元素的列表、NULL |
| struct | 全部字段有值、子字段为 NULL、整个 struct 为 NULL |

普通的 float64 值取 k/4 的形式，所以求和的结果是精确的，与计算顺序无关。

### 4.6 Dynamic 的类型往返表 `dyn_types`（第四个表）

原则（用户确认，2026-11-21）：写入的数据是有类型的。JSON 只是一种输入格式。一个值写入时的类型、存储的类型、被检索到的类型必须一致（V18）。

这个表专门检查 Dynamic 值的类型往返，包括已知缺口 K1、K2。这些检查放在单独的表中，所以修复之前的 FAIL 不会影响其他表的通用查询。`telemetry` 的 JSON 值不含小数，只用整数、字符串、布尔值、null、对象和数组。KivoDB 没有 JSON 输入接口：测试中的 JSON 由客户端（arrow-rs `json_to_variant`）编码成 Variant 后写入，所以 JSON 只是构造测试数据的方式，不是被测对象。

```json
{"name":"dyn_types","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},
 "primary_key":"pk","value":{"mode":"dynamic","nullable":true}}
```

| 输入 | 取值 | 预期 |
| --- | --- | --- |
| 类型化 Arrow 输入：Int8、Int16、Int32、Int64、Float64、Boolean、Utf8、Binary、Timestamp(µs, UTC)、Struct、List | 每种类型的普通值和边界值 | 写入成功；检索到的类型和值与写入的相同 |
| Decimal128，precision 为 9、18、38 | 正数、负数、0、该 precision 的最大值 | 写入成功；类型和值一致 |
| Decimal128，precision 为 1、5、12、20、30（K2） | 同上 | 只要值满足声明的 precision 和 scale，就写入成功，类型和值一致。修复之前判 FAIL，标记 `known-gap=K2` |
| Variant decimal（Decimal4、Decimal8、Decimal16），由测试直接构造，例如 1.20（系数 120，scale 2）、-0.005、12345678901234.5678 | — | 写入成功；`variant_to_json` 返回相同的文本，`variant_get(value,'$','DECIMAL(p,s)')` 返回精确值（DECIMAL 提取是 K1）。以前这里用 JSON 小数，是归因错误，见 §13.2 K3、T-4 |
| JSON 中的整数、字符串、布尔值、null、对象、数组 | — | 类型和值一致 |

检索的方法：
- 用 `variant_to_json(value)` 比较文本。
- 用 `variant_get(value, '$', <与写入类型对应的目标类型>)` 比较类型化的值，包括 `DECIMAL(p,s)`（K1）。
- 用 `try_variant_get` 提取到一个不兼容的类型，预期 NULL。

参考模型按 V18 的预期构造 Variant，不能直接复用写入路径的转换结果：
- 支持的类型化输入：用 `crate::storage::convert_dynamic`。
- K2 的 Decimal128：参考模型按值的范围自己构造 Variant Decimal4、Decimal8 或 Decimal16。
- Variant decimal：测试直接构造 Variant，参考模型使用同一个值。

`dyn_types` 在 L1 中跑全部阶段（A–J），两个 profile 都运行。它的查询集是 §10.6。

### 4.7 不属于 key 的静态列 `static_cols`（第五个表，K5）

这个表检查去掉 R2 以后应有的行为。修复之前，建表会失败，所以它与其他表隔离。

```json
{"name":"static_cols",
 "columns":{"id":{"type":"int64"},"price":{"type":"decimal","precision":12,"scale":2,"nullable":true},
            "score":{"type":"float64","nullable":true},"note":{"type":"utf8","nullable":true},
            "loc":{"type":"struct","nullable":true,"fields":{"lat":{"type":"float64"},"zone":{"type":"utf8","nullable":true}}},
            "tags":{"type":"list","nullable":true,"element":{"type":"utf8","nullable":true}},
            "doc":{"type":"json","nullable":true}},
 "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}}
```

预期（去掉 R2 以后）：
1. 建表成功。
2. 不属于 key 的静态列可以为空，可以是任何支持的类型。
3. Put、Update、Delete 和查询的结果与参考模型相同。查询覆盖投影、按静态列过滤、聚合，以及 NULL 值。
4. 同一个表中的 Dynamic `value` 正常工作。

修复之前：建表返回 "declared column is not referenced by a key"。报告记录一条 FAIL，标记 `known-gap=K5`。这个表其余的检查记为 `BLOCKED by K5`，不计为通过。

修复之后：`static_cols` 在 L1 中跑全部阶段（A–J），两个 profile 都运行。

## 5 写语义

### 5.1 参考模型的规则

参考模型的规则来自公共 API 的文档注释（`src/engine/api/mod.rs`）和现有测试的断言。

| 操作 | 规则 | 来源 |
| --- | --- | --- |
| Put | 每行按 PK 覆盖整行。同一批中的重复 PK 按输入顺序执行，最后一行生效。`affected_rows` 等于输入行数 | `Put` 注释；`core_path_tests.rs` 的 "winner" 断言 |
| Update | 只处理已存在的 key。按输入顺序替换提供的列（静态列，或者整个 `value` 列），没有提供的列保持原值。每个匹配的输入行都计入 `affected_rows`，包括同一 key 的重复行。不存在的 key 跳过 | `Update` 注释；`mutation_tests.rs` 中 `[1,99,1]` 返回 2 |
| Delete | 删除已存在的 key。同一批中的重复 key 和不存在的 key 只在实际删除时计数 | `Delete` 注释；`mutation_tests.rs` 中 `[3,3,99]` 返回 1 |

### 5.2 无效写入（G1）

| 无效操作 | 预期 |
| --- | --- |
| Update 只有 key 列，没有要替换的列 | 返回错误 |
| Delete 带了非 key 列 | 返回错误 |
| Put 的 PK 列中有 NULL | 返回错误 |
| Update 的非空 key 列（`site`）中有 NULL | 返回错误 |
| `readings` 的 Put 中，timestamp 超出类型的范围（`LogicalType::TIMESTAMP_MICROS`） | 返回错误（代码注释写明 Put 拒绝这样的值） |
| `readings` 的非空字段（`value.nums` 的元素、`value.loc.lat`）中有 NULL | 返回错误 |
| 任何 float64 值为 NaN、+inf 或 -inf | `InvalidInput`（`write/input.rs:506-508` 拒绝非有限浮点数）。用户确认这是合理的行为（K4） |
| Dynamic 列的类型化输入使用代码不支持的 Arrow 类型（例如 Date32、Float32）。实现时先确认哪些类型属于这一类 | `Unsupported`（`write/input.rs:22-26`） |

对每个无效操作：断言返回错误，并在报告中记录错误的类别（`EngineError` 的变体）。错误类别应该是输入错误；如果不是，报告标记为发现，由验收方判定。然后断言 `progress().ingested()` 不变，并立即执行 Q15，结果与参考模型相同。

### 5.3 操作比例

按种子随机：Put 45%（批量 1–16 行，含重复 PK）；Update 25%（只改 `site`、只改 `value`、同时改两列、把 `value` 改成 NULL、含不存在的 key、含重复 key）；Delete 20%（含重复和不存在的 key）；删除后重新写入 5%；无效写入 5%。

## 6 参考模型的执行方式

1. 参考模型把 model@r 转成一个 `RecordBatch`。它的 schema 取自 KivoDB 对 `SELECT * FROM <表> LIMIT 0` 返回的结果 schema（用户看到的类型），所以两边的 Arrow 类型相同（例如 decimal 的精度、timestamp 的时区）。`value` 列用与写入相同的 JSON → Variant 编码。
2. 参考模型创建一个 DataFusion `SessionContext`，注册查询层使用的 Dynamic 函数，再注册一个与表同名的 `MemTable`。
3. 同一条 SQL（以及同样的参数）在 KivoDB 和参考模型上各执行一次。每个值都转成显示文本（null 显示为 `NULL`），然后逐行比较列名、行数和每个值。
4. 参考模型和 KivoDB 共用 DataFusion 的 SQL 规划、执行和 Dynamic 函数。两者不共用存储、可见性、增量合并、PK 目录、剪枝、下推、checkpoint、compaction 和恢复。所以这套测试检查的是 KivoDB 的读写路径，不检查 DataFusion 本身。

## 7 L1：分阶段的确定性测试

每个阶段先写入一组操作，然后进入静止状态，再对所有查询执行两种可见性的比较。每个阶段都有入口条件，用来证明这个阶段的存储状态确实出现了。

| 阶段 | 操作 | 存储状态 | 入口条件（覆盖观察） |
| --- | --- | --- | --- |
| A tail | 初始写入，等待 Q = I | 只在 tail 中 | C = 0，Q = I |
| B 增量 | 暂停索引后写入更新和删除 | Q < I。`RealTime` 读取 (Q, I] 增量 | Q < I |
| C base | 恢复索引，checkpoint | 只在 base 文件中 | C = I |
| D base + tail | 更新、删除、重新写入 | tail 覆盖 base 的行 | C < I |
| E 多文件 | checkpoint，写入，再 checkpoint | 多个 base 文件，后面的文件删除前面文件中的行 | `base_files` ≥ 2；Q17 的 `scan_files` 差值小于 `base_files`（剪枝跳过了文件） |
| F compaction | 打开 compaction，`request_compaction`，发布，关闭 compaction | 合并后的文件 | `request_compaction` 的结果中 `compaction` 为 `Some` |
| G compaction + tail | compaction 之后继续写 | tail 覆盖合并后的文件 | C < I |
| H WAL 恢复 | 不做 checkpoint，关闭并重新打开数据库 | 从 WAL 重放 tail | 执行了 close 和 open；C < I |
| I 远端恢复 | checkpoint，关闭并重新打开数据库；抽样 `resolve_operation` | 从远端 checkpoint 恢复 | 执行了 close 和 open；C = I |
| J 恢复后继续 | 重启以后继续写入，再 checkpoint、compaction，再比较 | 恢复后的数据库继续工作 | C 和 I 都推进 |

阶段 B 中暂停索引的时间不能超过 20 秒（测试 hook 的限制）。

## 8 L3：崩溃恢复测试（G4）

崩溃测试使用 `telemetry` 表和子进程：父进程准备数据库，子进程运行到一个协议边界后直接退出（退出码 86，不执行 Drop），父进程重新打开数据库并判定。对象存储使用磁盘上的测试存储（`write/recovery_tests.rs` 中的 `Disk`），因为内存存储不能跨进程保留。

| 崩溃点 | 子进程的动作 | 状态 |
| --- | --- | --- |
| `mid_write` | 提交一批操作，不等待确认，然后直接退出 | 一部分操作的结果未知 |
| `before_history_publish`、`after_history_publish` | 持续写入 | WAL 发布的前后 |
| `before_cas`、`after_cas`、`after_install` | checkpoint 发布 | checkpoint 发布的前后 |
| `before_cas`、`after_cas`、`after_install` | compaction 发布 | compaction 发布的前后 |
| `before_reclaim`、`after_reclaim` | checkpoint 以后回收 WAL | WAL 回收的前后 |
| `during_replay`、`before_finish`、`after_finish` | 重新打开数据库的恢复过程中再次崩溃 | 恢复本身被打断 |

子进程把每个操作写进一个日志文件：提交前记录序号和 `operation_id`，收到 `CommitResult` 后记录 revision 和 `affected_rows`。

父进程的判定：

1. 子进程的退出码必须是 86。不是 86，说明崩溃点没有触发，报告标记 `COVERAGE-MISSED`。
2. 重新打开数据库，等待 Q = I。
3. 对日志中的每个操作调用 `resolve_operation`。已确认的操作必须返回 `Committed`，并且结果与日志一致。未确认的操作必须返回 `Committed` 或 `NotCommitted`。返回 `Pending` 判为失败。
4. 参考模型按 revision 的顺序执行所有 `Committed` 的操作，然后对所有查询做精确比较。
5. 继续写入一组操作，checkpoint，再做一次精确比较。

## 9 L2：持续写入测试

L2 在一个数据库中运行两个表（`telemetry` 和 `ledger`，G5），同时运行下面的任务：

| 任务 | 工作 |
| --- | --- |
| 写入（每个表 2 个 writer，G2） | 每个 writer 按自己的种子发出操作，一次等待一个 `CommitResult`，记录（表，revision，操作，`affected_rows`）。Update 和 Delete 的 key 从一个共享的 key 池中选择，所以两个 writer 会写到同一个 key |
| 维护 | 不由测试显式调用。配置较短的 `checkpoint.interval` 和较小的 `checkpoint.trigger_bytes`，打开 compaction，并设置较短的 `compaction.interval` 和 `compaction.deleted_percent = 1`。数据库自动执行 checkpoint 和 compaction，与生产配置一致。这些值必须通过配置校验（间隔不能为 0），实际使用的值写进报告的 `config` 行 |
| 查询 | 循环执行两个表的查询集。每次查询记录可见性、开始前的 watermark（lo）、结束后的 watermark（hi）和结果 |

`RealTime` 查询使用 I 作为 watermark，`Indexed` 查询使用 Q。

写入结束以后的判定：

1. 每个表的参考模型按 revision 的顺序执行该表的所有操作，并检查每个 `affected_rows`（V12）。
2. 对每个记录下来的查询结果，在 r ∈ [lo, hi] 中查找一个 model@r，使参考模型的结果与它相同。找不到就判为失败。
3. 等待 Q = I，然后对所有查询做精确比较。
4. 覆盖观察：`progress().checkpoint()` 至少自动推进 2 次；`maintenance_sample().base_files` 至少下降 1 次（GC 关闭时，只有 compaction 会减少文件数，所以这证明自动 compaction 完成过）；`maintenance_sample().compaction.checks` ≥ 1。查询任务每一轮都记录这三个值。
5. 继续写入、checkpoint，再做一次精确比较。

已知风险：checkpoint 和自动 compaction 同时运行，可能触发已经复现的 B4/E1（`file encoding jobs` 额度为 1，申请时立即拒绝）。如果 L2 因此失败，它就是 E1 影响生产配置的执行证据。测试不会为了通过而放宽判定。

## 10 查询集

每条查询都有覆盖全部输出列的 `ORDER BY`，所以结果的行序是确定的，比较时按行序逐行比较。Dynamic 值用 `variant_to_json` 转成文本后比较，这样比较不依赖 Variant 的物理编码（例如 shredding）。§10.1 和 §10.2 的聚合只使用整数和 decimal，所以结果不受计算顺序影响。§10.3 中涉及浮点数的规则见该节末尾。

### 10.1 `telemetry`

| 编号 | 对应需求 | SQL 要点 |
| --- | --- | --- |
| Q01 | get by key | 完整 PK 等值：存在的 key、已删除的 key、从未写过的 key |
| Q02 | get by key（多个） | 多个完整 PK 的 OR；`device IN (...)` 加完整 PK |
| Q03 | 部分 key 过滤（前缀 1 列） | `tenant='t1'` |
| Q04 | 部分 key 过滤（前缀 2 列） | `tenant='t1' AND device='d3'` |
| Q05 | 部分 key 过滤（前缀加范围） | `tenant=.. AND device=.. AND ts BETWEEN ..` |
| Q06 | 部分 key 过滤（非前缀） | 只有 `device='d3'` |
| Q07 | 非主键 key 过滤 | `site='s2'` |
| Q08 | 按 key 聚合，统计部分 key | `GROUP BY tenant`：`count(*)`、`count(DISTINCT device)`、`min(ts)`、`max(ts)` |
| Q09 | 按 key 聚合 | `GROUP BY tenant, device`：`count(*)`、`max(ts)`、`count(DISTINCT site)` |
| Q10 | 按 key 聚合，统计 Dynamic key | `GROUP BY tenant, status`，`status` 取自 `value` |
| Q11 | 按 key 聚合，统计 Dynamic 数值 | `GROUP BY tenant, device`：`temp` 的个数、和、最大值；`battery` 存在的行数 |
| Q12 | Dynamic 过滤 | `status='alarm'` 的行 |
| Q13 | 精确 COUNT | `SELECT count(*)` |
| Q14 | LIMIT | `ORDER BY tenant, device, ts LIMIT 7`，加和不加过滤条件两种 |
| Q15 | 全表投影 | 全部列加 `variant_to_json(value)` |
| Q16 | 嵌套 Dynamic 路径 | `GROUP BY tenant, geo.zone` |
| Q17 | 时间范围过滤 | 只有 `ts BETWEEN ..`，范围落在最早的时间窗口内 |
| Q18 | 查询参数（G8） | Q01 和 Q05 的参数化版本（`$1`、`$2`、`$3`） |
| Q19 | Dynamic 数组（G6） | `tags[0]` 的分组计数 |
| Q20 | 深层嵌套 Dynamic（G6） | `a.b.c.d.e` 的过滤和求和 |
| Q21 | spill（G8） | 全表按 `value` 文本排序和按 `site, status` 聚合，使执行发生 spill。覆盖观察：spill 文件数增加。条件见 §10.5 |

### 10.2 `ledger`

| 编号 | SQL 要点 |
| --- | --- |
| R01 | 完整 PK 点查（binary、timestamp、int32） |
| R02 | 前缀过滤 `account = X'..'` |
| R03 | sort key 上的范围过滤 `at BETWEEN ..` |
| R04 | 非主键 key 过滤：decimal 范围、bool 等值 |
| R05 | `GROUP BY account`：`count(*)`、`sum(amount)`、`min(at)`、`max(at)` |
| R06 | 全表投影加 `variant_to_json(value)` |

### 10.3 `readings`：数据类型和 SQL 函数矩阵（G9、G10）

每条查询都在两种可见性和每个阶段下与参考模型比较。下表中的"每种类型"指 §4.4 的全部列和 `value` 中的字段。

**过滤（WHERE）。** 同一个条件写两种形式：

- 下推形式：字面值的类型与列的类型完全相同，存储层可以计算它，并用于剪枝。
- 残余形式：通过 cast、函数或算术包装列，只由 DataFusion 计算。

两种形式的结果都与参考模型比较（V16）。

| 编号 | 内容 | 适用的类型 |
| --- | --- | --- |
| F01 | 全表投影，按 `id` 排序 | 全部 |
| F02 | `=`、`<>`、`<`、`<=`、`>`、`>=` | bool、int32、uint64、decimal、timestamp、binary、utf8 |
| F03 | `BETWEEN`、`IN`、`NOT IN` | 同上 |
| F04 | `IS NULL`、`IS NOT NULL`、`NOT`、`AND`、`OR` 的组合 | 同上，以及 `value` 中的字段 |
| F05 | 边界值的等值和范围：`u64 > 2^63`、`i32 = i32::MIN`、`dec = 0.0001`、`at < epoch` | 对应的类型 |
| F06 | 残余形式：`CAST(i32 AS BIGINT) = ..`、`u64 + 0 > ..`、`lower(name) = ..`、`date_trunc('day', at) = ..` | 对应的类型 |
| F07 | float64 的语义：`f64 = 0.0`（包括 -0.0）、`f64 > 1`、`isnan(f64)`、`f64 = 'inf'::double`、按 `f64` 排序（NaN 的位置） | float64 |

**投影中的标量函数。**

| 编号 | 类别 | 函数 |
| --- | --- | --- |
| F10 | 字符串 | `lower`、`upper`、`length`、`char_length`、`octet_length`、`substr`、`concat`、`\|\|`、`trim`、`replace`、`starts_with`、`split_part`、`LIKE`、`ILIKE`、`NOT LIKE`（含 `%`、`_` 和 `ESCAPE`）、`regexp_like`、`regexp_replace` |
| F11 | 数值 | `abs`、`round`、`floor`、`ceil`、`sign`、`power`、`%`、`+ - * /`（不溢出的取值）、`greatest`、`least` |
| F12 | 类型转换 | `CAST` 和 `TRY_CAST`：int32 → int64，uint64 → decimal，decimal → float64，utf8 → int64，timestamp → utf8，binary → utf8 |
| F13 | 日期和时间 | `date_trunc`、`date_part`、`EXTRACT`、`to_timestamp_micros`、`at + INTERVAL '1 day'`、`to_char` |
| F14 | 二进制 | `encode(raw, 'hex')`、`octet_length(raw)`、`sha256(raw)` |
| F15 | 条件 | `CASE`、`COALESCE`、`NULLIF` |
| F16 | struct 和 list | `get_field` 或 `loc['zone']`、`cardinality`、`array_element`、`array_has`、`unnest(tags)`、`make_array` |
| F17 | json 列 | 作为文本的 `length`、`LIKE` |
| F18 | Dynamic（`telemetry`） | `variant_get` 的 2 参数和 3 参数形式，目标类型：BOOLEAN、INT、BIGINT、DOUBLE、STRING、BINARY、TIMESTAMP、`DECIMAL(p,s)`；`try_variant_get`；`variant_to_json`。用在投影和过滤中。`DECIMAL(p,s)` 目前不支持，是已知缺口 K1（§13.1） |

**聚合和窗口。**

| 编号 | 内容 |
| --- | --- |
| F20 | 每种类型的 `count(col)`、`count(DISTINCT col)`、`min`、`max`（包括 binary、utf8 中文、timestamp、decimal、bool） |
| F21 | `sum`、`avg`：int32、uint64（不溢出的子集）、decimal、k/4 形式的 float64 |
| F22 | `bool_and`、`bool_or`；带 `ORDER BY` 的 `array_agg` 和 `string_agg` |
| F23 | `GROUP BY` 加 `HAVING`；`DISTINCT`；对每种类型 `ORDER BY ... ASC/DESC NULLS FIRST/LAST`；`LIMIT ... OFFSET ...` |
| F24 | 窗口函数：`row_number`、`rank`、`lag`、`lead`、`first_value`、带有序窗口框的 `sum(...) OVER (PARTITION BY ... ORDER BY ...)` |

**查询形状。**

| 编号 | 内容 |
| --- | --- |
| F30 | CTE（`WITH`）、`IN (子查询)`、`EXISTS`、标量子查询 |
| F31 | `UNION ALL`、`UNION`、`INTERSECT`、`EXCEPT`（两边都来自同一个表） |
| F32 | 自连接：`readings a JOIN readings b ON a.name = b.name AND a.id < b.id` |
| F33 | 与 `VALUES` 列表连接 |

一个查询只能引用一个表（查询会话只注册当前表），所以不测试跨表连接。

规则：

- 结果依赖浮点计算顺序的查询，必须在 SQL 中用 `round(..., 6)` 固定精度。
- 不使用近似聚合（例如 `approx_distinct`）。
- 某个函数在当前 DataFusion 的默认配置中不存在时，记录下来，从矩阵中删除。不能用别的函数代替而不记录。

### 10.4 应该失败的查询（V17）

下面的查询必须在 KivoDB 中返回错误，参考模型也必须返回错误。判定条件：KivoDB 不返回任何行；错误不是 `Corruption` 或 `Unavailable`；报告中记录错误的类别。

| 编号 | 查询 |
| --- | --- |
| E01 | `variant_get(value, '$.temp', 'BIGINT')`，作用于 `temp` 为 `"hot"` 的行（`dynamic_query_tests.rs` 已经证明这会返回 `InvalidInput`） |
| E02 | 整数除以 0 |
| E03 | `CAST('abc' AS BIGINT)` |
| E04 | 整数运算溢出（例如 `i32 * i32`，取最大值） |
| E05 | 引用不存在的列 |

### 10.5 spill 的条件（Q21）

查询内存的最小授予是 `query.operator_min_bytes`（默认 16 MiB）乘以算子实例数（`query/memory.rs:67-72`）。`memory_bytes` 小于这个值时，查询在准入时返回 `ResourceExhausted { resource: "query memory grant" }`，不会 spill。所以 Q21 需要同时满足：

1. 配置 `query.operator_min_bytes = 1 MiB`（用户可以设置的配置，取值在校验范围内）。
2. 请求设置 `threads = 1`，`memory_bytes` 取一个不小于最小授予、但远小于排序数据量的值（例如 8 MiB）。
3. Q21 只在 `telemetry` 的阶段 J 之后运行一次。运行前批量写入约 5 万行，每行的 Dynamic 值约 300 字节，使排序数据量明显大于 `memory_bytes`。批量写入也与参考模型比较。

Q21 在其他阶段、L2 和 L3 中不运行。

### 10.6 `dyn_types`

| 编号 | SQL 要点 |
| --- | --- |
| T01 | `SELECT id, variant_to_json(value) ORDER BY id` |
| T02 | 每种写入类型对应的 `variant_get(value,'$',<目标类型>)`，包括 `DECIMAL(p,s)` |
| T03 | 嵌套路径：`variant_get(value,'$.price','DECIMAL(p,s)')`、struct 和 list 中的值 |
| T04 | `try_variant_get` 提取到不兼容的类型，预期 NULL |
| T05 | 按 decimal 值过滤和求和：`WHERE variant_get(value,'$.price','DECIMAL(18,4)') > 1.2000`、`sum(...)` |

## 11 Profile

| Profile | 配置 | 运行方式 |
| --- | --- | --- |
| base | 测试默认配置 | `cargo test` |
| shredded | `shred_max_fields = 6`、`shred_min_percent = 1`、`shred_max_depth = 3` | `cargo test` |
| s3 | base 配置，对象存储换成真实 S3（SeaweedFS fixture）。只运行 `telemetry` 表的 L1 和 anchor 用例 | 测试标记为 `#[ignore]`，与仓库中现有的 S3 测试一样，由 `KIVODB_E2E_S3_ADDR` 控制。`make e2e` 的脚本只运行名字匹配 `analytics_checkpoint_s3` 的测试，所以这个 profile 要手动运行：先 `make e2e-up`，再按第 16 节的命令运行。不修改共用的 e2e 脚本 |

规模：L1 每个阶段 20–40 个操作，每个表总共约 350 个操作。`readings` 表的行数较少（约 200 行），但覆盖 §4.5 的全部取值。L2 每个 writer 150 个操作。L3 每个崩溃点 30–60 个操作。L1 和 L2 使用 3 个固定种子，L3 每个崩溃点使用第一个种子。任何一个种子失败都判为失败。运行时间写进报告，但不做断言（P5）。环境变量 `KIVODB_GOLDEN_SEED` 可以指定单个种子，用于复现。

## 12 anchor 用例

参考模型自己也可能算错。所以测试中另有一个手工写的短序列，它的预期结果直接写成字面值，经人工核对，不经过参考模型计算。这部分是严格意义上的 golden test。

序列（`telemetry` 表）：

1. Put `(t0,d0,1,s1,{"status":"ok","temp":20})`、`(t0,d0,2,s1,{"status":"warn","temp":30})`、`(t0,d0,1,s2,{"status":"alarm","temp":25})`。预期 `affected_rows` = 3。
2. Update `site`：key `(t0,d0,2)`、`(t0,d9,9)`、`(t0,d0,2)`，值 `s3`、`s4`、`s5`。预期 `affected_rows` = 2。
3. Update `value`：key `(t0,d0,1)`，值 SQL NULL。预期 `affected_rows` = 1。
4. Delete `(t0,d0,2)`、`(t0,d0,2)`、`(t1,d1,1)`。预期 `affected_rows` = 1。
5. Put `(t0,d0,2,s6,{"status":"ok","temp":40})`（删除后重新写入）。预期 `affected_rows` = 1。
6. Put `(t1,d1,1,s1,JSON null)`。预期 `affected_rows` = 1。

预期的最终状态：

| tenant | device | ts | site | variant_to_json(value) |
| --- | --- | --- | --- | --- |
| t0 | d0 | 1 | s2 | NULL |
| t0 | d0 | 2 | s6 | `{"status":"ok","temp":40}` |
| t1 | d1 | 1 | s1 | `null` |

用 Q15、Q08 和 Q10 检查（Q10 的 `ORDER BY` 写明 `NULLS FIRST`）。断言字面值，同时断言参考模型给出同样的结果。在 tail 阶段检查一次，在 checkpoint 加重启之后再检查一次。

## 13 范围外的内容

| 内容 | 原因 |
| --- | --- |
| SQL 写入（`Writer::exec`） | 用户决定暂不实现 |
| schema 演进 | 不是 KivoDB 的功能 |
| GC | 默认关闭。GC 有单独的测试（`database/gc_tests.rs`、`test/e2e/gc_snapshot.rs`） |
| S3 故障和不确定的发布结果 | 已有专门的故障注入测试。这套测试只检查数据语义 |
| 性能 | 这套测试只检查正确性 |

### 13.1 已知产品缺口和待决定项

golden 测试只发现问题，不修复。所有问题在 golden 开发完成以后统一修复。

| 编号 | 内容 | 状态 | 测试的判定 |
| --- | --- | --- | --- |
| K1 | Dynamic 提取不支持 `DECIMAL(p,s)` 目标类型。arrow-rs 59.3 的 `variant_get` 已经支持 Decimal 目标；限制来自 KivoDB 的白名单（`query/dynamic.rs:287-301`） | 用户已确认应该支持 | 按"支持"判定。修复之前，F18 中的 DECIMAL 查询判 FAIL，报告标记 `known-gap=K1` |
| K2 | Dynamic 列只接受 precision 正好为 9、18、38 的 Decimal128 输入（分别对应 Variant Decimal4、Decimal8、Decimal16）。其他 precision（例如常见的 `Decimal128(12,2)`）返回 `Unsupported`，即使值可以放进 Decimal8（`storage/dynamic.rs:222`、`write/input.rs:22-26`） | 用户已确认：满足类型约束的值都应该接受 | 按"接受"判定（§4.6）。修复之前判 FAIL，标记 `known-gap=K2` |
| K3 | （已撤销）原来认为 JSON 小数写入后变成 double 是 KivoDB 的缺口。实际是测试客户端编码器的行为，KivoDB 没有 JSON 输入接口 | 不是缺口 | 见 §13.2 K3 和 T-4 |
| K4 | 任何 float64 值为 NaN 或 ±inf 时，整个写入被拒绝（`write/input.rs:506-508`） | 用户确认合理（2026-11-21），不是缺口 | 预期 `InvalidInput`，作为无效写入判定。不再标记 |
| C-R1 | key 字段必须是可排序的标量类型（bool、int32、int64、uint64、utf8、binary、timestamp、decimal），并且不能为空。struct、list、json、Dynamic、float64 不能作为 key（`schema/mod.rs:345-348`） | 用户确认合理（2026-11-21），不是缺口 | 不需要单独的判定 |
| K5 | R2：每个静态列都必须出现在某个 key 中（`catalog/spec.rs:239-246`）。它把 R1 传递给了所有静态列，使静态列只能是 key 类型并且不能为空 | 用户决定去掉 R2（2026-11-21），进入统一修复清单 | 新增 §4.7 的 `static_cols` 检查，按"去掉 R2"判定。修复之前判 FAIL，标记 `known-gap=K5` |
| B5 | nested `value` 内部的字段，输入的 Arrow schema 必须与声明完全相同（见 §13.2） | 2026-11-08 的短期决定；是否改为规整，等用户决定 | 按当前严格规则判定：非规范的输入预期 `InvalidInput` |

`known-gap` 标记只用来分类，不改变判定。summary 行另外列出每个 K 编号的 FAIL 数，以及 `BLOCKED` 的检查数。

### 13.2 统一修复清单

golden 第 2 轮执行完成后，验收方检查报告，根据报告更新这张清单，然后一并执行修复（用户决定，2026-11-21）。B5 的处理方式在那时一起决定。

编号的前缀表示问题的来源。这些前缀在不同的检查轮次中先后产生，不表示严重程度。已有的编号保持不变，因为 golden 代码输出的 `known-gap=K<n>` 标记和证据日志都引用这些编号。

| 前缀 | 来源 |
| --- | --- |
| K | 已知产品缺口：golden 开发期间发现，用户已确认应该支持（§13.1） |
| N | golden 执行或修复期间新发现的问题，发现时还没有分类 |
| E | `file encoding jobs` 编码额度的设计问题 |
| C | L2 持续写入下的自动维护问题 |
| A | 错误分类的问题：输入校验和资源申请的顺序 |
| B | 早期的约束和设计检查中发现的问题 |
| T | golden 自身的测试缺陷（§13.2 下方的表） |

新问题使用 N 前缀，按顺序编号。

| 编号 | 问题 | 分类 | 证据（第 2 轮报告，`tmp/golden-workload-test/round2/final/`，以及验收运行 `tmp/golden-acceptance/`） | 状态 |
| --- | --- | --- | --- | --- |
| K1 | Dynamic 提取不支持 `DECIMAL(p,s)` | 约束错误 | 每轮 2344 项失败；`run-1/L1-dyn_types-base-101.result:798` | 已修复（`golden-full` 60/60 `PASS`，全量报告 `known-gaps=K1:0`） |
| K2 | Dynamic 列只接受 precision 为 9、18、38 的 Decimal128 输入 | 约束错误 | 每轮 480 项；`run-1/L1-dyn_types-base-101.result:179` | 已修复（`golden-full` 60/60 `PASS`，全量报告 `known-gaps=K2:0`） |
| K3 | （已更正，不是 KivoDB 缺陷）JSON 小数变成 double 发生在测试的客户端编码器（arrow-rs `json_to_variant`，`src/golden/oracle.rs:26`）。KivoDB 没有 JSON 输入接口：Utf8 写入 Dynamic 时保存为 Variant 字符串（`storage/dynamic.rs:424-428`）；收到 Variant double 时，存储和读出的都是 double，符合 V18 | 测试设计错误 | 每轮 1400 项失败都来自这个归因错误 | 测试改为直接写入 Variant decimal 并检查往返（T-4）。"KivoDB 是否提供 JSON 输入并精确保留小数"是新功能，和 SQL 写入一起另做设计 |
| K5 | R2：每个静态列都必须属于某个 key | 设计问题 | 每份 `static_cols` 报告 1 次建表失败，152 项 BLOCKED | 已修复。L1 static_cols 六份 PASS，每份 BLOCKED=0 |
| N1 | shredded profile 下，数据 checkpoint 以后，查询 Dynamic 的数组路径和嵌套路径（Q19、Q20、T03）返回 `Corruption`："struct array with no fields" | 实现缺陷 | 每轮 669 项；只出现在 shredded profile，并且从阶段 C 开始；`run-1/L1-dyn_types-shredded-101.result:1573` | 已修复（`golden-full` 60/60 `PASS`，`L1-dyn_types` shredded 3/3 `PASS`） |
| E1 | `file encoding jobs` 全局上限 1，申请失败立即拒绝 | 设计问题 | 生产配置下的执行证据：L2 的自动 checkpoint 失败，`failure=ReservationRejected{dimension:"file encoding jobs", phase:"binary artifact encoding"}`，之后 Q retained 涨到 731 MB；`run-1/L2-telemetry-base-101.result:109` | 已修复（`L2` 连续三轮 42/42 与 `golden-full` 60/60 均无 `"file encoding jobs"` 失败） |
| C1 | 持续写入时自动维护停滞，写入随后被拒绝 | 待查 | 种子 17：双表时 `ledger` 写入通过 228/294，单表对照 294/294；双表时 51/120 个样本在等待 workspace，单表时 0/132 | 已修复（双表并发 `L2` 连续三轮 36/36 与 `golden-full` 12/12 全部 `PASS`，普通写入零拒绝） |
| C2 | 持续写入期间自动 compaction 几乎不运行 | 待查 | 所有 L2 报告的覆盖检查："base file count decreases"、"compaction checks >= 1" 未达到 | 已修复（见 `tmp/c2-l2-window-progress.md`：校准 `InstallWindow`/`WindowProgress` 窗口起止基线，在 `continuous.rs::automatic()` 设置 `rows_per_file = 64` 并保留最长 5s 写后自动 drain；`L2` 连续三轮 42/42 与 `golden-full` 14/14 全部 `PASS`，均观察到真实自动多文件合并 `merges=1` 与 `sampled_decreases=1`） |
| C3 | 维护跟不上时，写入直接被拒绝，不等待（反压默认关闭） | 设计问题 | 每轮 2758 项 `ReservationRejected`（Q retained），包括没有并发的 L1 `readings` | 已关闭（`B3`/`N3` 修复与窗口校准后，连续三轮 `L2` 42/42 中普通写入零 `ReservationRejected`，保持原同步准入契约） |
| B3 | Q retained 的申请量与数据量不成比例（每行约 1.6 MB） | 待查（可能是约束错误） | L2 报告中的 `required` 字段；L1 `readings` 在没有并发时也被拒绝 | 已修复。根因为 `index_revision_cost` 仍按已移除的二级索引路径数量计算过多 `OrdMap`（`paths + 3*fields + 2`）及每字段两份 `LivePage`；现改为对齐 `IndexSnapshot` 实际仅保留 `primary`/`live`/`overlay` 树与 `RowKeys` 元数据。`L1-readings` 6/6 报告 `PASS`，`L2` 普通写入拒绝由 348/4,168 降至 0/4,168 |
| A1 | 资源不足时，无效输入返回 `ReservationRejected`，而不是 `InvalidInput` | 实现缺陷 | 每轮 152 项；`run-1/L1-readings-base-17.result:20847` | 已修复（`golden::admission_tests::structural_write_errors_under_q_retained_pressure`、`L1-readings` 6/6 与 `golden-full` 60/60 全部 `PASS`） |
| N2 | 对 struct 值求 min、max、count distinct 或排序（F20、F23），结果与参考模型不同；F20 在相同数据上，不同轮次的结果不同 | 待查（可能是实现缺陷） | F20 每轮约 181 项、F23 约 268 项；`readings` 的 L1 是确定的，但 F20 在第 1 轮通过、第 3 轮失败（同一阶段 C） | 已修复。DataFusion 55.3.0 升级探针仍失败。KivoDB 使用字段总序，参考模型独立比较。两个 profile、三个种子、全部阶段连续三轮通过：F20 为 5040/5040，F23 为 20880/20880，六份对应 summary 逐字相同。 |
| N3 | 查询在没有并发时返回 `ResourceExhausted`（"query memory grant" 或 "query memory"） | 待查 | `run-1/L1-ledger-base-65537.result:644`；L2 中 225 项 | 已修复。Stage B `RealTime` `R05` 因 `Increment::grant_bytes` 汇总了 `index_revision_cost` 对 34 个未索引 revision 过计的 `Q retained`（256.76 MiB）与 `q_workspace`（14.80 MiB）导致总额 `539,994,115` 超出单查询上限 `536,870,912`。修复 `index_revision_cost` 后，`L1-ledger` 6/6 报告 `PASS`，`L2` 查询内存失败为 0 |
| N4 | （用户决定：打开对应的 DataFusion feature，2026-11-21）常用 SQL 函数不可用：`substr`、`EXTRACT` 返回 `Unsupported "SQL feature"`；`array_element`、`array_has`、`cardinality`、`make_array`、`sha256` 不在注册表中 | 待决定 | `Cargo.toml:55`：DataFusion 使用 `default-features = false, features = ["sql"]`，没有打开 unicode、日期、nested 和 crypto 相关的 feature；`substr`、`EXTRACT` 每轮各 480 项失败，其余 5 个函数各有 20 条 function-skip | 已修复，七条公开 SQL 各通过 120/120 次 |
| N5 | （用户决定：时间戳范围与 DataFusion 一致，即纳秒可表示的范围 1677-09-21 到 2262-04-11，2026-11-21）极端时间戳（KivoDB 现在允许约 ±9999 年）调用日期函数时失败：转换为纳秒时溢出 | 约束错误 | 每轮 480 项（F13）；`run-1/L1-readings-base-101.result:1065` | 已修复，新写入边界、旧库恢复和 checkpoint 已验证，F13 的 to_char 通过 120/120 次 |
| N6 | L2 结束时 checkpoint 停在 Build 阶段超过 30 秒，关闭时有未解决的操作 | 待查 | 每轮 44 项；`run-1/L2-ledger-base-101.result:3352` | 已修复（连续三轮 `L2` 42/42 与 `golden-full` 14/14 全部 `Database::close()` `PASS`，零未决操作） |
| N7 | `Database::close()` 成功返回以后，同一进程立即调用 `Database::open`，偶尔返回 raft-engine 的文件锁错误（`Failed to lock file`，os error 35）。阶段 I、J 的检查因此没有执行 | 待查（疑似实现缺陷） | 修复阶段 1 的完整回归中出现 1 次：`tmp/unified-fix/stage-1/approved-run/L1-dyn_types-base-17.result:3985`；单独重跑没有出现。golden 在 close 和 open 之间没有释放旧的 `db` 和 `t` 句柄（`src/golden/stages.rs:621-623`）；但如果是这些句柄持有锁，每次运行都应该失败 | 已修复。根因为 `raft-engine` 在析构时仅关闭 `<dir>/LOCK` 而不显式 `LOCK_UN`，并发 `Command::spawn` 在 `exec` 前短暂继承描述符导致后续重开偶发 `os error 35`，且失败打开路径未显式释放 `LOCK`/`KIVO.LOCK`。已在持有 `KIVO.LOCK` 期间通过阻塞加锁再显式解锁排空继承的后端锁，并补齐失败打开路径与 `Database::boot` 的锁释放。定向交错测试、并发子进程重开测试、`staged_dyn_types` 六份报告及与 `crash` 同进程回归全部通过 |
| B5 | nested `value` 内部的字段，输入的 Arrow schema 必须与声明完全相同 | 待决定 | 源码 `write/input.rs:359-395`、`426-444`；测试 `w1_nested_noncanonical_types_reject_before_revision` | 已关闭（2026-11-28 用户确认维持当前严格准入：非规范 nested schema 返回 `InvalidInput`，现有测试与 `golden-full` 60/60 `PASS`） |

测试侧还需要修正四项（不是 KivoDB 的问题）：

| 编号 | 问题 | 修正 |
| --- | --- | --- |
| T-1 | F14 对 Binary 调用 `octet_length`，DataFusion 在规划时拒绝 | 改用 DataFusion 支持的写法，或者记为 function-skip |
| T-2 | E04 的整数溢出查询，在某些阶段的数据中没有用到最大值，所以没有溢出 | 用固定的字面值构造溢出，不依赖数据 |
| T-3 | F11 使用了 `sign`，DataFusion 中这个函数叫 `signum`，所以被错误地记为 function-skip | 改用 `signum` |
| T-4 | K3 的用例把客户端编码器的行为当作 KivoDB 的行为 | `dyn_types` 直接写入 Variant decimal（Decimal4、Decimal8、Decimal16），检查类型和值的往返；删除 JSON 小数用例的 `known-gap=K3` 标记 |

### 13.3 修复阶段

修复在新的 session 中按阶段执行，详细指令在 `tmp/unified-fix-prompt.md`。原则（用户决定，2026-11-21）：正确性问题必须解决；golden 自身的问题先解决，因为它是判定修复的标准。

| 阶段 | 内容 | 清单编号 |
| --- | --- | --- |
| 0 | 记录修复前的 golden 基线 | — |
| 1 | 修正 golden 的测试缺陷 | T-1、T-2、T-3、T-4 |
| 2 | 正确性缺陷：修复已确认的，诊断并修复未确认的 | N1、A1、N2、N3、N7 |
| 3 | 编码额度和维护链路：先修 E1，再重新评估 C1、C3、N6、C2、B3 | E1、C1、C2、C3、N6、B3 |
| 4 | 约束和功能缺口 | K1、K2、K5、N4、N5 |
| 5 | nested 准入规整（开始前由用户确认范围） | B5 |
| 6 | 最终回归 | — |

## 14 测试报告（`.result`）

每个测试函数在每个 profile 和种子下写一个报告文件：

```
tmp/golden-results/<test>-<profile>-<seed>.result
```

相对路径以 `CARGO_MANIFEST_DIR` 为根。目录可以用环境变量 `KIVODB_GOLDEN_RESULT_DIR` 改写。每次运行覆盖同名文件。测试失败时，panic 信息中给出报告的路径。报告先收集全部判定，再在最后统一判定通过或失败，这样一次运行可以看到所有失败项。`head` 取不到时写 `unknown`。

报告是纯文本，每一项都写出输入、实际输出、预期输出和判定。格式如下：

```
# kivodb golden result v1
run test=<name> profile=<profile> seed=<seed> head=<git sha> started=<utc>
config <与默认配置不同的键和值>

[write] id=<序号> stage=<阶段> table=<表> op=<Put|Update|Delete|Invalid:<种类>>
  input    <每一行：key 和各列的值，Dynamic 值用 JSON>
  output   Ok revision=<r> affected=<n>   或   Err <EngineError 变体>: <信息>
  expected affected=<n>   或   Err <输入错误>
  verdict  PASS | FAIL

[query] id=<Qnn> stage=<阶段> table=<表> visibility=<RealTime|Indexed> watermark I=<i> Q=<q> C=<c>
  input    sql=<SQL> params=<参数>
  output   rows=<n> sha256=<结果文本的摘要>
           <行数不超过 50 时列出全部行；否则列出前 20 行>
  expected rows=<n> sha256=<摘要>   (model@<r>)
  verdict  PASS | FAIL
  diff     <只在 FAIL 时出现：最多 50 个不同的行，两边对照>

[error-query] id=<Enn> stage=<阶段> table=<表> visibility=<..>      (只用于 §10.4)
  input    sql=<SQL>
  output   Err <EngineError 变体>: <信息>   或   rows=<n>
  expected Err（参考模型的错误：<信息>）
  verdict  PASS | FAIL

[interval] id=<Qnn> table=<表> visibility=<..> lo=<lo> hi=<hi>          (只用于 L2)
  output   rows=<n> sha256=<摘要>
  matched  model@<r>   或   none
  verdict  PASS | FAIL

[resolve] stage=<阶段> operation=<id> journal=<confirmed|unconfirmed>   (只用于重启和 L3)
  output   Committed revision=<r> affected=<n> | NotCommitted | Pending
  expected <日志中的结果> | Committed-or-NotCommitted
  verdict  PASS | FAIL

[coverage] stage=<阶段> check=<入口条件或覆盖观察>
  observed <实际值>
  verdict  PASS | COVERAGE-MISSED

[function-skip] name=<函数> reason=<当前 DataFusion 默认配置中不存在>

summary writes=<n>/<pass> invalid=<n>/<pass> queries=<n>/<pass> error-queries=<n>/<pass> intervals=<n>/<pass> resolves=<n>/<pass> coverage=<n>/<pass> function-skips=<n> known-gaps=<K1:n,K2:n,K5:n>
verdict PASS | FAIL
```

## 15 已知缺口和处理

| 编号 | 缺口 | 处理 |
| --- | --- | --- |
| G1 | 无效写入 | §5.2 |
| G2 | 多个 writer 并发写 | §9 |
| G3 | 剪枝真正生效 | §4.3 的时间窗口；阶段 E 的覆盖观察 |
| G4 | 崩溃恢复 | §8 |
| G5 | 多个表共享一个数据库 | §4.2、§9 |
| G6 | Dynamic 数组、深层嵌套、结构随时间变化 | §4.3、Q19、Q20 |
| G7 | 其他 PK 类型、sort key、dictionary 输入 | §4.2、R01–R06 |
| G8 | 查询参数、spill、恢复后继续写 | Q18、Q21、阶段 J |
| G9 | 全部数据类型和边界值；Dynamic 的类型化输入 | §4.4、§4.5、§4.6、F01–F07 |
| G10 | SQL 函数和查询形状 | §10.3、§10.4 |

## 16 实现布局

这套测试同时覆盖写入、查询、维护和恢复，不属于某一个模块。所以它放在与 `src/engine` 并列的单独目录模块 `src/golden/` 中。`src/engine/lib.rs` 用 `#[cfg(test)] #[path = "../golden/mod.rs"] mod golden;` 声明它，写法与 `catalog`、`common`、`object_store` 相同。它只在 lib 的测试构建中编译，模块路径是 `crate::golden`。

没有放在 `test/golden`（integration test）中，原因是 integration test 只能使用 crate 的公开 API，看不到 `#[cfg(test)]` 的代码：

| 缺失 | 后果 |
| --- | --- |
| 不能暂停索引 | 阶段 B（Q < I 的确定性增量状态）无法构造 |
| 不能使用测试用的对象存储（`Memory`、`Disk`）和崩溃 hook | 要么在测试目录中重写一个带 CAS 语义的对象存储，要么依赖 Docker 上的 S3；L3 无法在协议边界上崩溃 |
| 不能使用查询层的 Dynamic 函数 | 参考模型不能执行同一条 SQL |

| 文件 | 内容 |
| --- | --- |
| `src/golden/mod.rs` | 模块说明、数据库和表的创建、阶段操作（checkpoint、compaction、重启） |
| `src/golden/model.rs` | 参考模型、PRNG、工作负载生成、写操作到 Arrow 的转换 |
| `src/golden/oracle.rs` | JSON → Variant 编码、`MemTable` 构建、SQL 执行、结果比较 |
| `src/golden/queries.rs` | 三个表的查询集，包括 §10.3 的函数矩阵和 §10.4 的失败查询 |
| `src/golden/report.rs` | `.result` 报告 |
| `src/golden/stages.rs` | L1 测试和 anchor 用例 |
| `src/golden/continuous.rs` | L2 测试 |
| `src/golden/crash.rs` | L3 测试和子进程入口 |

每个文件不超过约 1000 行。PRNG 用 splitmix64 自己实现，不增加依赖。

`golden` 模块在 `write` 模块之外，所以需要以下仅供测试的可见性改动。它们都在 `#[cfg(test)]` 代码中，不改变生产行为：

| 改动 | 原因 |
| --- | --- |
| `src/engine/query/mod.rs` 增加 `#[cfg(test)] pub(crate) fn sql_functions()`，返回 `dynamic::functions()` | 参考模型注册与查询会话相同的 Dynamic 函数。`dynamic` 是私有模块 |
| `write::publication_tests::configured` 从 `pub(super)` 改为 `pub(crate)` | 复用测试配置 |
| `src/engine/write/index_tests.rs` 中为 `WriteTable` 增加 `pub(crate)` 的 `hold_index_builds()` 和 `release_index_builds()` | 阶段 B 需要暂停索引。`Hooks` 和 `index_hooks` 字段只在 `write` 内可见 |
| `write/mod.rs` 中的 `mod recovery_tests;` 改为 `pub(crate)`；`recovery_tests.rs` 中的 `Disk` 和 `Disk::new` 改为 `pub(crate)` | L3 使用磁盘上的测试对象存储 |
| 无 | JSON → Variant 编码由 `src/golden/oracle.rs` 自己实现（`json_to_variant` 加 `storage::variant_field`），不放宽 `dynamic_query_tests::encoded_json` 的可见性 |

计数器的读取位置（只用于覆盖观察，P4）：base 文件数用 `maintenance_sample().base_files`；compaction 的检查次数用 `maintenance_sample().compaction.checks`；查询打开的文件数用 `read_sample().scan_files` 的差值；spill 文件数用查询服务的 `spill_progress()`（内部接口）。

运行命令：

```sh
cargo test --locked --lib golden::
KIVODB_GOLDEN_SEED=<seed> cargo test --locked --lib golden:: -- --nocapture
make e2e-up
KIVODB_E2E_S3_ADDR=127.0.0.1:18334 cargo test --locked --lib golden::s3 -- --ignored --test-threads=1
make e2e-down
```

反向检查：

- (a) 在参考模型中故意引入一个语义错误，例如 Delete 不删除行。测试必须失败，并且报告中出现第一个不同的行。
- (b) 在阶段 B 中，让 `Indexed` 查询和 model@I 比较。测试必须失败。这证明阶段 B 确实区分了两种可见性。
- (c) 在 L3 中，把一个未确认但已 `Committed` 的操作从参考模型中去掉。测试必须失败。这证明崩溃判定确实使用了 `resolve_operation` 的结果。
