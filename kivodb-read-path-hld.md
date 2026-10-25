# kivodb-rs 读路径高层设计

状态：设计草稿，2026 年 10 月 25 日。第 1–2 部分已完成，第 3–9 部分待写。本文从读路径需求出发，规定读路径由哪些组件组成、组件之间的边界和数据流。本文不规定接口签名和数据结构细节，它们在详细设计中确定。

需求来源：

- `kivodb-read-path-performance-requirements.md`：场景 S1–S3，目标 G1–G6。
- `kivodb-read-path-reliability-requirements.md`：R1–R10。
- `kivodb-read-path-maintainability-requirements.md`：M1–M3。
- `kivodb-resource-management.md`：线程、内存、spill。

## 0 已确定的前提

| 前提 | 原因 |
| --- | --- |
| 查询以 Q 为可见边界。查询不读取内存中 (Q, I] 的数据 | (Q, I] 中的行还没有完成 PK 去重，查询不能确定它们覆盖了哪些旧行。是否读取 (Q, I]，测试之后再决定；这个决定不影响本设计的组件结构 |
| 暂不支持近似聚合（近似去重计数、近似分位数） | 产品决定 |
| 一个查询只针对一张表，本设计不支持跨表 join | S1–S3 都是单表场景。版本不能跨表比较，所以跨表没有一致的快照 |
| base 只读新的 analytics 格式（`DirectorySnapshot`）。resident 格式（`BaseState` 把整个 checkpoint 放在内存中）不在本设计中 | G1 和 G2 需要用文件目录剪枝，resident 格式没有文件目录 |
| 内存表（数据存放在索引中，写入时完成去重）不在本设计中 | 它是另一种索引或表格式，是另一种实现 |

## 1 总体结构

### 1.1 职责边界

| 负责方 | 负责的内容 |
| --- | --- |
| kivodb | 查询准入、ReadView、可见关系、剪枝、PK 路径、缓存、S3 回源、资源记账、运行中查询的登记和取消 |
| DataFusion | SQL 解析、计划、优化、算子（聚合、排序）、spill |
| Vortex | 文件解码、projection 和 filter 下推、文件内的剪枝 |

规则：DataFusion 只在一个固定的可见关系上执行。DataFusion 不知道 Q、deletion selection 和 PK 的语义。这条规则来自 AGENTS.md 的 "Correctness contracts"。

### 1.2 组件

| # | 组件 | 作用 | 覆盖的需求 |
| --- | --- | --- | --- |
| 1 | 查询入口 | 检查表的状态，登记查询，创建取消标记，把查询放到读线程池中执行 | R8b、R8c、M1、M2 |
| 2 | 快照 | 获取固定在 Q 的 ReadView。只使用本地已经安装的状态。ReadView 一直保留到结果流被释放 | R2a、R4、R8a、R9 |
| 3 | 表提供者（DataFusion `TableProvider`） | 提供 schema（包括 Dynamic 列），把 ReadView 变为可见关系，接收下推的 projection 和 filter | FR1、S3 |
| 4 | base 扫描 | 用文件目录（files 树中的 `cluster_min` / `cluster_max`）选出候选文件；读取 Vortex 文件；应用 deletion selection | G1、G2、G4 |
| 5 | Tail 扫描 | 读取 (C, Q] 中的 Arrow 数据，只返回索引确定的存活行 | FR2 |
| 6 | PK 路径 | 先查 Tail 的 primary 映射，再查 base 的 primary 树，不经过完整的扫描计划 | G3 |
| 7 | 缓存 | 缓存 B+tree 页、Vortex footer 和数据段。大扫描不把热数据挤出缓存 | G5、R3 |
| 8 | 对象读取 | 唯一负责回源重试的组件。重试次数和总时间都有上限 | R1、R2 |
| 9 | 执行资源 | 读线程池；DataFusion `MemoryPool` 使用查询类内存；spill 目录 | G6、R5、R6、R10 |

### 1.3 一个查询的数据流

```
query(sql)
  → 1 查询入口：准入、登记、取消标记
  → 2 快照：ReadView @ Q（本地，不访问 S3）
  → 3 表提供者：DataFusion 生成计划，下推 projection 和 filter
       ├─ 4 base 扫描：文件目录剪枝 → 候选文件 → Vortex 读取 − deletion selection
       └─ 5 Tail 扫描：(C, Q] 的 Arrow 数据 − 被覆盖的行
     两部分合并为一个可见关系（两部分不重叠，查询时不去重）
  → DataFusion 算子（聚合 / 排序 / spill）
  → RecordCursor 返回结果；结果流被释放时，释放 ReadView 和资源
     （4、5 的 I/O 经过 7 缓存 → 8 对象读取 → S3）
```

查询时不去重的原因：upsert 使用 merge-on-write。Q 发布之前，索引已经把被覆盖的 base 行放进 deletion selection。所以 base 和 Tail 中的存活行不重叠。

### 1.4 业界做法

| 来源 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| ClickHouse（Schulze 等，PVLDB 2024） | 积极使用剪枝，避免计算与查询无关的数据 | 采用这个原则：组件 4 先用文件目录剪枝，再读取数据（G1、G2） |
| DataFusion（Lamb 等，SIGMOD 2024） | DataFusion 提供十多个扩展 API。嵌入方通过 `TableProvider` 和 `ExecutionPlan` 提供自己的数据源 | 采用：组件 3、4、5 是 kivodb 的扩展 |
| InfluxDB 3（IOx） | 不同的 Parquet 文件之间、文件与 ingester 中未持久化的数据之间可能有重复。querier 在计划中加入 `DeduplicateExec`，在查询时去重 | 不采用查询时去重。kivodb 在写入时（merge-on-write）去重 |
| Delta Lake deletion vectors | DELETE、UPDATE、MERGE 标记被删除的行，不重写数据文件；读取时过滤这些行 | 采用相同的思路：deletion selection |

## 2 SQL 接口和 Dynamic 列

本部分规定查询接受哪些 SQL，以及 Dynamic 列在 SQL 中怎样表达。它覆盖 FR1 和 S3。

### 2.1 现状

| 事实 | 来源 |
| --- | --- |
| 表由有类型的字段和最后一个 `value` 字段组成。`value` 是 Dynamic（Variant），或者是 Nested（Struct）。Dynamic 只能是 `value` 这一个根字段 | `src/common/schema/mod.rs:305-315`、`:396-399` |
| Dynamic 按 unshredded 方式存储：Arrow 扩展类型 `arrow.parquet.variant`，物理上是 `Struct{metadata: Binary, value: Binary}` | `src/engine/storage/variant.rs:9-30` |
| arrow-rs 59.3 的 `variant_get` 可以指定目标类型，也可以设置转换失败时报错还是返回 NULL。路径已经单独成列时，它直接返回这一列 | `parquet-variant-compute-59.3.0/src/variant_get.rs:383-441` |
| arrow-rs 59.3 的 `VariantPath::try_from` 解析 `a['b.c'].d[2]` 这样的路径 | `parquet-variant-59.3.0/src/path.rs:79-87` |
| 查询入口 `TableHandle::query(sql)` 返回结果流。`RecordCursor` 规定：失败不能变成成功的结束 | `src/engine/api/mod.rs:75-89` |

### 2.2 分析发现

| # | 触发条件 | 后果 | 证据 |
| --- | --- | --- | --- |
| F1 | Variant 值用于 GROUP BY、ORDER BY、`min`、`max` 或等值比较 | 结果错误。相同的值可以有不同的二进制编码：每行的 metadata 字典不同，整数的宽度也可能不同。DataFusion 按 struct 的字节比较 | Variant 物理上是两个 Binary 字段 |
| F2 | 查询只访问一个 Dynamic 路径 | 每行都要读取并解压整个 `value` 二进制。增加查询不访问的路径，读取字节数和 CPU 都会增长，违背 G1 和 G4。Dynamic 条件没有按路径的统计信息，不能剪枝文件 | unshredded 存储 |
| F3 | SQL 对 `value` 做 `[]` 或点访问，例如 `value['metadata']` | DataFusion 把它当作普通 struct 的字段访问，返回物理子字段，而不是 Variant 中的路径 | Variant 的物理形式是 struct |
| F4 | SQL 中有 `COPY`、`CREATE EXTERNAL TABLE`、`SET` | DataFusion 默认会执行这些语句，可能写本地文件或改变会话设置 | DataFusion 55.2 `SQLOptions` 的三个开关默认都是 `true` |

### 2.3 SQL 范围

| # | 决定 | 原因 |
| --- | --- | --- |
| D1 | 只接受 SELECT 和 EXPLAIN。`SQLOptions` 关闭 DDL、DML 和 statements，`verify_plan` 检查计划。会话中只注册这一张表，不注册访问文件或 URL 的表函数 | F4。写入只通过 Put |
| D2 | 子查询和 CTE 可以多次引用这张表。所有引用使用同一个 ReadView | 一个查询只有一个快照，结果一致 |
| D3 | 支持参数占位符（`$1`） | 第 5 部分的 PK 查询要复用计划。本部分只确定语法 |
| D4 | 不暴露内部列（版本、行号、deletion selection） | 它们是 kivodb 的可见性实现，不是数据 |

### 2.4 Dynamic 的写法

kivodb 采用 Databricks 的函数和 JSON path 写法：

| 写法 | 结果 | 类型不匹配时 |
| --- | --- | --- |
| `variant_get(value, '$.a.b')` | Variant | 不转换类型 |
| `variant_get(value, '$.a.b', 'BIGINT')` | BIGINT | 报错 |
| `try_variant_get(value, '$.a.b', 'BIGINT')` | BIGINT | 返回 NULL |

路径规则：

| 规则 | 原因 |
| --- | --- |
| 路径必须是字符串常量 | 计划时，kivodb 要知道查询访问的路径集合，用于下推和路径检查 |
| 支持 `$`、`.name`、`['name']`（字段名有特殊字符时使用）、`[n]`（n ≥ 0） | 这些写法只返回一个值 |
| 不支持 `*`、`..`、`?()`、切片和负数下标。查询在计划时返回 InvalidInput 错误 | 它们可能返回多个值 |
| kivodb 去掉开头的 `$`，再用 `VariantPath::try_from` 解析 | 复用 arrow-rs 的解析器。引号转义等边界情况在详细设计中核对 |
| 对 `value` 的 `[]` 或点访问在计划时返回 Unsupported 错误 | F3。物理子字段 `metadata` 和 `value` 对 SQL 不可见 |

### 2.5 Dynamic 的使用位置

Dynamic 指 `value`、`variant_get` 和 `try_variant_get`。

| SQL 中的位置 | 是否支持 |
| --- | --- |
| SELECT 中直接返回 | 支持。S2 用它返回整条记录 |
| WHERE | 支持 |
| 聚合函数的参数，例如 `sum(variant_get(value, '$.x', 'DOUBLE'))` | 支持。参数必须用第 3 个参数指定类型；`count` 不要求指定类型（路径不存在时值为 NULL，不计数） |
| 对聚合结果的 HAVING | 支持。它过滤的是聚合结果 |
| GROUP BY、ORDER BY | 不支持 |
| DISTINCT、窗口函数的 PARTITION BY 和 ORDER BY | 不支持。它们等同于分组或排序 |

不支持的位置用 F1 解释。kivodb 在计划时遍历 DataFusion 的 `LogicalPlan`。如果分组、排序、去重、窗口函数或不指定类型的聚合引用了 Dynamic，kivodb 返回 Unsupported 错误。

### 2.6 三种状态的区分

| 状态 | 返回 Variant 时 | 转换为具体类型时 |
| --- | --- | --- |
| 路径不存在 | SQL NULL | SQL NULL |
| 值是 Variant null | 非 NULL 的 Variant null | SQL NULL |
| 值是对象或数组 | 对象或数组 | `variant_get` 报错；`try_variant_get` 返回 NULL |

原因：AGENTS.md 要求区分 NULL、Dynamic 缺失和容器。

### 2.7 结果

- 结果中的 Dynamic 值按 Variant 返回，不丢失类型信息。
- kivodb 提供 `variant_to_json` 函数。需要文本时，宿主应用选择转换。

### 2.8 下推和已知缺口

- SQL 的语义与物理存储无关。一个路径无论是否单独成列，查询结果都相同。
- 表提供者把查询访问的路径集合和 Dynamic 过滤条件下推给扫描。
- 是否以及怎样把路径拆成独立的列（shredding），在第 4 部分决定。
- 已知缺口：在实现 shredding 之前，Dynamic 路径不满足 G1 和 G4（F2）。

### 2.9 业界做法

| 系统 | 做法 | kivodb 的取舍 |
| --- | --- | --- |
| Databricks | `variant_get(v, '$.data[1].a', 'int')`。路径不存在时返回 NULL。类型转换失败时报 `INVALID_VARIANT_CAST` 错误；`try_variant_get` 返回 NULL | 采用相同的函数名、路径格式和错误语义 |
| ClickHouse JSON 类型 | 每个路径存成一个独立的子列，最多 `max_dynamic_paths` 个（默认 1024），超出的放进共享结构。类型提示（`JSON(a.b UInt32)`）固定路径的类型。路径不存在时返回 NULL；`::` 转换失败时抛出异常 | 采用相同的缺失和错误语义。按路径分列的思路在第 4 部分评估 |

### 2.10 设计前要核对的事实

| 事项 | 影响 |
| --- | --- |
| kivodb 的计划检查怎样在 DataFusion 内置的 struct 字段访问之前拒绝对 `value` 的 `[]` 和点访问 | 2.4 |
| `VariantPath::try_from` 对引号转义、空字段名、`$` 单独出现时的行为 | 2.4 |

## 3–9 待写的部分

| 部分 | 覆盖的需求 |
| --- | --- |
| 3 快照和可见性 | FR2、R2a、R4、R8、R9 |
| 4 Scan 和剪枝：Vortex 文件和 Tail | G1、G2、G4 |
| 5 PK 查询路径 | G3 |
| 6 缓存 | G5、R3 |
| 7 并行执行和资源 | G6、`kivodb-resource-management.md` |
| 8 S3 回源读取的故障处理 | R1、R2 |
| 9 运维 | M1–M3 |

## 10 设计前要核对的事实

| 事项 | 影响的部分 |
| --- | --- |
| vortex-datafusion 0.88 能否把一个文件拆成多个 partition | 4、7 |
| DataFusion 点查询计划开销的数据来源 | 5 |

## 11 参考

- Robert Schulze, Tom Schreiber, Ilya Yatsishin, Ryadh Dahimene, Alexey Milovidov. ClickHouse - Lightning Fast Analytics for Everyone. PVLDB 17(12), 2024. DOI 10.14778/3685800.3685802。https://vldb.org/pvldb/vol17/p3731-schulze.pdf
- ClickHouse JSON 数据类型：https://clickhouse.com/docs/sql-reference/data-types/newjson
- Databricks `variant_get`：https://docs.databricks.com/aws/en/sql/language-manual/functions/variant_get
- DataFusion 55.2 `SQLOptions`：https://docs.rs/datafusion/55.2.0/datafusion/execution/context/struct.SQLOptions.html
- Andrew Lamb, Yijie Shen, Daniël Heres, Jayjeet Chakraborty, Mehmet Ozan Kabak, Liang-Chi Hsieh, Chao Sun. Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine. SIGMOD 2024. DOI 10.1145/3626246.3653368。
- InfluxDB 3 query plans（`DeduplicateExec`）：https://docs.influxdata.com/influxdb3/clustered/reference/internals/query-plan/
- Delta Lake deletion vectors：https://docs.delta.io/3.1.0/delta-deletion-vectors.html
