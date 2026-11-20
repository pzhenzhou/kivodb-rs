# Dynamic values in SQL expressions

**Status.** Proposed SQL semantics. KivoDB uses the published DataFusion 55.2.0 crates and checks the logical plan after SQL binding. The role-based binder described below is an implementation target. The SQL examples define its acceptance criteria.

KivoDB assigns one logical meaning to each bound field. DataFusion evaluates ordinary SQL on that field's declared type. An application can select a Dynamic value, pass it through a query, and extract a typed value at any outer level. A comparison of raw Dynamic values must fail during binding. The public entry point is `Reader::query`. The persisted Variant format and the public query request require no migration. [Read contract, sections 2.4–2.7](../kivodb-read-path-hld.md) · [Storage representation](dynamic-file-layout.md)

## Observed failures

| Baseline input | Observed through the public reader | Required outcome |
| --- | --- | --- |
| Dynamic values containing `Int8(8)` and `Int64(7)` | `GREATEST` selected 7. `LEAST` selected 8. Extracting both arguments as `BIGINT` gave 8 and 7. | Reject the raw comparison. Delegate the typed comparison to DataFusion. |
| A row containing `Int8(7)` | A direct alias retained the Variant extension. `COALESCE(value,value)` and a searched `CASE` with two `value` arms returned the same bytes under an ordinary Struct field. An outer `variant_get` rejected the derived field. | Preserve the extension for all three expressions. An outer typed extraction returns 7. |
| Dynamic values containing `Int8(7)` and `Int64(7)` | `DISTINCT NVL2(value,value,value)` counted two values. Access to the derived column's physical `metadata` succeeded. | Permit value selection. Reject raw deduplication and physical field access. |

These observations held before and after checkpoint publication. The baseline binder called `dynamic::check` after DataFusion constructs a frame. The baseline checker recognized selected expressions by name and discarded its inferred output types. Variant functions inspect Arrow fields during binding. [Session binding](../src/engine/query/session.rs) · [Current checks and Variant functions](../src/engine/query/dynamic.rs) · [Dynamic field lineage](../src/engine/query/dynamic/lineage.rs)

## One abstraction for design and implementation

Use an Arrow `FieldRef` as the bound field. It carries the field name, physical type, nullability, child fields and extension metadata. DataFusion's relation schema owns the SQL qualifier. A catalog Dynamic column and an untyped Variant extraction produce the canonical Variant field. An ordinary Struct can contain such a field at any supported depth. Only a trusted producer or a verified value transfer may attach the extension. Two binary children named `metadata` and `value` are insufficient evidence. [Canonical field constructor](../src/engine/storage/variant.rs)

The binder owns one operation: **bind a resolved operation to its input fields and produce its executable expression and output field, or a typed error**. Both SQL expressions and relational operators call it. It takes the resolved operator or function identity, the role of each input, and its bound field. For relations it applies the rule to the indicated column or tuple. The role table below is the implementation dispatch and the test oracle. Aliases of the same registered function share its rule. A function name cannot establish a field's type.

| Input role | Applies to | Binding and output |
| --- | --- | --- |
| Carry a value | Projection, alias, CTE, subquery output, filter payload, join payload | Forward the complete input field. Apply the output name and the nullability required by the operator, including null extension on an outer join. Bind a correlated reference in its declaring scope. |
| Select a value | Result arms of `CASE`, arguments of `COALESCE` and two-argument `NVL` (alias `IFNULL`), result arms of `NVL2`, corresponding columns of `UNION ALL` | Merge result fields by position. Dynamic with Dynamic or an untyped SQL NULL gives Dynamic. Merge compatible Struct children recursively. A Dynamic branch mixed with a concrete ordinary value gives `InvalidInput`, even for a physically identical Struct. For ordinary result arms use DataFusion coercion. Preserve SQL short-circuit evaluation. |
| Test SQL validity | `IS NULL`, `IS NOT NULL`, the first argument of `NVL2`, ordinary `COUNT(x)` | Read only the SQL validity of the operand. The null tests return Boolean. Count returns DataFusion's count type. A present Variant null counts as one. An untyped extraction of a missing path counts as zero. |
| Build or select a Struct field | `struct`, `named_struct`, selection of an ordinary child, expansion of an ordinary Struct | Carry each child's field and position. Selecting a Dynamic child preserves its extension. Selecting its ordinary sibling preserves its own type. A field access or Struct expansion on raw Dynamic gives `Unsupported`. |
| Interpret a Variant | `variant_get`, `try_variant_get`, `variant_to_json` | Require a Dynamic first argument. Two-argument `variant_get` returns Dynamic. Typed extraction returns the requested SQL type. JSON conversion returns text. Reuse existing path, target, strict and tolerant conversion rules. An ordinary Struct passed as a Variant gives `InvalidInput`. |
| Compute or compare | Ordinary scalar calls, arithmetic, casts, comparison operators, join keys, grouping, sorting, deduplication, set comparison, aggregate and window keys | Require ordinary fields for operands whose values are consumed. Check nested Dynamic children for a whole-container operation. A raw Dynamic operand gives `Unsupported` before evaluation. For ordinary operands delegate to DataFusion with its original signature, kernel and error behavior. |

Assign roles to operands, including implicit ones. A searched CASE consumes a Boolean condition and selects between result arms. A simple CASE compares its operand with each WHEN. NVL2 tests its first operand for validity and merges only its last two fields. COUNT(DISTINCT x) compares x before counting. UNION DISTINCT compares all output columns after their fields have been merged. A window partition key compares values even if the window function never reads those values. Apply the existing window restrictions in the read contract.

An unclassified scalar, aggregate or window function uses the compute rule. An unknown expression that consumes a field carrying Dynamic must have an explicit role before the binder can accept it. A relation that merely carries a Dynamic payload can still filter, group unrelated ordinary inputs where valid SQL permits, or sort on ordinary keys. For a new value-preserving SQL capability, register its operand roles and delegate execution to its existing kernel. This makes the positive capabilities finite without tracking every function that could compare bytes.

**Implementation correspondence.** Keep the role declarations and their transfer rules together in the query binder. Each result consists of an executable expression and the field that expression promises. Hold this pair only while constructing the plan. Publish the field in the plan schema for downstream users. The binder replaces the check-only walk and its separate inferred output vector. The Variant kernels use the bound field and retain their existing validation of encoded data. The cursor verifies the promised schema and propagates errors. Neither the kernel nor the cursor reclassifies an expression by its SQL spelling.

```text
bind(operation, bound_inputs):
    resolve the operation identity and assign roles to operand positions
    apply the roles to the input fields, including nested fields
    if any role rejects its input, return that error
    if all fields use ordinary SQL semantics, delegate binding to DataFusion
    otherwise derive the result field and lower the operation with that field
    return the expression and its result field
```

For NVL2 the role assignment is (test validity, select, select). For a join the equality key pair uses compare and each projected payload field uses carry. Both follow the same sequence. Table-driven tests exercise each role using fields alone. Public SQL tests exercise the same rules through planning and execution, with independent expected values and errors.

## Binding algorithm and DataFusion integration

1. Resolve names, functions, parameters and relation scopes with DataFusion. Start the relation with the declared Arrow fields. Retain the existing read-only statement checks and parameter validation. An unbound parameter remains unresolved until its declared or supplied type is available. An untyped NULL literal participates in branch merging as NULL.
2. Bind children before their parent. At each resolved operation, apply the role table **before** DataFusion coerces that operation's arguments or asks it for an output field. An ordinary operation with ordinary inputs follows DataFusion's normal path. A rejected operation returns a matchable KivoDB error. A supported Dynamic operation produces a DataFusion expression with the bound result field.
3. Publish those fields on each relation as it is constructed. A parent query resolves a qualified column against its child's output schema. A set operation merges branch fields by ordinal before implicit casts erase their origin. Group, sort, join, aggregate and window builders submit their key expressions to the same binder. Apply this path to CTEs, correlated subqueries and the input of EXPLAIN. Check the original operands before an optimizer can remove a comparison or an unused branch.
4. Lower a value selection to DataFusion's existing conditional expression. For NVL2 on Dynamic inputs, lower to searched CASE with `IS NOT NULL` before invoking DataFusion's NVL2 coercion. For a supported selection whose kernel drops field metadata, attach the previously bound field via an internal identity expression with a fixed result field. Construct this expression directly in the plan. Keep it unavailable to SQL callers. Its physical evaluation returns the same buffers and validity. For nested Structs, use the bound child fields when constructing array descriptors. Preserve aliases, nullability, row order and short-circuit behavior. Ordinary expressions require no wrapper.
5. Give the validated plan to parameter-aware planning, path collection, optimization and execution. Validate parameter-dependent operations once the parameters are bound and before optimization or execution can run them. Preserve recognizable typed extractions for existing projection and pruning. At the execution boundary, verify that the physical result schema agrees with the bound field tree, including Variant metadata. A mismatch is an internal query failure. Return every batch, including an empty batch, with the bound schema. Reuse the prepared schema and shared array buffers. No data scan is needed to infer a logical type.

**Required integration point in 55.2.** `SessionContext::sql_with_options` calls `SessionState::create_logical_plan` before it returns a frame. `ExprSchemable::to_field` verifies a scalar function's arguments and calls `return_field_from_args` while constructing that plan. DataFusion's `CoalesceFunc` creates an output field from the selected data type and nullability, which loses the extension. Its `NVL2Func` attempts to coerce the condition and both result arms together before its optimizer rewrite to CASE. A post-bind analyzer alone is too late for both examples.

**Integration constraint.** The published DataFusion 55.2.0 `ExprPlanner` interface has specialized expression hooks. It lacks the general pre-coercion expression and set-input callbacks used by the withdrawn prototype. A future implementation must operate in KivoDB through public dependency APIs and demonstrate the nested selection, relational merge and ordinary-function cases. [Pinned dependencies](../Cargo.toml) · [Contributor guidance](../AGENTS.md)

**Worked example.** Bind `variant_get(COALESCE(value,value),'$','BIGINT')`. Each column reference resolves to the table's Variant field. The selection rule merges the two fields into a nullable Variant field for this table. The inner expression carries that field before the outer call requests its argument fields. The outer call recognizes the extension, checks its constant path and target, and publishes nullable Int64. DataFusion evaluates the selection and the existing extraction kernel returns 7 for the example row. With a subquery alias, the alias publishes the same inner field under its SQL name. With direct projection of the selection, the cursor receives that Variant field. With an ordinary Struct input, the binder preserves its ordinary identity and rejects the extraction.

## Scalar subqueries and VALUES

The target semantics require a scalar subquery to expose a nullable result field with the child's extension metadata and nested fields. Zero rows must produce SQL NULL. One row must produce its value. Multiple rows must produce a cardinality error. Logical type derivation, optimizer null tests and physical execution must agree on this field.

For a VALUES column that contains a scalar subquery and an untyped NULL, the target requires the subquery's result type and a nullable field. Each VALUES row must use the evaluated subquery result. The withdrawn prototype changed DataFusion to implement these cases.

## Compatibility and acceptance

The compatibility inventory uses the query session's compiled default function set plus KivoDB's three Variant functions. The Cargo configuration enables DataFusion SQL with default crate features disabled. Session defaults register the functions available in that build. Take the scalar, aggregate and window registries from this same session in the compatibility test. Resolve SQL aliases to their registered implementation. For ordinary operands, keep the registered set, argument rules and result fields. This design does not expand the product's published list of SQL functions. [Session construction](../src/engine/query/session.rs) · [Current positive and negative cases](../src/engine/write/dynamic_query_tests.rs)

| Existing behavior to preserve | Acceptance control |
| --- | --- |
| Whole-value reads, nested Variant results, JSON and strict/tolerant typed extraction | Keep the existing independent decoded-value model, conversion matrix and exact Arrow metadata assertions. Cover SQL NULL, missing path, Variant null, scalar, object and array. |
| Typed filters, aggregates, HAVING, windows, ordinary joins and groups | Compare result values and fields with the current version on the same typed data. Keep the signed-zero, shredded-file, projection, PK lookup and forced-scan controls. |
| Direct aliases, ordinary Struct construction and ordinary child selection | Select and sort a plain sibling next to a Dynamic child. Also select a field named metadata from a genuine ordinary Struct. Both operations must succeed. |
| Equivalent selection forms | Exercise CASE, COALESCE, NVL2, and the registered two-argument NVL/IFNULL spelling with their applicable arity. Bind the two-argument null choice on Dynamic arms via the existing COALESCE kernel. Preserve DataFusion's original signatures on plain arguments. Select between distinct values and a NULL arm to catch an implementation that always returns the first value. |
| Existing exclusions | Retain the negative controls for direct comparison, NULLIF, grouping sets, correlated subqueries, physical field access, and window keys. Require zero additional object Range requests on bind rejection. |

**Fixture.** Create a table named `events` with a declared Int64 primary key `id` and a nullable Dynamic `value`. Use native Put to preserve integer widths. Write rows 3, 4 and 5 with Int8(7), Int64(7) and Int8(8). Write row 6 with SQL NULL and row 7 with a present Variant null. Submit each statement separately through `Reader::query`. Drain successful cursors and check fields and values. The expected errors below occur during binding.

```sql
-- An untyped comparison must return Unsupported.
SELECT GREATEST(a.value,b.value) FROM events a CROSS JOIN events b
WHERE a.id=5 AND b.id=4;
-- The two ordinary kernels must return 8 and 7.
WITH t AS (SELECT id, variant_get(value,'$','BIGINT') AS n FROM events)
SELECT GREATEST(a.n,b.n), LEAST(a.n,b.n) FROM t a CROSS JOIN t b
WHERE a.id=5 AND b.id=4;
-- The output fields must be Variant and nullable Int64. Both values decode to 7.
SELECT v, variant_get(v,'$','BIGINT') FROM
  (SELECT COALESCE(value,value) AS v FROM events WHERE id=3) q;
-- The merged field must survive two selections, a CTE and a UNION ALL.
WITH t AS (SELECT CASE WHEN id=3 THEN value ELSE NULL END AS v
           FROM events WHERE id=3 UNION ALL SELECT NULL)
SELECT COUNT(v), COUNT(variant_get(COALESCE(v,NULL),'$','BIGINT')) FROM t;
-- Both counts above must be 1. The next statement must return Unsupported.
SELECT DISTINCT NVL2(value,value,value) FROM events WHERE id IN (3,4);
-- Typed DISTINCT must produce one row containing 7.
SELECT DISTINCT variant_get(value,'$','BIGINT') FROM events WHERE id IN (3,4);
-- The test argument has its own type. The selected Variant must decode to 8.
SELECT variant_get(NVL2(id,value,NULL),'$','BIGINT') FROM events WHERE id=5;
-- SQL validity gives counts of 1 and 0 for these two rows.
SELECT COUNT(value), COUNT(variant_get(value,'$.absent'))
FROM events WHERE id IN (6,7);
-- Both output columns must contain 3. The nested Variant must stay opaque.
SELECT s.i, get_field(named_struct('metadata',s.i),'metadata') FROM
  (SELECT named_struct('n',value,'i',id) AS s FROM events WHERE id=3) q;
-- An ordinary Struct of the same physical shape must give InvalidInput.
SELECT variant_to_json(named_struct('metadata',CAST('a' AS BYTEA),
                                    'value',CAST('b' AS BYTEA))) FROM events;
-- The computed payload is Dynamic. The binder must reject its physical field.
SELECT v.metadata FROM
  (SELECT NVL2(value,value,NULL) AS v FROM events WHERE id=3) q;
-- The second arm is unreachable for this row. Binding must still give InvalidInput.
SELECT CASE WHEN id=3 THEN value ELSE id END FROM events WHERE id=3;
-- On row 3 this branch must return 7 without evaluating the failing conversion.
SELECT CASE WHEN id=3 THEN variant_get(value,'$','BIGINT')
            ELSE CAST(CAST(id AS VARCHAR) || 'bad' AS BIGINT) END
FROM events WHERE id=3;
```

Repeat the transfer tests with a direct column, a subquery alias, a joined payload and a nested Struct child. For every supported carrier, check its field in the returned Arrow batch, run typed extraction on it, and request its physical `.metadata` field. Only the last query must return `Unsupported`. Add a false CASE branch that would fail strict conversion if evaluated. Check that a mixed Dynamic and concrete ordinary result gives `InvalidInput` even when the incompatible arm has no rows.

Register a test-only scalar function that accepts any one argument and returns it. Give it no Dynamic capability. An ordinary Int64 and the result of typed extraction must reach its kernel. A raw Dynamic value, including one carried through NVL2, must return `Unsupported` with zero kernel calls. Repeat under EXPLAIN. This test exercises the default rule when a dependency adds a function.

Run the public cases on the indexed in-memory tail, after checkpoint publication, and on a real-time query with the index behind ingestion. Use the existing indexed and real-time fixtures. Check results, exact error variants, object requests on rejection, and cursor resource release. Capture a plain point lookup and a typed aggregate before and after integration. Compare physical plans, projected columns, object requests and bind time on the same locked build and fixture. Report bind time separately from execution. The ordinary plan must retain its access path and gain no Variant wrapper or object reads. [Visibility and conversion fixtures](../src/engine/write/dynamic_query_tests.rs)
