//! Scan-boundary virtual typed columns for `try_variant_get` over `DYNAMIC` fields.
//!
//! DataFusion requires every batch emitted by a `TableProvider` to share one fixed
//! Arrow schema, whereas Vortex files can each shred a different subset of paths and
//! live Tail batches store unshredded binary Variants. Hoisting total
//! `try_variant_get(value, '<path>', '<type>')` extractions into virtual typed table
//! columns lets complete-shredded Vortex files return native typed arrays directly,
//! avoiding `unshred_variant` re-encoding and repeated binary `variant_get` parsing.
use std::cell::Cell;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, ArrayRef};
use arrow_cast::CastOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result as DataFusionResult};
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::logical_expr::{
    Aggregate, Expr, Filter, LogicalPlan, Projection, SubqueryAlias, Window,
};
use parquet_variant::{VariantPath, VariantPathElement};
use parquet_variant_compute::{self as variant_compute, GetOptions};
use vortex::expr::{self, Expression};

use super::statistics::{self as path_statistics, Path as StatsPath};
use crate::common::schema::{FieldId, TableDef};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::index::{Container, UpdateSegment};
use crate::query::dynamic;
use crate::query::snapshot::FileVisibility;
use crate::storage::shredding::{self, statistics};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) enum Operation {
    Path,
    RootValidity,
    JsonRoot,
}
impl Operation {
    fn for_expr(expr: &Expr) -> Self {
        match expr {
            Expr::IsNull(_) => Self::RootValidity,
            Expr::ScalarFunction(f) if dynamic::view_transparent(&f.func) => Self::JsonRoot,
            _ => Self::Path,
        }
    }
}
/// Request-local. Never put this handle into a physical cache key.
#[derive(Clone, Debug)]
pub(in crate::query) struct JsonPool(
    Arc<dyn MemoryPool>,
    #[cfg(test)] Arc<crate::common::identity::TableHistory>,
);
impl PartialEq for JsonPool {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for JsonPool {}

/// One deduplicated extraction hoisted to the scan boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::query) struct VirtualDynamicColumn {
    pub operation: Operation,
    pub json_pool: Option<JsonPool>,
    /// Collision-free column name (`__kivo_dyn_{index}_{leaf_hint}`).
    pub name: String,
    /// Declared `DYNAMIC` source column name on the base table.
    pub source_column: String,
    /// Declaration index of `source_column` in the base table schema.
    pub source_index: usize,
    /// Object field path segments. Root operations have an empty path.
    pub field_names: Vec<String>,
    /// Requested SQL target Arrow type.
    pub target_type: DataType,
    /// Canonical path string as parsed from SQL (e.g. `$.os_ver`).
    pub path_text: String,
    pub declared_path: bool,
    /// Precomputed ZoneMap statistics key, if representable.
    pub stats_key: Option<Vec<u8>>,
    /// Precomputed ZoneMap statistics type tag, if supported.
    pub stats_tag: Option<u8>,
}

impl VirtualDynamicColumn {
    /// Only constant object paths can bind an independent member stream.
    pub(in crate::query) fn member_path(&self) -> Option<crate::domain::path::CanonicalPath> {
        if self.declared_path || self.json_root() || self.field_names.is_empty() {
            return None;
        }
        crate::domain::path::CanonicalPath::new(self.field_names.clone(), 64).ok()
    }

    pub(in crate::query) fn json_root(&self) -> bool {
        self.operation == Operation::JsonRoot
    }

    pub(in crate::query) fn declared_field_path(
        &self,
        table: &TableDef,
    ) -> Option<crate::common::schema::FieldPath> {
        if !self.declared_path {
            return None;
        }
        let mut field = table.fields().get(self.source_index)?;
        let mut ids = vec![field.id];
        for name in &self.field_names {
            let crate::common::schema::LogicalType::Struct { fields } = &field.logical_type else {
                return None;
            };
            field = fields.iter().find(|f| f.name == *name)?;
            ids.push(field.id);
        }
        Some(crate::common::schema::FieldPath(ids))
    }

    pub(in crate::query) fn typed_projection(&self, name: &str) -> vortex::expr::Expression {
        if self.declared_path {
            self.field_names
                .iter()
                .fold(vortex::expr::col(name), |parent, child| {
                    vortex::expr::get_item(child.as_str(), parent)
                })
        } else {
            vortex_typed_expr(name, &self.field_names)
        }
    }

    pub(in crate::query) fn field(&self) -> Field {
        if !self.declared_path && matches!(self.target_type, DataType::Struct(_)) {
            return crate::storage::variant_field(&self.name, true);
        }
        Field::new(&self.name, self.target_type.clone(), true)
    }

    pub(in crate::query) fn variant_path(&self) -> VariantPath<'_> {
        VariantPath::from_iter(
            self.field_names
                .iter()
                .map(|segment| VariantPathElement::field(segment.as_str())),
        )
    }

    /// Before opening a footer, only a complete typed path can be sized
    /// independently of the document. The decoder still checks the layout.
    pub(in crate::query) fn typed_leaf(&self, evidence: Option<&[u8]>) -> bool {
        !self.json_root()
            && (self.declared_path
                || self.stats_path().is_some_and(|path| {
                    path.complete(evidence) || path.narrower_integer(evidence).is_some()
                }))
    }

    pub(super) fn stats_path(&self) -> Option<StatsPath> {
        let key = self.stats_key.clone()?;
        let kind = self.stats_tag?;
        Some(StatsPath::from_parts(key, kind, self.target_type.clone()))
    }
}

/// Virtual typed extractions attached to one query's `KivoTable`.
#[derive(Clone, Debug, Default)]
pub(in crate::query) struct DynamicPlan {
    base_column_count: usize,
    columns: Vec<VirtualDynamicColumn>,
}

impl DynamicPlan {
    pub(in crate::query) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub(in crate::query) fn base_column_count(&self) -> usize {
        self.base_column_count
    }

    pub(in crate::query) fn columns(&self) -> &[VirtualDynamicColumn] {
        &self.columns
    }

    pub(in crate::query) fn find_by_name(&self, name: &str) -> Option<&VirtualDynamicColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub(in crate::query) fn column_at(&self, index: usize) -> Option<&VirtualDynamicColumn> {
        index
            .checked_sub(self.base_column_count)
            .and_then(|offset| self.columns.get(offset))
    }

    pub(in crate::query) fn augmented_schema(&self, base: &SchemaRef) -> SchemaRef {
        if self.columns.is_empty() {
            return base.clone();
        }
        let mut fields = base.fields().to_vec();
        for column in &self.columns {
            fields.push(Arc::new(column.field()));
        }
        Arc::new(Schema::new_with_metadata(fields, base.metadata().clone()))
    }
}

/// File-local extraction strategy for one `VirtualDynamicColumn`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::query) enum ColumnExtraction {
    /// Every non-null value of the path is in `typed_value` with `physical` type,
    /// and `physical` widens losslessly to the SQL target type.
    CompleteShredded { physical: DataType },
    /// Scalar leaf `{value, typed_value}` exists in shredded struct with residual/type variance.
    PartialShredded,
    /// Path is absent from this file's shredded layout: extract from root binary Variant.
    Unshredded,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct ExtractionKey {
    operation: Operation,
    source_index: usize,
    field_names: Vec<String>,
    target_type: DataType,
}

/// Rewrite eligible `try_variant_get(value, '<path>', '<type>')` calls onto virtual
/// typed columns, returning the rewritten plan and its virtual column plan when any
/// extractions were hoisted.
pub(in crate::query) fn rewrite_plan(
    plan: LogicalPlan,
    base_schema: &SchemaRef,
    pool: &Arc<dyn MemoryPool>,
    can_filter: &impl Fn(Expr, &DFSchema, &DynamicPlan) -> bool,
    #[cfg(test)] history: &crate::common::identity::TableHistory,
) -> DataFusionResult<(LogicalPlan, Option<Arc<DynamicPlan>>)> {
    let dynamic_sources = base_schema;
    let mut dynamic_plan =
        collect_plan_extractions(&plan, base_schema, dynamic_sources, can_filter)?;
    for col in &mut dynamic_plan.columns {
        if col.json_root() {
            col.json_pool = Some(JsonPool(
                pool.clone(),
                #[cfg(test)]
                Arc::new(history.clone()),
            ));
        }
    }
    if dynamic_plan.is_empty() {
        return Ok((plan, None));
    }

    let dynamic_plan = Arc::new(dynamic_plan);
    let rewritten = rewrite_node(plan, &dynamic_plan, base_schema)?;
    Ok((rewritten, Some(dynamic_plan)))
}

// Validate filters in the same coordinates used by the rewritten scan.
// No JSON expression can be an input to its own selection.
fn json_projection(
    plan: &LogicalPlan,
    schema: &SchemaRef,
    paths: &DynamicPlan,
    can_filter: &impl Fn(Expr, &DFSchema, &DynamicPlan) -> bool,
) -> DataFusionResult<bool> {
    let mut scans = 0;
    let mut eligible = true;
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        let output = match node {
            LogicalPlan::TableScan(scan)
                if scan.filters.is_empty() && scan.fetch.is_none() && scan.projection.is_none() =>
            {
                scans += 1;
                false
            }
            LogicalPlan::Projection(_) | LogicalPlan::Aggregate(_) => true,
            LogicalPlan::Sort(_) | LogicalPlan::Limit(_) if !found => false,
            LogicalPlan::Filter(filter) if found => {
                let LogicalPlan::TableScan(scan) = filter.input.as_ref() else {
                    eligible = false;
                    return Ok(TreeNodeRecursion::Stop);
                };
                if filter.predicate.exists(|expr| {
                    Ok(expr.is_volatile_node()
                        || matches!(expr, Expr::Case(_))
                        || matches!(expr, Expr::ScalarFunction(f)
                            if f.name() == "variant_get" || dynamic::view_transparent(&f.func)
                                || expr.short_circuits()))
                })? {
                    eligible = false;
                    return Ok(TreeNodeRecursion::Stop);
                }
                let input = DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &paths.augmented_schema(schema),
                )?;
                let predicate = rewrite_expr(filter.predicate.clone(), &input, paths, schema)?;
                eligible &= can_filter(predicate, &input, paths);
                return Ok(TreeNodeRecursion::Continue);
            }
            _ => {
                eligible = false;
                return Ok(TreeNodeRecursion::Stop);
            }
        };
        for expr in node.expressions() {
            expr.apply(|e| {
                match e {
                    Expr::ScalarFunction(f) if dynamic::view_transparent(&f.func) => {
                        eligible &= output && match_extraction(e, schema).is_some();
                        found = true;
                        return Ok(TreeNodeRecursion::Jump);
                    }
                    Expr::Column(c) => {
                        eligible &= !schema
                            .field_with_name(&c.name)
                            .is_ok_and(|f| f.metadata().contains_key("kivodb.variant_encoding"));
                    }
                    Expr::ScalarFunction(_)
                        if output && !e.short_circuits() && !e.is_volatile_node() => {}
                    Expr::AggregateFunction(a)
                        if output
                            && !e.is_volatile_node()
                            && a.params.filter.is_none()
                            && a.params.order_by.is_empty() => {}
                    Expr::Alias(_) | Expr::Literal(..) => {}
                    _ => eligible = false,
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(eligible && found && scans == 1)
}

fn collect_plan_extractions(
    plan: &LogicalPlan,
    base_schema: &SchemaRef,
    dynamic_sources: &SchemaRef,
    can_filter: &impl Fn(Expr, &DFSchema, &DynamicPlan) -> bool,
) -> DataFusionResult<DynamicPlan> {
    let mut existing_names: HashSet<String> = base_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect();
    let mut seen = HashSet::new();
    let mut columns = Vec::new();

    plan.apply_with_subqueries(|node| {
        for expression in node.expressions() {
            expression.apply(|expr| {
                if let Some((source_index, source_column, field_names, target_type, path_text)) =
                    match_extraction(expr, dynamic_sources)
                {
                    let operation = Operation::for_expr(expr);
                    let key = ExtractionKey {
                        operation,
                        source_index,
                        field_names: field_names.clone(),
                        target_type: target_type.clone(),
                    };
                    if seen.insert(key) {
                        let name =
                            allocate_virtual_name(columns.len(), &field_names, &mut existing_names);
                        let declared_path = !base_schema
                            .field(source_index)
                            .metadata()
                            .contains_key("kivodb.variant_encoding");
                        let stats_key = if declared_path || field_names.is_empty() {
                            None
                        } else {
                            statistics::key(field_names.iter().map(String::as_str))
                        };
                        let stats_tag = statistics::tag(&target_type);
                        columns.push(VirtualDynamicColumn {
                            json_pool: None,
                            operation,
                            name,
                            source_column,
                            declared_path,
                            source_index,
                            field_names,
                            target_type,
                            path_text,
                            stats_key,
                            stats_tag,
                        });
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })?;

    let mut paths = DynamicPlan {
        base_column_count: base_schema.fields().len(),
        columns,
    };
    if paths.columns.iter().any(VirtualDynamicColumn::json_root)
        && !json_projection(plan, base_schema, &paths, can_filter)?
    {
        paths.columns.retain(|col| !col.json_root());
    }
    Ok(paths)
}

fn match_extraction(
    expr: &Expr,
    dynamic_sources: &SchemaRef,
) -> Option<(usize, String, Vec<String>, DataType, String)> {
    if let Expr::IsNull(input) = expr
        && let Expr::Column(column) = input.as_ref()
    {
        let index = dynamic_sources.index_of(&column.name).ok()?;
        let field = dynamic_sources.field(index);
        return field
            .metadata()
            .contains_key("kivodb.variant_encoding")
            .then(|| {
                (
                    index,
                    field.name().clone(),
                    Vec::new(),
                    DataType::Boolean,
                    String::new(),
                )
            });
    }
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let Expr::Column(column) = function.args.first()? else {
        return None;
    };
    let source_index = dynamic_sources.index_of(&column.name).ok()?;
    let declared = dynamic_sources.field(source_index);
    let source_column = declared.name().clone();
    if dynamic::view_transparent(&function.func)
        && function.args.len() == 1
        && declared.metadata().contains_key("kivodb.variant_encoding")
    {
        return Some((
            source_index,
            source_column,
            Vec::new(),
            DataType::Utf8,
            String::new(),
        ));
    }
    if function.name() == "get_field"
        && function.args.len() >= 2
        && !declared.metadata().contains_key("kivodb.variant_encoding")
    {
        let mut parent = declared;
        let mut names = Vec::new();
        for expr in &function.args[1..] {
            let Expr::Literal(literal, _) = expr else {
                return None;
            };
            let name = literal.try_as_str().flatten()?;
            // DataFusion 55 can expose child values at null parent rows. Vortex
            // get_item propagates parent validity. Preserve the canonical
            // expression when the two evaluations can differ.
            if parent.is_nullable() {
                return None;
            }
            let DataType::Struct(fields) = parent.data_type() else {
                return None;
            };
            parent = fields.find(name)?.1;
            names.push(name.to_owned());
        }
        return Some((
            source_index,
            source_column,
            names,
            parent.data_type().clone(),
            String::new(),
        ));
    }
    if !declared.metadata().contains_key("kivodb.variant_encoding")
        || !matches!(
            (function.name(), function.args.len()),
            ("try_variant_get", 3) | ("variant_get", 2)
        )
    {
        return None;
    }
    let Expr::Literal(path_literal, _) = &function.args[1] else {
        return None;
    };
    let path_text = path_literal.try_as_str().flatten()?.to_owned();
    let parsed_path = dynamic::parse_path(&path_text).ok()?;
    if parsed_path.is_empty() {
        return None;
    }
    let field_names = parsed_path
        .iter()
        .map(|element| match element {
            VariantPathElement::Field { name } => Some(name.to_string()),
            VariantPathElement::Index { .. } | VariantPathElement::ListElement => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let target_type = match function.args.get(2) {
        Some(Expr::Literal(literal, _)) => {
            dynamic::target_type(literal.try_as_str().flatten()?).ok()?
        }
        None => declared.data_type().clone(),
        _ => return None,
    };
    Some((
        source_index,
        source_column,
        field_names,
        target_type,
        path_text,
    ))
}

fn allocate_virtual_name(
    index: usize,
    field_names: &[String],
    existing: &mut HashSet<String>,
) -> String {
    let leaf = field_names.last().map(String::as_str).unwrap_or("field");
    let sanitized: String = leaf
        .chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() || ch == '_' {
                ch
            } else {
                '_'
            }
        })
        .take(32)
        .collect();
    let suffix = if sanitized.is_empty() {
        "field"
    } else {
        sanitized.as_str()
    };
    let mut candidate = format!("__kivo_dyn_{index}_{suffix}");
    while !existing.insert(candidate.clone()) {
        candidate.push('_');
    }
    candidate
}

fn rewrite_node(
    plan: LogicalPlan,
    dynamic_plan: &DynamicPlan,
    base_schema: &SchemaRef,
) -> DataFusionResult<LogicalPlan> {
    let dynamic_sources = base_schema;

    Ok(plan
        .transform_up_with_subqueries(|node| match node {
            LogicalPlan::TableScan(mut scan) => {
                let source_schema = dynamic_plan.augmented_schema(base_schema);
                let projected_arrow = match &scan.projection {
                    Some(indices) => Arc::new(source_schema.project(indices)?),
                    None => source_schema,
                };
                scan.projected_schema = Arc::new(DFSchema::try_from_qualified_schema(
                    scan.table_name.clone(),
                    &projected_arrow,
                )?);
                Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
            }
            LogicalPlan::SubqueryAlias(alias) => {
                let rebuilt = SubqueryAlias::try_new(alias.input, alias.alias)?;
                Ok(Transformed::yes(LogicalPlan::SubqueryAlias(rebuilt)))
            }
            LogicalPlan::Filter(filter) => {
                // A virtual column makes its conjunct cheap to DataFusion. Moving
                // it ahead of a strict cast can hide errors on rejected rows.
                if filter.predicate.exists(|expr| {
                    Ok(matches!(expr, Expr::ScalarFunction(f)
                        if f.name() == "variant_get" && f.args.len() == 3))
                })? {
                    return Ok(Transformed::no(LogicalPlan::Filter(filter)));
                }
                let input_schema = filter.input.schema().clone();
                let predicate = rewrite_expr(
                    filter.predicate,
                    &input_schema,
                    dynamic_plan,
                    dynamic_sources,
                )?;
                let rebuilt = Filter::try_new(predicate, filter.input)?;
                Ok(Transformed::yes(LogicalPlan::Filter(rebuilt)))
            }
            LogicalPlan::Projection(projection) => {
                let input_schema = projection.input.schema().clone();
                let mut exprs = Vec::with_capacity(projection.expr.len());
                for expr in projection.expr {
                    exprs.push(rewrite_named_expr(
                        expr,
                        &input_schema,
                        dynamic_plan,
                        dynamic_sources,
                    )?);
                }
                let rebuilt = Projection::try_new(exprs, projection.input)?;
                Ok(Transformed::yes(LogicalPlan::Projection(rebuilt)))
            }
            LogicalPlan::Aggregate(aggregate) => {
                let input_schema = aggregate.input.schema().clone();
                let mut group_expr = Vec::with_capacity(aggregate.group_expr.len());
                for expr in aggregate.group_expr {
                    group_expr.push(rewrite_named_expr(
                        expr,
                        &input_schema,
                        dynamic_plan,
                        dynamic_sources,
                    )?);
                }
                let mut aggr_expr = Vec::with_capacity(aggregate.aggr_expr.len());
                for expr in aggregate.aggr_expr {
                    aggr_expr.push(rewrite_named_expr(
                        expr,
                        &input_schema,
                        dynamic_plan,
                        dynamic_sources,
                    )?);
                }
                let rebuilt = Aggregate::try_new(aggregate.input, group_expr, aggr_expr)?;
                Ok(Transformed::yes(LogicalPlan::Aggregate(rebuilt)))
            }
            LogicalPlan::Window(window) => {
                let input_schema = window.input.schema().clone();
                let mut window_expr = Vec::with_capacity(window.window_expr.len());
                for expr in window.window_expr {
                    window_expr.push(rewrite_named_expr(
                        expr,
                        &input_schema,
                        dynamic_plan,
                        dynamic_sources,
                    )?);
                }
                let rebuilt = Window::try_new(window_expr, window.input)?;
                Ok(Transformed::yes(LogicalPlan::Window(rebuilt)))
            }
            LogicalPlan::Sort(mut sort) => {
                let input_schema = sort.input.schema().clone();
                for item in &mut sort.expr {
                    item.expr = rewrite_expr(
                        item.expr.clone(),
                        &input_schema,
                        dynamic_plan,
                        dynamic_sources,
                    )?;
                }
                Ok(Transformed::yes(LogicalPlan::Sort(sort)))
            }
            LogicalPlan::Join(join) => {
                let joined = LogicalPlan::Join(join).recompute_schema()?;
                if let LogicalPlan::Join(mut join) = joined {
                    if let Some(predicate) = join.filter.take() {
                        let schema = join.schema.clone();
                        join.filter = Some(rewrite_expr(
                            predicate,
                            &schema,
                            dynamic_plan,
                            dynamic_sources,
                        )?);
                    }
                    Ok(Transformed::yes(LogicalPlan::Join(join)))
                } else {
                    Ok(Transformed::no(joined))
                }
            }
            other => Ok(Transformed::yes(other.recompute_schema()?)),
        })?
        .data)
}

fn rewrite_named_expr(
    expr: Expr,
    input_schema: &DFSchema,
    dynamic_plan: &DynamicPlan,
    dynamic_sources: &SchemaRef,
) -> DataFusionResult<Expr> {
    if matches!(expr, Expr::Alias(_)) {
        return rewrite_expr(expr, input_schema, dynamic_plan, dynamic_sources);
    }
    let original_name = expr.schema_name().to_string();
    let rewritten = rewrite_expr(expr, input_schema, dynamic_plan, dynamic_sources)?;
    if rewritten.schema_name().to_string() != original_name {
        Ok(rewritten.alias(original_name))
    } else {
        Ok(rewritten)
    }
}

fn rewrite_expr(
    expr: Expr,
    input_schema: &DFSchema,
    dynamic_plan: &DynamicPlan,
    dynamic_sources: &SchemaRef,
) -> DataFusionResult<Expr> {
    Ok(expr
        .transform_up(|node| {
            let Some((source_index, _, field_names, target_type, _)) =
                match_extraction(&node, dynamic_sources)
            else {
                return Ok(Transformed::no(node));
            };
            let input = match &node {
                Expr::ScalarFunction(function) => &function.args[0],
                Expr::IsNull(input) => input.as_ref(),
                _ => return Ok(Transformed::no(node)),
            };
            let Expr::Column(source_col) = input else {
                return Ok(Transformed::no(node));
            };
            let Some(virtual_col) = dynamic_plan.columns.iter().find(|candidate| {
                candidate.operation == Operation::for_expr(&node)
                    && candidate.source_index == source_index
                    && candidate.field_names == field_names
                    && candidate.target_type == target_type
            }) else {
                return Ok(Transformed::no(node));
            };
            let target_col = Column::new(source_col.relation.clone(), virtual_col.name.clone());
            if input_schema.index_of_column(&target_col).is_err() {
                return Ok(Transformed::no(node));
            }
            let projected = Expr::Column(target_col);
            Ok(Transformed::yes(if matches!(node, Expr::IsNull(_)) {
                // Preserve SQL null extension across outer joins.
                projected.is_null()
            } else {
                projected
            }))
        })?
        .data)
}

/// Classify how one Vortex file can materialize `spec` based on its physical
/// shredded schema and ZoneMap path-completeness statistics.
pub(in crate::query) fn classify_for_file(
    spec: &VirtualDynamicColumn,
    physical_dynamic_field: &Field,
    visibility: &FileVisibility,
) -> ColumnExtraction {
    if spec.json_root() {
        return ColumnExtraction::Unshredded;
    }
    if spec.declared_path {
        return ColumnExtraction::CompleteShredded {
            physical: spec.target_type.clone(),
        };
    }
    let Some(leaf_field) = resolve_shredded_leaf(physical_dynamic_field, &spec.field_names) else {
        return ColumnExtraction::Unshredded;
    };
    let DataType::Struct(leaf_parts) = leaf_field.data_type() else {
        return ColumnExtraction::Unshredded;
    };
    let Some((_, typed_field)) = leaf_parts.find("typed_value") else {
        return ColumnExtraction::Unshredded;
    };
    if matches!(typed_field.data_type(), DataType::Struct(_)) {
        return ColumnExtraction::Unshredded;
    }
    let physical = normalize_physical(typed_field.data_type());
    if supports_lossless_direct_cast(&physical, &spec.target_type)
        && let (Some(key), Some(tag)) = (&spec.stats_key, statistics::physical_tag(&physical))
        && path_statistics::bounds(visibility.dynamic.as_deref(), key, tag).is_some()
    {
        return ColumnExtraction::CompleteShredded { physical };
    }
    ColumnExtraction::PartialShredded
}

fn resolve_shredded_leaf<'a>(field: &'a Field, field_names: &[String]) -> Option<&'a Field> {
    let mut current = field;
    for segment in field_names {
        let DataType::Struct(parts) = current.data_type() else {
            return None;
        };
        let (_, typed) = parts.find("typed_value")?;
        let DataType::Struct(children) = typed.data_type() else {
            return None;
        };
        let (_, child) = children.find(segment)?;
        current = child.as_ref();
    }
    Some(current)
}

/// Build the Vortex expression referencing the scalar `typed_value` leaf of a
/// complete-shredded path.
pub(in crate::query) fn vortex_typed_expr(
    physical_col: &str,
    field_names: &[String],
) -> Expression {
    expr::get_item("typed_value", vortex_leaf_expr(physical_col, field_names))
}

/// Build the Vortex expression referencing the `{value, typed_value}` leaf struct
/// of a shredded path.
pub(in crate::query) fn vortex_leaf_expr(physical_col: &str, field_names: &[String]) -> Expression {
    let mut node = expr::col(physical_col);
    for segment in field_names {
        node = expr::get_item(segment.as_str(), expr::get_item("typed_value", node));
    }
    node
}

/// Extract a virtual column from a normalized Variant or declared struct.
pub(in crate::query) fn extract_from_unshredded(
    value: &ArrayRef,
    spec: &VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    if spec.json_root() {
        let pool = spec
            .json_pool
            .as_ref()
            .ok_or_else(|| failure::corrupt("unbound JSON projection"))?;
        #[cfg(test)]
        super::probe::rendered(&pool.1, value.len());
        return super::json::render(value, &pool.0);
    }
    if spec.operation == Operation::RootValidity {
        return Ok(Arc::new(arrow_array::BooleanArray::new(
            arrow_buffer::BooleanBuffer::new_set(value.len()),
            value.nulls().cloned(),
        )));
    }
    if spec.declared_path {
        let mut array = value.clone();
        for name in &spec.field_names {
            let parent = array
                .as_any()
                .downcast_ref::<arrow_array::StructArray>()
                .ok_or_else(|| failure::corrupt("declared struct path"))?;
            let i = parent
                .fields()
                .find(name)
                .ok_or_else(|| failure::corrupt("missing declared child"))?
                .0;
            array = parent.flatten().1.swap_remove(i);
        }
        return Ok(array);
    }

    if matches!(spec.target_type, DataType::Struct(_))
        && let Some(leaf) = spec.field_names.iter().try_fold(value, |node, name| {
            node.as_struct_opt()?
                .column_by_name("typed_value")?
                .as_struct_opt()?
                .column_by_name(name)
        })
    {
        // Both leaf children NULL means missing. An explicit Variant null
        // has a valid binary value. Recover this validity before unshredding.
        return shredding::decode_leaf(value.as_struct().column(0), leaf).map_err(failure::corrupt);
    }
    extract_variant_path(value, spec.variant_path(), &spec.target_type, &spec.name)
}

/// Apply runtime replacements to a clean typed path in selected ordinal order.
pub(in crate::query) fn overlay_virtual(
    updates: &UpdateSegment,
    field: FieldId,
    container: &Container,
    clean: ArrayRef,
    ordinals: impl Iterator<Item = u64>,
    spec: &VirtualDynamicColumn,
) -> Result<(ArrayRef, usize), EngineError> {
    let path = spec.member_path();
    let member = path
        .as_ref()
        .filter(|_| updates.has_members(container, field));
    if member.is_some() && !updates.affects(container, field, member) {
        return Ok((clean, 0));
    }
    overlay_leaf(updates, field, container, clean, ordinals, spec, member)
}

pub(in crate::query) fn overlay_leaf(
    updates: &UpdateSegment,
    field: FieldId,
    container: &Container,
    clean: ArrayRef,
    ordinals: impl Iterator<Item = u64>,
    spec: &VirtualDynamicColumn,
    member: Option<&crate::domain::path::CanonicalPath>,
) -> Result<(ArrayRef, usize), EngineError> {
    let rows = Cell::new(0);
    if let Some(path) = member {
        let output =
            updates.overlay_member(field, container, path, clean, ordinals, &|values| {
                rows.set(values.len());
                extract_member(values, spec)
            })?;
        return Ok((output, rows.get()));
    }
    let output = updates.overlay_with(
        field,
        container,
        clean,
        ordinals,
        Some(&|values| {
            rows.set(rows.get() + values.len());
            extract_from_unshredded(values, spec)
        }),
    )?;
    Ok((output, rows.get()))
}

/// Extract a typed column from a single shredded scalar leaf `{value, typed_value}`
/// using root Variant `metadata`, without touching sibling shredded fields.
///
/// Returns `(array, used_unshred)`. When the batch has no residual `value` entries
/// and `typed_value` supports an exact lossless cast to `spec.target_type` (for
/// example `Int8 -> Int64` or `Decimal128(9, 1) -> Float64` from JSON ingestion),
/// this casts `typed_value` directly without calling `unshred_variant`.
pub(in crate::query) fn extract_from_partial_shredded(
    metadata: &ArrayRef,
    leaf: &ArrayRef,
    spec: &VirtualDynamicColumn,
) -> Result<(ArrayRef, bool), EngineError> {
    if let Some(direct) = try_direct_from_leaf(leaf, &spec.target_type)? {
        return Ok((direct, false));
    }
    let unshredded = shredding::decode_leaf(metadata, leaf).map_err(failure::corrupt)?;
    let array = extract_variant_path(
        &unshredded,
        VariantPath::default(),
        &spec.target_type,
        &spec.name,
    )?;
    Ok((array, true))
}

fn try_direct_from_leaf(
    leaf: &ArrayRef,
    target_type: &DataType,
) -> Result<Option<ArrayRef>, EngineError> {
    let Some(struct_array) = leaf.as_any().downcast_ref::<arrow_array::StructArray>() else {
        return Ok(None);
    };
    let Some(residual) = struct_array.column_by_name("value") else {
        return Ok(None);
    };
    if residual.null_count() != leaf.len() {
        return Ok(None);
    }
    let Some(typed) = struct_array.column_by_name("typed_value") else {
        return Ok(None);
    };
    if !supports_lossless_direct_cast(typed.data_type(), target_type) {
        return Ok(None);
    }
    Ok(Some(widen_typed_array(typed, target_type)?))
}

/// A Set value is already the requested leaf. Cast it at the Variant root,
/// without traversing its original object path a second time.
pub(in crate::query) fn extract_member(
    values: &ArrayRef,
    spec: &VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    if values.data_type() == &DataType::Null {
        return Ok(arrow_array::new_null_array(&spec.target_type, values.len()));
    }
    if !matches!(values.data_type(), DataType::Struct(_))
        && supports_lossless_direct_cast(values.data_type(), &spec.target_type)
    {
        return widen_typed_array(values, &spec.target_type);
    }
    let variant = crate::storage::analytics::member_stream::variant_values(values)?;
    extract_variant_path(
        &variant,
        VariantPath::default(),
        &spec.target_type,
        &spec.name,
    )
}

/// Losslessly widen a complete-shredded physical Arrow array to its SQL target type.
pub(in crate::query) fn widen_typed_array(
    typed: &ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef, EngineError> {
    if typed.data_type() == target_type {
        return validate_decimal_precision(typed.clone(), target_type);
    }
    let cast = arrow_cast::cast_with_options(
        typed,
        target_type,
        &CastOptions {
            safe: true,
            ..Default::default()
        },
    )
    .map_err(|error| EngineError::ComponentFailed {
        component: "Dynamic extraction",
        reason: error.to_string(),
    })?;
    validate_decimal_precision(cast, target_type)
}

fn normalize_physical(physical: &DataType) -> DataType {
    match physical {
        DataType::Utf8View => DataType::Utf8,
        DataType::BinaryView => DataType::Binary,
        other => other.clone(),
    }
}

fn physical_matches_target(physical: &DataType, target: &DataType) -> bool {
    physical == target
        || matches!(
            (physical, target),
            (DataType::Utf8View, DataType::Utf8) | (DataType::BinaryView, DataType::Binary)
        )
}

fn supports_lossless_direct_cast(source: &DataType, target: &DataType) -> bool {
    if physical_matches_target(source, target) {
        return true;
    }
    match (source, target) {
        (DataType::Int8 | DataType::Int16 | DataType::Int32, DataType::Int64) => true,
        (DataType::Int8 | DataType::Int16, DataType::Int32) => true,
        (DataType::Int8, DataType::Int16) => true,
        (
            DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Float32,
            DataType::Float64,
        ) => true,
        (DataType::Decimal128(precision, scale), DataType::Float64)
            if *precision <= 18 && *scale >= 0 =>
        {
            true
        }
        _ => false,
    }
}

pub(in crate::query) fn extract_variant_path(
    variant_array: &ArrayRef,
    path: VariantPath<'_>,
    target_type: &DataType,
    name: &str,
) -> Result<ArrayRef, EngineError> {
    let untyped = matches!(target_type, DataType::Struct(_));
    let target_field = Arc::new(if untyped {
        crate::storage::variant_field(name, true)
    } else {
        Field::new(name, target_type.clone(), true)
    });
    let options = GetOptions::new_with_path(path)
        .with_as_type(Some(target_field))
        .with_cast_options(CastOptions {
            safe: true,
            ..Default::default()
        });
    let output = variant_compute::variant_get(variant_array, options).map_err(|error| {
        EngineError::ComponentFailed {
            component: "Dynamic extraction",
            reason: error.to_string(),
        }
    })?;
    if untyped {
        return super::canonical(&output).map_err(crate::query::error::from_datafusion);
    }
    let output = validate_decimal_precision(output, target_type)?;
    if output.data_type() != target_type {
        return Err(EngineError::ComponentFailed {
            component: "Dynamic extraction",
            reason: format!(
                "Dynamic result type {:?}, expected {:?}",
                output.data_type(),
                target_type
            ),
        });
    }
    Ok(output)
}

fn validate_decimal_precision(
    array: ArrayRef,
    target_type: &DataType,
) -> Result<ArrayRef, EngineError> {
    let DataType::Decimal128(precision, scale) = target_type else {
        return Ok(array);
    };
    let values = array.as_primitive::<Decimal128Type>();
    match values.validate_decimal_precision(*precision) {
        Ok(()) => Ok(array),
        Err(_) => Ok(Arc::new(
            values
                .null_if_overflow_precision(*precision)
                .with_precision_and_scale(*precision, *scale)
                .map_err(|error| EngineError::ComponentFailed {
                    component: "Dynamic extraction",
                    reason: error.to_string(),
                })?,
        )),
    }
}

/// Resolve a virtual column name in a `TableDef` to its `StatsPath` for pruning/filtering.
pub(in crate::query) fn stats_path_for_column(
    dynamic_plan: &DynamicPlan,
    column_name: &str,
    table: &TableDef,
) -> Option<StatsPath> {
    let spec = dynamic_plan.find_by_name(column_name)?;
    table
        .fields()
        .get(spec.source_index)
        .filter(|field| field.name == spec.source_column)?;
    spec.stats_path()
}

#[cfg(test)]
mod tests;
