//! Scan-boundary virtual typed columns for `try_variant_get` over `DYNAMIC` fields.
//!
//! DataFusion requires every batch emitted by a `TableProvider` to share one fixed
//! Arrow schema, whereas Vortex files can each shred a different subset of paths and
//! live Tail batches store unshredded binary Variants. Hoisting total
//! `try_variant_get(value, '<path>', '<type>')` extractions into virtual typed table
//! columns lets complete-shredded Vortex files return native typed arrays directly,
//! avoiding `unshred_variant` re-encoding and repeated binary `variant_get` parsing.
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Decimal128Type;
use arrow_array::{Array, ArrayRef};
use arrow_cast::CastOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{Column, DFSchema, Result as DataFusionResult};
use datafusion::logical_expr::{
    Aggregate, Expr, Filter, LogicalPlan, Projection, SubqueryAlias, Window,
};
use parquet_variant::{VariantPath, VariantPathElement};
use parquet_variant_compute::{self as variant_compute, GetOptions};
use vortex::array::expr::{self, Expression};

use super::dynamic;
use super::path_statistics::{self, Path as StatsPath};
use super::snapshot::FileVisibility;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage::shredding::{self, statistics};

/// One deduplicated `try_variant_get` extraction hoisted to the scan boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) struct VirtualDynamicColumn {
    /// Collision-free column name (`__kivo_dyn_{index}_{leaf_hint}`).
    pub name: String,
    /// Declared `DYNAMIC` source column name on the base table.
    pub source_column: String,
    /// Declaration index of `source_column` in the base table schema.
    pub source_index: usize,
    /// Object field path segments (non-empty, no array indices).
    pub field_names: Vec<String>,
    /// Requested SQL target Arrow type.
    pub target_type: DataType,
    /// Canonical path string as parsed from SQL (e.g. `$.os_ver`).
    pub path_text: String,
    /// Precomputed ZoneMap statistics key, if representable.
    pub stats_key: Option<Vec<u8>>,
    /// Precomputed ZoneMap statistics type tag, if supported.
    pub stats_tag: Option<u8>,
}

impl VirtualDynamicColumn {
    pub(super) fn field(&self) -> Field {
        Field::new(&self.name, self.target_type.clone(), true)
    }

    pub(super) fn variant_path(&self) -> VariantPath<'_> {
        VariantPath::from_iter(
            self.field_names
                .iter()
                .map(|segment| VariantPathElement::field(segment.as_str())),
        )
    }

    pub(super) fn stats_path(&self) -> Option<StatsPath> {
        let key = self.stats_key.clone()?;
        let kind = self.stats_tag?;
        Some(StatsPath::from_parts(key, kind, self.target_type.clone()))
    }
}

/// Virtual typed extractions attached to one query's `KivoTable`.
#[derive(Clone, Debug, Default)]
pub(super) struct DynamicPlan {
    base_column_count: usize,
    columns: Vec<VirtualDynamicColumn>,
}

impl DynamicPlan {
    pub(super) fn is_empty(&self) -> bool {
        self.columns.is_empty()
    }

    pub(super) fn base_column_count(&self) -> usize {
        self.base_column_count
    }

    pub(super) fn columns(&self) -> &[VirtualDynamicColumn] {
        &self.columns
    }

    pub(super) fn find_by_name(&self, name: &str) -> Option<&VirtualDynamicColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub(super) fn column_at(&self, index: usize) -> Option<&VirtualDynamicColumn> {
        index
            .checked_sub(self.base_column_count)
            .and_then(|offset| self.columns.get(offset))
    }

    pub(super) fn augmented_schema(&self, base: &SchemaRef) -> SchemaRef {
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
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum ColumnExtraction {
    /// Complete shredded typed subcolumn exists with exact target type: direct zero-copy read.
    CompleteShredded,
    /// Scalar leaf `{value, typed_value}` exists in shredded struct with residual/type variance.
    PartialShredded,
    /// Path is absent from this file's shredded layout: extract from root binary Variant.
    Unshredded,
}

#[derive(Clone, Eq, Hash, PartialEq)]
struct ExtractionKey {
    source_index: usize,
    field_names: Vec<String>,
    target_type: DataType,
}

/// Rewrite eligible `try_variant_get(value, '<path>', '<type>')` calls onto virtual
/// typed columns, returning the rewritten plan and its virtual column plan when any
/// extractions were hoisted.
pub(super) fn rewrite_plan(
    plan: LogicalPlan,
    base_schema: &SchemaRef,
) -> DataFusionResult<(LogicalPlan, Option<Arc<DynamicPlan>>)> {
    let dynamic_sources: Vec<(usize, String)> = base_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.metadata().contains_key("kivodb.variant_encoding"))
        .map(|(index, field)| (index, field.name().clone()))
        .collect();
    if dynamic_sources.is_empty() {
        return Ok((plan, None));
    }

    let dynamic_plan = collect_plan_extractions(&plan, base_schema, &dynamic_sources)?;
    if dynamic_plan.is_empty() {
        return Ok((plan, None));
    }

    let dynamic_plan = Arc::new(dynamic_plan);
    let rewritten = rewrite_node(plan, &dynamic_plan, base_schema)?;
    Ok((rewritten, Some(dynamic_plan)))
}

fn collect_plan_extractions(
    plan: &LogicalPlan,
    base_schema: &SchemaRef,
    dynamic_sources: &[(usize, String)],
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
                    match_try_variant_get(expr, dynamic_sources)
                {
                    let key = ExtractionKey {
                        source_index,
                        field_names: field_names.clone(),
                        target_type: target_type.clone(),
                    };
                    if seen.insert(key) {
                        let name =
                            allocate_virtual_name(columns.len(), &field_names, &mut existing_names);
                        let stats_key = statistics::key(field_names.iter().map(String::as_str));
                        let stats_tag = statistics::tag(&target_type);
                        columns.push(VirtualDynamicColumn {
                            name,
                            source_column,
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

    Ok(DynamicPlan {
        base_column_count: base_schema.fields().len(),
        columns,
    })
}

fn match_try_variant_get(
    expr: &Expr,
    dynamic_sources: &[(usize, String)],
) -> Option<(usize, String, Vec<String>, DataType, String)> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    if function.name() != "try_variant_get" || function.args.len() != 3 {
        return None;
    }
    let Expr::Column(column) = &function.args[0] else {
        return None;
    };
    let (source_index, source_column) = dynamic_sources
        .iter()
        .find(|(_, name)| name == &column.name)
        .cloned()?;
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
            VariantPathElement::Index { .. } => None,
        })
        .collect::<Option<Vec<_>>>()?;
    let Expr::Literal(type_literal, _) = &function.args[2] else {
        return None;
    };
    let type_text = type_literal.try_as_str().flatten()?;
    let target_type = dynamic::target_type(type_text).ok()?;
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
    let dynamic_sources: Vec<(usize, String)> = base_schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| field.metadata().contains_key("kivodb.variant_encoding"))
        .map(|(index, field)| (index, field.name().clone()))
        .collect();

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
                let input_schema = filter.input.schema().clone();
                let predicate = rewrite_expr(
                    filter.predicate,
                    &input_schema,
                    dynamic_plan,
                    &dynamic_sources,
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
                        &dynamic_sources,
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
                        &dynamic_sources,
                    )?);
                }
                let mut aggr_expr = Vec::with_capacity(aggregate.aggr_expr.len());
                for expr in aggregate.aggr_expr {
                    aggr_expr.push(rewrite_named_expr(
                        expr,
                        &input_schema,
                        dynamic_plan,
                        &dynamic_sources,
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
                        &dynamic_sources,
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
                        &dynamic_sources,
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
                            &dynamic_sources,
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
    dynamic_sources: &[(usize, String)],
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
    dynamic_sources: &[(usize, String)],
) -> DataFusionResult<Expr> {
    Ok(expr
        .transform_up(|node| {
            let Some((source_index, _, field_names, target_type, _)) =
                match_try_variant_get(&node, dynamic_sources)
            else {
                return Ok(Transformed::no(node));
            };
            let Expr::ScalarFunction(ref function) = node else {
                return Ok(Transformed::no(node));
            };
            let Expr::Column(ref source_col) = function.args[0] else {
                return Ok(Transformed::no(node));
            };
            let Some(virtual_col) = dynamic_plan.columns.iter().find(|candidate| {
                candidate.source_index == source_index
                    && candidate.field_names == field_names
                    && candidate.target_type == target_type
            }) else {
                return Ok(Transformed::no(node));
            };
            let target_col = Column::new(source_col.relation.clone(), virtual_col.name.clone());
            if input_schema.index_of_column(&target_col).is_err() {
                return Ok(Transformed::no(node));
            }
            Ok(Transformed::yes(Expr::Column(target_col)))
        })?
        .data)
}

/// Classify how one Vortex file can materialize `spec` based on its physical
/// shredded schema and ZoneMap path-completeness statistics.
pub(super) fn classify_for_file(
    spec: &VirtualDynamicColumn,
    physical_dynamic_field: &Field,
    visibility: &FileVisibility,
) -> ColumnExtraction {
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
    if physical_matches_target(typed_field.data_type(), &spec.target_type)
        && let Some(directory) = visibility
            .directories
            .as_ref()
            .and_then(|dirs| dirs.files.as_ref())
        && let (Some(key), Some(tag)) = (&spec.stats_key, spec.stats_tag)
        && path_statistics::bounds(directory, visibility.file().data().file_id(), key, tag)
            .is_some()
    {
        return ColumnExtraction::CompleteShredded;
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
pub(super) fn vortex_typed_expr(physical_col: &str, field_names: &[String]) -> Expression {
    expr::get_item("typed_value", vortex_leaf_expr(physical_col, field_names))
}

/// Build the Vortex expression referencing the `{value, typed_value}` leaf struct
/// of a shredded path.
pub(super) fn vortex_leaf_expr(physical_col: &str, field_names: &[String]) -> Expression {
    let mut node = expr::col(physical_col);
    for segment in field_names {
        node = expr::get_item(segment.as_str(), expr::get_item("typed_value", node));
    }
    node
}

/// Extract a typed column from an unshredded binary Variant `StructArray`.
pub(super) fn extract_from_unshredded(
    value: &ArrayRef,
    spec: &VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
    extract_variant_path(value, spec.variant_path(), &spec.target_type, &spec.name)
}

/// Extract a typed column from a single shredded scalar leaf `{value, typed_value}`
/// using root Variant `metadata`, without touching sibling shredded fields.
///
/// Returns `(array, used_unshred)`. When the batch has no residual `value` entries
/// and `typed_value` supports an exact lossless cast to `spec.target_type` (for
/// example `Int8 -> Int64` or `Decimal128(9, 1) -> Float64` from JSON ingestion),
/// this casts `typed_value` directly without calling `unshred_variant`.
pub(super) fn extract_from_partial_shredded(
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
    if typed.data_type() == target_type {
        return Ok(Some(validate_decimal_precision(
            typed.clone(),
            target_type,
        )?));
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
    Ok(Some(validate_decimal_precision(cast, target_type)?))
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

fn extract_variant_path(
    variant_array: &ArrayRef,
    path: VariantPath<'_>,
    target_type: &DataType,
    name: &str,
) -> Result<ArrayRef, EngineError> {
    let target_field = Arc::new(Field::new(name, target_type.clone(), true));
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
pub(super) fn stats_path_for_column(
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
