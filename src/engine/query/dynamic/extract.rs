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

use super::statistics::{self as path_statistics, Path as StatsPath};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::dynamic;
use crate::query::snapshot::FileVisibility;
use crate::storage::shredding::{self, statistics};

/// One deduplicated `try_variant_get` extraction hoisted to the scan boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::query) struct VirtualDynamicColumn {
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
    pub declared_path: bool,
    /// Precomputed ZoneMap statistics key, if representable.
    pub stats_key: Option<Vec<u8>>,
    /// Precomputed ZoneMap statistics type tag, if supported.
    pub stats_tag: Option<u8>,
}

impl VirtualDynamicColumn {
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

    pub(in crate::query) fn typed_projection(&self, name: &str) -> vortex::array::expr::Expression {
        if self.declared_path {
            self.field_names
                .iter()
                .fold(vortex::array::expr::col(name), |parent, child| {
                    vortex::array::expr::get_item(child.as_str(), parent)
                })
        } else {
            vortex_typed_expr(name, &self.field_names)
        }
    }

    pub(in crate::query) fn field(&self) -> Field {
        Field::new(&self.name, self.target_type.clone(), true)
    }

    pub(in crate::query) fn variant_path(&self) -> VariantPath<'_> {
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
) -> DataFusionResult<(LogicalPlan, Option<Arc<DynamicPlan>>)> {
    let dynamic_sources = base_schema;
    let dynamic_plan = collect_plan_extractions(&plan, base_schema, dynamic_sources)?;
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
    dynamic_sources: &SchemaRef,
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
                        let declared_path = !base_schema
                            .field(source_index)
                            .metadata()
                            .contains_key("kivodb.variant_encoding");
                        let stats_key = if declared_path {
                            None
                        } else {
                            statistics::key(field_names.iter().map(String::as_str))
                        };
                        let stats_tag = statistics::tag(&target_type);
                        columns.push(VirtualDynamicColumn {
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

    Ok(DynamicPlan {
        base_column_count: base_schema.fields().len(),
        columns,
    })
}

fn match_try_variant_get(
    expr: &Expr,
    dynamic_sources: &SchemaRef,
) -> Option<(usize, String, Vec<String>, DataType, String)> {
    let Expr::ScalarFunction(function) = expr else {
        return None;
    };
    let Expr::Column(column) = function.args.first()? else {
        return None;
    };
    let source_index = dynamic_sources.index_of(&column.name).ok()?;
    let declared = dynamic_sources.field(source_index);
    let source_column = declared.name().clone();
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
        || function.name() != "try_variant_get"
        || function.args.len() != 3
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
pub(in crate::query) fn classify_for_file(
    spec: &VirtualDynamicColumn,
    physical_dynamic_field: &Field,
    visibility: &FileVisibility,
) -> ColumnExtraction {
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
        && let Some(directory) = visibility
            .directories
            .as_ref()
            .and_then(|dirs| dirs.files.as_ref())
        && let (Some(key), Some(tag)) = (&spec.stats_key, statistics::physical_tag(&physical))
        && path_statistics::bounds(directory, visibility.file().data().file_id(), key, tag)
            .is_some()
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

/// Extract a typed column from an unshredded binary Variant `StructArray`.
pub(in crate::query) fn extract_from_unshredded(
    value: &ArrayRef,
    spec: &VirtualDynamicColumn,
) -> Result<ArrayRef, EngineError> {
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

    extract_variant_path(value, spec.variant_path(), &spec.target_type, &spec.name)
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
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, Decimal128Array, Float64Array, Int8Array, Int16Array, Int64Array};
    use arrow_schema::DataType;
    use parquet_variant::{
        Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8, VariantPath,
        VariantPathElement,
    };
    use parquet_variant_compute::VariantArrayBuilder;

    use super::{extract_variant_path, widen_typed_array};

    fn field_path(name: &str) -> VariantPath<'_> {
        VariantPath::from_iter([VariantPathElement::field(name)])
    }

    #[test]
    fn widening_matches_variant_get() {
        // 1. Decimal4 (precision 9) and Decimal8 (precision 18) across scales 0..=3 for 0..=99_999
        //    plus negative, SQL NULL, JSON null, and missing path rows.
        for scale in 0u8..=3 {
            let mut v_builder = VariantArrayBuilder::new(100_005);
            let mut dec4_values: Vec<Option<i128>> = Vec::with_capacity(100_005);
            let mut dec8_values: Vec<Option<i128>> = Vec::with_capacity(100_005);

            // Row 0: SQL NULL root
            v_builder.append_null();
            dec4_values.push(None);
            dec8_values.push(None);

            // Row 1: missing paths
            v_builder.new_object().finish();
            dec4_values.push(None);
            dec8_values.push(None);

            // Row 2: explicit JSON null
            {
                let mut obj = v_builder.new_object();
                obj.insert("d4", Variant::Null);
                obj.insert("d8", Variant::Null);
                obj.finish();
            }
            dec4_values.push(None);
            dec8_values.push(None);

            // Row 3: negative decimal
            {
                let mut obj = v_builder.new_object();
                obj.insert("d4", VariantDecimal4::try_new(-12_345, scale).unwrap());
                obj.insert(
                    "d8",
                    VariantDecimal8::try_new(-98_765_432_109, scale).unwrap(),
                );
                obj.finish();
            }
            dec4_values.push(Some(-12_345));
            dec8_values.push(Some(-98_765_432_109));

            // Rows 4..=100_003: 0..=99_999
            for n in 0i32..=99_999 {
                let mut obj = v_builder.new_object();
                obj.insert("d4", VariantDecimal4::try_new(n, scale).unwrap());
                obj.insert(
                    "d8",
                    VariantDecimal8::try_new(i64::from(n) * 1_000 + 7, scale).unwrap(),
                );
                obj.finish();
                dec4_values.push(Some(i128::from(n)));
                dec8_values.push(Some(i128::from(n) * 1_000 + 7));
            }

            let variant_arr: arrow_array::ArrayRef = Arc::new(v_builder.build().into_inner());

            let d4_phys: arrow_array::ArrayRef = Arc::new(
                Decimal128Array::from(dec4_values)
                    .with_precision_and_scale(9, scale as i8)
                    .unwrap(),
            );
            let d4_widened = widen_typed_array(&d4_phys, &DataType::Float64).unwrap();
            let d4_ref =
                extract_variant_path(&variant_arr, field_path("d4"), &DataType::Float64, "d4")
                    .unwrap();
            let w4 = d4_widened.as_any().downcast_ref::<Float64Array>().unwrap();
            let r4 = d4_ref.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(w4.len(), r4.len());
            for i in 0..w4.len() {
                assert_eq!(w4.is_null(i), r4.is_null(i), "d4 scale={scale} row={i}");
                if !w4.is_null(i) {
                    assert_eq!(
                        w4.value(i).to_bits(),
                        r4.value(i).to_bits(),
                        "d4 bit mismatch scale={scale} row={i}"
                    );
                }
            }

            let d8_phys: arrow_array::ArrayRef = Arc::new(
                Decimal128Array::from(dec8_values)
                    .with_precision_and_scale(18, scale as i8)
                    .unwrap(),
            );
            let d8_widened = widen_typed_array(&d8_phys, &DataType::Float64).unwrap();
            let d8_ref =
                extract_variant_path(&variant_arr, field_path("d8"), &DataType::Float64, "d8")
                    .unwrap();
            let w8 = d8_widened.as_any().downcast_ref::<Float64Array>().unwrap();
            let r8 = d8_ref.as_any().downcast_ref::<Float64Array>().unwrap();
            assert_eq!(w8.len(), r8.len());
            for i in 0..w8.len() {
                assert_eq!(w8.is_null(i), r8.is_null(i), "d8 scale={scale} row={i}");
                if !w8.is_null(i) {
                    assert_eq!(
                        w8.value(i).to_bits(),
                        r8.value(i).to_bits(),
                        "d8 bit mismatch scale={scale} row={i}"
                    );
                }
            }
        }

        // 2. Int8 and Int16 boundary values, SQL NULL, JSON null, missing path -> Int64 & Float64.
        let i8_cases = [i8::MIN, -1, 0, 1, i8::MAX];
        let i16_cases = [i16::MIN, -1, 0, 1, i16::MAX];
        let mut v_builder = VariantArrayBuilder::new(8);
        let mut i8_vals = vec![None, None, None];
        let mut i16_vals = vec![None, None, None];
        v_builder.append_null();
        v_builder.new_object().finish();
        {
            let mut obj = v_builder.new_object();
            obj.insert("b", Variant::Null);
            obj.insert("s", Variant::Null);
            obj.finish();
        }
        for (&b, &s) in i8_cases.iter().zip(&i16_cases) {
            let mut obj = v_builder.new_object();
            obj.insert("b", b);
            obj.insert("s", s);
            obj.finish();
            i8_vals.push(Some(b));
            i16_vals.push(Some(s));
        }
        let variant_arr: arrow_array::ArrayRef = Arc::new(v_builder.build().into_inner());
        let i8_phys: arrow_array::ArrayRef = Arc::new(Int8Array::from(i8_vals));
        let i16_phys: arrow_array::ArrayRef = Arc::new(Int16Array::from(i16_vals));

        for (name, phys) in [("b", i8_phys), ("s", i16_phys)] {
            let w_i64 = widen_typed_array(&phys, &DataType::Int64).unwrap();
            let r_i64 =
                extract_variant_path(&variant_arr, field_path(name), &DataType::Int64, name)
                    .unwrap();
            assert_eq!(
                w_i64.as_any().downcast_ref::<Int64Array>().unwrap(),
                r_i64.as_any().downcast_ref::<Int64Array>().unwrap(),
                "{name} -> Int64"
            );

            let w_f64 = widen_typed_array(&phys, &DataType::Float64).unwrap();
            let r_f64 =
                extract_variant_path(&variant_arr, field_path(name), &DataType::Float64, name)
                    .unwrap();
            let wf = w_f64.as_any().downcast_ref::<Float64Array>().unwrap();
            let rf = r_f64.as_any().downcast_ref::<Float64Array>().unwrap();
            for i in 0..wf.len() {
                assert_eq!(wf.is_null(i), rf.is_null(i));
                if !wf.is_null(i) {
                    assert_eq!(wf.value(i).to_bits(), rf.value(i).to_bits());
                }
            }
        }
    }
}
