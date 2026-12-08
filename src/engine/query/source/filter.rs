//! Safe Tail range pruning and two-phase filter-before-project planning.
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{
    BinaryExpr, Column, InListExpr, IsNotNullExpr, IsNullExpr, LikeExpr, Literal, NotExpr,
};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr, utils};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::dynamic::extract::{DynamicPlan, VirtualDynamicColumn};
use crate::query::source::conform;
use crate::storage::runs::{BoundValue, ColumnBounds, TailBounds};

/// Range comparison against cached `RawRecord` scalar column bounds.
#[derive(Clone, Copy, Debug)]
struct BoundCheck {
    column: usize,
    op: BoundOp,
    value: BoundValue,
}

#[derive(Clone, Copy, Debug)]
enum BoundOp {
    Eq,
    Lt,
    LtEq,
    Gt,
    GtEq,
}

/// Outcome of running a filter stage over a chunk.
pub(in crate::query) enum RowSelectionOutcome {
    Empty,
    All,
    Selected(Vec<u64>),
}

/// Outcome of Stage 2 (virtual Dynamic filter), carrying extracted filter columns for Stage 3 reuse.
pub(in crate::query) struct VirtualStageOutcome {
    pub final_rows: RowSelectionOutcome,
    pub stage2_relative: Option<Vec<u64>>,
    pub extracted: HashMap<String, ArrayRef>,
}

/// One compiled filter stage bound to a compact schema of only its required columns.
#[derive(Clone)]
struct FilterStage {
    schema: SchemaRef,
    view: Option<(SchemaRef, Arc<dyn PhysicalExpr>)>,
    real_cols: Vec<usize>,
    virtual_specs: Vec<VirtualDynamicColumn>,
    expr: Arc<dyn PhysicalExpr>,
}

impl FilterStage {
    /// Evaluate the stage predicate and return surviving row offsets (`NULL` is false).
    fn surviving_rows(&self, columns: Vec<ArrayRef>) -> Result<Vec<u64>, EngineError> {
        let views = columns.iter().any(|a| a.data_type() == &DataType::Utf8View);
        let (batch, expr) = if views && let Some((schema, expr)) = &self.view {
            (conform::conform(columns, schema)?, expr)
        } else {
            let canonical = columns
                .into_iter()
                .map(|a| {
                    if a.data_type() == &DataType::Utf8View {
                        arrow_cast::cast(&a, &DataType::Utf8).map_err(failure::corrupt)
                    } else {
                        Ok(a)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            (conform::conform(canonical, &self.schema)?, &self.expr)
        };
        Ok(predicate_mask(expr, &batch)?
            .set_indices()
            .map(|i| i as u64)
            .collect())
    }
}

/// Conservative Tail pruning and two-phase filter plan.
///
/// DataFusion retains the full residual filter above `ScanExec` (`Inexact`), so
/// ignoring any unsupported or fallible expression preserves exact SQL semantics.
#[derive(Clone, Default)]
pub(in crate::query) struct ScanFilter {
    bounds: Vec<BoundCheck>,
    pub(in crate::query) prefer_pushed: bool,
    real_stage: Option<FilterStage>,
    virtual_stage: Option<FilterStage>,
}

impl ScanFilter {
    pub(in crate::query) fn new(
        predicate: Option<&Arc<dyn PhysicalExpr>>,
        effective: &SchemaRef,
        real_column_count: usize,
        dynamic_plan: Option<&DynamicPlan>,
    ) -> Self {
        let Some(predicate) = predicate else {
            return Self::default();
        };
        if has_strict_variant_get(predicate) {
            return Self {
                prefer_pushed: true,
                ..Self::default()
            };
        }
        let mut real_conjuncts = Vec::new();
        let mut virtual_conjuncts = Vec::new();
        let mut bounds = Vec::new();
        let mut prefer_pushed = false;

        for conjunct in utils::split_conjunction(predicate) {
            if conjunct.data_type(effective).ok() != Some(DataType::Boolean) {
                continue;
            }
            if !is_safe_tail_expr(conjunct, effective) {
                prefer_pushed = true;
                continue;
            }
            let refs = referenced_columns(conjunct);
            if refs.is_empty() {
                continue;
            }
            let touches_virtual = refs.iter().any(|&index| index >= real_column_count);
            if touches_virtual {
                let all_known = refs.iter().all(|&index| {
                    index < real_column_count
                        || dynamic_plan.is_some_and(|plan| {
                            plan.find_by_name(effective.field(index).name()).is_some()
                        })
                });
                if all_known {
                    virtual_conjuncts.push(conjunct.clone());
                }
            } else {
                if let Some(check) = extract_bound_check(conjunct, real_column_count) {
                    bounds.push(check);
                }
                real_conjuncts.push(conjunct.clone());
            }
        }

        let real_stage = build_stage(&real_conjuncts, effective, real_column_count, None);
        let virtual_stage = build_stage(
            &virtual_conjuncts,
            effective,
            real_column_count,
            dynamic_plan,
        );
        Self {
            bounds,
            prefer_pushed,
            real_stage,
            virtual_stage,
        }
    }

    pub(in crate::query) fn base_mask(
        &self,
        mut keep: BooleanBuffer,
        mut real: impl FnMut(usize) -> Option<ArrayRef>,
        mut virtual_column: impl FnMut(&VirtualDynamicColumn) -> Option<ArrayRef>,
    ) -> Result<BooleanBuffer, EngineError> {
        for stage in [&self.real_stage, &self.virtual_stage]
            .into_iter()
            .flatten()
        {
            if keep.count_set_bits() == 0 {
                break;
            }
            let columns = stage
                .real_cols
                .iter()
                .copied()
                .map(&mut real)
                .chain(stage.virtual_specs.iter().map(&mut virtual_column))
                .collect::<Option<Vec<_>>>();
            {
                let columns =
                    columns.ok_or_else(|| failure::corrupt("missing base filter input"))?;
                let (schema, expr) = if columns.iter().any(|a| a.data_type() == &DataType::Utf8View)
                {
                    let view = stage
                        .view
                        .as_ref()
                        .ok_or_else(|| failure::corrupt("unbound view predicate"))?;
                    (&view.0, &view.1)
                } else {
                    (&stage.schema, &stage.expr)
                };
                let batch =
                    RecordBatch::try_new(schema.clone(), columns).map_err(failure::corrupt)?;
                keep = &keep & &predicate_mask(expr, &batch)?;
            }
        }
        Ok(keep)
    }

    /// Every compiled input is required; a partial input set cannot evaluate
    /// this filter and must use the ordinary scan before electing cache fills.
    pub(super) fn inputs(&self) -> Vec<crate::query::access::ProjectionSlot> {
        use crate::query::access::ProjectionSlot;
        let mut inputs = Vec::new();
        for stage in [&self.real_stage, &self.virtual_stage]
            .into_iter()
            .flatten()
        {
            inputs.extend(stage.real_cols.iter().copied().map(ProjectionSlot::Real));
            inputs.extend(
                stage
                    .virtual_specs
                    .iter()
                    .cloned()
                    .map(ProjectionSlot::Virtual),
            );
        }
        inputs
    }

    pub(in crate::query) fn has_bound_checks(&self) -> bool {
        !self.bounds.is_empty()
    }

    pub(in crate::query) fn has_row_filter(&self) -> bool {
        self.real_stage.is_some() || self.virtual_stage.is_some()
    }

    /// Return `false` only when cached `RawRecord` bounds prove no row can match.
    pub(in crate::query) fn may_match_bounds(&self, bounds: &TailBounds) -> bool {
        for check in &self.bounds {
            let Some(Some(column)) = bounds.columns.get(check.column) else {
                continue;
            };
            if !column_may_match(*column, check.op, check.value) {
                return false;
            }
        }
        true
    }

    /// Stage 1: evaluate real-column predicates before touching Dynamic `value`.
    pub(in crate::query) fn eval_real_stage(
        &self,
        total_rows: usize,
        mut load_column: impl FnMut(usize) -> Result<ArrayRef, EngineError>,
    ) -> Result<RowSelectionOutcome, EngineError> {
        let Some(stage) = &self.real_stage else {
            return Ok(RowSelectionOutcome::All);
        };
        let mut columns = Vec::with_capacity(stage.real_cols.len());
        for &col_idx in &stage.real_cols {
            columns.push(load_column(col_idx)?);
        }
        let surviving = stage.surviving_rows(columns)?;
        if surviving.is_empty() {
            Ok(RowSelectionOutcome::Empty)
        } else if surviving.len() == total_rows {
            Ok(RowSelectionOutcome::All)
        } else {
            Ok(RowSelectionOutcome::Selected(surviving))
        }
    }

    /// Stage 2: evaluate filter-referenced virtual Dynamic columns on Stage-1 survivors only.
    pub(in crate::query) fn eval_virtual_stage(
        &self,
        stage1: Option<Vec<u64>>,
        total_rows: usize,
        mut load_real: impl FnMut(usize) -> Result<ArrayRef, EngineError>,
        mut extract_virtual: impl FnMut(&VirtualDynamicColumn) -> Result<ArrayRef, EngineError>,
    ) -> Result<VirtualStageOutcome, EngineError> {
        let Some(stage) = &self.virtual_stage else {
            let final_rows = match stage1 {
                Some(rows) => RowSelectionOutcome::Selected(rows),
                None => RowSelectionOutcome::All,
            };
            return Ok(VirtualStageOutcome {
                final_rows,
                stage2_relative: None,
                extracted: HashMap::new(),
            });
        };
        let mut columns = Vec::with_capacity(stage.real_cols.len() + stage.virtual_specs.len());
        for &col_idx in &stage.real_cols {
            columns.push(load_real(col_idx)?);
        }
        let mut extracted = HashMap::with_capacity(stage.virtual_specs.len());
        for spec in &stage.virtual_specs {
            let array = extract_virtual(spec)?;
            extracted.insert(spec.name.clone(), array.clone());
            columns.push(array);
        }
        let relative = stage.surviving_rows(columns)?;
        if relative.is_empty() {
            return Ok(VirtualStageOutcome {
                final_rows: RowSelectionOutcome::Empty,
                stage2_relative: None,
                extracted,
            });
        }
        let stage1_len = stage1.as_ref().map_or(total_rows, Vec::len);
        if relative.len() == stage1_len {
            let final_rows = match stage1 {
                Some(rows) => RowSelectionOutcome::Selected(rows),
                None => RowSelectionOutcome::All,
            };
            Ok(VirtualStageOutcome {
                final_rows,
                stage2_relative: None,
                extracted,
            })
        } else {
            let mapped = match &stage1 {
                Some(rows) => relative.iter().map(|&pos| rows[pos as usize]).collect(),
                None => relative.clone(),
            };
            Ok(VirtualStageOutcome {
                final_rows: RowSelectionOutcome::Selected(mapped),
                stage2_relative: Some(relative),
                extracted,
            })
        }
    }
}

fn has_strict_variant_get(predicate: &Arc<dyn PhysicalExpr>) -> bool {
    let mut strict = false;
    let _ = predicate.apply(|node| {
        if let Some(fun) = node.downcast_ref::<ScalarFunctionExpr>()
            && fun.name() == "variant_get"
            && fun.args().len() == 3
        {
            strict = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    });
    strict
}

fn is_safe_tail_expr(expr: &Arc<dyn PhysicalExpr>, schema: &SchemaRef) -> bool {
    if let Some(column) = expr.downcast_ref::<Column>() {
        return schema
            .fields()
            .get(column.index())
            .is_some_and(|field| field.name() == column.name());
    }
    if expr.downcast_ref::<Literal>().is_some() {
        return true;
    }
    if let Some(binary) = expr.downcast_ref::<BinaryExpr>() {
        let supported = matches!(
            binary.op(),
            Operator::And
                | Operator::Or
                | Operator::Eq
                | Operator::NotEq
                | Operator::Lt
                | Operator::LtEq
                | Operator::Gt
                | Operator::GtEq
        );
        return supported
            && is_safe_tail_expr(binary.left(), schema)
            && is_safe_tail_expr(binary.right(), schema);
    }
    if let Some(in_list) = expr.downcast_ref::<InListExpr>() {
        return is_safe_tail_expr(in_list.expr(), schema)
            && in_list
                .list()
                .iter()
                .all(|item| is_safe_tail_expr(item, schema));
    }
    if let Some(like) = expr.downcast_ref::<LikeExpr>() {
        return is_safe_tail_expr(like.expr(), schema) && is_safe_tail_expr(like.pattern(), schema);
    }
    if let Some(not) = expr.downcast_ref::<NotExpr>() {
        return is_safe_tail_expr(not.arg(), schema);
    }
    if let Some(is_null) = expr.downcast_ref::<IsNullExpr>() {
        return is_safe_tail_expr(is_null.arg(), schema);
    }
    if let Some(is_not_null) = expr.downcast_ref::<IsNotNullExpr>() {
        return is_safe_tail_expr(is_not_null.arg(), schema);
    }
    false
}

fn referenced_columns(expr: &Arc<dyn PhysicalExpr>) -> BTreeSet<usize> {
    let mut columns = BTreeSet::new();
    let _ = expr.apply(|node| {
        if let Some(column) = node.downcast_ref::<Column>() {
            columns.insert(column.index());
        }
        Ok(TreeNodeRecursion::Continue)
    });
    columns
}

fn build_stage(
    conjuncts: &[Arc<dyn PhysicalExpr>],
    effective: &SchemaRef,
    real_column_count: usize,
    dynamic_plan: Option<&DynamicPlan>,
) -> Option<FilterStage> {
    if conjuncts.is_empty() {
        return None;
    }
    let mut real_set = BTreeSet::new();
    let mut virtual_set = BTreeSet::new();
    for conjunct in conjuncts {
        for index in referenced_columns(conjunct) {
            if index < real_column_count {
                real_set.insert(index);
            } else {
                virtual_set.insert(index);
            }
        }
    }
    let real_cols: Vec<usize> = real_set.into_iter().collect();
    let virtual_indices: Vec<usize> = virtual_set.into_iter().collect();
    let mut virtual_specs = Vec::with_capacity(virtual_indices.len());
    for &index in &virtual_indices {
        let spec = dynamic_plan?.find_by_name(effective.field(index).name())?;
        virtual_specs.push(spec.clone());
    }

    let mut fields: Vec<Arc<Field>> = Vec::with_capacity(real_cols.len() + virtual_indices.len());
    for &index in &real_cols {
        fields.push(effective.fields()[index].clone());
    }
    for &index in &virtual_indices {
        fields.push(effective.fields()[index].clone());
    }
    let schema = Arc::new(Schema::new_with_metadata(
        fields,
        effective.metadata().clone(),
    ));

    let remap_index = |orig: usize| -> Option<usize> {
        if orig < real_column_count {
            real_cols.binary_search(&orig).ok()
        } else {
            virtual_indices
                .binary_search(&orig)
                .ok()
                .map(|pos| real_cols.len() + pos)
        }
    };

    let mut rewritten = Vec::with_capacity(conjuncts.len());
    for conjunct in conjuncts {
        let expr = conjunct
            .clone()
            .transform_up(|node| {
                let Some(column) = node.downcast_ref::<Column>() else {
                    return Ok(Transformed::no(node));
                };
                let target = remap_index(column.index()).expect("referenced column remapped");
                Ok(Transformed::yes(
                    Arc::new(Column::new(column.name(), target)) as Arc<dyn PhysicalExpr>,
                ))
            })
            .ok()?
            .data;
        rewritten.push(expr);
    }

    let combined = rewritten
        .into_iter()
        .reduce(|left, right| Arc::new(BinaryExpr::new(left, Operator::And, right)))?;

    let view = view_predicate(&schema, &combined);
    Some(FilterStage {
        view,
        schema,
        real_cols,
        virtual_specs,
        expr: combined,
    })
}

/// Bind the same safe predicate to the private string representation. A static
/// IN set owns a type-specific hash table and must be rebuilt with view literals.
fn view_predicate(
    schema: &SchemaRef,
    expr: &Arc<dyn PhysicalExpr>,
) -> Option<(SchemaRef, Arc<dyn PhysicalExpr>)> {
    if !schema
        .fields()
        .iter()
        .any(|f| f.data_type() == &DataType::Utf8)
    {
        return schema
            .fields()
            .iter()
            .any(|f| f.data_type() == &DataType::Utf8View)
            .then(|| (schema.clone(), expr.clone()));
    }
    let schema = Arc::new(Schema::new(
        schema
            .fields()
            .iter()
            .map(|f| {
                if f.data_type() == &DataType::Utf8 {
                    Arc::new(f.as_ref().clone().with_data_type(DataType::Utf8View))
                } else {
                    f.clone()
                }
            })
            .collect::<Vec<_>>(),
    ));
    let predicate = expr
        .clone()
        .transform_up(|node| {
            if let Some(lit) = node.downcast_ref::<Literal>()
                && let ScalarValue::Utf8(text) = lit.value()
            {
                return Ok(Transformed::yes(
                    Arc::new(Literal::new(ScalarValue::Utf8View(text.clone())))
                        as Arc<dyn PhysicalExpr>,
                ));
            }
            if let Some(list) = node.downcast_ref::<InListExpr>() {
                let bound = InListExpr::try_new(
                    list.expr().clone(),
                    list.list().to_vec(),
                    list.negated(),
                    &schema,
                )?;
                return Ok(Transformed::yes(Arc::new(bound) as Arc<dyn PhysicalExpr>));
            }
            Ok(Transformed::no(node))
        })
        .ok()?
        .data;
    Some((schema, predicate))
}

fn extract_bound_check(
    expr: &Arc<dyn PhysicalExpr>,
    real_column_count: usize,
) -> Option<BoundCheck> {
    let binary = expr.downcast_ref::<BinaryExpr>()?;
    let (column, op, literal) = if let (Some(col), Some(lit)) = (
        binary.left().downcast_ref::<Column>(),
        binary.right().downcast_ref::<Literal>(),
    ) {
        (col.index(), bound_op(*binary.op())?, lit.value())
    } else if let (Some(lit), Some(col)) = (
        binary.left().downcast_ref::<Literal>(),
        binary.right().downcast_ref::<Column>(),
    ) {
        (
            col.index(),
            flip_bound_op(bound_op(*binary.op())?),
            lit.value(),
        )
    } else {
        return None;
    };
    if column >= real_column_count {
        return None;
    }
    let value = scalar_to_bound(literal)?;
    Some(BoundCheck { column, op, value })
}

fn bound_op(op: Operator) -> Option<BoundOp> {
    match op {
        Operator::Eq => Some(BoundOp::Eq),
        Operator::Lt => Some(BoundOp::Lt),
        Operator::LtEq => Some(BoundOp::LtEq),
        Operator::Gt => Some(BoundOp::Gt),
        Operator::GtEq => Some(BoundOp::GtEq),
        _ => None,
    }
}

fn flip_bound_op(op: BoundOp) -> BoundOp {
    match op {
        BoundOp::Eq => BoundOp::Eq,
        BoundOp::Lt => BoundOp::Gt,
        BoundOp::LtEq => BoundOp::GtEq,
        BoundOp::Gt => BoundOp::Lt,
        BoundOp::GtEq => BoundOp::LtEq,
    }
}

fn scalar_to_bound(value: &ScalarValue) -> Option<BoundValue> {
    match value {
        ScalarValue::Int32(Some(v)) => Some(BoundValue::Int32(*v)),
        ScalarValue::Int64(Some(v)) => Some(BoundValue::Int64(*v)),
        ScalarValue::UInt64(Some(v)) => Some(BoundValue::UInt64(*v)),
        ScalarValue::TimestampMicrosecond(Some(v), Some(zone)) if zone.as_ref() == "UTC" => {
            Some(BoundValue::TimestampMicros(*v))
        }
        _ => None,
    }
}

fn column_may_match(bounds: ColumnBounds, op: BoundOp, value: BoundValue) -> bool {
    let (Some(min), Some(max)) = (bounds.min, bounds.max) else {
        // All-NULL column cannot satisfy any SQL comparison (`=`, `<`, `<=`, `>`, `>=`).
        return false;
    };
    match (min, max, value) {
        (BoundValue::Int32(min), BoundValue::Int32(max), BoundValue::Int32(target)) => {
            range_may_match(min, max, op, target)
        }
        (BoundValue::Int64(min), BoundValue::Int64(max), BoundValue::Int64(target)) => {
            range_may_match(min, max, op, target)
        }
        (BoundValue::UInt64(min), BoundValue::UInt64(max), BoundValue::UInt64(target)) => {
            range_may_match(min, max, op, target)
        }
        (
            BoundValue::TimestampMicros(min),
            BoundValue::TimestampMicros(max),
            BoundValue::TimestampMicros(target),
        ) => range_may_match(min, max, op, target),
        _ => true,
    }
}

fn range_may_match<T: Ord>(min: T, max: T, op: BoundOp, target: T) -> bool {
    match op {
        BoundOp::Eq => min <= target && target <= max,
        BoundOp::Lt => min < target,
        BoundOp::LtEq => min <= target,
        BoundOp::Gt => max > target,
        BoundOp::GtEq => max >= target,
    }
}

fn predicate_mask(
    expr: &Arc<dyn PhysicalExpr>,
    batch: &RecordBatch,
) -> Result<BooleanBuffer, EngineError> {
    let value = expr
        .evaluate(batch)
        .and_then(|value| value.into_array(batch.num_rows()))
        .map_err(crate::query::error::from_datafusion)?;
    let array = value
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| failure::corrupt("expected Boolean predicate"))?;
    Ok(match array.nulls() {
        Some(nulls) => array.values() & nulls.inner(),
        None => array.values().clone(),
    })
}

#[cfg(test)]
mod tests {
    use arrow_array::{StringArray, StringViewArray};

    use super::*;

    #[test]
    fn missing_compiled_predicate_input_is_an_error() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int32, true)]));
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Gt,
            Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
        ));
        let filter = ScanFilter::new(Some(&predicate), &schema, 1, None);
        assert_eq!(filter.inputs().len(), 1);
        assert!(
            filter
                .base_mask(BooleanBuffer::new_set(3), |_| None, |_| None)
                .is_err()
        );
    }

    #[test]
    fn already_view_predicates_filter_base_and_tail_rows() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "text",
            DataType::Utf8View,
            true,
        )]));
        let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("text", 0));
        let literal = |text: &str| -> Arc<dyn PhysicalExpr> {
            Arc::new(Literal::new(ScalarValue::Utf8View(Some(text.into()))))
        };
        let predicates: Vec<(Arc<dyn PhysicalExpr>, Vec<u64>)> = vec![
            (
                Arc::new(BinaryExpr::new(
                    column.clone(),
                    Operator::Eq,
                    literal("fault-1α"),
                )),
                vec![0],
            ),
            (
                Arc::new(
                    InListExpr::try_new(
                        column.clone(),
                        vec![literal("fault-1α"), literal("ok")],
                        false,
                        &schema,
                    )
                    .unwrap(),
                ),
                vec![0, 2],
            ),
            (
                Arc::new(LikeExpr::new(false, false, column, literal("fault-1%"))),
                vec![0, 3],
            ),
        ];
        let values = vec![
            Some("fault-1α"),
            Some("fault-2β"),
            Some("ok"),
            Some("fault-1γ"),
            None,
        ];
        let sealed: ArrayRef = Arc::new(StringViewArray::from(values.clone()));
        let raw: ArrayRef = Arc::new(StringArray::from(values));
        for (predicate, expected) in predicates {
            let filter = ScanFilter::new(Some(&predicate), &schema, 1, None);
            assert!(filter.has_row_filter());
            assert!(!filter.prefer_pushed);
            let mask = filter
                .base_mask(
                    BooleanBuffer::new_set(sealed.len()),
                    |_| Some(sealed.clone()),
                    |_| None,
                )
                .unwrap();
            assert_eq!(
                mask.set_indices().map(|i| i as u64).collect::<Vec<_>>(),
                expected
            );
            assert!(mask.count_set_bits() < sealed.len());
            let stage = filter.real_stage.as_ref().unwrap();
            let (view_schema, view_expr) = stage
                .view
                .as_ref()
                .expect("already-view predicates retain the view route");
            assert!(Arc::ptr_eq(view_schema, &stage.schema));
            assert!(Arc::ptr_eq(view_expr, &stage.expr));
            let batch = conform::conform(vec![sealed.clone()], view_schema).unwrap();
            assert!(
                Arc::ptr_eq(batch.column(0), &sealed),
                "sealed views need no cast"
            );
            for input in [sealed.clone(), raw.clone()] {
                let RowSelectionOutcome::Selected(rows) = filter
                    .eval_real_stage(input.len(), |_| Ok(input.clone()))
                    .unwrap()
                else {
                    panic!("predicate must remove non-matching and NULL rows");
                };
                assert_eq!(rows, expected);
            }
        }
    }
}
