//! Bind declared field paths to resident file statistics. Virtual columns
//! exist only while DataFusion derives the conservative pruning predicate.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat;
use datafusion::common::Column as LogicalColumn;
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::scalar::ScalarValue;

use crate::common::schema::{FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::format::zonemap::{self, Statistic};
use crate::query::error;
use crate::storage::analytics::FileState;
use crate::storage::relation;

/// Column names belong to the pruning schema, including virtual Struct fields.
pub(super) struct PruningColumns {
    pub(super) schema: SchemaRef,
    paths: HashMap<String, (FieldPath, DataType)>,
}

/// One container per file, in Snapshot::files() order. Physical statistics
/// cover visible rows even after deletions, so their bounds remain conservative.
pub(super) struct ZonemapStatistics<'a> {
    pub(super) snapshot: &'a zonemap::Snapshot,
    pub(super) files: &'a [FileState],
    pub(super) columns: &'a PruningColumns,
}

impl ZonemapStatistics<'_> {
    fn values(&self, column: &LogicalColumn, kind: Statistic) -> Option<ArrayRef> {
        let (path, declared) = self.columns.paths.get(&column.name)?;
        let expected = match kind {
            Statistic::Min | Statistic::Max => declared,
            Statistic::Nulls => &DataType::UInt64,
        };
        let name = zonemap::statistic_name(kind, path);
        let arrays: Option<Vec<&dyn Array>> = self
            .snapshot
            .directory
            .shards
            .iter()
            .map(|stored| {
                let array = stored.shard.batch().column_by_name(&name)?;
                (array.data_type() == expected).then_some(array.as_ref())
            })
            .collect();
        // Concatenation failure means this optional statistic cannot prove
        // exclusion. It does not alter the selected file list.
        concat::concat(&arrays?).ok()
    }
}

impl PruningStatistics for ZonemapStatistics<'_> {
    fn min_values(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Min)
    }

    fn max_values(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Max)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Nulls)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        Some(Arc::new(UInt64Array::from_iter_values(
            self.files.iter().map(|file| file.data().row_count()),
        )))
    }

    fn contained(
        &self,
        _column: &LogicalColumn,
        _values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        None
    }
}

pub(super) fn rewrite(
    predicate: Arc<dyn PhysicalExpr>,
    table: &TableDef,
    schema: &SchemaRef,
) -> Result<(Arc<dyn PhysicalExpr>, PruningColumns), EngineError> {
    let mut fields = schema.fields().to_vec();
    let mut paths: HashMap<String, (FieldPath, DataType)> = table
        .fields()
        .iter()
        .map(|field| {
            (
                field.name.clone(),
                (
                    FieldPath(vec![field.id]),
                    relation::arrow_type(&field.logical_type),
                ),
            )
        })
        .collect();
    let rewritten = predicate
        .transform_up(|expression| {
            let Some(function) = expression.downcast_ref::<ScalarFunctionExpr>() else {
                return Ok(Transformed::no(expression));
            };
            if function.name() != "get_field" || function.args().len() != 2 {
                return Ok(Transformed::no(expression));
            }
            let Some(column) = function.args()[0].downcast_ref::<Column>() else {
                return Ok(Transformed::no(expression));
            };
            let Some(literal) = function.args()[1].downcast_ref::<Literal>() else {
                return Ok(Transformed::no(expression));
            };
            let ScalarValue::Utf8(Some(name)) = literal.value() else {
                return Ok(Transformed::no(expression));
            };
            let Some((parent, _)) = paths.get(column.name()) else {
                return Ok(Transformed::no(expression));
            };
            let Ok((declared, _)) = table.resolve(parent) else {
                return Ok(Transformed::no(expression));
            };
            let LogicalType::Struct { fields: children } = &declared.logical_type else {
                return Ok(Transformed::no(expression));
            };
            let Some(child) = children.iter().find(|child| child.name == *name) else {
                return Ok(Transformed::no(expression));
            };
            let mut path = parent.clone();
            path.0.push(child.id);
            let suffix = path
                .0
                .iter()
                .map(u64::to_string)
                .collect::<Vec<_>>()
                .join("_");
            let virtual_name = format!("__kivo_field_{suffix}");
            if paths
                .get(&virtual_name)
                .is_some_and(|(existing, _)| existing != &path)
            {
                return Ok(Transformed::no(expression));
            }
            let index = match fields
                .iter()
                .position(|field| field.name() == &virtual_name)
            {
                Some(index) => index,
                None => {
                    let data_type = relation::arrow_type(&child.logical_type);
                    paths.insert(virtual_name.clone(), (path, data_type.clone()));
                    fields.push(Arc::new(Field::new(&virtual_name, data_type, true)));
                    fields.len() - 1
                }
            };
            Ok(Transformed::yes(
                Arc::new(Column::new(&virtual_name, index)) as Arc<dyn PhysicalExpr>,
            ))
        })
        .map_err(error::from_datafusion)?
        .data;
    Ok((
        rewritten,
        PruningColumns {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            paths,
        },
    ))
}

#[cfg(test)]
#[path = "prune_tests.rs"]
mod tests;
