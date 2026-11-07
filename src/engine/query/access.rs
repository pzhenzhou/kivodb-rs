//! Access-path choice and base-file candidates (HLD L1, P1–P4, 4.1.4).
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::{ArrayRef, BooleanArray};
use arrow_schema::SchemaRef;
use datafusion::common::Column;
use datafusion::common::pruning::PruningStatistics;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use datafusion::scalar::ScalarValue;

use super::snapshot::QuerySnapshot;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::storage::analytics::FileState;

/// The complete primary keys that a query's filters fix (L1).
pub(super) struct PkKeys {
    pub keys: Vec<EncodedKey>,
}

impl PkKeys {
    /// Return the keys when `filters` fix every primary-key column to
    /// constants. Then the PK path and the scan return the same rows (L1).
    /// No rule is implemented, so every query scans. A scan is always correct.
    pub(super) fn recognize(_filters: &[Expr], _table: &TableDef) -> Option<Self> {
        None
    }
}

/// Base files that can contain rows of a query (P2).
pub(super) struct Candidates;

impl Candidates {
    /// Pruning can only remove files, so all files are the correct baseline.
    /// A predicate that DataFusion cannot translate, or that is always true,
    /// prunes nothing.
    pub(super) fn select(
        snapshot: &QuerySnapshot,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        schema: &SchemaRef,
    ) -> Result<Vec<FileState>, EngineError> {
        let Some(files) = snapshot
            .view()
            .directories()
            .and_then(|directories| directories.files.as_ref())
        else {
            return Ok(Vec::new());
        };
        let files = files.files().map_err(|error| EngineError::Corruption {
            reason: format!("zonemap files: {error}"),
        })?;
        let Some(predicate) = predicate else {
            return Ok(files);
        };
        let Some(pruning) = PruningPredicateBuilder::new()
            .with_file_schema(schema.clone())
            .build(predicate)
        else {
            return Ok(files);
        };
        let keep = pruning
            .prune(&ZonemapStatistics { files: &files })
            .map_err(super::error::from_datafusion)?;
        Ok(files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect())
    }
}

/// Zonemap rows as DataFusion pruning statistics: one container per file
/// (P3, T2). Every statistic is unknown, so no file is pruned.
struct ZonemapStatistics<'a> {
    files: &'a [FileState],
}

impl PruningStatistics for ZonemapStatistics<'_> {
    fn min_values(&self, _column: &Column) -> Option<ArrayRef> {
        None
    }

    fn max_values(&self, _column: &Column) -> Option<ArrayRef> {
        None
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, _column: &Column) -> Option<ArrayRef> {
        None
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        None
    }

    fn contained(&self, _column: &Column, _values: &HashSet<ScalarValue>) -> Option<BooleanArray> {
        None
    }
}

/// The columns that a base task reads from one file (4.1.4).
#[derive(Clone)]
pub(super) struct FileProjection {
    columns: Option<Vec<usize>>,
}

impl FileProjection {
    /// `columns` are table column indices; `None` reads every column.
    pub(super) fn new(columns: Option<Vec<usize>>) -> Self {
        Self { columns }
    }

    /// Tail payloads have declaration-order columns, with no internal columns.
    pub(super) fn for_tail(&self, columns: usize) -> impl Iterator<Item = usize> + '_ {
        let count = self.columns.as_ref().map_or(columns, Vec::len);
        (0..count).map(|index| {
            self.columns
                .as_ref()
                .map_or(index, |columns| columns[index])
        })
    }

    /// No file has shredded Dynamic paths yet, so every file reads the table
    /// projection.
    pub(super) fn for_file(&self, _file: &FileState) -> Option<Vec<usize>> {
        self.columns.clone()
    }
}
