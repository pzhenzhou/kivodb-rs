//! Access-path choice and base-file candidates (HLD L1, P1–P4, 4.1.4).
use std::sync::Arc;

use arrow_array::UInt64Array;
use arrow_schema::SchemaRef;
use datafusion::logical_expr::Expr;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;

pub(super) use self::prune::BloomReader;
use self::prune::ZonemapStatistics;
use super::snapshot::QuerySnapshot;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::storage::analytics::FileState;

#[path = "prune.rs"]
mod prune;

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

/// The count includes files rejected by statistics before scan tasks are built.
pub(super) struct Selected {
    pub files: Vec<FileState>,
    pub pruned: u64,
}

impl Candidates {
    /// Unknown or unsupported statistics retain the candidate. The query still
    /// evaluates the complete predicate over every selected visible row.
    pub(super) async fn select(
        snapshot: &QuerySnapshot,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        schema: &SchemaRef,
        blooms: &BloomReader,
    ) -> Result<Selected, EngineError> {
        let Some(zonemap) = snapshot
            .view()
            .directories()
            .and_then(|directories| directories.files.as_ref())
        else {
            return Ok(Selected {
                files: Vec::new(),
                pruned: 0,
            });
        };
        let files = zonemap.files().map_err(|error| EngineError::Corruption {
            reason: format!("zonemap files: {error}"),
        })?;
        let Some(predicate) = predicate.filter(|_| !files.is_empty()) else {
            return Ok(Selected { files, pruned: 0 });
        };
        let (predicate, columns) = prune::rewrite(predicate, snapshot.view().schema(), schema)?;
        let Some(pruning) = PruningPredicateBuilder::new()
            .with_file_schema(columns.schema.clone())
            .build(predicate)
            .filter(|pruning| !pruning.always_true())
        else {
            return Ok(Selected { files, pruned: 0 });
        };
        let keep = pruning
            .prune(&ZonemapStatistics {
                snapshot: zonemap,
                files: &files,
                columns: &columns,
                selection: None,
                blooms: None,
            })
            .map_err(super::error::from_datafusion)?;
        let mut pruned = keep.iter().filter(|keep| !**keep).count() as u64;
        let files: Vec<_> = files
            .into_iter()
            .zip(&keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect();
        let Some(loaded) = blooms.load(snapshot, &columns, &pruning, &files).await? else {
            return Ok(Selected { files, pruned });
        };
        let selection = UInt64Array::from_iter_values(
            keep.iter()
                .enumerate()
                .filter_map(|(index, keep)| keep.then_some(index as u64)),
        );
        let keep = pruning
            .prune(&ZonemapStatistics {
                snapshot: zonemap,
                files: &files,
                columns: &columns,
                selection: (pruned != 0).then_some(&selection),
                blooms: Some(&loaded),
            })
            .map_err(super::error::from_datafusion)?;
        pruned += keep.iter().filter(|keep| !**keep).count() as u64;
        let files = files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect();
        Ok(Selected { files, pruned })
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
