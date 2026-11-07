//! The PK access path (HLD part 5, L2–L5).
//!
//! `KeyLookup` finds the newest version of each key in L2 order: the Tail
//! `primary` index, then the exact PK directory, then data files that the
//! directory does not cover. A Delete version and a directory tombstone are
//! both `Absent`. The query reads no WAL and no `PkSnapshot` (5.1).
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::memory_pool::{MemoryLimit, MemoryPool};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures_util::{TryStreamExt, stream};

use super::access::PkKeys;
use super::error::to_datafusion;
use super::scan::{ScanContext, leaf};
use super::snapshot::QuerySnapshot;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::domain::record::MutationKind;
use crate::index::{EncodedKey, TailVersion};

/// The newest version of one key at the snapshot.
pub(super) enum KeyHit {
    Tail(#[expect(dead_code, reason = "row fetch reads the Tail version")] Arc<TailVersion>),
    Base(#[expect(dead_code, reason = "the visibility check reads the location")] ExactLocation),
    Absent,
}

/// What the base layer can prove about keys that the exact directory lacks.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BaseCoverage {
    /// The snapshot has no base files.
    NoFiles,
    /// The exact directory covers every base file.
    Covered,
    /// Some base files are not in the exact directory (L5).
    Uncovered,
}

pub(super) struct KeyLookup<'a> {
    snapshot: &'a QuerySnapshot,
    /// The output bound of one exact-directory lookup.
    output_bytes: u64,
}

impl<'a> KeyLookup<'a> {
    pub(super) fn new(snapshot: &'a QuerySnapshot, output_bytes: u64) -> Self {
        Self {
            snapshot,
            output_bytes,
        }
    }

    /// One hit per key, in key order.
    pub(super) async fn lookup(&self, keys: &[EncodedKey]) -> Result<Vec<KeyHit>, EngineError> {
        let view = self.snapshot.view();
        let mut hits: Vec<Option<KeyHit>> = keys
            .iter()
            .map(|key| {
                view.roots
                    .primary()
                    .get(key)
                    .map(|version| match version.kind {
                        MutationKind::Delete => KeyHit::Absent,
                        MutationKind::Put => KeyHit::Tail(version.clone()),
                    })
            })
            .collect();
        let missing: Vec<usize> = (0..keys.len()).filter(|&at| hits[at].is_none()).collect();
        if missing.is_empty() {
            return Ok(hits.into_iter().flatten().collect());
        }
        let directories = view.directories();
        let exact = directories.and_then(|directories| directories.exact.clone());
        if let Some(exact) = &exact {
            let exact = exact.clone();
            let lookup: Vec<EncodedKey> = missing.iter().map(|&at| keys[at].clone()).collect();
            let output_bytes = self.output_bytes;
            // Exact lookups are bounded blocking work (directory contract).
            let found =
                tokio::task::spawn_blocking(move || exact.lookup_batch(&lookup, output_bytes))
                    .await
                    .map_err(|error| EngineError::ComponentFailed {
                        component: "exact PK lookup",
                        reason: error.to_string(),
                    })??;
            for (&at, location) in missing.iter().zip(found) {
                hits[at] = location.map(KeyHit::Base);
            }
        }
        let coverage = match directories.and_then(|directories| directories.files.as_ref()) {
            None => BaseCoverage::NoFiles,
            Some(_) if exact.is_none() => BaseCoverage::Uncovered,
            Some(files) => {
                let uncovered =
                    files
                        .has_uncovered_files()
                        .map_err(|error| EngineError::Corruption {
                            reason: format!("zonemap coverage: {error}"),
                        })?;
                if uncovered {
                    BaseCoverage::Uncovered
                } else {
                    BaseCoverage::Covered
                }
            }
        };
        finish(hits, coverage)
    }
}

/// Resolve the keys that no index layer found.
fn finish(hits: Vec<Option<KeyHit>>, coverage: BaseCoverage) -> Result<Vec<KeyHit>, EngineError> {
    if coverage == BaseCoverage::Uncovered && hits.iter().any(Option::is_none) {
        // Absence is not proven: the key can be in an uncovered file (L5).
        return Err(EngineError::Unsupported {
            operation: "PK lookup in data files without exact-directory coverage",
        });
    }
    Ok(hits
        .into_iter()
        .map(|hit| hit.unwrap_or(KeyHit::Absent))
        .collect())
}

/// Check each base hit against the visible rows (L3), then read the rows
/// (L4). A Tail hit is the newest version at Q, so it is visible.
fn fetch(hits: &[KeyHit], schema: &SchemaRef) -> Result<RecordBatch, EngineError> {
    if hits.iter().any(|hit| matches!(hit, KeyHit::Base(_))) {
        return Err(EngineError::Unsupported {
            operation: "PK visibility check of base rows",
        });
    }
    if hits.iter().all(|hit| matches!(hit, KeyHit::Absent)) {
        return Ok(RecordBatch::new_empty(schema.clone()));
    }
    Err(EngineError::Unsupported {
        operation: "PK row fetch",
    })
}

/// The PK lookup operator: one partition.
pub(super) struct PkLookupExec {
    context: Arc<ScanContext>,
    keys: Arc<PkKeys>,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
}

impl PkLookupExec {
    /// `schema` is the projected table schema.
    pub(super) fn new(context: Arc<ScanContext>, keys: PkKeys, schema: SchemaRef) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(schema.clone()),
            Partitioning::UnknownPartitioning(1),
            EmissionType::Final,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Self {
            context,
            keys: Arc::new(keys),
            schema,
            properties: Arc::new(properties),
        }
    }
}

impl fmt::Debug for PkLookupExec {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PkLookupExec")
            .field("keys", &self.keys.keys.len())
            .finish_non_exhaustive()
    }
}

impl DisplayAs for PkLookupExec {
    fn fmt_as(&self, _format: DisplayFormatType, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "PkLookupExec: keys={}", self.keys.keys.len())
    }
}

impl ExecutionPlan for PkLookupExec {
    fn name(&self) -> &str {
        "PkLookupExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(
        &self,
        _visit: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DataFusionResult<TreeNodeRecursion>,
    ) -> DataFusionResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DataFusionResult<Arc<dyn ExecutionPlan>> {
        leaf(self, children)
    }

    fn execute(
        &self,
        _partition: usize,
        _task_context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let context = self.context.clone();
        let keys = self.keys.clone();
        let schema = self.schema.clone();
        let batch = async move {
            let output_bytes = match context.base.reads.registration.memory().memory_limit() {
                MemoryLimit::Finite(bytes) => bytes as u64,
                MemoryLimit::Infinite | MemoryLimit::Unknown => u64::MAX,
            };
            let hits = KeyLookup::new(&context.snapshot, output_bytes)
                .lookup(&keys.keys)
                .await?;
            fetch(&hits, &schema)
        };
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::once(batch).map_err(to_datafusion),
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn absence_needs_coverage_of_every_base_file() {
        let unresolved = || vec![None, Some(KeyHit::Absent)];
        // (b) No base files and no index hit: the key is absent.
        assert!(matches!(
            finish(unresolved(), BaseCoverage::NoFiles).as_deref(),
            Ok([KeyHit::Absent, KeyHit::Absent])
        ));
        assert!(finish(unresolved(), BaseCoverage::Covered).is_ok());
        // (c) An uncovered file can hold the key: an error, not an empty result.
        assert!(matches!(
            finish(unresolved(), BaseCoverage::Uncovered),
            Err(EngineError::Unsupported { .. })
        ));
        // Keys found in the index need no coverage.
        assert!(finish(vec![Some(KeyHit::Absent)], BaseCoverage::Uncovered).is_ok());
    }
}
