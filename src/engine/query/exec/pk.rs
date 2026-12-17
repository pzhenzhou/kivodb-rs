//! The PK access path.
//!
//! `KeyLookup` finds the newest version of each key by checking the tail
//! `primary` index, then the exact PK directory, then data files that the
//! directory does not cover. A Delete version and a directory tombstone are
//! both `Absent`. The query reads no WAL and no `PkSnapshot`.
use std::fmt;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result as DataFusionResult;
use datafusion::execution::memory_pool::{
    MemoryConsumer, MemoryLimit, MemoryPool, MemoryReservation,
};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType, SchedulingType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties,
};
use futures_util::{StreamExt, TryStreamExt, stream};

pub(in crate::query) use super::pk_fetch::KeyHit;
use super::pk_fetch::RowFetch;
use super::scan::{ScanContext, leaf};
use crate::domain::error::EngineError;
use crate::domain::record::MutationKind;
use crate::index::{EncodedKey, KeyCodec};
use crate::query::access::{FileProjection, PkKeys};
use crate::query::error::{self, to_datafusion};
use crate::query::registry::Registration;
use crate::query::snapshot::QuerySnapshot;

pub(in crate::query) struct KeyLookup<'a> {
    snapshot: &'a QuerySnapshot,
    /// The output bound of one exact-directory lookup.
    output_bytes: u64,
    registration: Arc<Registration>,
    charge: Arc<MemoryReservation>,
}

impl<'a> KeyLookup<'a> {
    pub(in crate::query) fn new(
        snapshot: &'a QuerySnapshot,
        output_bytes: u64,
        registration: Arc<Registration>,
        charge: Arc<MemoryReservation>,
    ) -> Self {
        Self {
            snapshot,
            output_bytes,
            registration,
            charge,
        }
    }

    pub(in crate::query) fn indexed(
        &self,
        keys: &[EncodedKey],
    ) -> impl Iterator<Item = Option<KeyHit>> {
        let view = self.snapshot.view();
        let updates = view.roots().updates();
        keys.iter().map(move |key| {
            view.roots
                .primary()
                .get(key)
                .map(|version| match version.kind {
                    MutationKind::Delete => KeyHit::Absent,
                    MutationKind::Assign => unreachable!("assignments keep their predecessor"),
                    MutationKind::Put => KeyHit::Tail(version.clone()),
                })
                .or_else(|| {
                    updates
                        .base_location(key.as_bytes())
                        .cloned()
                        .map(KeyHit::Base)
                })
        })
    }

    /// One hit per key, in key order.
    pub(in crate::query) async fn lookup(
        &self,
        keys: &[EncodedKey],
    ) -> Result<Vec<KeyHit>, EngineError> {
        let view = self.snapshot.view();
        let mut hits: Vec<_> = self.indexed(keys).collect();
        let missing: Vec<usize> = (0..keys.len()).filter(|&at| hits[at].is_none()).collect();
        if missing.is_empty() {
            return Ok(hits.into_iter().flatten().collect());
        }
        let directories = view.directories();
        let exact = directories.and_then(|directories| directories.exact.clone());
        if let Some(exact) = &exact {
            let exact = exact.clone();
            let directories = directories.expect("exact belongs to captured directories");
            let codec = KeyCodec::new(view.schema().limits());
            let lookup = missing
                .iter()
                .map(|&at| {
                    codec
                        .physical_primary(view.schema(), directories.format.layout(), &keys[at])
                        // A recognized key always fits the table definition, so
                        // a failure means the history layout disagrees with it.
                        .map_err(|error| EngineError::Corruption {
                            reason: format!("physical PK of a recognized key: {error}"),
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            let output_bytes = self.output_bytes;
            let registration = self.registration.clone();
            let charge = self.charge.clone();
            let queued_at = std::time::Instant::now();
            // Exact lookups are bounded blocking work (directory contract).
            let found = tokio::task::spawn_blocking(move || {
                registration.record_read_blocking_queue(queued_at.elapsed());
                let _owners = (registration, charge);
                exact.lookup_batch(&lookup, output_bytes)
            })
            .await
            .map_err(|error| EngineError::ComponentFailed {
                component: "exact PK lookup",
                reason: error.to_string(),
            })??;
            if found.len() != missing.len() {
                return Err(EngineError::Corruption {
                    reason: "exact PK result count differs from keys".into(),
                });
            }
            for (&at, location) in missing.iter().zip(found) {
                hits[at] = location.map(KeyHit::Base);
            }
        }
        // Publication and recovery validate complete exact coverage before a
        // query can pin the base. An unresolved key is therefore absent.
        Ok(hits
            .into_iter()
            .map(|hit| hit.unwrap_or(KeyHit::Absent))
            .collect())
    }
}

/// The PK lookup operator: one partition.
pub(in crate::query) struct PkLookupExec {
    context: Arc<ScanContext>,
    keys: Arc<PkKeys>,
    schema: SchemaRef,
    projection: FileProjection,
    properties: Arc<PlanProperties>,
}

impl PkLookupExec {
    /// `schema` is the projected table schema.
    pub(in crate::query) fn new(
        context: Arc<ScanContext>,
        keys: PkKeys,
        schema: SchemaRef,
        projection: FileProjection,
    ) -> Self {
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
            projection,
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
        task_context: Arc<TaskContext>,
    ) -> DataFusionResult<SendableRecordBatchStream> {
        let context = self.context.clone();
        let keys = self.keys.clone();
        let schema = self.schema.clone();
        let projection = self.projection.clone();
        let batch = async move {
            let pool: Arc<dyn MemoryPool> = context.base.reads.registration.memory().clone();
            let charge = Arc::new(MemoryConsumer::new("PK lookup").register(&pool));
            let bytes = keys
                .keys
                .iter()
                .map(|key| {
                    key.as_bytes().len() * 2
                        + size_of::<EncodedKey>() * 2
                        + size_of::<KeyHit>() * 2
                        + size_of::<usize>()
                })
                .sum();
            charge.try_grow(bytes).map_err(error::from_datafusion)?;
            let output_bytes = match context.base.reads.registration.memory().memory_limit() {
                MemoryLimit::Finite(bytes) => bytes as u64,
                MemoryLimit::Infinite | MemoryLimit::Unknown => u64::MAX,
            };
            let hits = {
                let _turn = context
                    .cpu_slots
                    .acquire(&context.base.reads.registration)
                    .await?;
                KeyLookup::new(
                    &context.snapshot,
                    output_bytes,
                    context.base.reads.registration.clone(),
                    charge.clone(),
                )
                .lookup(&keys.keys)
                .await?
            };
            let stream = RowFetch {
                context: &context,
                projection: &projection,
                output: &schema,
            }
            .fetch(hits, task_context, |_| ())
            .await?
            .map_ok(|(batch, _)| batch);
            let stream = Box::pin(RecordBatchStreamAdapter::new(schema.clone(), stream));
            let stream = context
                .cpu_slots
                .gate_stream(stream, context.base.reads.registration.clone());
            let stream = stream.map(move |batch| {
                let _owners = (&charge, &context, &keys);
                batch
            });
            Ok::<SendableRecordBatchStream, EngineError>(Box::pin(RecordBatchStreamAdapter::new(
                schema, stream,
            )))
        };
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema.clone(),
            stream::once(batch).map_err(to_datafusion).try_flatten(),
        ))))
    }
}
