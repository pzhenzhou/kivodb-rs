//! Exact committed row lookup for the table commit owner. Its lifetime belongs
//! to the accepted write, even when the public query registry is sealed.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
use datafusion::arrow::array::make_comparator;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures_util::TryStreamExt;

use super::pk::{KeyHit, KeyLookup};
use super::pk_fetch::RowFetch;
use crate::checkpoint::build::BuildExit;
use crate::common::identity::TableHistory;
use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, MemberPlan};
use crate::query::access::FileProjection;
use crate::query::error::from_datafusion;
use crate::query::memory::GrantedQueryPool;
use crate::query::registry::{Registering, Registry};
use crate::query::request::QueryLimits;
use crate::query::{MutationField, QueryMetrics, QueryService, QuerySnapshot, Visibility};
use crate::storage::ValidatedBatch;

/// Input ordinals identify distinct keys even after physical fetch grouping.
pub(crate) struct MutationProjection {
    pub path_credit: MemberPlan,
    pub paths: Option<(crate::domain::path::PathEffect, Option<RecordBatch>)>,
    pub fields: Vec<MutationField>,
    pub patch: ValidatedBatch,
    pub slots: Vec<usize>,
}

pub(crate) enum MutationMatches {
    Delete(Vec<EncodedKey>),
    Patch {
        update: MutationProjection,
        present: Vec<Option<EncodedKey>>,
        positions: Vec<Option<(usize, usize)>>,
        batches: Vec<RecordBatch>,
    },
    Update {
        update: MutationProjection,
        batches: Vec<RecordBatch>,
        positions: Vec<Option<(usize, usize)>>,
    },
}

pub(crate) struct MutationRows {
    pub matches: MutationMatches,
    pub observed: u64,
    pub base_files: u64,
    pub base_rows: u64,
    _charge: Option<MemoryReservation>,
}

impl MutationRows {
    /// Release the old rows and their memory charge before a conflict retry.
    pub(crate) fn into_projection(self) -> Option<MutationProjection> {
        match self.matches {
            MutationMatches::Patch { update, .. } | MutationMatches::Update { update, .. } => {
                Some(update)
            }
            MutationMatches::Delete(_) => None,
        }
    }
}

impl QueryService {
    pub(crate) async fn mutation_rows(
        self: &Arc<Self>,
        table: TableHistory,
        capture: impl FnMut() -> Result<QuerySnapshot, EngineError> + Send + 'static,
        distinct: Arc<BTreeMap<EncodedKey, usize>>,
        update: Option<MutationProjection>,
    ) -> Result<MutationRows, EngineError> {
        let service = self.clone();
        self.read
            .spawn(async move {
                let budget = service.config.query.max_query_memory_bytes;
                let registry = Arc::new(Registry::default());
                let registration = registry.register(
                    registry.next_id(),
                    Registering {
                        table,
                        visibility: Visibility::RealTime,
                        metrics: Arc::new(QueryMetrics::mutation()),
                        memory: service.memory.view("mutation lookup".into(), budget),
                    },
                )?;
                let (snapshot, grant) = service
                    .memory
                    .admit(registration.memory(), &registration, 1, capture)
                    .await?;
                let snapshot = Arc::new(
                    service
                        .increments
                        .resolve(
                            snapshot.with_grant(grant.delta),
                            &service.read,
                            &service.config.write,
                            Some(registration.clone()),
                            || false,
                        )
                        .await?,
                );
                let observed = snapshot.view().indexed_csn();
                let operators = Arc::new(GrantedQueryPool::new(
                    registration.clone(),
                    service.config.query.operator_min_bytes as usize,
                ));
                operators.install(grant.operators);
                let pool: Arc<dyn MemoryPool> = operators.clone();
                let keys: Vec<_> = distinct.keys().cloned().collect();
                let charge = Arc::new(MemoryConsumer::new("mutation row lookup").register(&pool));
                charge
                    .try_grow(
                        keys.iter()
                            .map(|k| k.as_bytes().len().saturating_mul(2) + 256)
                            .sum(),
                    )
                    .map_err(from_datafusion)?;
                let hits = KeyLookup::new(&snapshot, budget, registration.clone(), charge.clone())
                    .lookup(&keys)
                    .await?;
                let mut distinct_base_files = BTreeSet::new();
                let mut base_rows = 0_u64;
                for hit in &hits {
                    if let KeyHit::Base(location) = hit {
                        base_rows += 1;
                        distinct_base_files.insert(location.file.encoded());
                    }
                }
                let base_files = distinct_base_files.len() as u64;
                drop(distinct_base_files);
                let (matches, retained_bytes) = if let Some(mut update) = update {
                    let slots: Vec<_> = distinct.values().copied().collect();
                    let patch = if let Some((effect, values)) = &mut update.paths {
                        (effect.bound, update.path_credit) = path_bound(
                            &snapshot,
                            effect,
                            values.as_ref(),
                            &service.config,
                            &hits,
                            &slots,
                            &update.slots,
                        )?;
                        Some(Vec::new())
                    } else {
                        patch_fields(&snapshot, &update, &service.config, &hits)
                    };
                    if matches!(&patch,Some(fields) if fields.is_empty()) {
                        let mut present = vec![None; update.slots.len()];
                        for ((slot, key), hit) in slots.into_iter().zip(keys).zip(hits) {
                            if !matches!(hit, KeyHit::Absent) {
                                present[slot] = Some(key);
                            }
                        }

                        (
                            MutationMatches::Patch {
                                update,
                                present,
                                positions: vec![],
                                batches: vec![],
                            },
                            0,
                        )
                    } else {
                        let expected = hits.iter().filter(|h| !matches!(h, KeyHit::Absent)).count();
                        let count = update.patch.batch().num_rows();
                        let mut retained = count * size_of::<Option<(usize, usize)>>();
                        charge.try_grow(retained).map_err(from_datafusion)?;
                        let mut positions = vec![None; count];
                        let mut batches = Vec::new();
                        #[cfg(test)]
                        service.probe.mutation.wait().await;
                        let context = service.context(
                            &registration,
                            &snapshot,
                            QueryLimits {
                                memory_bytes: budget,
                                threads: std::num::NonZeroUsize::MIN,
                            },
                        );
                        let indices = bind_fields(
                            patch.as_deref().unwrap_or(&update.fields),
                            snapshot.view().schema(),
                            &context.schema,
                        )?;
                        let output = Arc::new(
                            context
                                .schema
                                .project(&indices)
                                .map_err(crate::checkpoint::corrupt)?,
                        );
                        let projection = FileProjection::from_indices(Some(&indices), None);
                        #[cfg(test)]
                        let hits = service.hooks.mutation.lock().unwrap().apply(&output, hits);
                        if hits.len() != slots.len() {
                            return Err(crate::checkpoint::corrupt("mutation lookup hit count"));
                        }
                        let mut rows = RowFetch {
                            context: &context,
                            projection: &projection,
                            output: &output,
                        }
                        .fetch(hits, Arc::new(TaskContext::default()), |i| slots[i])
                        .await?;
                        let mut fetched = 0;
                        while let Some((batch, ordinals)) =
                            rows.try_next().await.map_err(from_datafusion)?
                        {
                            charge
                                .try_grow(batch.get_array_memory_size())
                                .map_err(from_datafusion)?;
                            if patch.is_none() {
                                verify_locators(
                                    snapshot.view().schema(),
                                    update.patch.batch(),
                                    &batch,
                                    &ordinals,
                                )?;
                            }
                            for (row, slot) in ordinals.into_iter().enumerate() {
                                if positions[slot].replace((batches.len(), row)).is_some() {
                                    return Err(crate::checkpoint::corrupt(
                                        "duplicate mutation lookup row",
                                    ));
                                }
                            }
                            fetched += batch.num_rows();
                            retained += batch.get_array_memory_size();
                            batches.push(batch);
                        }
                        if fetched != expected {
                            return Err(crate::checkpoint::corrupt("mutation lookup missing row"));
                        }
                        if patch.is_some() {
                            let mut present = vec![None; count];
                            for (slot, key) in slots.into_iter().zip(keys) {
                                if positions[slot].is_some() {
                                    present[slot] = Some(key);
                                }
                            }

                            (
                                MutationMatches::Patch {
                                    update,
                                    present,
                                    positions,
                                    batches,
                                },
                                retained,
                            )
                        } else {
                            (
                                MutationMatches::Update {
                                    update,
                                    batches,
                                    positions,
                                },
                                retained,
                            )
                        }
                    }
                } else {
                    // Delete reports each hit once in first-request order.
                    let mut present: Vec<_> = distinct
                        .values()
                        .copied()
                        .zip(keys)
                        .zip(hits)
                        .filter_map(|(entry, hit)| {
                            (!matches!(hit, KeyHit::Absent)).then_some(entry)
                        })
                        .collect();
                    present.sort_unstable_by_key(|(slot, _)| *slot);
                    (
                        MutationMatches::Delete(present.into_iter().map(|(_, key)| key).collect()),
                        0,
                    )
                };
                drop(charge);
                drop(snapshot);
                let retained = if retained_bytes == 0 {
                    None
                } else {
                    let reservation =
                        operators.split_retained(retained_bytes).unwrap_or_else(|| {
                            let direct: Arc<dyn MemoryPool> = registration.memory().clone();
                            MemoryConsumer::new("mutation retained rows").register(&direct)
                        });
                    if reservation.size() < retained_bytes {
                        reservation
                            .try_grow(retained_bytes - reservation.size())
                            .map_err(from_datafusion)?;
                    }
                    Some(reservation)
                };
                drop(operators);
                Ok(MutationRows {
                    matches,
                    observed,
                    base_files,
                    base_rows,
                    _charge: retained,
                })
            })
            .await
            .map_err(crate::checkpoint::worker_error)?
    }
}

/// Compare canonical scalar leaves only. A locator's other struct children
/// are stored values and may differ from the caller's placeholder values.
fn verify_locators(
    def: &TableDef,
    patch: &RecordBatch,
    stored: &RecordBatch,
    slots: &[usize],
) -> Result<(), EngineError> {
    fn leaf<'a>(def: &TableDef, batch: &'a RecordBatch, path: &[u64]) -> Option<&'a ArrayRef> {
        let mut fields = def.fields();
        let mut parent: Option<&ArrayRef> = None;
        for id in path {
            let field = fields.iter().find(|f| f.id == *id)?;
            let column = match parent {
                None => batch.column_by_name(&field.name)?,
                Some(p) => p.as_struct().column_by_name(&field.name)?,
            };
            if column.null_count() != 0 {
                return None;
            }
            if let LogicalType::Struct { fields: children } = &field.logical_type {
                fields = children;
            }
            parent = Some(column);
        }
        parent
    }
    let mismatch = || crate::checkpoint::corrupt("mutation lookup key mismatch");
    let primary = def.key(def.primary_key()).expect("validated primary key");
    for path in &primary.fields {
        let left = leaf(def, patch, &path.0).ok_or_else(mismatch)?;
        let right = leaf(def, stored, &path.0).ok_or_else(mismatch)?;
        let compare = make_comparator(left.as_ref(), right.as_ref(), Default::default())
            .map_err(crate::checkpoint::corrupt)?;
        if slots
            .iter()
            .enumerate()
            .any(|(row, &slot)| !compare(slot, row).is_eq())
        {
            return Err(mismatch());
        }
    }
    Ok(())
}

fn bind_fields(
    fields: &[MutationField],
    definition: &crate::common::schema::TableDef,
    schema: &arrow_schema::Schema,
) -> Result<Vec<usize>, EngineError> {
    if fields.is_empty() {
        return Err(crate::checkpoint::corrupt("empty Update projection"));
    }
    fields
        .iter()
        .map(|field| {
            let declared = definition.fields().get(field.index);
            let physical = schema.fields().get(field.index);
            match (declared, physical) {
                (Some(d), Some(p)) if d.id == field.id && &d.name == p.name() => Ok(field.index),
                _ => Err(crate::checkpoint::corrupt(
                    "mutation projection does not match pinned schema",
                )),
            }
        })
        .collect()
}

#[cfg(test)]
impl crate::query::tests::MutationProbe {
    fn apply(&mut self, output: &arrow_schema::Schema, mut hits: Vec<KeyHit>) -> Vec<KeyHit> {
        use crate::query::tests::MutationFault;
        if let Some(log) = &mut self.projections {
            log.push(
                output
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            );
        }
        match self.fault.take() {
            Some(MutationFault::WrongOrdinal) => {
                let KeyHit::Base(location) = &mut hits[0] else {
                    panic!("expected Base key")
                };
                location.ordinal = (location.ordinal + 1) % 3;
            }
            Some(MutationFault::DuplicateTail) => {
                let KeyHit::Tail(version) = &hits[0] else {
                    panic!("expected Tail key")
                };
                hits.push(KeyHit::Tail(version.clone()));
            }
            Some(MutationFault::Missing) => {
                hits.pop();
            }
            None => {}
        }
        hits
    }
}
/// None requests a full relocation. An empty projection needs presence only.
fn patch_fields(
    snapshot: &QuerySnapshot,
    update: &MutationProjection,
    config: &crate::common::config::KivoConfig,
    hits: &[KeyHit],
) -> Option<Vec<MutationField>> {
    use crate::index::Container;
    let view = snapshot.view();
    let def = view.schema();
    let pk = def.key(def.primary_key())?;
    let supplied = |id| !update.fields.iter().any(|field| field.id == id);
    let dirs = view.directories();
    if dirs.is_some_and(|d| {
        d.format
            .layout()
            .cluster_fields()
            .iter()
            .any(|p| supplied(p.0[0]))
    }) {
        return None;
    }
    let updates = view.roots().updates();
    let files = dirs.and_then(|d| d.files.as_ref());
    let fits = |container: Option<&Container>| {
        crate::storage::analytics::ceiling::admit_sparse_patch(
            def,
            update.patch.batch(),
            config,
            |id| {
                let base = match container {
                    Some(Container::Tail(_)) => 0,
                    Some(Container::Base(file)) => {
                        files.map_or(u64::MAX, |s| s.directory.maximum(id, Some(file.file_id())))
                    }
                    None => files.map_or(0, |s| s.directory.maximum(id, None)),
                };
                base.max(updates.maximum(id, container))
            },
        )
    };
    if !fits(None) {
        let mut containers = BTreeSet::new();
        for hit in hits {
            let container = match hit {
                KeyHit::Tail(v) => Container::Tail(v.location?.csn),
                KeyHit::Base(l) => Container::Base(l.file.clone()),
                KeyHit::Absent => continue,
            };
            if !containers.contains(&container) && !fits(Some(&container)) {
                return None;
            }
            containers.insert(container);
        }
    }
    let mut missing = BTreeSet::new();
    for key in def
        .keys()
        .iter()
        .filter(|k| k.fields.iter().any(|p| supplied(p.0[0])))
    {
        for path in &key.fields {
            let id = path.0[0];
            if !supplied(id)
                && !pk.fields.contains(path)
                && crate::storage::analytics::ceiling::variable(
                    &def.resolve(path).ok()?.0.logical_type,
                )
            {
                missing.insert(id);
            }
        }
    }
    Some(
        update
            .fields
            .iter()
            .filter(|f| missing.contains(&f.id))
            .map(|f| MutationField {
                index: f.index,
                id: f.id,
            })
            .collect(),
    )
}

impl QueryService {
    /// A cut reads each winning key at its pinned endpoint. The caller keeps
    /// the grant with the materialization until the sorted writer consumes it.
    pub(crate) async fn consolidate(
        self: &Arc<Self>,
        view: Arc<crate::visibility::ReadView>,
        keys: Vec<EncodedKey>,
        deadline: tokio::time::Instant,
        check_gate: impl FnOnce() -> Result<(), EngineError>,
    ) -> Result<(RecordBatch, MemoryReservation), BuildExit> {
        fn admission(error: EngineError) -> BuildExit {
            match error {
                EngineError::Closed | EngineError::Dropped | EngineError::DropPending { .. } => {
                    BuildExit::Interrupted(error)
                }
                other => BuildExit::Failed(other),
            }
        }
        let expired = EngineError::MaintenanceDeadline {
            phase: "patch consolidation",
        };
        if tokio::time::Instant::now() >= deadline {
            return Err(expired.into());
        }
        let budget = self.config.query.max_query_memory_bytes;
        let id = self.consolidations.next_id();
        let registration = self
            .consolidations
            .register(
                id,
                Registering {
                    table: view.identity().clone(),
                    visibility: Visibility::Indexed,
                    metrics: Arc::new(QueryMetrics::mutation()),
                    memory: self.memory.view("checkpoint consolidation".into(), budget),
                },
            )
            .map_err(admission)?;
        // Register first. An earlier DROP is visible at the gate and a later
        // DROP sees the queued registration. The gate guard stays in the callback.
        check_gate().map_err(admission)?;
        let mut observer = crate::query::Observer(Some(registration.clone()));
        let service = self.clone();
        let mut task = self.read.spawn(async move {
            #[cfg(test)]
            service
                .hooks
                .consolidation
                .send_replace(Arc::downgrade(&registration));
            let (snapshot, grant) = service
                .memory
                .admit(registration.memory(), &registration, 1, || {
                    Ok(QuerySnapshot::consolidation(
                        view.clone(),
                        registration.clone(),
                    ))
                })
                .await
                .map_err(admission)?;
            registration.start_running().map_err(admission)?;
            let snapshot = Arc::new(snapshot.with_grant(grant.delta));
            let operators = Arc::new(GrantedQueryPool::new(
                registration.clone(),
                service.config.query.operator_min_bytes as usize,
            ));
            operators.install(grant.operators);
            let pool: Arc<dyn MemoryPool> = operators;
            let charge = Arc::new(MemoryConsumer::new("assigned rows").register(&pool));
            #[cfg(test)]
            service
                .hooks
                .consolidation_reads
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let hits = KeyLookup::new(&snapshot, budget, registration.clone(), charge.clone())
                .indexed(&keys)
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| crate::checkpoint::corrupt("missing cut location"))?;
            let context = service.context(
                &registration,
                &snapshot,
                QueryLimits {
                    memory_bytes: budget,
                    threads: std::num::NonZeroUsize::MIN,
                },
            );
            let projection = FileProjection::from_indices(None, None);
            let mut rows = RowFetch {
                context: &context,
                projection: &projection,
                output: &context.schema,
            }
            .fetch(hits, Arc::new(TaskContext::default()), |slot| slot)
            .await?;
            let mut positions = vec![None; keys.len()];
            let mut batches = Vec::new();
            while let Some((batch, slots)) = rows.try_next().await.map_err(from_datafusion)? {
                charge
                    .try_grow(batch.get_array_memory_size().saturating_mul(2))
                    .map_err(from_datafusion)?;
                for (row, slot) in slots.into_iter().enumerate() {
                    positions[slot] = Some((batches.len(), row));
                }
                batches.push(batch);
            }
            let positions = positions
                .into_iter()
                .collect::<Option<Vec<_>>>()
                .ok_or_else(|| crate::checkpoint::corrupt("missing consolidation row"))?;
            let batch = arrow_select::interleave::interleave_record_batch(
                &batches.iter().collect::<Vec<_>>(),
                &positions,
            )
            .map_err(crate::checkpoint::corrupt)?;
            let grant = MemoryConsumer::new("consolidated rows").register(registration.memory());
            grant
                .try_grow(batch.get_array_memory_size())
                .map_err(from_datafusion)?;
            Ok::<_, BuildExit>((batch, grant))
        });

        // Borrow the handle so the deadline cannot detach accepted work.
        match tokio::time::timeout_at(deadline, &mut task).await {
            Ok(result) => {
                observer.0.take();
                result.map_err(crate::checkpoint::worker_error)?
            }
            Err(_) => {
                // Dropping the observer cancels admission and future reads.
                drop(observer);
                let joined = task.await.map(drop);
                self.consolidations.wait_for_removal(id).await?;
                joined.map_err(crate::checkpoint::worker_error)?;
                Err(expired.into())
            }
        }
    }
}

/// Only the pinned exact directory, resident shard proof and Arrow owners
/// participate in deciding a path edit. A missing proof cannot request a fetch.
fn path_bound(
    snapshot: &QuerySnapshot,
    effect: &crate::domain::path::PathEffect,
    values: Option<&RecordBatch>,
    config: &crate::common::config::KivoConfig,
    hits: &[KeyHit],
    slots: &[usize],
    occurrences: &[usize],
) -> Result<(Option<[u64; 7]>, MemberPlan), EngineError> {
    use crate::domain::failure::corrupt;
    use crate::domain::path::Shape;
    use crate::index::Container;
    use crate::storage::members::stored_shape;
    let view = snapshot.view();
    let def = view.schema();
    let field = def
        .fields()
        .iter()
        .find(|f| f.id == effect.field)
        .ok_or_else(|| corrupt("Dynamic field"))?;
    let dirs = view.directories();
    let files = dirs.and_then(|d| d.files.as_ref());
    if let Some(f) = files
        && !f.directory.is_empty()
        && (dirs.is_none_or(|d| d.exact.is_none()) || f.has_uncovered_files().map_err(corrupt)?)
    {
        return Err(corrupt("incomplete exact path coverage"));
    }
    let updates = view.roots().updates();
    let mut by_slot = BTreeMap::<usize, Vec<usize>>::new();
    for (i, &slot) in occurrences.iter().enumerate() {
        by_slot.entry(slot).or_default().push(i);
    }
    let mut contexts = BTreeSet::new();
    let mut cached = None;
    let mut joint = Shape::default();
    let mut width = 0;
    let mut positions = Vec::with_capacity(hits.len());
    for (hit, slot) in hits.iter().zip(slots) {
        let (c, row) = match hit {
            KeyHit::Absent => continue,
            KeyHit::Tail(v) => {
                let loc = v.location.ok_or_else(|| corrupt("Tail row"))?;
                (Container::Tail(loc.csn), loc.row)
            }
            KeyHit::Base(l) => (Container::Base(l.file.clone()), l.ordinal),
        };
        positions.push((c, row, *slot));
    }
    let mut prior = BTreeMap::new();
    let credit = updates.member_plan(
        field.id,
        &effect.edits,
        positions.iter().map(|(c, row, _)| (c.clone(), *row)),
        &mut prior,
    )?;
    for (c, row, slot) in positions {
        let mut maxima = BTreeMap::new();
        let (origin, raw) = if let Some((array, index, _)) = updates.root(field.id, &c, row) {
            stored_shape(array, index)?
        } else {
            match &c {
                Container::Tail(csn) => {
                    let record = view
                        .tail()
                        .record(*csn)
                        .ok_or_else(|| corrupt("Tail predecessor"))?;
                    let crate::domain::record::CommitBody::Data {
                        payload: Some(batch),
                        ..
                    } = &record.record.body
                    else {
                        return Err(corrupt("Tail payload"));
                    };
                    stored_shape(
                        batch
                            .column_by_name(&field.name)
                            .ok_or_else(|| corrupt("Tail Dynamic"))?,
                        row as usize,
                    )?
                }
                Container::Base(file) => {
                    let files = files.ok_or_else(|| corrupt("Base directory"))?;
                    let pos = files
                        .directory
                        .position(file.file_id())
                        .ok_or_else(|| corrupt("Base location"))?;
                    let location = (pos.shard, pos.row);
                    if !matches!(&cached,Some((prev,_)) if *prev==location) {
                        let proof = files
                            .directory
                            .stored(pos.shard)
                            .map_err(corrupt)?
                            .shard
                            .path_proof(pos.row)
                            .map_err(corrupt)?;
                        cached = Some((location, proof));
                    }
                    let (_, proof) = cached.as_ref().expect("loaded shape header");
                    let f = proof
                        .fields
                        .get(&field.id)
                        .ok_or_else(|| corrupt("missing Dynamic shape"))?;
                    for ((id, path), &s) in &proof.members {
                        if *id == field.id {
                            maxima.insert(path.clone(), s);
                        }
                    }
                    (
                        f.base.0.join(f.root.0).combine(f.residual)?,
                        f.base.1.max(f.root.1),
                    )
                }
            }
        };
        if let Some(previous) = prior.remove(&(c.clone(), row)) {
            for (p, s) in previous {
                let value = maxima.entry(p).or_default();
                *value = value.join(s);
            }
        }
        for &i in &by_slot[&slot] {
            let mut set = values.into_iter().flat_map(RecordBatch::columns);
            for (p, assign) in &effect.edits {
                let value = maxima.entry(p.clone()).or_default();
                if *assign {
                    let a = set.next().ok_or_else(|| corrupt("missing path value"))?;
                    *value = value.join(stored_shape(a, i)?.0.at(p)?);
                }
            }
            let post = maxima.values().try_fold(origin, |v, &s| v.combine(s))?;
            joint = joint.join(post);
            width = width.max(raw);
        }
        contexts.insert(c);
    }
    if contexts.is_empty() {
        return Ok((None, MemberPlan::default()));
    }
    let bound = joint.certificate(width, &config.dynamic)?;
    for c in contexts {
        if !crate::storage::analytics::ceiling::admit_path(def, field.id, bound[6], config, |id| {
            let base = match &c {
                Container::Base(file) => {
                    files.map_or(u64::MAX, |f| f.directory.maximum(id, Some(file.file_id())))
                }
                Container::Tail(_) => 0,
            };
            base.max(updates.maximum(id, Some(&c)))
        }) {
            return Err(EngineError::ResourceExhausted {
                resource: "path materialization",
            });
        }
    }
    Ok((Some(bound), credit))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;
    use std::time::Duration;

    use tokio::time::{self, Instant};

    use super::*;
    use crate::common::config::KivoConfig;
    use crate::query::{QueryObjects, snapshot};
    use crate::runtime::Executors;

    fn occupied() -> (Arc<QueryService>, MemoryReservation) {
        let config = KivoConfig::default();
        let service = Arc::new(
            QueryService::new(
                &config,
                &Executors::current(),
                QueryObjects::unavailable(),
                &Default::default(),
            )
            .unwrap(),
        );
        let pool = service
            .memory
            .view("occupied".into(), config.query.memory_bytes);
        let held = MemoryConsumer::new("occupied").register(&pool);
        held.try_grow(config.query.memory_bytes as usize).unwrap();
        (service, held)
    }

    #[tokio::test(start_paused = true)]
    async fn consolidation_deadlines_release_waiters_and_pins() {
        let (service, held) = occupied();
        let mut entered = service.hooks.consolidation.subscribe();
        let mut survivors = Vec::new();
        for _ in 0..2 {
            let view = Arc::new(snapshot::empty_snapshot().view().as_ref().clone());
            let pin = Arc::downgrade(&view);
            let keys = vec![EncodedKey::from_record(&[1, 3]).unwrap()];
            let deadline = Instant::now() + Duration::from_secs(1);
            let attempt = service.consolidate(view, keys, deadline, || Ok(()));
            tokio::pin!(attempt);
            tokio::select! {
                _ = &mut attempt => panic!("consolidation ended before admission"),
                changed = entered.changed() => changed.unwrap(),
            }
            let waiter = entered.borrow_and_update().clone();
            assert!(waiter.upgrade().is_some());
            assert!(pin.upgrade().is_some());
            assert!(service.list().unwrap().is_empty());
            time::advance(Duration::from_secs(1)).await;
            assert!(matches!(
                attempt.await,
                Err(BuildExit::Failed(EngineError::MaintenanceDeadline {
                    phase: "patch consolidation",
                }))
            ));
            survivors.push((waiter.upgrade().is_some(), pin.upgrade().is_some()));
        }
        drop(held);
        // The FIFO barrier runs after any leaked admission waiters.
        let owner = crate::query::tests::registration();
        let pool = service
            .memory
            .view("barrier".into(), service.config.query.memory_bytes);
        let barrier = service
            .memory
            .reserve_snapshot(&pool, &owner, 1, || Ok(((), 0)))
            .await
            .unwrap();
        drop(barrier);
        service.seal();
        service.drained().await;
        assert_eq!(service.memory.reserved(), 0);
        let reads = service.hooks.consolidation_reads.load(Ordering::Relaxed);
        assert_eq!((survivors, reads), (vec![(false, false); 2], 0));
    }

    #[tokio::test(start_paused = true)]
    async fn consolidation_seal_stops_admission_and_drains_last_owner() {
        let (service, held) = occupied();
        let mut entered = service.hooks.consolidation.subscribe();
        let view = Arc::new(snapshot::empty_snapshot().view().as_ref().clone());
        let deadline = Instant::now() + Duration::from_secs(1);
        let attempt = service.consolidate(view.clone(), Vec::new(), deadline, || Ok(()));
        tokio::pin!(attempt);
        assert!(futures_util::poll!(&mut attempt).is_pending());
        entered.changed().await.unwrap();
        // Stand in for an executor task that still owns the registration.
        let child = entered.borrow_and_update().upgrade().unwrap();
        let (running, queued) = service.demand();
        assert_eq!((*running.borrow(), *queued.borrow()), (0, 0));
        assert_eq!(
            service.pending.available_permits(),
            service.config.query.queue_limit
        );
        service.seal();
        assert!(matches!(
            attempt.await,
            Err(BuildExit::Interrupted(EngineError::Closed))
        ));
        assert!(matches!(
            service
                .consolidate(view, Vec::new(), deadline, || Ok(()))
                .await,
            Err(BuildExit::Interrupted(EngineError::Closed))
        ));
        let drain = service.drained();
        tokio::pin!(drain);
        assert!(futures_util::poll!(&mut drain).is_pending());
        drop(child);
        drain.await;
        drop(held);
        assert_eq!(service.memory.reserved(), 0);
    }

    #[test]
    fn stored_projection_rejects_changed_id_or_missing_ordinal() {
        let spec = crate::ddl::parse_create_table("CREATE TABLE stale (id BIGINT NOT NULL, x BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY(id))").unwrap().spec;
        let def = spec
            .compile(
                TableHistory {
                    table_id: "stale".into(),
                    history_id: "h".into(),
                },
                &Default::default(),
            )
            .unwrap();
        let schema = crate::storage::relation::table_schema(&def);
        let id = def.fields()[0].id;
        assert_eq!(
            bind_fields(&[MutationField { index: 0, id }], &def, &schema).unwrap(),
            [0]
        );
        for fields in [
            vec![],
            vec![MutationField {
                index: 0,
                id: def.fields()[1].id,
            }],
            vec![MutationField { index: 10, id }],
        ] {
            assert!(matches!(
                bind_fields(&fields, &def, &schema),
                Err(EngineError::Corruption { .. })
            ));
        }
    }
}
