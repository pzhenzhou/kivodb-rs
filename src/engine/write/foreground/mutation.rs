//! Resolve partial writes at the table commit position. Only decided effects
//! reach WAL; recovery never re-reads old rows to decide a mutation.
use std::collections::{BTreeMap, BTreeSet};
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, TryAcquireError};

use super::input;
pub(super) use super::input_shape::MutationKind as Kind;
#[cfg(test)]
use super::preparation_profile::{CpuScope, Stage};
use super::table_core::{
    Accepted, MutationTiming, PrefetchedMutation, Prepared, Table, Work, WriteSample, failed,
    lookup_mutation_rows, mark_service_failed, pin_active_write, wal_rejected,
};
use crate::common::config::WriteShape;
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::query::{Increment, MutationField, MutationRows, QuerySnapshot, Visibility};
use crate::storage::ValidatedBatch;
use crate::wal::{DataInput, Mutation, MutationKind, PutPayload, RecordBody};

pub(super) fn delete_digest(mutations: &[Mutation]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"kivodb.deleted-keys/1");
    for m in mutations {
        hash.update((m.primary_key.len() as u64).to_le_bytes());
        hash.update(&m.primary_key);
    }
    hash.finalize().into()
}

struct MatchedRows {
    patch: UInt64Array,
    stored: Vec<(usize, usize)>,
}

fn match_rows(
    source: &MutationRows,
    keys: &[EncodedKey],
    definition: &crate::common::schema::TableDef,
) -> Result<MatchedRows, EngineError> {
    let codec = KeyCodec::new(definition.limits());
    let mut positions = BTreeMap::new();
    for (batch_index, batch) in source.batches.iter().enumerate() {
        let mut row = 0;
        let mut mismatch = false;
        codec
            .visit_partial_primary(definition, batch, |key| {
                if !source.present.contains(&key)
                    || positions.insert(key, (batch_index, row)).is_some()
                {
                    mismatch = true;
                }
                row += 1;
            })
            .map_err(input::invalid)?;
        if mismatch {
            return Err(crate::checkpoint::corrupt("mutation lookup key mismatch"));
        }
    }
    if positions.len() != source.present.len() {
        return Err(crate::checkpoint::corrupt("mutation lookup missing row"));
    }
    let mut rows = Vec::new();
    let mut old = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        if let Some(&position) = positions.get(key) {
            rows.push(i as u64);
            old.push(position);
        }
    }
    Ok(MatchedRows {
        patch: rows.into(),
        stored: old,
    })
}

// Both sizing and materialization use these same sources and row positions.
enum ColumnSource<'a> {
    Patch(&'a ArrayRef),
    Stored(Vec<&'a ArrayRef>),
}

impl ColumnSource<'_> {
    fn measure(
        &self,
        rows: &MatchedRows,
        shape: &mut WriteShape,
        is_dynamic: bool,
    ) -> Result<(), EngineError> {
        match self {
            Self::Patch(column) => {
                for &row in rows.patch.values() {
                    super::input_shape::selected(shape, column, row as usize, is_dynamic)?;
                }
            }
            Self::Stored(columns) => {
                for &(batch, row) in &rows.stored {
                    super::input_shape::selected(shape, columns[batch], row, is_dynamic)?;
                }
            }
        }
        Ok(())
    }

    fn gather(&self, rows: &MatchedRows) -> Result<ArrayRef, EngineError> {
        match self {
            Self::Patch(column) => arrow_select::take::take(column.as_ref(), &rows.patch, None),
            Self::Stored(columns) => {
                let arrays: Vec<_> = columns.iter().map(|col| col.as_ref()).collect();
                arrow_select::interleave::interleave(&arrays, &rows.stored)
            }
        }
        .map_err(input::invalid)
    }
}

/// Prefetch matching rows on the write runtime before entering the commit loop.
pub(super) fn dispatch(
    accepted: Arc<Accepted>,
    kind: Kind,
    records: RecordBatch,
    columns: input::Columns,
) {
    accepted
        .table
        .service
        .executors
        .write
        .clone()
        .spawn(async move {
            let service = accepted.table.service.clone();
            let owner = accepted.clone();
            let output =
                tokio::spawn(async move { prefetch(owner, kind, records, columns).await }).await;
            match output {
                Ok(Ok(mut prefetched)) => {
                    #[cfg(test)]
                    accepted.table.hooks.after_mutation_lookup().await;
                    let sender = accepted
                        .table
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .sender
                        .clone();
                    match sender {
                        Some(sender) => {
                            prefetched.timing = MutationTiming::new(Instant::now());
                            if sender
                                .send(Work::Mutation(Box::new(prefetched)))
                                .await
                                .is_err()
                            {
                                accepted.fail("mutation::dispatch", EngineError::Closed);
                            } else {
                                #[cfg(test)]
                                accepted.table.hooks.group.enqueued();
                            }
                        }
                        None => accepted.fail("mutation::dispatch", EngineError::Closed),
                    }
                }
                Ok(Err(e)) => accepted.fail("mutation::dispatch", e),
                Err(_) => {
                    mark_service_failed(&service);
                    accepted.fail("mutation::dispatch", failed());
                }
            }
        });
}

async fn prefetch(
    accepted: Arc<Accepted>,
    kind: Kind,
    records: RecordBatch,
    columns: input::Columns,
) -> Result<PrefetchedMutation, EngineError> {
    let table = &accepted.table;
    if table.service.health.is_failed() {
        return Err(failed());
    }
    let config = &table.service.config;
    let permit = table
        .service
        .cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| failed())?;
    let (patch, keys, digest) =
        input::partial(&table.definition, &records, &config.dynamic, kind, columns)?;
    let fields = match kind {
        Kind::Delete => None,
        Kind::Update => Some(stored_fields(&table.definition, &patch)?),
    };
    let distinct = keys.iter().cloned().collect::<BTreeSet<_>>();
    drop(permit);
    let lookup_started = Instant::now();
    let capture_table = table.clone();
    let found = lookup_mutation_rows(
        &table.service,
        table.definition.identity().clone(),
        move || {
            let (view, delta) = pin_active_write(&capture_table, Visibility::RealTime)?;
            Ok(QuerySnapshot::new(view, delta.map(Increment::new)))
        },
        distinct.iter().cloned().collect(),
        fields.clone(),
    )
    .await?;
    let observed = found.observed;
    let lookup_elapsed = lookup_started.elapsed();
    Ok(PrefetchedMutation {
        accepted,
        patch,
        keys,
        distinct,
        digest,
        fields,
        found,
        observed,
        lookup_elapsed,
        timing: MutationTiming::new(Instant::now()),
    })
}

/// Store full locator roots, including siblings of nested key leaves.
fn stored_fields(
    definition: &crate::common::schema::TableDef,
    patch: &RecordBatch,
) -> Result<Arc<[MutationField]>, EngineError> {
    let primary = definition
        .key(definition.primary_key())
        .ok_or_else(|| input::invalid("missing primary key"))?;
    let stored = definition.fields().iter().enumerate().filter(|(_, field)| {
        primary
            .fields
            .iter()
            .any(|path| path.0.first() == Some(&field.id))
            || patch.column_by_name(&field.name).is_none()
    });
    Ok(stored
        .map(|(index, field)| MutationField {
            index,
            id: field.id,
        })
        .collect())
}

fn has_conflict(table: &Table, observed: u64, distinct: &BTreeSet<EncodedKey>) -> bool {
    let delta = {
        let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
        let current = p.runs.ingested_revision();
        if current == observed {
            return false;
        }
        p.runs
            .pin(table.definition.identity().clone(), observed, current)
    };
    let Ok(delta) = delta else {
        return true;
    };
    for raw in delta.records() {
        match &raw.record.body {
            RecordBody::Schema { .. } => return true,
            RecordBody::Data { mutations, .. } => {
                if mutations
                    .iter()
                    .any(|m| distinct.contains(m.primary_key.as_slice()))
                {
                    return true;
                }
            }
        }
    }
    false
}

/// Timings and lookup totals for the one materialization attempt.
struct Attempt {
    started: Instant,
    merge_started: Instant,
    relookups: u64,
    base_files: u64,
    base_rows: u64,
}

/// An extension never waits for CPU or performs a fresh lookup behind a prefix.
pub(super) fn try_finish(
    mut prefetched: Box<PrefetchedMutation>,
    started: Instant,
) -> Result<ControlFlow<Box<PrefetchedMutation>, Prepared>, EngineError> {
    let table = &prefetched.accepted.table;
    if has_conflict(table, prefetched.observed, &prefetched.distinct) {
        prefetched.timing.record_checks(started.elapsed());
        return Ok(ControlFlow::Break(prefetched));
    }
    let permit = match table.service.cpu.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => {
            prefetched.timing.record_checks(started.elapsed());
            return Ok(ControlFlow::Break(prefetched));
        }
        Err(TryAcquireError::Closed) => return Err(failed()),
    };
    let attempt = Attempt {
        started,
        merge_started: Instant::now(),
        relookups: 0,
        base_files: prefetched.found.base_files,
        base_rows: prefetched.found.base_rows,
    };
    materialize(*prefetched, permit, attempt).map(ControlFlow::Continue)
}

/// Revalidate at the head, where no prepared prefix is waiting for its WAL commit.
pub(super) async fn finish(mut prefetched: PrefetchedMutation) -> Result<Prepared, EngineError> {
    let table = &prefetched.accepted.table;
    let started = Instant::now();
    let mut base_files = prefetched.found.base_files;
    let mut base_rows = prefetched.found.base_rows;
    let mut relookups = 0;
    if has_conflict(table, prefetched.observed, &prefetched.distinct) {
        // Release the obsolete lookup before reserving a fresh result.
        drop(prefetched.found);
        let capture_table = table.clone();
        prefetched.found = lookup_mutation_rows(
            &table.service,
            table.definition.identity().clone(),
            move || {
                let (view, delta) = pin_active_write(&capture_table, Visibility::RealTime)?;
                Ok(QuerySnapshot::new(view, delta.map(Increment::new)))
            },
            std::mem::take(&mut prefetched.distinct)
                .into_iter()
                .collect(),
            prefetched.fields.clone(),
        )
        .await?;
        base_files = base_files.saturating_add(prefetched.found.base_files);
        base_rows = base_rows.saturating_add(prefetched.found.base_rows);
        relookups = 1;
    }
    let merge_started = Instant::now();
    let permit = table
        .service
        .cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| failed())?;
    materialize(
        prefetched,
        permit,
        Attempt {
            started,
            merge_started,
            relookups,
            base_files,
            base_rows,
        },
    )
}

fn materialize(
    prefetched: PrefetchedMutation,
    _permit: OwnedSemaphorePermit,
    attempt: Attempt,
) -> Result<Prepared, EngineError> {
    let PrefetchedMutation {
        accepted,
        patch,
        keys,
        distinct: _,
        digest,
        fields,
        mut found,
        observed: _,
        lookup_elapsed,
        timing,
    } = prefetched;
    let table = &accepted.table;
    let config = &table.service.config;
    let queue_wait = timing.queue_wait(attempt.started);
    #[cfg(test)]
    let _cpu = CpuScope::start(Stage::Mutation);
    let (batch, mutations, effect_digest, index_cost) = match fields {
        None => {
            let mutations: Vec<_> = keys
                .iter()
                .filter(|key| found.present.remove(*key))
                .map(|k| Mutation {
                    primary_key: k.as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect();
            let effect = delete_digest(&mutations);
            (None, mutations, effect, None)
        }
        Some(fields) => {
            let rows = match_rows(&found, &keys, &table.definition)?;
            let schema = crate::storage::relation::table_schema(&table.definition);
            let mut stored = fields.iter().enumerate().peekable();
            let mut columns = Vec::with_capacity(schema.fields().len());
            let mut shape = WriteShape {
                rows: rows.patch.len() as u64,
                schema: schema.fields().size() as u64,
                ..Default::default()
            };
            for (i, field) in schema.fields().iter().enumerate() {
                let source =
                    if let Some((slot, _)) = stored.next_if(|(_, field)| field.index == i) {
                        ColumnSource::Stored(found.batches.iter().map(|b| b.column(slot)).collect())
                    } else {
                        ColumnSource::Patch(patch.column_by_name(field.name()).ok_or_else(
                            || crate::checkpoint::corrupt("missing Update patch column"),
                        )?)
                    };
                let is_dynamic = table.definition.fields()[i].logical_type
                    == crate::common::schema::LogicalType::Dynamic;
                source.measure(&rows, &mut shape, is_dynamic)?;
                columns.push(source);
            }
            let key_fields = table
                .definition
                .keys()
                .iter()
                .map(|k| k.fields.len() as u64)
                .sum();
            let previous = accepted.bytes.load(Ordering::Acquire);
            let mut required = previous;
            if !rows.stored.is_empty() {
                shape.retained = input::retained_input_bytes(&found.batches);
                required = required.saturating_add(shape.reservation(
                    table.definition.value_mode() == crate::common::schema::ValueMode::Dynamic,
                    key_fields,
                    config.wal.max_record_bytes,
                ));
            }
            accepted.lease.lock().map_err(|_| failed())?.resize(
                "accepted bytes",
                required,
                "update materialization",
            )?;
            {
                let mut gate = table.gate.lock().map_err(|_| failed())?;
                let pending = gate.pending_bytes.saturating_add(required - previous);
                if config.backlog.enabled && pending > config.backlog.pending_bytes {
                    return Err(EngineError::Backlog {
                        reason: "update materialization headroom",
                    });
                }
                gate.pending_bytes = pending;
                accepted.bytes.store(required, Ordering::Release);
            }
            if !rows.stored.is_empty() {
                let arrays = columns
                    .iter()
                    .map(|column| column.gather(&rows))
                    .collect::<Result<Vec<_>, _>>()?;
                let batch = RecordBatch::try_new(schema, arrays).map_err(input::invalid)?;
                let limits = crate::common::config::DynamicLimits {
                    max_input_bytes: usize::try_from(required).unwrap_or(usize::MAX),
                    ..config.dynamic.clone()
                };
                // The partial request checked new values. Untouched fields can
                // still carry timestamps committed under the original domain.
                let columns = input::Columns::bind(&table.definition, batch.schema_ref(), None)?;
                let input::PreparedInput {
                    batch,
                    digest: effect,
                } = input::prepare_bound(
                    &table.definition,
                    batch,
                    &limits,
                    columns,
                    &crate::common::schema::LogicalType::STORED_TIMESTAMP_MICROS,
                )?;
                let keys = KeyCodec::new(table.definition.limits())
                    .prepare(
                        &table.definition,
                        batch.batch(),
                        table.history_format.as_ref().map(|format| format.layout()),
                    )
                    .map_err(input::prepared_key_error)?;
                if let Some(format) = &table.history_format {
                    crate::checkpoint::analytics::data::admit_rows(
                        &keys,
                        format,
                        &config.analytics_write,
                        &config.checkpoint,
                    )?;
                }
                let cost = input::prepared_index_cost(
                    &keys,
                    config.write.index_retained_bytes,
                    config.write.retained_bytes,
                )?;
                let mutations = input::prepared_mutations(keys);
                (Some(batch), mutations, effect, Some(cost))
            } else {
                (None, Vec::new(), delete_digest(&[]), None)
            }
        }
    };
    let key_bytes = mutations
        .iter()
        .map(|m| m.primary_key.capacity() as u64 + 64)
        .sum::<u64>();
    let raw = batch
        .as_ref()
        .map_or(0, |batch| input::input_bytes(batch.batch()))
        .saturating_add(key_bytes)
        .saturating_add(2048);
    let (state, scratch) = match index_cost {
        Some(cost) => cost,
        None => input::delete_index_cost(
            &mutations,
            config.write.index_retained_bytes,
            config.write.retained_bytes,
        ),
    };
    let workspace = scratch.saturating_add(raw);
    if workspace > config.write.index_workspace_bytes {
        return Err(EngineError::ResourceExhausted {
            resource: "mutation Q workspace",
        });
    }
    {
        let mut lease = accepted.lease.lock().map_err(|_| failed())?;
        lease.resize("raw retained", raw, "decided mutation")?;
        lease.resize("Q retained", state, "decided mutation")?;
    }
    accepted.q_workspace.store(workspace, Ordering::Release);
    let payload = PutPayload::validated(
        DataInput {
            identity: table.definition.identity().clone(),
            schema_version: table.definition.schema_version(),
            operation_id: accepted.operation().as_str().into(),
            request_digest: digest,
            effect_digest: Some(effect_digest),
            mutations: mutations.clone(),
            payload: batch.clone(),
        },
        &config.wal,
    )
    .map_err(wal_rejected)?;
    let size_hint = payload.size_hint().map_err(wal_rejected)?;
    let merge_elapsed = attempt.merge_started.elapsed();
    let total_elapsed = timing.residence(attempt.started.elapsed());
    table.write_totals.record_mutation(
        queue_wait,
        total_elapsed,
        lookup_elapsed,
        merge_elapsed,
        attempt.relookups,
        attempt.base_files,
        attempt.base_rows,
    );
    let sample = WriteSample {
        validation_digest: total_elapsed,
        ..Default::default()
    };
    Ok(Prepared {
        accepted,
        batch: batch.map(ValidatedBatch::into_batch),
        effect_digest: Some(effect_digest),
        mutations,
        digest,
        size_hint,
        payload,
        ready: tokio::time::Instant::now(),
        sample,
    })
}
