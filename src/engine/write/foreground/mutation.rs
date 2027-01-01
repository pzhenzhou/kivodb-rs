//! Resolve partial writes at the table commit position. Only decided effects
//! reach WAL; recovery never re-reads old rows to decide a mutation.
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arrow_array::{RecordBatch, UInt64Array};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, TryAcquireError};

use super::input;
pub(super) use super::input_shape::MutationKind as Kind;
use super::table_core::{
    Accepted, MutationTiming, PrefetchedMutation, Prepared, Table, Work, WriteSample,
    mark_service_failed, pin_active_write, poisoned, wal_rejected,
};
use crate::common::config::WriteShape;
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::query::{
    Increment, MutationField, MutationMatches, MutationProjection, MutationRows, QuerySnapshot,
    Visibility,
};
use crate::wal::{CommitBody, DataInput, Mutation, MutationKind, PutPayload};
use crate::write::failed;

pub(super) fn delete_digest(mutations: &[Mutation]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"kivodb.deleted-keys/1");
    for m in mutations {
        hash.update((m.primary_key.len() as u64).to_le_bytes());
        hash.update(&m.primary_key);
    }
    hash.finalize().into()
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
                        .map(|gate| gate.sender.clone())
                        .map_err(|_| poisoned(&accepted.table));
                    match sender {
                        Ok(Some(sender)) => {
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
                        Ok(None) => accepted.fail("mutation::dispatch", EngineError::Closed),
                        Err(error) => accepted.fail("mutation::dispatch", error),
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
    let mut columns = columns;
    let paths = columns.1.take();
    let (patch, keys, mut digest) =
        input::partial(&table.definition, records, &config.dynamic, kind, columns)?;
    let paths = if let Some(request) = paths {
        let (effect, batch, hash) = request.prepare(&table.definition, &keys, &config.dynamic)?;
        digest = hash;
        Some((effect, batch))
    } else {
        None
    };
    let mut distinct = BTreeMap::new();
    let mut slots = Vec::new();
    for (i, key) in keys.into_iter().enumerate() {
        let slot = *distinct.entry(key).or_insert(i);
        if paths.is_some() || matches!(kind, Kind::Update) {
            slots.push(slot);
        }
    }
    let distinct = Arc::new(distinct);
    let update = match kind {
        Kind::Delete if paths.is_none() => None,
        _ => Some(MutationProjection {
            path_credit: Default::default(),
            paths,
            fields: stored_fields(&table.definition, patch.batch())?,
            patch,
            slots,
        }),
    };
    drop(permit);
    let lookup_started = Instant::now();
    let found = lookup(table, distinct.clone(), update).await?;
    let lookup_elapsed = lookup_started.elapsed();
    Ok(PrefetchedMutation {
        accepted,
        distinct,
        digest,
        found,
        lookup_elapsed,
        timing: MutationTiming::new(Instant::now()),
    })
}

async fn lookup(
    table: &Arc<Table>,
    distinct: Arc<BTreeMap<EncodedKey, usize>>,
    update: Option<MutationProjection>,
) -> Result<MutationRows, EngineError> {
    let capture_table = table.clone();
    table
        .service
        .queries
        .mutation_rows(
            table.definition.identity().clone(),
            move || {
                let (view, delta) = pin_active_write(&capture_table, Visibility::RealTime)?;
                Ok(QuerySnapshot::new(view, delta.map(Increment::new)))
            },
            distinct,
            update,
        )
        .await
}

/// Store full locator roots, including siblings of nested key leaves.
fn stored_fields(
    definition: &crate::common::schema::TableDef,
    patch: &RecordBatch,
) -> Result<Vec<MutationField>, EngineError> {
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

fn has_conflict(
    table: &Table,
    found: &mut MutationRows,
    distinct: &BTreeMap<EncodedKey, usize>,
    earlier: &mut usize,
) -> Result<bool, EngineError> {
    let observed = found.observed;
    let delta = {
        let p = table.publication.lock().map_err(|_| poisoned(table))?;
        let current = p.runs.committed_csn();
        if current == observed {
            return Ok(false);
        }
        p.runs
            .pin(table.definition.identity().clone(), observed, current)
    };
    let Ok(delta) = delta else {
        return Ok(true);
    };
    for raw in delta.records() {
        match &raw.record.body {
            CommitBody::Schema { .. } => return Ok(true),
            CommitBody::Data {
                mutations,
                payload,
                path_effect,
                ..
            } => {
                if let Some(effect) = path_effect {
                    *earlier =
                        earlier.saturating_add(mutations.len().saturating_mul(effect.edits.len()));
                }
                if (path_effect.is_some()
                    || matches!(&found.matches,MutationMatches::Patch{update,..} if update.paths.is_some()))
                    && mutations
                        .iter()
                        .any(|m| distinct.contains_key(m.primary_key.as_slice()))
                {
                    return Ok(true);
                }
                if let MutationMatches::Patch {
                    update,
                    present,
                    positions,
                    ..
                } = &mut found.matches
                    && positions.is_empty()
                {
                    for m in mutations {
                        if let Some((key, &slot)) = distinct.get_key_value(m.primary_key.as_slice())
                        {
                            match m.kind {
                                MutationKind::Delete => present[slot] = None,
                                MutationKind::Put => {
                                    let row = payload.as_ref().expect("Put payload");
                                    if !crate::storage::analytics::ceiling::admit_sparse_patch(
                                        &table.definition,
                                        update.patch.batch(),
                                        &table.service.config,
                                        |id| {
                                            let f = table
                                                .definition
                                                .fields()
                                                .iter()
                                                .find(|f| f.id == id)
                                                .expect("declared field");
                                            crate::storage::analytics::ceiling::maximum(
                                                row.column_by_name(&f.name).expect("Put column"),
                                            )
                                        },
                                    ) {
                                        return Ok(true);
                                    }
                                    present[slot] = Some(key.clone());
                                }
                                MutationKind::Patch => {
                                    if payload.iter().any(|batch| {
                                        table.definition.fields().iter().any(|f| {
                                            crate::storage::analytics::ceiling::variable(
                                                &f.logical_type,
                                            ) && batch.column_by_name(&f.name).is_some()
                                                && update
                                                    .patch
                                                    .batch()
                                                    .column_by_name(&f.name)
                                                    .is_none()
                                        })
                                    }) {
                                        return Ok(true);
                                    }
                                }
                            }
                        }
                    }
                    continue;
                }
                if mutations
                    .iter()
                    .any(|m| distinct.contains_key(m.primary_key.as_slice()))
                {
                    return Ok(true);
                }
            }
        }
    }
    Ok(false)
}

/// Timings and lookup totals for the one materialization attempt.
struct Attempt {
    earlier: usize,
    started: Instant,
    merge_started: Instant,
    relookups: u64,
    base_files: u64,
    base_rows: u64,
}

type Growth = Box<crate::resources::write_credit::WriteCreditWaiter>;

pub(super) enum Deferred {
    Lookup(Box<PrefetchedMutation>),
    Credit(Box<Prepared>, Growth),
}

impl Deferred {
    pub(super) fn accepted(&self) -> &Arc<Accepted> {
        match self {
            Self::Lookup(p) => &p.accepted,
            Self::Credit(p, _) => &p.accepted,
        }
    }
}

/// An extension never waits for CPU or performs a fresh lookup behind a prefix.
pub(super) fn try_finish(
    mut prefetched: Box<PrefetchedMutation>,
    started: Instant,
    mut earlier: usize,
) -> Result<ControlFlow<Deferred, Prepared>, EngineError> {
    let table = &prefetched.accepted.table;
    if has_conflict(
        table,
        &mut prefetched.found,
        &prefetched.distinct,
        &mut earlier,
    )? {
        prefetched.timing.record_checks(started.elapsed());
        return Ok(ControlFlow::Break(Deferred::Lookup(prefetched)));
    }
    let permit = match table.service.cpu.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(TryAcquireError::NoPermits) => {
            prefetched.timing.record_checks(started.elapsed());
            return Ok(ControlFlow::Break(Deferred::Lookup(prefetched)));
        }
        Err(TryAcquireError::Closed) => return Err(failed()),
    };
    let attempt = Attempt {
        earlier,
        started,
        merge_started: Instant::now(),
        relookups: 0,
        base_files: prefetched.found.base_files,
        base_rows: prefetched.found.base_rows,
    };
    Ok(match materialize(*prefetched, permit, attempt)? {
        (prepared, None) => ControlFlow::Continue(prepared),
        (prepared, Some(waiter)) => {
            ControlFlow::Break(Deferred::Credit(Box::new(prepared), waiter))
        }
    })
}

/// Revalidate at the head, where no prepared prefix is waiting for its WAL commit.
pub(super) async fn finish(head: Deferred) -> Result<Prepared, EngineError> {
    let (prepared, growth) = match head {
        Deferred::Lookup(p) => finish_lookup(*p).await?,
        Deferred::Credit(p, waiter) => (*p, Some(waiter)),
    };
    if let Some(waiter) = growth {
        // No CPU permit, lookup pin, table lock or WAL permit spans this wait.
        let extra = waiter.acquire().await?;
        prepared
            .accepted
            .lease
            .lock()
            .map_err(|_| poisoned(&prepared.accepted.table))?
            .merge(extra);
    }
    Ok(prepared)
}

async fn finish_lookup(
    mut prefetched: PrefetchedMutation,
) -> Result<(Prepared, Option<Growth>), EngineError> {
    let table = &prefetched.accepted.table;
    let started = Instant::now();
    let mut base_files = prefetched.found.base_files;
    let mut base_rows = prefetched.found.base_rows;
    let mut relookups = 0;
    let mut earlier = 0;
    if has_conflict(
        table,
        &mut prefetched.found,
        &prefetched.distinct,
        &mut earlier,
    )? {
        prefetched.found = lookup(
            table,
            prefetched.distinct.clone(),
            prefetched.found.into_projection(),
        )
        .await?;
        base_files = base_files.saturating_add(prefetched.found.base_files);
        base_rows = base_rows.saturating_add(prefetched.found.base_rows);
        relookups = 1;
        earlier = 0;
    }
    let merge_started = Instant::now();
    let permit = table
        .service
        .cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| failed())?;
    let attempt = Attempt {
        earlier,
        started,
        merge_started,
        relookups,
        base_files,
        base_rows,
    };
    #[cfg(test)]
    let owner = table.clone();
    let run = || materialize(prefetched, permit, attempt);
    #[cfg(test)]
    return owner.hooks.measure_mutation(run);
    #[cfg(not(test))]
    run()
}

pub(super) fn path_cost(
    tiles: u64,
    data: Option<&RecordBatch>,
    mutations: &[Mutation],
    config: &crate::common::config::WriteConfig,
) -> (u64, u64) {
    let (state, scratch) = input::delete_index_cost(
        mutations,
        config.index_retained_bytes,
        config.retained_bytes,
    );
    let payload = data.map_or(0, |b| {
        crate::resources::arrow_memory::retained_bytes(b.columns()) as u64
    });
    // The raw record already includes the payload in the workspace claim.
    (
        state.saturating_add(tiles).saturating_add(payload),
        scratch.saturating_add(tiles),
    )
}

pub(super) fn patch_cost(
    batch: &RecordBatch,
    mutations: &[Mutation],
    config: &crate::common::config::WriteConfig,
) -> (u64, u64) {
    let (state, scratch) = input::delete_index_cost(
        mutations,
        config.index_retained_bytes,
        config.retained_bytes,
    );
    let tiles = crate::index::snapshot::FileOverlay::tile_reservation(
        batch.num_rows() as u64,
        batch.num_columns() as u64,
        batch.get_array_memory_size() as u64,
    );
    (state.saturating_add(tiles), scratch.saturating_add(tiles))
}

fn materialize(
    prefetched: PrefetchedMutation,
    _permit: OwnedSemaphorePermit,
    attempt: Attempt,
) -> Result<(Prepared, Option<Growth>), EngineError> {
    let PrefetchedMutation {
        accepted,
        distinct: _,
        digest,
        found,
        lookup_elapsed,
        timing,
    } = prefetched;
    let table = &accepted.table;
    let config = &table.service.config;
    let queue_wait = timing.queue_wait(attempt.started);
    let is_patch = matches!(found.matches, MutationMatches::Patch { .. });
    let growth_timeout = if matches!(found.matches, MutationMatches::Update { .. }) {
        config.write.admission_timeout
    } else {
        Duration::ZERO
    };
    let mut path_effect = None;
    let (batch, mutations, effect_digest, index_cost) = match found.matches {
        MutationMatches::Patch {
            update,
            present,
            positions,
            batches,
        } => {
            if update.paths.is_none() {
                KeyCodec::new(table.definition.limits())
                    .check_patch(
                        &table.definition,
                        update.patch.batch(),
                        &update.slots,
                        |_| true,
                        &positions,
                        &batches,
                    )
                    .map_err(input::key_error)?;
            }
            let mut mutations = Vec::new();
            let mut rows = Vec::new();
            for (i, slot) in update.slots.into_iter().enumerate() {
                if let Some(key) = &present[slot] {
                    mutations.push(Mutation {
                        primary_key: key.as_bytes().to_vec(),
                        kind: MutationKind::Patch,
                        payload_row: Some(rows.len() as u64),
                    });
                    rows.push(i as u64);
                }
            }
            if let Some((mut effect, values)) = update.paths {
                effect.ordinals = rows.iter().map(|i| *i as u32).collect();
                if rows.is_empty() {
                    effect.edits.clear();
                }
                let payload = if rows.is_empty() {
                    None
                } else {
                    values
                        .map(|batch| {
                            let matched = arrow_select::take::take_record_batch(
                                &batch,
                                &UInt64Array::from(rows),
                            )
                            .map_err(input::invalid)?;
                            crate::storage::ValidatedBatch::try_new(matched).map_err(input::invalid)
                        })
                        .transpose()?
                };
                let data = payload.as_ref().map(|b| b.batch());
                input::assignment::verify_paths(&table.definition, &effect, data, &config.dynamic)?;
                let hash = input::assignment::path_digest(
                    &table.definition,
                    &effect,
                    &mutations,
                    data,
                    false,
                )?;
                let cost = path_cost(
                    update.path_credit.bytes(attempt.earlier),
                    data,
                    &mutations,
                    &config.write,
                );
                path_effect = Some(Arc::new(effect));
                (payload, mutations, hash, Some(cost))
            } else {
                let batch = if rows.is_empty() {
                    None
                } else {
                    Some(
                        update
                            .patch
                            .patch(&table.definition, UInt64Array::from(rows))
                            .map_err(input::invalid)?,
                    )
                };
                let effect = input::assignment::digest(
                    &table.definition,
                    &mutations,
                    batch.as_ref().map(|b| b.batch()),
                )?;
                let cost = batch
                    .as_ref()
                    .map(|b| patch_cost(b.batch(), &mutations, &config.write));
                (batch, mutations, effect, cost)
            }
        }
        MutationMatches::Delete(keys) => {
            let mutations: Vec<_> = keys
                .into_iter()
                .map(|k| Mutation {
                    primary_key: k.as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect();
            let effect = delete_digest(&mutations);
            (None, mutations, effect, None)
        }
        MutationMatches::Update {
            update,
            batches,
            positions,
        } => {
            // The gathered replacement validates every hit, including duplicates.
            if positions.iter().any(Option::is_none) {
                KeyCodec::new(table.definition.limits())
                    .check_patch(
                        &table.definition,
                        update.patch.batch(),
                        &update.slots,
                        |slot| positions[slot].is_none(),
                        &positions,
                        &batches,
                    )
                    .map_err(input::key_error)?;
            }
            let (patch, stored): (Vec<_>, Vec<_>) = update
                .slots
                .iter()
                .enumerate()
                .filter_map(|(i, &slot)| positions[slot].map(|pos| (i as u64, pos)))
                .unzip();
            let schema = crate::storage::relation::table_schema(&table.definition);
            let mut shape = WriteShape {
                rows: patch.len() as u64,
                schema: schema.fields().size() as u64,
                ..Default::default()
            };
            let selection = update
                .patch
                .select_update(
                    schema,
                    &batches,
                    update.fields.iter().map(|field| field.index),
                    UInt64Array::from(patch),
                    stored,
                )
                .map_err(input::invalid)?;
            selection.visit(|index, array, row| {
                let dynamic = table.definition.fields()[index].logical_type
                    == crate::common::schema::LogicalType::Dynamic;
                super::input_shape::selected(&mut shape, array, row, dynamic)
            })?;
            let key_fields = table
                .definition
                .keys()
                .iter()
                .map(|k| k.fields.len() as u64)
                .sum();
            let previous = accepted.bytes.load(Ordering::Acquire);
            let mut required = previous;
            if shape.rows != 0 {
                shape.retained = input::retained_input_bytes(&batches);
                required = required.saturating_add(shape.reservation(
                    table.definition.value_mode() == crate::common::schema::ValueMode::Dynamic,
                    key_fields,
                    config.wal.max_record_bytes,
                ));
            }
            accepted.lease.lock().map_err(|_| poisoned(table))?.resize(
                "accepted bytes",
                required,
                "update materialization",
            )?;
            {
                let mut gate = table.gate.lock().map_err(|_| poisoned(table))?;
                let pending = gate.pending_bytes.saturating_add(required - previous);
                if config.backlog.enabled && pending > config.backlog.pending_bytes {
                    return Err(EngineError::Backlog {
                        reason: "update materialization headroom",
                    });
                }
                gate.pending_bytes = pending;
                accepted.bytes.store(required, Ordering::Release);
            }
            if shape.rows != 0 {
                let batch = selection.gather().map_err(input::invalid)?;
                if input::input_bytes(batch.batch()) > required {
                    return Err(input::invalid("empty or oversized input batch"));
                }
                // The request already checked new timestamps. Retained fields
                // can still carry values from the original stored domain.
                let effect = input::effect_digest(
                    &table.definition,
                    batch.batch(),
                    &crate::common::schema::LogicalType::STORED_TIMESTAMP_MICROS,
                    Some(&config.dynamic),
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
    let raw = super::runs::raw_bytes(batch.as_ref().map(|batch| batch.batch()), &mutations)
        .saturating_add(path_effect.as_ref().map_or(0, |p| p.retained()));
    let (state, scratch) = match index_cost {
        Some(cost) => cost,
        None => input::delete_index_cost(
            &mutations,
            config.write.index_retained_bytes,
            config.write.retained_bytes,
        ),
    };
    let state = if is_patch {
        state
    } else {
        state.saturating_add(crate::index::snapshot::FileOverlay::reservation(
            mutations.len() as u64,
        ))
    };
    let workspace = scratch.saturating_add(raw);
    if workspace > config.write.index_workspace_bytes {
        return Err(EngineError::ResourceExhausted {
            resource: "mutation Q workspace",
        });
    }
    let growth = {
        let mut lease = accepted.lease.lock().map_err(|_| poisoned(table))?;
        #[cfg(test)]
        if !is_patch {
            *table.hooks.mutation_credit.lock().unwrap() = Some([
                lease.amount("raw retained"),
                lease.amount("Q retained"),
                raw,
                state,
            ]);
        }
        crate::resources::write_credit::resize_retained(&mut lease, raw, state, growth_timeout)?
            .map(Box::new)
    };
    accepted.q_workspace.store(workspace, Ordering::Release);
    let encode = if is_patch {
        PutPayload::patch
    } else {
        PutPayload::validated
    };
    let member_cells = path_effect
        .as_ref()
        .map_or(0, |p| mutations.len().saturating_mul(p.edits.len()));
    let payload = encode(
        DataInput {
            path_effect,
            identity: table.definition.identity().clone(),
            schema_version: table.definition.schema_version(),
            operation_id: accepted.operation().as_str().into(),
            request_digest: digest,
            effect_digest: Some(effect_digest),
            mutations,
            payload: batch,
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
    Ok((
        Prepared {
            member_cells,
            accepted,
            size_hint,
            payload,
            ready: tokio::time::Instant::now(),
            sample,
        },
        growth,
    ))
}
