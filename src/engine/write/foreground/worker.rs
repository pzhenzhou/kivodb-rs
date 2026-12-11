use std::collections::VecDeque;
use std::ops::ControlFlow;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use tokio::sync::mpsc;

use super::input;
#[cfg(test)]
use super::preparation_profile::{CpuScope, Stage};
use super::runs::RunStore;
use super::table_core::{
    Accepted, Prepared, PutCommitSample, Table, Work, WriteSample, failed, mark_service_failed,
    wal_rejected,
};
use crate::api::CommitResult;
use crate::domain::error::{EngineError, UnknownCause};
use crate::domain::key::KeyCodec;
use crate::wal::{
    AppendError, DataInput, DecidedRecord, EncodedPut, ExecutionError, OperationResult,
    OperationStatus, PutPayload, RecordBody,
};

pub(super) fn prepare(accepted: Arc<Accepted>, batch: RecordBatch, columns: input::Columns) {
    accepted
        .table
        .service
        .executors
        .write
        .clone()
        .spawn(async move {
            let service = accepted.table.service.clone();
            let permit = match service.cpu.clone().acquire_owned().await {
                Ok(p) => p,
                Err(_) => {
                    accepted.fail("worker::prepare", failed());
                    return;
                }
            };
            let owner = accepted.clone();
            let output = tokio::spawn(async move {
                let _permit = permit;
                #[cfg(test)]
                owner.table.service.executors.probe.record("prepare");
                #[cfg(test)]
                {
                    let hooks = owner.clone();
                    let input = batch.clone();
                    tokio::task::spawn_blocking(move || hooks.table.hooks.before_prepare(&input))
                        .await
                        .expect("prepare test hook");
                }
                #[cfg(test)]
                let _cpu = CpuScope::start(Stage::Put);
                let mut sample = WriteSample {
                    preparation_queue: owner.accepted.elapsed(),
                    ..WriteSample::default()
                };
                let now = Instant::now();
                let input::PreparedInput { batch, digest } = input::prepare_bound(
                    &owner.table.definition,
                    batch,
                    &owner.table.service.config.dynamic,
                    columns,
                    &crate::common::schema::LogicalType::TIMESTAMP_MICROS,
                )?;
                let keys = KeyCodec::new(owner.table.definition.limits())
                    .prepare(
                        &owner.table.definition,
                        batch.batch(),
                        owner
                            .table
                            .history_format
                            .as_ref()
                            .map(|format| format.layout()),
                    )
                    .map_err(input::prepared_key_error)?;
                if let Some(format) = &owner.table.history_format {
                    crate::checkpoint::analytics::data::admit_rows(
                        &keys,
                        format,
                        &owner.table.service.config.analytics_write,
                        &owner.table.service.config.checkpoint,
                    )?;
                }
                let sizing_started = Instant::now();
                let (state, scratch) = input::prepared_index_cost(
                    &keys,
                    owner.table.service.config.write.index_retained_bytes,
                    owner.table.service.config.write.retained_bytes,
                )?;
                let sizing_elapsed = sizing_started.elapsed();
                let mutations = input::prepared_mutations(keys);
                sample.validation_digest = now.elapsed().saturating_sub(sizing_elapsed);
                let now = Instant::now();
                let payload = PutPayload::validated(
                    DataInput {
                        identity: owner.table.definition.identity().clone(),
                        schema_version: owner.table.definition.schema_version(),
                        operation_id: owner.operation().as_str().into(),
                        request_digest: digest,
                        effect_digest: None,
                        mutations: mutations.clone(),
                        payload: Some(batch.clone()),
                    },
                    &owner.table.service.config.wal,
                )
                .map_err(wal_rejected)?;
                let size_hint = payload.size_hint().map_err(wal_rejected)?;
                let cost = input::input_bytes(batch.batch())
                    .saturating_add(payload.retained_bytes())
                    .saturating_add(size_hint.saturating_add(20).saturating_mul(2))
                    .saturating_add(4096);
                owner.tighten(cost)?;
                let raw_cost = input::input_bytes(batch.batch())
                    .saturating_add(
                        mutations
                            .iter()
                            .map(|m| m.primary_key.capacity() as u64 + 64)
                            .sum::<u64>(),
                    )
                    .saturating_add(2048);
                let scratch = scratch.saturating_add(raw_cost);
                let mut lease = owner.lease.lock().unwrap_or_else(|e| e.into_inner());
                if raw_cost > lease.amount("raw retained") {
                    return Err(input::invalid("raw reservation model bound exceeded"));
                }
                lease.resize("raw retained", raw_cost, "prepare")?;
                if state > lease.amount("Q retained")
                    || scratch > owner.q_workspace.load(Ordering::Acquire)
                {
                    return Err(input::invalid("Q reservation model bound exceeded"));
                }
                lease.resize("Q retained", state, "encoded keys")?;
                owner.q_workspace.store(scratch, Ordering::Release);
                drop(lease);
                sample.ipc = now.elapsed().saturating_add(sizing_elapsed);
                Ok::<_, EngineError>(Prepared {
                    accepted: owner,
                    batch: Some(batch.into_batch()),
                    effect_digest: None,
                    mutations,
                    digest,
                    size_hint,
                    payload,
                    ready: tokio::time::Instant::now(),
                    sample,
                })
            })
            .await;
            match output {
                Ok(Ok(prepared)) => {
                    let sender = accepted
                        .table
                        .gate
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .sender
                        .clone();
                    match sender {
                        Some(sender) => {
                            // The service owns this wait. Accepted keeps both the
                            // slot and byte reservation; the CPU permit was released
                            // by the completed preparation task. Close drains Accepted
                            // before closing this sender.
                            if sender.send(Work::Put(Box::new(prepared))).await.is_err() {
                                accepted.fail("worker::prepare", EngineError::Closed);
                            } else {
                                #[cfg(test)]
                                accepted.table.hooks.group.enqueued();
                            }
                        }
                        None => accepted.fail("worker::prepare", EngineError::Closed),
                    }
                    #[cfg(test)]
                    accepted
                        .table
                        .hooks
                        .prepared
                        .fetch_add(1, Ordering::Release);
                }
                Ok(Err(e)) => accepted.fail("worker::prepare", e),
                Err(_) => {
                    mark_service_failed(&service);
                    accepted.fail("worker::prepare", failed());
                }
            }
        });
}
struct Decision {
    selected: Vec<Prepared>,
    suffix: VecDeque<Prepared>,
    encoded: Vec<EncodedPut>,
    publication: RunStore,
    results: Vec<CommitResult>,
    sample: WriteSample,
    puts: PutCommitSample,
}
fn decide(
    table: &Table,
    mut candidates: VecDeque<Prepared>,
    mut publication: RunStore,
    checkpoint: u64,
    debt: u64,
) -> Decision {
    let retained_budget = table
        .service
        .config
        .write
        .retained_bytes
        .saturating_sub(debt);
    let mut selected = Vec::new();
    let mut encoded = Vec::new();
    let mut results = Vec::new();
    let mut bytes = 0_u64;
    let mut sample = WriteSample::default();
    let mut puts = PutCommitSample::default();
    let start = Instant::now();
    let decided_at = tokio::time::Instant::now();
    while let Some(p) = candidates.pop_front() {
        let Some(revision) = publication.next_revision() else {
            p.accepted.fail(
                "worker::run -> decide",
                input::invalid("revision exhausted"),
            );
            continue;
        };
        let original = OperationResult {
            status: OperationStatus::Succeeded,
            revision,
            observed_checkpoint: checkpoint,
            affected_rows: p.mutations.len() as u64,
        };
        let envelope = match p.payload.finalize(original.clone()) {
            Ok(e) => e,
            Err(e) => {
                p.accepted.fail("worker::run -> decide", wal_rejected(e));
                continue;
            }
        };
        let size = envelope.len();
        let limit = table.service.config.write.max_group_encoded_bytes;
        if size > limit || size.saturating_add(16) > i32::MAX as u64 {
            p.accepted.fail(
                "worker::run -> decide",
                EngineError::ResourceExhausted {
                    resource: "single encoded record",
                },
            );
            continue;
        }
        if bytes.saturating_add(size) > limit
            || bytes
                .saturating_add(size)
                .saturating_add(16 * (selected.len() as u64 + 1))
                > i32::MAX as u64
        {
            #[cfg(test)]
            table.hooks.group.suffix.fetch_add(1, Ordering::Relaxed);
            candidates.push_front(p);
            break;
        }
        let result = CommitResult {
            identity: table.definition.identity().clone(),
            operation: p.accepted.operation().clone(),
            original: original.clone(),
        };
        let record = DecidedRecord {
            revision,
            schema_version: table.definition.schema_version(),
            body: RecordBody::Data {
                operation_id: p.accepted.operation().as_str().into(),
                effect_digest: p.effect_digest,
                request_digest: p.digest,
                result: original,
                mutations: p.mutations.clone(),
                payload: p.batch.clone(),
            },
        };
        // Persistent roots are staged privately. No fallible construction remains
        // on the successful WAL-to-I publication path.
        let mut next = publication.clone();
        let reservation = {
            let mut lease = p.accepted.lease.lock().unwrap_or_else(|e| e.into_inner());
            super::runs::RevisionReservation {
                raw: Some(lease.take("raw retained")),
                q: Some(Arc::new(lease.take("Q retained"))),
                workspace: p.accepted.q_workspace.load(Ordering::Acquire),
            }
        };
        if let Err(e) = next.append_reserved(
            table.definition.identity(),
            record,
            retained_budget,
            reservation,
        ) {
            p.accepted.fail("worker::run -> decide", e);
            continue;
        }
        if table.service.config.backlog.enabled
            && next.bytes.saturating_sub(publication.bytes)
                > p.accepted.bytes.load(Ordering::Acquire)
        {
            p.accepted.fail(
                "worker::run -> decide",
                EngineError::Backlog {
                    reason: "prepared record exceeds reserved completion headroom",
                },
            );
            continue;
        }
        publication = next;
        if !p.is_mutation() {
            puts.requests += 1;
            puts.preparation_queue += p.sample.preparation_queue;
            puts.preparation += p.sample.validation_digest.saturating_add(p.sample.ipc);
            puts.group_wait += decided_at.saturating_duration_since(p.ready);
        }
        sample.preparation_queue += p.sample.preparation_queue;
        sample.validation_digest += p.sample.validation_digest;
        sample.ipc += p.sample.ipc;
        sample.group_wait += decided_at.saturating_duration_since(p.ready);
        sample.rows += p.mutations.len() as u64;
        bytes += size;
        selected.push(p);
        encoded.push(envelope);
        results.push(result);
        if selected.len() == table.service.config.write.max_group_records {
            break;
        }
    }
    sample.requests = selected.len();
    sample.encoded_bytes = bytes;
    sample.finalization = start.elapsed();
    Decision {
        selected,
        suffix: candidates,
        encoded,
        publication,
        results,
        sample,
        puts,
    }
}
/// Fixed ready_at deadline. New arrivals never replace this timestamp.
pub(super) fn deadline(
    ready: tokio::time::Instant,
    config: &crate::common::config::WriteConfig,
) -> tokio::time::Instant {
    if config.wait_for_batch_on_idle {
        ready + config.group_delay
    } else {
        ready
    }
}
pub(super) async fn run(table: Arc<Table>, mut receiver: mpsc::Receiver<Work>) {
    let mut pending = VecDeque::new();
    let mut deferred = None;
    loop {
        if pending.is_empty() {
            let work = match deferred.take() {
                Some(work) => work,
                None => match receiver.recv().await {
                    Some(work) => work,
                    None => break,
                },
            };
            #[cfg(test)]
            table.hooks.group.before_head().await;
            match work {
                Work::Put(p) => pending.push_back(*p),
                Work::Mutation(prefetched) => {
                    let accepted = prefetched.accepted.clone();
                    if table.service.health.is_failed() {
                        accepted.fail("worker::run", failed());
                        continue;
                    }
                    match super::mutation::finish(*prefetched).await {
                        Ok(p) => {
                            pending.push_back(p);
                        }
                        Err(e) => {
                            accepted.fail("worker::run -> mutation::finish", e);
                            continue;
                        }
                    }
                }
            }
        }
        let collection_started = Instant::now();
        let until = deadline(
            pending.front().expect("nonempty queue").ready,
            &table.service.config.write,
        );
        while deferred.is_none()
            && pending.len() < table.service.config.write.max_group_records
            && !table.service.health.is_failed()
        {
            if pending
                .iter()
                .fold(0_u64, |bytes, item| bytes.saturating_add(item.size_hint))
                >= table.service.config.write.max_group_encoded_bytes
            {
                break;
            }
            let work = match receiver.try_recv() {
                Ok(work) => work,
                Err(mpsc::error::TryRecvError::Disconnected) => break,
                Err(mpsc::error::TryRecvError::Empty) => {
                    if tokio::time::Instant::now() >= until {
                        break;
                    }
                    tokio::select! {
                        work = receiver.recv() => match work {
                            Some(work) => work,
                            None => break,
                        },
                        _ = tokio::time::sleep_until(until) => break,
                    }
                }
            };
            match work {
                Work::Put(prepared) => pending.push_back(*prepared),
                Work::Mutation(mut prefetched) => {
                    let started = Instant::now();
                    let conflict = pending.iter().any(|prepared| {
                        prepared.mutations.iter().any(|mutation| {
                            prefetched
                                .distinct
                                .contains(mutation.primary_key.as_slice())
                        })
                    });
                    if conflict {
                        prefetched.timing.record_checks(started.elapsed());
                        deferred = Some(Work::Mutation(prefetched));
                        break;
                    }
                    let accepted = prefetched.accepted.clone();
                    match super::mutation::try_finish(prefetched, started) {
                        Ok(ControlFlow::Continue(prepared)) => pending.push_back(prepared),
                        Ok(ControlFlow::Break(prefetched)) => {
                            deferred = Some(Work::Mutation(prefetched));
                            break;
                        }
                        Err(error) => accepted.fail("worker::run -> mutation::try_finish", error),
                    }
                }
            }
        }
        let batch_wait = if table.service.config.write.wait_for_batch_on_idle {
            collection_started.elapsed()
        } else {
            Duration::ZERO
        };
        if table.service.health.is_failed() {
            for p in pending.drain(..) {
                p.accepted.fail("worker::run", failed());
            }
            continue;
        }
        let (publication, checkpoint, debt) = {
            let p = table.publication.lock().unwrap_or_else(|e| e.into_inner());
            (
                p.runs.clone(),
                p.index.view.checkpoint(),
                table
                    .maintenance
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .retained_debt(),
            )
        };
        let started = Instant::now();
        let permit = match table.service.finalizers.clone().acquire_owned().await {
            Ok(p) => p,
            Err(_) => {
                mark_service_failed(&table.service);
                continue;
            }
        };
        let work = std::mem::take(&mut pending);
        let owner = table.clone();
        let finalized = tokio::spawn(async move {
            let _permit = permit;
            let queue = started.elapsed();
            let mut d = decide(&owner, work, publication, checkpoint, debt);
            d.sample.finalize_queue = queue;
            d
        })
        .await;
        let mut decision = match finalized {
            Ok(d) => d,
            Err(_) => {
                mark_service_failed(&table.service);
                continue;
            }
        };
        decision.sample.batch_wait = batch_wait;
        pending = std::mem::take(&mut decision.suffix);
        if decision.selected.is_empty() {
            continue;
        }
        let first = decision.results[0].original.revision;
        let last = decision.publication.ingested_revision();
        let started: Vec<_> = decision
            .selected
            .iter()
            .map(|p| p.accepted.wal_started.clone())
            .collect();
        #[cfg(test)]
        if table.hooks.group.reject_next.swap(false, Ordering::AcqRel) {
            decision.encoded.clear();
        }
        let wal_started = Instant::now();
        let outcome = match table
            .service
            .wal
            .submit_encoded(decision.encoded, &started)
            .await
        {
            Ok(ticket) => ticket.wait().await,
            Err(e) => Err(ExecutionError::Append(AppendError::Rejected {
                source: Box::new(e),
            })),
        };
        let wal_elapsed = wal_started.elapsed();
        match outcome {
            Ok(receipt)
                if receipt.receipt.identity == *table.definition.identity()
                    && receipt.receipt.first_revision == first
                    && receipt.receipt.last_revision == last
                    && receipt.receipt.record_count == decision.selected.len()
                    && receipt.receipt.encoded_bytes == decision.sample.encoded_bytes =>
            {
                #[cfg(test)]
                table.hooks.before_ingest().await;
                #[cfg(test)]
                table
                    .hooks
                    .group
                    .committed(decision.puts.requests, decision.selected.len());
                decision.sample.wal = receipt.timings;
                table
                    .write_totals
                    .record_commit(&decision.puts, &decision.sample, wal_elapsed);
                let now = Instant::now();
                let old = {
                    let mut publication =
                        table.publication.lock().unwrap_or_else(|e| e.into_inner());
                    let covered = publication.index.view.checkpoint();
                    let removed = decision.publication.trim(covered);
                    table
                        .maintenance
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .remember(&removed);
                    let old = std::mem::replace(&mut publication.runs, decision.publication);
                    publication.last_write = decision.sample;
                    publication.last_write.ingestion = now.elapsed();
                    (old, removed)
                };
                // The receipt covers the complete group. Publish I before waking
                // observers so an acknowledged write is visible to a real-time read.
                drop(old);
                log::debug!(target: "kivodb::write", table:debug = table.definition.identity(),
                    first_revision = first, last_revision = last, operations = decision.selected.len();
                    "published durable write group");
                table.service.index_lane.request(&table);
                for (p, result) in decision.selected.iter().zip(decision.results) {
                    p.accepted.finish(Ok(result));
                }
            }
            result => {
                let error = match result {
                    Err(ExecutionError::Append(AppendError::Rejected { source })) => {
                        wal_rejected(*source)
                    }
                    Err(ExecutionError::Append(AppendError::OutcomeUnknown { source, .. })) => {
                        mark_service_failed(&table.service);
                        EngineError::OutcomeUnknown {
                            identity: table.definition.identity().clone(),
                            operation: decision.selected[0].accepted.operation().clone(),
                            cause: UnknownCause::Wal(Arc::from(source)),
                        }
                    }
                    _ => {
                        mark_service_failed(&table.service);
                        EngineError::OutcomeUnknown {
                            identity: table.definition.identity().clone(),
                            operation: decision.selected[0].accepted.operation().clone(),
                            cause: UnknownCause::CompletionLost,
                        }
                    }
                };
                if matches!(error, EngineError::ComponentFailed { .. }) {
                    mark_service_failed(&table.service);
                }
                for p in &decision.selected {
                    let error = match &error {
                        EngineError::OutcomeUnknown {
                            identity, cause, ..
                        } => EngineError::OutcomeUnknown {
                            identity: identity.clone(),
                            operation: p.accepted.operation().clone(),
                            cause: cause.clone(),
                        },
                        e => e.clone(),
                    };
                    p.accepted.fail("worker::run", error);
                }
            }
        }
    }
}
