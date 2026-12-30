//! Atomic queryable-prefix publication and base PK resolution.
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::table_core::{Table, poisoned};
use crate::common::config::KivoConfig;
use crate::common::metrics::ElapsedMicros;
use crate::domain::error::EngineError;
use crate::index::IndexSnapshot;
use crate::index::snapshot::BaseInput;
use crate::resources::Retained;
pub use crate::visibility::ReadView;

pub(super) enum Mode {
    Foreground,
    Recovery,
}

pub(super) async fn turn(table: &Arc<Table>, mode: Mode) {
    if table.index_stopped.load(Ordering::Acquire) {
        return;
    }
    let captured = {
        let Ok(p) = table.publication.lock().map_err(|_| poisoned(table)) else {
            return;
        };
        let committed = p.runs.committed_csn();
        if p.index.pause.is_some()
            || (p.index.failure.is_some() && !p.index.retry.ready(Instant::now()))
            || p.index.view.indexed_csn == committed
        {
            return;
        }
        let view = p.index.view.clone();
        let pin = p.runs.pin(
            table.definition.identity().clone(),
            view.indexed_csn,
            committed,
        );
        (view, pin, committed)
    };
    let (previous, pin, captured_i) = captured;
    let pin = match pin {
        Ok(p) => p,
        Err(e) => {
            fail_at(table, e, Some(&previous), "Q build");
            return;
        }
    };
    #[cfg(test)]
    {
        let barrier = table.index_hooks.before_workspace.lock().unwrap().take();
        if let Some(barrier) = barrier {
            barrier.captured.send(()).unwrap();
            barrier.release.await.unwrap();
        }
    }
    let workspace = match table
        .service
        .q_workspace
        .borrow(table.service.config.write.index_workspace_bytes)
        .await
    {
        Ok(lease) => Arc::new(lease),
        Err(error) => {
            fail_at(table, error, Some(&previous), "Q workspace");
            return;
        }
    };
    let owner = table.clone();
    // The WAL completion owner can drop before this Q build starts.
    let _index = table.service.pressure.indexing();
    let old = previous.clone();
    let submitted = Instant::now();
    let deadline = submitted + table.service.config.checkpoint.retry_round_timeout;
    let work_lease = workspace.clone();
    let result = tokio::spawn(async move {
        #[cfg(test)]
        owner.service.executors.probe.record("index");
        let dispatch = submitted.elapsed();
        #[cfg(test)]
        {
            let hooks = owner.clone();
            tokio::task::spawn_blocking(move || hooks.index_hooks.before_build())
                .await
                .expect("index test hook");
        }
        #[cfg(test)]
        if let Some(error) = owner.index_hooks.error.lock().unwrap().take() {
            return Err(error);
        }
        let result = tokio::task::spawn_blocking(move || {
            let _workspace = work_lease;
            let result = crate::index::snapshot::build_at(
                &old.roots,
                &old.schema,
                old.directories().map(AsRef::as_ref),
                &pin,
                &owner.service.config.write,
                || owner.index_stopped.load(Ordering::Acquire) || Instant::now() >= deadline,
            );
            match result {
                Err(EngineError::Closed) if !owner.index_stopped.load(Ordering::Acquire) => {
                    Err(EngineError::MaintenanceDeadline { phase: "Q build" })
                }
                result => result,
            }
        })
        .await
        .map_err(|e| EngineError::ComponentFailed {
            component: "index",
            reason: e.to_string(),
        })??;
        Ok((result, dispatch))
    })
    .await;
    let (mut built, dispatch) = match result {
        Ok(Ok(b)) => b,
        Ok(Err(EngineError::Closed)) if table.index_stopped.load(Ordering::Acquire) => return,
        Ok(Err(e)) => {
            fail_at(table, e, Some(&previous), "Q build");
            return;
        }
        Err(e) => {
            fail(
                table,
                EngineError::ComponentFailed {
                    component: "index",
                    reason: e.to_string(),
                },
            );
            return;
        }
    };
    if let Some(directories) = &previous.directories {
        let resolved = {
            let _timer = ElapsedMicros::start(&table.index_base_lookup_us);
            resolve_base(
                table,
                BaseInput::Foreground {
                    previous: &previous.roots,
                    new_keys: &built.new_keys,
                },
                directories.clone(),
                &mut built.roots,
                workspace,
                deadline,
            )
            .await
        };
        match resolved {
            Ok(bytes) => built.overlay_bytes = bytes,
            Err(EngineError::Closed) if table.index_stopped.load(Ordering::Acquire) => return,
            Err(error) => {
                fail_at(table, error, Some(&previous), "Q lookup");
                return;
            }
        }
    }
    #[cfg(test)]
    if table.index_hooks.fail.swap(false, Ordering::AcqRel) {
        fail(
            table,
            EngineError::Corruption {
                reason: "injected field build failure".into(),
            },
        );
        let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        return;
    }
    let shrinks = std::mem::take(&mut built.shrinks);
    let mut needed = built.overlay_bytes;
    let generation = Arc::new(std::sync::OnceLock::new());
    if needed > 0 && !shrinks.is_empty() {
        needed += 16384;
        let spare = shrinks
            .iter()
            .map(|(claim, cost)| claim.amount("Q retained").saturating_sub(*cost))
            .sum::<u64>();
        if spare < needed {
            fail_at(
                table,
                EngineError::ResourceExhausted {
                    resource: "Q mask generation",
                },
                Some(&previous),
                "Q build",
            );
            return;
        }
        built.roots.retain_generation(generation.clone());
    }
    match publish(table, &previous, captured_i, built, dispatch) {
        Ok(replaced) => {
            // Publication accepted this input. Until now a stale build could
            // still need every byte for a retry against a different base.
            let mut masks: Option<crate::resources::Lease> = None;
            for (lease, actual) in shrinks {
                if needed > 0 {
                    let bytes = needed.min(lease.amount("Q retained").saturating_sub(actual));
                    if bytes > 0 {
                        let part = lease.split_amount("Q retained", bytes);
                        if let Some(owner) = &mut masks {
                            owner.merge(part)
                        } else {
                            masks = Some(part);
                        }
                        needed -= bytes;
                    }
                }
                lease.shrink("Q retained", actual);
            }
            if let Some(owner) = masks {
                assert!(generation.set(owner).is_ok());
            }
            if matches!(mode, Mode::Foreground) {
                table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
                table.service.maintenance_lane.request(table);
            }
            let _ = tokio::task::spawn_blocking(move || drop((replaced, previous))).await;
        }
        Err(rejected) => {
            let (error, built) = *rejected;
            if let Some(error) = error {
                fail(table, error);
            }
            let _ = tokio::task::spawn_blocking(move || drop((built, previous))).await;
        }
    }
}

/// One exact lookup slice. The output buffers can coexist even when the
/// primary is short and its predecessor has maximum-length cluster bounds.
#[derive(Clone, Copy)]
pub(super) struct LookupBudget {
    keys_left: usize,
    bytes_left: u64,
}

impl LookupBudget {
    const COVERED: u64 = 17_488;
    const UNCOVERED: u64 = 1_280;

    fn cost(len: usize) -> u64 {
        (len as u64)
            .saturating_mul(7)
            .saturating_add(Self::COVERED + Self::UNCOVERED)
    }

    pub(super) fn new(config: &KivoConfig, max_key_bytes: usize) -> Option<Self> {
        let workspace = config.write.index_workspace_bytes;
        let bytes_left = (workspace / 8).min(8 << 20);
        if Self::cost(max_key_bytes) > bytes_left {
            return None;
        }
        // The covered result (4K + fixed) dominates the fallback (3K + fixed).
        let max_result = 4 * max_key_bytes as u64 + Self::COVERED;
        let keys_left = config.lookup_key_limit(max_result);
        (keys_left > 0).then_some(Self {
            keys_left,
            bytes_left,
        })
    }

    pub(super) fn keys_left(&self) -> usize {
        self.keys_left
    }

    pub(super) fn try_add(&mut self, encoded_len: usize) -> bool {
        let bytes = Self::cost(encoded_len);
        if self.keys_left == 0 || self.bytes_left < bytes {
            return false;
        }
        self.keys_left -= 1;
        self.bytes_left -= bytes;
        true
    }
}

pub(super) fn lookup_budget(table: &Table) -> Result<LookupBudget, EngineError> {
    LookupBudget::new(
        &table.service.config,
        table.definition.limits().max_key_bytes,
    )
    .ok_or(EngineError::ResourceExhausted {
        resource: "Q lookup slice",
    })
}

pub(super) async fn resolve_base(
    table: &Arc<Table>,
    input: BaseInput<'_>,
    snapshot: Arc<crate::directory::DirectorySnapshot>,
    roots: &mut IndexSnapshot,
    workspace: Arc<crate::resources::Loan>,
    deadline: Instant,
) -> Result<u64, EngineError> {
    snapshot.validate(&table.definition)?;
    let source = table.pk_source.lock().map_err(|_| poisoned(table))?.clone();
    if snapshot.checkpoint == 0 && !source.available() {
        return Ok(0);
    }
    let schema = &table.definition;
    let layout = snapshot.format.layout();
    let mut bytes = 0_u64;
    let empty = IndexSnapshot::default();
    let (prior, keys, rebased) = match input {
        BaseInput::Foreground { previous, new_keys } => (previous, new_keys, None),
        BaseInput::Rebased => (&empty, &[][..], Some(roots.rebase_keys())),
    };
    roots.begin_coverage(&snapshot, prior.has_no_winners());
    let mut keys_left = keys
        .iter()
        .chain(rebased.iter().flat_map(|keys| keys.iter()));
    let mut next = keys_left.next();
    let budget = lookup_budget(table)?;
    let codec = crate::index::KeyCodec::new(schema.limits());
    while next.is_some() {
        let mut slice = budget;
        let mut keys = Vec::new();
        // The physical permutation preserves the encoded length.
        while let Some(key) = next
            && slice.try_add(key.as_bytes().len())
        {
            keys.push(codec.physical_primary(schema, layout, key).map_err(|e| {
                EngineError::Corruption {
                    reason: e.to_string(),
                }
            })?);
            next = keys_left.next();
        }
        if keys.is_empty() {
            return Err(crate::checkpoint::corrupt("oversized indexed key"));
        }
        keys.sort_unstable();
        if rebased.is_none() && table.index_stopped.load(Ordering::Acquire) {
            return Err(EngineError::Closed);
        }
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline { phase: "Q lookup" });
        }
        let results = lookup(
            table,
            &source,
            snapshot.clone(),
            &keys,
            workspace.clone(),
            deadline,
        )
        .await?;
        let mut masks = 0;
        for location in results.iter().filter_map(|(_, hit)| hit.as_ref()) {
            masks += if rebased.is_some() {
                roots.hide_survivor(schema, location)?
            } else {
                roots.hide_base(schema, location, prior)?
            };
        }
        let evidence = roots.remember_batch(&snapshot, results, masks);
        bytes += masks;
        if rebased.is_some() {
            roots.bound_coverage(bytes);
        } else {
            bytes += evidence;
        }
    }
    Ok(bytes)
}

/// A confirmed owner drains even when foreground indexing has stopped.
pub(super) async fn resolve_base_for_handoff(
    table: &Table,
    snapshot: Arc<crate::directory::DirectorySnapshot>,
    keys: &[crate::index::EncodedKey],
    workspace: Arc<crate::resources::Loan>,
    deadline: Instant,
) -> Result<crate::index::base::PkResults, EngineError> {
    let source = table
        .pk_source
        .lock()
        .map_err(|_| crate::write::failed())?
        .clone();
    lookup(table, &source, snapshot, keys, workspace, deadline).await
}

async fn lookup(
    table: &Table,
    source: &Arc<dyn crate::index::base::PkSnapshot>,
    snapshot: Arc<crate::directory::DirectorySnapshot>,
    keys: &[crate::index::EncodedKey],
    workspace: Arc<crate::resources::Loan>,
    deadline: Instant,
) -> Result<crate::index::base::PkResults, EngineError> {
    let checkpoint = snapshot.checkpoint;
    let deadline = tokio::time::Instant::from_std(deadline);
    let results = tokio::time::timeout_at(
        deadline,
        source.lookup_batch(crate::index::base::PkRequest {
            snapshot,
            keys: keys.to_vec(),
            output_bytes: table.service.config.write.index_workspace_bytes,
            deadline,
            lease: Retained::from_arc(workspace),
        }),
    )
    .await
    .map_err(|_| EngineError::MaintenanceDeadline { phase: "Q lookup" })??;
    if results.len() != keys.len() || results.iter().zip(keys).any(|((key, _), want)| key != want) {
        return Err(crate::checkpoint::corrupt("PK lookup result association"));
    }
    for (_, value) in &results {
        if let Some(location) = value
            && (location.stamp.csn == 0
                || location.stamp.csn > checkpoint
                || location.ordinal >= location.state.data().row_count()
                || location.file_key.file_id() != location.state.data().file_id()
                || location.file_key.cluster_min() != location.state.data().cluster_bounds().0
                || location.state.data().schema() != table.definition.fingerprint()
                || matches!(
                    location.state.deleted().mode(),
                    crate::storage::analytics::SelectionMode::All
                ))
        {
            return Err(crate::checkpoint::corrupt(
                "PK lookup stamp/schema/deletion",
            ));
        }
    }
    if tokio::time::Instant::now() >= deadline {
        return Err(EngineError::MaintenanceDeadline { phase: "Q lookup" });
    }
    Ok(results)
}

// Return all rejected owners to the caller for release outside the publication
// lock and on the blocking lane. No publication field is changed on rejection.
fn publish(
    table: &Table,
    previous: &ReadView,
    captured_i: u64,
    built: crate::index::snapshot::Built,
    dispatch: Duration,
) -> Result<Arc<ReadView>, Box<(Option<EngineError>, crate::index::snapshot::Built)>> {
    let publish_start = Instant::now();
    let replaced = {
        let Ok(mut p) = table.publication.lock() else {
            return Err(Box::new((Some(poisoned(table)), built)));
        };
        if table.index_stopped.load(Ordering::Acquire)
            || p.index.pause.is_some()
            || !same_input(&p.index.view, previous)
            || built.through <= previous.indexed_csn
            || built.through > captured_i
            || captured_i > p.runs.committed_csn()
        {
            p.index.sample.stale_builds += 1;
            return Err(Box::new((None, built)));
        }
        let tail = match p.runs.pin(
            table.definition.identity().clone(),
            previous.checkpoint_csn(),
            built.through,
        ) {
            Ok(p) => p,
            Err(e) => return Err(Box::new((Some(e), built))),
        };
        let view = Arc::new(ReadView {
            protection: previous.protection.clone(),
            reader: None,
            schema: previous.schema.clone(),
            history_format: previous.history_format.clone(),
            base: previous.base.clone(),
            directories: previous.directories.clone(),
            view_generation: previous.view_generation + 1,
            indexed_csn: built.through,
            roots: Arc::new(built.roots),
            tail,
        });
        if p.index
            .sample
            .failed_interval
            .is_none_or(|(_, end)| built.through >= end)
        {
            p.index.failure = None;
            p.index.sample.failure_phase = None;
            p.index.sample.failed_interval = None;
            p.index.retry.success();
        }
        let sample = &mut p.index.sample;
        sample.publications += 1;
        sample.revisions += built.revisions as u64;
        sample.mutations += built.rows;
        sample.input_bytes += built.bytes;
        let map_bytes = view
            .roots
            .updates()
            .member_map_charge()
            .saturating_sub(previous.roots.updates().member_map_charge());
        sample.member_map_bytes = sample.member_map_bytes.saturating_add(map_bytes);
        sample.cpu += built.cpu;
        sample.dispatch += dispatch;
        sample.max_microbatch = sample.max_microbatch.max(built.revisions);
        sample.last_microbatch = built.revisions;
        sample.soft_overruns += u64::from(built.overrun);
        p.index.indexed_raw_bytes = p.runs.prefix_bytes(view.indexed_csn());
        p.index.anchor_raw_bytes = p.index.anchor_raw_bytes.saturating_add(built.bytes);
        p.index.anchor_rows = p.index.anchor_rows.saturating_add(built.rows);
        let cp_cfg = &table.service.config.checkpoint;
        if (p.index.anchor_raw_bytes >= cp_cfg.batch_bytes
            || p.index.anchor_rows >= cp_cfg.batch_rows)
            && p.index.anchors.len() < cp_cfg.max_anchors
            && p.index
                .anchors
                .back()
                .is_none_or(|last| last.indexed_csn < view.indexed_csn())
        {
            p.index.anchor_epoch += 1;
            p.index.anchors.push_back(super::lanes::CheckpointAnchor {
                indexed_csn: view.indexed_csn(),
            });
            p.index.anchor_raw_bytes = 0;
            p.index.anchor_rows = 0;
        }
        let old = std::mem::replace(&mut p.index.view, view);
        p.index.sample.publication += publish_start.elapsed();
        old
    };
    log::debug!(target: "kivodb::write", table:debug = table.definition.identity(),
        indexed = built.through; "published indexed prefix");
    Ok(replaced)
}
fn same_input(current: &ReadView, expected: &ReadView) -> bool {
    current.identity() == expected.identity()
        && current.schema == expected.schema
        && current.base == expected.base
        && match (&current.directories, &expected.directories) {
            (Some(a), Some(b)) => Arc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        }
        && current.view_generation == expected.view_generation
        && current.indexed_csn == expected.indexed_csn
}
#[track_caller]
fn fail(table: &Table, error: EngineError) {
    fail_at(table, error, None, "Q build");
}
#[track_caller]
fn fail_at(table: &Table, error: EngineError, expected: Option<&ReadView>, phase: &'static str) {
    let Ok(mut p) = table.publication.lock().map_err(|_| poisoned(table)) else {
        return;
    };
    if !matches!(
        error,
        EngineError::Corruption { .. } | EngineError::ComponentFailed { .. }
    ) && error.retry_class() != crate::api::RetryClass::Lifecycle
        && expected.is_some_and(|view| !same_input(&p.index.view, view))
    {
        p.index.sample.stale_builds += 1;
        return;
    }
    p.index.sample.failure_epoch = p.index.sample.failure_epoch.saturating_add(1);
    p.index.sample.failed_interval = Some((p.index.view.indexed_csn + 1, p.runs.committed_csn()));
    p.index.retry.fail(
        error.clone(),
        1,
        &table.service.config.checkpoint,
        Instant::now(),
    );
    p.index.failure = Some(error.clone());
    p.index.sample.failure_phase = Some(phase);
    drop(p);
    crate::common::log::failure(
        "kivodb::write",
        "indexing::turn",
        table.definition.identity(),
        phase,
        &error,
    );
    table.index_changed.send_modify(|n| *n = n.wrapping_add(1));
}

/// Timer entry: a failure keeps admission closed until a complete Q publication.
pub(super) fn retry_due(table: &Table) -> bool {
    let Ok(p) = table.publication.lock().map_err(|_| poisoned(table)) else {
        return false;
    };
    p.index.pause.is_none() && p.index.failure.is_some() && p.index.retry.ready(Instant::now())
}

/// Resume only the failure observed by the caller. This does not clear the
/// failed interval or change the outcome of an already completed waiter.
pub(super) fn resume_indexing_at(
    table: &Arc<Table>,
    expected_failure_epoch: u64,
) -> Result<(), EngineError> {
    {
        let gate = table.gate.lock().map_err(|_| poisoned(table))?;
        if gate.closed {
            return Err(EngineError::Closed);
        }
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        let mut p = table.publication.lock().map_err(|_| poisoned(table))?;
        if p.index.sample.failure_epoch != expected_failure_epoch {
            return Err(EngineError::Conflict {
                reason: "stale indexing failure epoch".into(),
            });
        }
        if let Some(operation) = &gate.drop_pending {
            return Err(EngineError::DropPending {
                operation: operation.clone(),
            });
        }
        if let Some(error) = &p.index.failure {
            if matches!(error, EngineError::Unsupported { .. })
                && p.index.view.checkpoint_csn() > 0
                && !table
                    .pk_source
                    .lock()
                    .map_err(|_| poisoned(table))?
                    .available()
            {
                return Err(error.clone());
            }
            if !matches!(
                error.retry_class(),
                crate::api::RetryClass::Transient | crate::api::RetryClass::Capacity
            ) && !matches!(error, EngineError::Unsupported { .. })
            {
                return Err(error.clone());
            }
            p.index.retry.resume_now(Instant::now());
        }
    }
    table.service.index_lane.request(table);
    Ok(())
}
