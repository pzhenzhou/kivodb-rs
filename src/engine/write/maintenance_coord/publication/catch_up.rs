//! Private endpoint reduction. A retry never changes the source of a partial revision.
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use tokio::time::Instant;

use super::{Table, failed};
use crate::checkpoint::corrupt;
use crate::common::metrics::ElapsedMicros;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::resources::Loan;
use crate::storage::runs::RawRecord;
use crate::visibility::ReadView;
use crate::wal::{CommitBody, Mutation};
use crate::write::checkpoint_local::LocalProgress;
use crate::write::checkpoint_state::{CatchUp, CatchUpCursor, InProgress};
use crate::write::indexing::{self, LookupBudget};

pub(super) fn deadline() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "local catch-up",
    }
}

pub(super) struct Endpoint<'a> {
    pub view: &'a Arc<ReadView>,
    pub priority: bool,
}

/// Keep partial work for retry. Return the completed owner to the service
/// so retirement cannot hold up the equal-Q switch.
pub(super) async fn advance(
    table: &Arc<Table>,
    state: &mut CatchUp,
    target: Endpoint<'_>,
    snapshot: &Arc<DirectorySnapshot>,
    workspace: &Arc<Loan>,
    until: Instant,
    progress: &mut LocalProgress,
) -> Result<Option<InProgress>, EngineError> {
    let endpoint = target.view;
    if state.completed_h > endpoint.indexed_csn() {
        return Err(corrupt("regressing Q"));
    }
    if state.completed_h == endpoint.indexed_csn() {
        return Ok(None);
    }
    if state.work.is_none() {
        state.work = Some(InProgress {
            delta: endpoint
                .tail()
                .subinterval(state.completed_h, endpoint.indexed_csn())?,
            cursor: CatchUpCursor {
                completed_rev: state.completed_h,
                ..Default::default()
            },
            source: endpoint.clone(),
        });
    }
    let budget = indexing::lookup_budget(table)?;
    loop {
        let work = state.work.as_ref().ok_or_else(failed)?;
        if work.cursor.completed_rev == work.source.indexed_csn() {
            break;
        }
        if Instant::now() >= until {
            return Err(deadline());
        }
        let batch = stage(table, snapshot, work, &state.roots, budget)?;
        if !batch.keys.is_empty() {
            table
                .checkpoint
                .lock()
                .map_err(|_| failed())?
                .record_local(progress.sample(Some(state)));
            let lookup = target
                .priority
                .then(|| ElapsedMicros::start(&table.checkpoint_timings.priority_lookup_us));
            let results = indexing::resolve_base_for_handoff(
                table,
                snapshot.clone(),
                &batch.keys,
                workspace.clone(),
                until.into_std(),
            )
            .await?;
            drop(lookup);
            let roots = Arc::get_mut(&mut state.roots).ok_or_else(failed)?;
            roots.begin_coverage(snapshot, roots.has_no_winners());
            let mut masks = 0;
            for location in results.iter().filter_map(|(_, hit)| hit.as_ref()) {
                masks += roots.hide_survivor(&table.definition, location)?;
            }
            roots.remember_batch(snapshot, results, masks);
            state.mask_bytes += masks;
        }
        let work = state.work.as_mut().ok_or_else(failed)?;
        let roots = Arc::get_mut(&mut state.roots).ok_or_else(failed)?;
        commit(work, roots, batch.end, progress)?;
        roots.fund_handoff(&mut state.handoff, state.mask_bytes)?;
        if work.cursor.completed_rev < work.source.indexed_csn() {
            tokio::task::yield_now().await;
        }
    }
    let work = state.work.as_ref().ok_or_else(failed)?;
    let delta = work.delta.clone();
    let source = work.source.clone();
    let dirs = snapshot.clone();
    let def = table.definition.clone();
    let limit = table.service.config.write.index_workspace_bytes;
    let mut roots = state.roots.as_ref().clone();
    let queued = target
        .priority
        .then(|| (table.clone(), std::time::Instant::now()));
    state.roots = super::on_cpu(table, move || {
        let _timer = queued.as_ref().map(|(owner, start)| {
            let timings = &owner.checkpoint_timings;
            timings.priority_cpu_queue_us.fetch_add(
                u64::try_from(start.elapsed().as_micros()).unwrap_or(u64::MAX),
                Ordering::Relaxed,
            );
            ElapsedMicros::start(&timings.priority_rebind_us)
        });
        roots.rebind(
            &def,
            &dirs,
            &delta,
            source.roots(),
            source.directories().map(AsRef::as_ref),
            limit,
        )?;
        Ok::<_, EngineError>(Arc::new(roots))
    })
    .await??;
    let done = state.work.take().ok_or_else(failed)?;
    state.completed_h = done.source.indexed_csn();
    Ok(Some(done))
}

/// The end cursor is tentative until every predecessor mask succeeds.
struct Batch {
    end: CatchUpCursor,
    keys: Vec<EncodedKey>,
}

fn mutations(raw: &RawRecord) -> &[Mutation] {
    if raw.record.is_patch() {
        return &[];
    }
    match &raw.record.body {
        CommitBody::Data { mutations, .. } => mutations,
        CommitBody::Schema { .. } => &[],
    }
}

fn stage(
    table: &Table,
    snapshot: &DirectorySnapshot,
    work: &InProgress,
    roots: &crate::index::IndexSnapshot,
    mut budget: LookupBudget,
) -> Result<Batch, EngineError> {
    let cfg = &table.service.config;
    let started = Instant::now();
    let mut bytes = 0u64;
    let fragment_limit = budget.keys_left();
    let mut end = work.cursor;
    let mut keys = Vec::new();
    let mut seen = BTreeSet::new();
    let codec = KeyCodec::new(table.definition.limits());
    'batch: while end.completed_rev < work.source.indexed_csn() {
        let raw = work
            .delta
            .record(end.completed_rev + 1)
            .ok_or_else(|| corrupt("missing handoff revision"))?;
        let revisions = (end.completed_rev - work.cursor.completed_rev) as usize;
        bytes = bytes.saturating_add(raw.logical_bytes);
        if revisions > 0
            && cfg
                .write
                .index_turn_full(revisions, bytes, started.elapsed())
        {
            break;
        }
        let rows = mutations(raw);
        // Also bound a single revision made entirely of repeated or known keys.
        let limit = rows
            .len()
            .min(end.in_rev_mutation_offset.saturating_add(fragment_limit));
        for row in &rows[end.in_rev_mutation_offset..limit] {
            let logical = row.primary_key.as_slice();
            if roots.winner(logical).is_none() && seen.insert(logical) {
                if !budget.try_add(logical.len()) {
                    break 'batch;
                }
                let key = work
                    .source
                    .roots
                    .winner_key(logical)
                    .ok_or_else(|| corrupt("handoff source key absent"))?;
                keys.push(
                    codec
                        .physical_primary(&table.definition, snapshot.format.layout(), key)
                        .map_err(crate::checkpoint::key_error)?,
                );
            }
            end.in_rev_mutation_offset += 1;
        }
        if end.in_rev_mutation_offset < rows.len() {
            break;
        }
        end.completed_rev += 1;
        end.in_rev_mutation_offset = 0;
    }
    if end == work.cursor {
        return Err(corrupt("oversized handoff key"));
    }
    keys.sort_unstable();
    Ok(Batch { end, keys })
}

/// Replay only the admitted slices. A zero-row revision also owns one charge.
fn commit(
    work: &mut InProgress,
    roots: &mut crate::index::IndexSnapshot,
    end: CatchUpCursor,
    progress: &mut LocalProgress,
) -> Result<(), EngineError> {
    let cursor = &mut work.cursor;
    while *cursor != end {
        let raw = work
            .delta
            .record(cursor.completed_rev + 1)
            .ok_or_else(|| corrupt("missing handoff revision"))?;
        let rows = mutations(raw);
        let limit = if cursor.completed_rev == end.completed_rev {
            end.in_rev_mutation_offset
        } else {
            rows.len()
        };
        for row in &rows[cursor.in_rev_mutation_offset..limit] {
            roots.copy_winner(&work.source.roots, &row.primary_key)?;
        }
        if cursor.in_rev_mutation_offset == 0 {
            roots.retain_commit(raw);
        }
        progress.slices += 1;
        if limit == rows.len() {
            cursor.completed_rev += 1;
            cursor.in_rev_mutation_offset = 0;
        } else {
            cursor.in_rev_mutation_offset = limit;
        }
    }
    Ok(())
}

pub(super) fn prepare(
    state: &CatchUp,
    template: &ReadView,
    source: &ReadView,
) -> Result<Arc<ReadView>, EngineError> {
    let mut next = template.clone();
    next.tail = source
        .tail()
        .subinterval(template.checkpoint_csn(), state.completed_h)?;
    next.roots = state.roots.clone();
    next.indexed_csn = state.completed_h;
    next.view_generation = source
        .view_generation
        .checked_add(1)
        .ok_or_else(|| corrupt("index epoch overflow"))?;
    Ok(Arc::new(next))
}
