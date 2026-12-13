//! Private endpoint reduction. A retry never changes the source of a partial revision.
use std::sync::Arc;

use tokio::time::Instant;

use super::{Table, failed};
use crate::checkpoint::corrupt;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::index::KeyCodec;
use crate::resources::Loan;
use crate::visibility::ReadView;
use crate::wal::RecordBody;
use crate::write::checkpoint_state::{CatchUp, CatchUpCursor, InProgress};
use crate::write::indexing;

pub(super) fn deadline() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "local catch-up",
    }
}

pub(super) async fn advance(
    table: &Table,
    state: &mut CatchUp,
    endpoint: Arc<ReadView>,
    snapshot: &Arc<DirectorySnapshot>,
    workspace: &Arc<Loan>,
    until: Instant,
    progress: &mut crate::write::checkpoint_local::LocalProgress,
) -> Result<(), EngineError> {
    if state.completed_h > endpoint.queryable() {
        return Err(corrupt("regressing Q"));
    }
    if state.completed_h == endpoint.queryable() {
        return Ok(());
    }
    if state.work.is_none() {
        state.work = Some(InProgress {
            delta: endpoint
                .tail()
                .subinterval(state.completed_h, endpoint.queryable())?,
            cursor: CatchUpCursor {
                completed_rev: state.completed_h,
                ..Default::default()
            },
            source: endpoint,
            working: (*state.roots).clone(),
        });
    }
    let cfg = &table.service.config.write;
    let width = indexing::lookup_width(table)?;
    let mut started = Instant::now();
    let mut revisions = 0;
    let mut bytes = 0u64;
    loop {
        let work = state.work.as_mut().ok_or_else(failed)?;
        if work.cursor.completed_rev == work.source.queryable() {
            break;
        }
        if Instant::now() >= until {
            return Err(deadline());
        }
        let cursor = &mut work.cursor;
        let raw = work
            .delta
            .record(cursor.completed_rev + 1)
            .cloned()
            .ok_or_else(|| corrupt("missing handoff revision"))?;
        let rows = match &raw.record.body {
            RecordBody::Data { mutations, .. } => mutations.as_slice(),
            RecordBody::Schema { .. } => &[],
        };
        let end = rows
            .len()
            .min(cursor.in_rev_mutation_offset.saturating_add(width));
        let slice = &rows[cursor.in_rev_mutation_offset..end];
        let mut keys = Vec::with_capacity(slice.len());
        let schema = &table.definition;
        let codec = KeyCodec::new(schema.limits());
        for m in slice {
            let logical = m.primary_key.as_slice();
            let (key, _) = work
                .source
                .roots
                .primary()
                .get_key_value(logical)
                .ok_or_else(|| corrupt("handoff source key absent"))?;
            if !work.working.primary().contains_key(logical) {
                keys.push(
                    codec
                        .physical_primary(schema, snapshot.format.layout(), key)
                        .map_err(crate::checkpoint::key_error)?,
                );
            }
        }
        if !keys.is_empty() {
            keys.sort_unstable();
            keys.dedup();
            table
                .checkpoint
                .lock()
                .map_err(|_| failed())?
                .record_local(progress.sample(Some(state)));
            let work = state.work.as_mut().ok_or_else(failed)?;
            let results = indexing::resolve_base_for_handoff(
                table,
                snapshot.clone(),
                &keys,
                workspace.clone(),
                until.into_std(),
            )
            .await?;
            for (_, location) in results {
                if let Some(location) = location {
                    work.working.hide_base(schema, &location, &state.roots)?;
                }
            }
        }
        let work = state.work.as_mut().ok_or_else(failed)?;
        let cursor = &mut work.cursor;
        // All keys exist in the fixed endpoint and all masks have succeeded.
        for m in slice {
            work.working
                .copy_winner(&work.source.roots, &m.primary_key)?;
        }
        if cursor.in_rev_mutation_offset == 0 {
            work.working.retain_revision(&raw);
        }
        cursor.in_rev_mutation_offset = end;
        if end == rows.len() {
            cursor.completed_rev = raw.record.revision;
            cursor.in_rev_mutation_offset = 0;
            revisions += 1;
            bytes = bytes.saturating_add(raw.logical_bytes);
        }
        progress.slices += 1;
        if end < rows.len() || cfg.index_turn_full(revisions, bytes, started.elapsed()) {
            tokio::task::yield_now().await;
            started = Instant::now();
            revisions = 0;
            bytes = 0;
        }
    }
    let done = state.work.take().ok_or_else(failed)?;
    state.completed_h = done.source.queryable();
    let old = std::mem::replace(&mut state.roots, Arc::new(done.working));
    super::release_roots(table, (old, done.source, done.delta)).await;
    Ok(())
}

pub(super) struct PreparedView {
    pub view: Arc<ReadView>,
    pub lease_bytes: u64,
}

pub(super) fn prepare(
    state: &mut CatchUp,
    template: &ReadView,
    source: &ReadView,
) -> Result<PreparedView, EngineError> {
    let bytes = Arc::make_mut(&mut state.roots).adopt_overlay_handoff(&state.handoff)?;
    let mut next = template.clone();
    next.tail = source
        .tail()
        .subinterval(template.checkpoint(), state.completed_h)?;
    next.roots = state.roots.clone();
    next.queryable = state.completed_h;
    next.epoch = source
        .epoch
        .checked_add(1)
        .ok_or_else(|| corrupt("index epoch overflow"))?;
    Ok(PreparedView {
        view: Arc::new(next),
        lease_bytes: bytes,
    })
}
