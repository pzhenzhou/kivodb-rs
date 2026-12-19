//! Per-history compaction catalog load, selection, build, and scheduling runner.
use std::sync::Arc;

use tokio::time::Instant;

use super::compaction_state::Admission;
#[cfg(test)]
pub(in crate::write) use super::compaction_state::PauseReason;
#[cfg(test)]
pub(in crate::write) use super::compaction_state::Sample;
#[cfg(test)]
pub(in crate::write) use super::compaction_state::State;
#[cfg(test)]
pub(crate) use super::table_core::compaction_lock as lock;
use super::table_core::{
    Table, compaction_accounting as accounting, compaction_lock, compaction_update as update,
    reserve_compaction_workspace,
};
use crate::checkpoint;
use crate::checkpoint::compaction::catalog::Catalog;
use crate::checkpoint::compaction::plan::Candidate;
use crate::checkpoint::compaction::{Readers, select};
#[cfg(test)]
use crate::common::config::CompactionConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::resources::Retained;

pub(super) async fn ensure_catalog(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
) -> Result<Arc<Catalog>, EngineError> {
    if let Some(catalog) = compaction_lock(table)?.catalog_for(snapshot.generation)? {
        return Ok(catalog);
    }
    let config = &table.service.config.compaction;
    let account = accounting(table)?;
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let loaded = match account.reserve(config.catalog_bytes.min(config.memory_bytes / 16)) {
        Ok(scratch) => {
            Catalog::load(
                readers.files.as_ref(),
                snapshot.clone(),
                config,
                deadline,
                Retained::from_arc(scratch),
                Some(account.clone()),
            )
            .await
        }
        Err(error) => Err(error),
    };
    match loaded {
        Ok(catalog) => {
            catalog.seed_schema(
                &table.definition,
                table.service.config.compaction_canonical_target(),
            );
            let catalog = Arc::new(catalog);
            {
                let publication = table
                    .publication
                    .lock()
                    .map_err(|_| checkpoint::corrupt("publication poisoned"))?;
                if publication
                    .index
                    .view
                    .directories()
                    .is_none_or(|current| current.generation != catalog.generation.0)
                {
                    return Err(EngineError::Conflict {
                        reason: "head advanced during catalog load".into(),
                    });
                }
            }
            update(table, |state| state.install_catalog(catalog.clone()))?;
            Ok(catalog)
        }
        Err(error) => {
            update(table, |state| {
                state.record_catalog_failure(error.clone());
                Ok(())
            })?;
            Err(error)
        }
    }
}

#[cfg(test)]
pub(in crate::write) async fn prepare(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
) -> Result<Option<Candidate>, EngineError> {
    prepare_selection(table, snapshot, readers, Request::Explicit).await
}

async fn prepare_selection(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
    request: Request,
) -> Result<Option<Candidate>, EngineError> {
    let config = &table.service.config.compaction;
    // Data and its format-bound artifacts must fit the rewrite target.
    // The single PK delta for all relocated rows has a separate object cap.
    let artifacts = snapshot.format.limits().max_artifact_bytes();
    if config.target_bytes < artifacts {
        update(table, |state| {
            state.mark_capacity_conflict();
            Ok(())
        })?;
        return Err(checkpoint::capacity(
            "compaction target_bytes below format artifact caps",
            artifacts,
            config.target_bytes,
        ));
    }
    let catalog = ensure_catalog(table, snapshot, readers).await?;
    let now = Instant::now();
    let Admission {
        threshold,
        quiet,
        serve_dead,
        mut settings,
        moved_rows,
        excluded,
    } = update(table, |state| state.begin_selection(config, now))?;
    let moved_rows = crate::directory::bbtree::persist::relocation_limit(
        moved_rows,
        table.service.config.exact_limits().write_ipc,
    )?;
    settings.memory_bytes = settings
        .memory_bytes
        .min(table.service.config.checkpoint.memory_bytes);
    // Keep the configured policy identity stable while the adaptive input budget changes.
    settings.min_budget_bytes = settings.min_budget_bytes.min(settings.input_bytes);
    let deadline = now + table.service.config.checkpoint.retry_round_timeout;
    let work = catalog.clone();
    let cpu = table
        .service
        .maintenance_cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(checkpoint::worker_error)?;
    let workspace = reserve_compaction_workspace(table)?;
    let mut policy_exclusions = 0;
    let mut selected = {
        let _cpu = cpu;
        let _workspace = workspace;
        select::choose_for_rewrite(
            &work,
            select::Limits {
                config: &settings,
                canonical_target: table.service.config.compaction_canonical_target(),
            },
            threshold,
            serve_dead,
            moved_rows,
            deadline,
            |candidate| {
                let id = &candidate.identity;
                if !allow_rewrite(
                    request,
                    quiet,
                    candidate,
                    config.deleted_percent,
                    work.generation,
                ) {
                    policy_exclusions += 1;
                    return true;
                }
                excluded.iter().any(|old| {
                    old.inputs == id.inputs && old.cuts == id.cuts && old.layout == id.layout
                })
            },
        )?
    };
    selected.policy_exclusions = policy_exclusions;
    let account = accounting(table)?;
    if let Some(candidate) = &mut selected.candidate {
        let bounds_bytes = candidate
            .estimated
            .iter()
            .chain(&candidate.protected)
            .map(|bounds| bounds.min.len() + bounds.max.len() + 48)
            .sum::<usize>();
        let reference_bytes = candidate
            .reference
            .iter()
            .map(|range| range.bounds.min.len() + range.bounds.max.len() + 64)
            .sum::<usize>();
        candidate.allocation = Some(account.reserve(
            candidate.identity.bytes()
                + (bounds_bytes + reference_bytes + candidate.inputs.len() * 16) as u64,
        )?);
    }
    update(table, |state| {
        state.commit_selection(
            &selected,
            threshold,
            catalog.generation,
            config,
            table.service.config.analytics_write.retry_attempts,
            &account,
        )
    })?;
    Ok(selected.candidate)
}

fn allow_rewrite(
    request: Request,
    quiet: bool,
    candidate: &Candidate,
    percent: u64,
    generation: crate::checkpoint::compaction::catalog::Generation,
) -> bool {
    request == Request::Explicit || quiet || select::worth_rewrite(candidate, percent, generation)
}

fn finish_check(table: &Table, error: Option<&EngineError>) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| state.complete_check(error, config))?;
    let work = super::table_core::compaction_work(table)?;
    work.lock().map_err(|_| crate::write::failed())?.settled();
    Ok(())
}

#[cfg(test)]
pub(in crate::write) fn finished(
    table: &Table,
    candidate: &Candidate,
    error: Option<&EngineError>,
    config: &CompactionConfig,
) -> Result<(), EngineError> {
    update(table, |state| state.finish(candidate, error, config))
}

#[cfg(test)]
pub(in crate::write) fn installed(
    table: &Table,
    catalog: Option<Result<Arc<Catalog>, EngineError>>,
    flushed: bool,
    uploaded: Option<u64>,
) -> Result<(), EngineError> {
    let config = &table.service.config.compaction;
    update(table, |state| {
        state.record_installed(&catalog, flushed, uploaded, config)
    })
}

#[cfg(test)]
pub(in crate::write) fn needs_check(table: &Table) -> bool {
    compaction_lock(table).is_ok_and(|state| state.is_dirty())
}

#[cfg(test)]
pub(in crate::write) fn sample(table: &Table) -> Result<Sample, EngineError> {
    let config = &table.service.config.compaction;
    Ok(compaction_lock(table)?.sample(config)?.0)
}

#[cfg(test)]
pub(in crate::write) fn work(
    table: &Table,
) -> Result<Arc<std::sync::Mutex<super::compaction_state::Work>>, EngineError> {
    super::table_core::compaction_work(table)
}

#[cfg(test)]
pub(in crate::write) fn replace_candidate_for_test(table: &Table, candidate: Candidate) {
    State::apply_test_candidate(&table.compaction, candidate);
}

#[cfg(test)]
pub(in crate::write) fn test_commit_limits(table: &Table, limits: [u64; 3]) {
    State::apply_test_commit_limits(&table.compaction, limits);
}

mod schedule;
pub(super) use schedule::{Request, request, stop_queued};

mod work;
pub(super) use work::{close_work, handoff};

#[test]
fn compaction_override_cools_for_one_generation_unless_urgent_quiet_or_explicit() {
    use crate::checkpoint::compaction::catalog::{FileChange, Generation};
    use crate::checkpoint::compaction::tests::{catalog, entry, with_override};
    let base = entry("a", 1, 10, 10, 0, 1000);
    let config = CompactionConfig::default();
    let mut cat = catalog(std::slice::from_ref(&base));
    for (generation, bytes, eligible) in [
        (2, 500, false),
        (3, 500, true),
        (4, 600, false),
        (5, 1000, true),
    ] {
        let file = with_override(&base, bytes);
        cat = cat
            .apply(
                Generation(generation),
                &[FileChange {
                    key: file.key.clone(),
                    value: Some(file.state.clone()),
                    floor: None,
                }],
                u64::MAX,
            )
            .unwrap();
        let input = cat.entries.values().next().unwrap().clone();
        let plan = select::evaluate(
            vec![input.clone()],
            &[input],
            &config,
            config.fan_in,
            false,
            &[],
        )
        .unwrap()
        .candidate()
        .unwrap();
        let allow = |request, quiet| {
            allow_rewrite(
                request,
                quiet,
                &plan,
                config.deleted_percent,
                cat.generation,
            )
        };
        assert_eq!(allow(Request::Automatic, false), eligible);
        assert!(allow(Request::Automatic, true));
        assert!(allow(Request::Explicit, false));
    }
}
