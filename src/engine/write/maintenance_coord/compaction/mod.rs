//! Per-history compaction catalog load, selection, build, and scheduling runner.
use std::sync::Arc;

use tokio::time::Instant;

#[cfg(test)]
pub(in crate::write) use super::compaction_state::PauseReason;
#[cfg(test)]
pub(in crate::write) use super::compaction_state::Sample;
#[cfg(test)]
pub(in crate::write) use super::compaction_state::State;
use super::compaction_state::{Admission, Outcome};
#[cfg(test)]
pub(crate) use super::table_core::compaction_lock as lock;
use super::table_core::{
    Table, compaction_accounting as accounting, compaction_lock, compaction_update as update,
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
    let state = compaction_lock(table)?;
    let start = state.window_start();
    let existing = state.catalog_for(snapshot.generation)?;
    if let Some(catalog) = &existing
        && (!catalog.paged() || (catalog.window_start == start && !catalog.entries.is_empty()))
    {
        return Ok(catalog.clone());
    }
    let config = &table.service.config.compaction;
    let account = accounting(table)?;
    let deadline = Instant::now() + table.service.config.checkpoint.retry_round_timeout;
    let loaded = if let Some(catalog) = existing {
        Ok((*catalog).clone())
    } else {
        match account.reserve(config.catalog_bytes.min(config.memory_bytes / 16)) {
            Ok(scratch) => {
                Catalog::load(
                    readers.files.as_ref(),
                    snapshot.clone(),
                    config,
                    table.service.config.checkpoint.rows_per_file,
                    deadline,
                    Retained::from_arc(scratch),
                    Some(account.clone()),
                )
                .await
            }
            Err(error) => Err(error),
        }
    };
    let loaded = match loaded {
        Ok(catalog) if catalog.paged() => {
            let settings = config.clone();
            let permit = table
                .service
                .maintenance_cpu
                .clone()
                .acquire_owned()
                .await
                .map_err(checkpoint::worker_error)?;
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                catalog.window(start, &settings)
            })
            .await
            .map_err(checkpoint::worker_error)?
        }
        other => other,
    };
    match loaded {
        Ok(mut catalog) => {
            catalog.recover_ordinals(&table.definition);
            catalog.seed_schema(&table.definition, &table.service.config);
            let catalog = Arc::new(catalog);
            {
                let publication = table
                    .publication
                    .lock()
                    .map_err(|_| crate::write::failed())?;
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
    prepare_selection(table, snapshot, readers, false).await
}

// One admitted job owns all work on its inputs, including persisted patches.
async fn choose_job(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
    automatic: bool,
) -> Result<Outcome, EngineError> {
    let config = &table.service.config.compaction;
    let catalog = ensure_catalog(table, snapshot.clone(), readers).await?;
    let ordinal = || super::compaction_state::Batch::select(&catalog, config);
    let urgent = catalog.ordinal_due
        && !catalog.entries.values().any(|f| f.live() == 0)
        && ordinal().is_some_and(|batch| batch.urgent());
    let admit = || {
        update(table, |state| {
            state.admit_ordinal(
                ordinal(),
                catalog.generation,
                config,
                table.service.config.analytics_write.retry_attempts,
            )
        })
    };
    if urgent && let Some(score) = admit()? {
        return Ok(Outcome::Admitted(score));
    }
    match prepare_selection(table, snapshot, readers, automatic).await {
        Ok(Some(candidate)) => return Ok(Outcome::Admitted(candidate.score)),
        Err(EngineError::ResourceExhausted {
            resource: "compaction rolling IO budget",
        })
        | Ok(None) => {}
        Err(error) => return Err(error),
    }
    if catalog.ordinal_due
        && !urgent
        && let Some(score) = admit()?
    {
        return Ok(Outcome::Admitted(score));
    }
    update(table, |state| Ok(state.finish_search(config)))
}

pub(super) fn account_headroom(table: &Table) -> Result<u64, EngineError> {
    let account = accounting(table)?;
    Ok(account.available())
}

async fn prepare_selection(
    table: &Arc<Table>,
    snapshot: Arc<DirectorySnapshot>,
    readers: &Readers,
    automatic: bool,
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
    let exact = crate::directory::checkpoint::RelocationCost::capture(
        &snapshot,
        super::table_core::exact_rewrite_requested(table)?,
    );
    let catalog = ensure_catalog(table, snapshot, readers).await?;
    let account = accounting(table)?;
    let free = account.available();
    let now = Instant::now();
    let (installed, indexed, _, _) = super::table_core::checkpoint_debt(table)?;
    let idle = table.service.pressure.idle() && installed == indexed;
    let Admission {
        remaining,
        resume,
        threshold,
        quiet,
        serve_dead,
        mut settings,
        moved_rows,
        excluded,
    } = update(table, |state| {
        state.observe_foreground(table.service.pressure.last_write());
        let mut pass = state.begin_selection(config, now)?;
        if !idle {
            pass.quiet = false;
            pass.threshold = config.fan_in;
        }
        state.limit_workspace(&mut pass, free, config);
        Ok(pass)
    })?;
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
    let cpu = table
        .service
        .maintenance_cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(checkpoint::worker_error)?;
    let retry_attempts = table.service.config.analytics_write.retry_attempts;
    let canonical_target = table.service.config.compaction_canonical_target();
    let search_catalog = catalog.clone();
    let search_account = account.clone();
    let mut selected = tokio::task::spawn_blocking(move || {
        let _cpu = cpu;
        select::choose_for_rewrite(
            &search_catalog,
            select::Limits {
                accounting: Some(&search_account),
                io: Some((remaining, retry_attempts)),
                resume,
                automatic,
                windows: settings.max_boundaries,
                quiet,
                config: &settings,
                exact,
                canonical_target,
            },
            threshold,
            serve_dead,
            moved_rows,
            deadline,
            |candidate| excluded.contains(&candidate.identity),
        )
    })
    .await
    .map_err(checkpoint::worker_error)??;
    if let Some(candidate) = &mut selected.candidate {
        let bounds_bytes = candidate
            .estimated
            .iter()
            .chain(&candidate.protected)
            .chain(&candidate.witnesses)
            .map(|bounds| bounds.min.len() + bounds.max.len() + 48)
            .sum::<usize>();
        let retained = candidate.identity.bytes()
            + (bounds_bytes + candidate.inputs.len() * (16 + 4 * size_of::<(u64, usize)>())) as u64;
        candidate
            .allocation
            .as_mut()
            .and_then(Arc::get_mut)
            .expect("selection owns the scratch reservation")
            .resize("compaction state", retained, "compaction state")?;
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
pub(super) use work::{catch_up, close_work, handoff, preempt_compaction};

#[test]
fn compaction_patch_age_and_size_never_authorize_physical_rewrite() {
    use crate::checkpoint::compaction::tests::{entry, with_patch};
    let base = entry("a", 1, 10, 10, 0, 1000);
    let config = CompactionConfig::default();
    for bytes in [500, 600, 1000] {
        let file = with_patch(&base, bytes);
        for threshold in [config.fan_in, config.quiet_fan_in] {
            assert!(
                select::evaluate(
                    vec![file.clone()],
                    std::slice::from_ref(&file),
                    &config,
                    threshold,
                    false
                )
                .unwrap()
                .candidate()
                .is_none()
            );
        }
    }
}
