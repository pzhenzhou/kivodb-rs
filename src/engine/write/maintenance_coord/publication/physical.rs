//! Same-C continuation. The reduced live roots already contain every
//! mutation through Q. Only coordinates of the replaced files can change.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::checkpoint;
use crate::common::metrics::ElapsedMicros;
use crate::domain::error::EngineError;
use crate::index::IndexSnapshot;
use crate::index::snapshot::remap::RemapPricing;
use crate::resources::Claim;
use crate::visibility::ReadView;
use crate::write::checkpoint_round::PhysicalCompletionBudget;
use crate::write::failed;
use crate::write::lanes::PhysicalSuffix;
use crate::write::proposal::Relocation;
use crate::write::table_core::Table;

fn capacity() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "physical completion",
    }
}

pub(super) fn reserve_suffix(
    table: &Table,
    live: &ReadView,
    h: u64,
    allowance: u64,
    pricing: RemapPricing,
) -> Result<Arc<PhysicalSuffix>, EngineError> {
    let suffix = Arc::new(PhysicalSuffix {
        pricing,
        remaining: Default::default(),
        retired: Default::default(),
    });
    {
        // Admission and I are captured together. A request crossing
        // commit may be counted twice, but can never escape both sets.
        let mut gate = table.gate.lock().map_err(|_| failed())?;
        let p = table.publication.lock().map_err(|_| failed())?;
        if p.index.view.base_manifest() != live.base_manifest()
            || p.index.pause.is_some()
            || gate.suffix.upgrade().is_some()
        {
            return Err(checkpoint::corrupt("publication suffix owner"));
        }
        let committed = p.runs.remap_since(h).ok_or_else(failed)?;
        let demand = committed
            .checked_add(gate.pending_remap)
            .ok_or_else(capacity)?;
        let remaining = pricing
            .quote(demand)
            .and_then(|cost| allowance.checked_sub(cost))
            .ok_or(EngineError::ResourceExhausted {
                resource: match pricing {
                    RemapPricing::Advancing => "checkpoint completion",
                    RemapPricing::Physical { .. } => "physical completion",
                },
            })?;
        suffix.remaining.store(remaining, Ordering::Relaxed);
        gate.suffix = Arc::downgrade(&suffix);
    }
    Ok(suffix)
}

pub(super) async fn prepare(
    table: &Arc<Table>,
    relocation: Relocation,
    mut template: ReadView,
) -> Result<(Arc<ReadView>, PhysicalCompletionBudget), EngineError> {
    let live = table
        .publication
        .lock()
        .map_err(|_| failed())?
        .index
        .view
        .clone();
    let snapshot = template.directories().ok_or_else(failed)?;
    let parent = live.directories().ok_or_else(failed)?;
    if snapshot.identity != parent.identity
        || snapshot.checkpoint != parent.checkpoint
        || parent.generation.checked_add(1) != Some(snapshot.generation)
        || relocation.positions.len() != relocation.mapping.inputs.len()
    {
        return Err(checkpoint::corrupt("physical parent"));
    }
    let root = live.roots.clone();
    let mapping = relocation.mapping.clone();
    let destinations = relocation.outputs.clone();
    let cfg = &table.service.config.write;
    let ledger = &table.service.resources;
    let allowance = cfg.accepted_bytes;
    let plan = super::on_cpu(table, move || {
        root.physical_plan(&mapping.inputs, &destinations, allowance)
    })
    .await??;
    let base = plan.required;
    // Keep a seed and at most one in-progress replacement. Mapping
    // storage belongs to the commit lease. Primary, live and revision
    // charges are shared. Leave one full advancing handoff available.
    let (lease, limit) = {
        let mut tx = ledger.lock();
        let claim = Claim::global("index handoff", 0, cfg.index_handoff_pool_bytes);
        let available = tx.available(&claim).saturating_sub(cfg.index_handoff_bytes);
        let limit = (available / 2).min(base.saturating_add(cfg.accepted_bytes));
        if limit < base {
            return Err(capacity());
        }
        let lease = ledger.reserve(
            &mut tx,
            vec![Claim::global(
                "index handoff",
                limit * 2,
                cfg.index_handoff_pool_bytes,
            )],
            "physical completion",
        )?;
        (Arc::new(lease), limit)
    };
    let suffix = reserve_suffix(table, &live, live.indexed_csn(), limit - base, plan.pricing)?;
    let budget = PhysicalCompletionBudget {
        relocation,
        lease,
        suffix,
        limit,
    };
    template.roots = remap(&budget, table, &live).await?;
    template.indexed_csn = live.indexed_csn();
    template.tail = live.tail.clone();
    template.view_generation = live.view_generation.checked_add(1).ok_or_else(failed)?;
    Ok((Arc::new(template), budget))
}

async fn remap(
    budget: &PhysicalCompletionBudget,
    table: &Table,
    live: &ReadView,
) -> Result<Arc<IndexSnapshot>, EngineError> {
    let _timer = ElapsedMicros::start(&table.checkpoint_timings.physical_remap_us);
    let schema = live.schema.clone();
    let source = live.roots.clone();
    let relocation = budget.relocation.clone();
    let lease = budget.lease.clone();
    let limit = budget.limit;
    let (roots, rows) = tokio::task::spawn_blocking(move || {
        source.remap_overlay(
            &schema,
            &relocation.mapping.inputs,
            &relocation.outputs,
            |input, ord| {
                let records = &relocation.positions[input];
                let index = records
                    .binary_search_by_key(&ord, |r| r.old_ordinal)
                    .map_err(|_| checkpoint::corrupt("uncovered live physical position"))?;
                let position = records[index].position;
                Ok((position.output, position.ordinal))
            },
            lease,
            limit,
        )
    })
    .await
    .map_err(checkpoint::worker_error)??;
    #[cfg(test)]
    table
        .analytics_overlay_rows
        .fetch_add(rows, Ordering::Relaxed);
    #[cfg(not(test))]
    let _ = rows;
    Ok(Arc::new(roots))
}

pub(super) async fn catch_up(
    budget: &PhysicalCompletionBudget,
    table: &Table,
    template: &Arc<ReadView>,
    races: u64,
) -> Result<Arc<ReadView>, EngineError> {
    if races >= table.service.config.checkpoint.retry_attempts as u64 {
        budget.suffix.remaining.store(0, Ordering::Relaxed);
    }
    let live = table
        .publication
        .lock()
        .map_err(|_| failed())?
        .index
        .view
        .clone();
    if live.indexed_csn() == template.indexed_csn()
        && live.view_generation.checked_add(1) == Some(template.view_generation)
    {
        return Ok(template.clone());
    }
    if live.indexed_csn() < template.indexed_csn()
        || live.checkpoint_csn() != template.checkpoint_csn()
    {
        return Err(checkpoint::corrupt("physical prefix regressed"));
    }
    let roots = remap(budget, table, &live).await?;
    Ok(Arc::new(ReadView {
        roots,
        tail: live.tail.clone(),
        indexed_csn: live.indexed_csn(),
        view_generation: live.view_generation.checked_add(1).ok_or_else(failed)?,
        ..template.as_ref().clone()
    }))
}

pub(super) fn installed(budget: &PhysicalCompletionBudget, view: &ReadView) {
    budget.lease.shrink(
        "index handoff",
        view.roots.retained_remap(&budget.relocation.outputs),
    );
}

#[cfg(test)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn advancing_suffix_charges_committed_pending_and_future_replacements() {
    use crate::api::{IndexTracker, Writer};
    use crate::write::tests::{batch, close, config, fixture, until};

    let dir = tempfile::tempdir().unwrap();
    let (_, service, tables) = fixture(&config(&dir), &["suffix"]).await;
    let table = &tables[0];
    let live = table.read_view().unwrap();
    let first = table
        .try_submit_put(batch(vec![1, 7]))
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    until(|| service.resources.used("accepted bytes") == 0).await;
    table.inner.hooks.prepare.lock().unwrap().0 = true;
    let pending = table.try_submit_put(batch(vec![-1, 9])).unwrap();
    until(|| table.inner.hooks.prepare.lock().unwrap().1).await;
    assert!(reserve_suffix(&table.inner, &live, 0, 3, RemapPricing::Advancing).is_err());
    let suffix = reserve_suffix(&table.inner, &live, 0, 5, RemapPricing::Advancing).unwrap();
    assert_eq!(suffix.remaining.load(Ordering::Relaxed), 1);
    let next = table.try_submit_put(batch(vec![12])).unwrap();
    assert!(matches!(
        table.try_submit_put(batch(vec![13])),
        Err(EngineError::Backlog { .. })
    ));
    table.inner.hooks.release();
    pending.wait().await.unwrap();
    next.wait().await.unwrap();
    drop(suffix);
    table
        .try_submit_put(batch(vec![13]))
        .unwrap()
        .wait()
        .await
        .unwrap();
    close(&service, &tables).await;
}
