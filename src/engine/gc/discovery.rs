//! Bounded multi-round discovery. Cursors and candidate admission commit together.
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::time::Instant;

use super::transaction::{Changes, Transaction};
use super::{Registry, accounting, collector, source, sweep};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::LeafValue;
use crate::format::page::gc_sweep::{SweepId, SweepPrefix, SweepRecord, SweepState};
use crate::format::page::gc_work::{WorkRecord, WorkSource, WorkState};
use crate::object_store::{ListedObject, MaintenanceObjects, ObjectKey};
use crate::protection::DiscoveryProtection;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::{Expectation, Link, Mutation};

pub(super) fn now_ms() -> Result<u64, EngineError> {
    u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(failure::corrupt)?
            .as_millis(),
    )
    .map_err(failure::corrupt)
}

#[derive(Default)]
pub(super) struct Discovery {
    pub scanned: usize,
    pub epoch_changed: bool,
    pub skipped_in_flight: [bool; 2],
    pub restarted: [bool; 2],
}

pub(super) fn restart(prefix: SweepPrefix, previous: u64) -> Result<SweepRecord, EngineError> {
    Ok(SweepRecord {
        sweep: SweepId(
            previous
                .checked_add(1)
                .ok_or_else(|| failure::corrupt("sweep identity exhausted"))?,
        ),
        prefix,
        after_key: None,
        state: SweepState::Scanning,
        attempts: 0,
        retry_at_ms: 0,
        error_code: 0,
    })
}

pub(super) async fn step<S: DataObjects>(
    transaction: &mut Transaction<S>,
    objects: Arc<dyn MaintenanceObjects>,
    registry: &Arc<Registry>,
    epoch: u64,
    now: u64,
    force_rescan: [bool; 2],
) -> Result<Discovery, EngineError> {
    let mut result = Discovery::default();
    // One bounded page per namespace gives each prefix a nonzero service share.
    for (prefix, slot) in [
        (SweepPrefix::Checkpoint, Some(0)),
        (SweepPrefix::DataPack, Some(1)),
        (SweepPrefix::GcSnapshot, None),
        (SweepPrefix::GcPack, None),
    ] {
        let key = vec![prefix as u8];
        let old = transaction
            .lookup(transaction.current.sweep(), key.clone())
            .await?;
        let mut record = match &old {
            Some(LeafValue::GcSweep(record)) => (**record).clone(),
            None => restart(prefix, 0)?,
            _ => return Err(failure::corrupt("sweep row")),
        };
        let forced = slot.filter(|&index| {
            record.state == SweepState::Complete && record.retry_at_ms > now && force_rescan[index]
        });
        if record.state == SweepState::Paused || (record.retry_at_ms > now && forced.is_none()) {
            continue;
        }
        if record.state == SweepState::Complete {
            record = restart(prefix, record.sweep.0)?;
        }
        if !registry.epoch_matches(epoch)? {
            result.epoch_changed = true;
            return Ok(result);
        }
        let deadline = Instant::now() + transaction.config.timeout;
        let page = objects
            .list(
                ObjectKey::new(prefix.as_str())?,
                record.after_key.clone(),
                transaction.config.list_page,
            )
            .await?;
        // Validate the complete response before acting on any of its items.
        sweep::advance(&record, &page, 0)?;
        if !registry.epoch_matches(epoch)? {
            result.epoch_changed = true;
            return Ok(result);
        }
        let sources = source::classify(transaction, page.objects.iter(), true).await?;
        let mut changes = Changes::default();
        let count = transaction.work_count()?;
        let used = transaction.durable_bytes().await?;
        let mut bytes = used;
        let byte_limit = used.max(transaction.config.durable_record_bytes);
        let cursor = |next| Mutation {
            key: key.clone(),
            expected: old.clone().map_or(Expectation::Absent, Expectation::Value),
            value: Some(LeafValue::GcSweep(Arc::new(next))),
        };
        let mut admitted = 0;
        let mut work_len = 0;
        let mut failure = None;
        for (index, object) in page.objects.iter().enumerate() {
            if let Some(namespace) = slot {
                let protection = registry.discovery_protection(object, epoch)?;
                if protection == DiscoveryProtection::Stale {
                    result.epoch_changed = true;
                    return Ok(result);
                }
                if protection == DiscoveryProtection::Protected {
                    // A graph root is already tracked. Only transient pins
                    // can leave an orphan with no durable retirement event.
                    if !result.skipped_in_flight[namespace]
                        && !collector::protected(transaction, object).await?
                    {
                        result.skipped_in_flight[namespace] = true;
                    }
                } else if sources.protection(object) == source::Protection::Eligible
                    && !collector::protected(transaction, object).await?
                {
                    let key = object.key.as_str().as_bytes().to_vec();
                    match transaction
                        .lookup(transaction.current.work(), key.clone())
                        .await?
                    {
                        Some(LeafValue::GcWork(existing)) if existing.object == *object => {}
                        None => {
                            if count.saturating_add(changes.work.len() as u64)
                                >= transaction.config.durable_objects as u64
                            {
                                break;
                            }
                            changes.work.push(Mutation {
                                key,
                                expected: Expectation::Absent,
                                value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                                    object: object.clone(),
                                    sha256: None,
                                    source: WorkSource::Sweep {
                                        sweep_id: record.sweep.0,
                                    },
                                    state: WorkState::Discovered,
                                    attempts: 0,
                                    retry_at_ms: 0,
                                    error_code: 0,
                                }))),
                            });
                            bytes = accounting::apply(
                                bytes,
                                &[&changes.work[changes.work.len() - 1..]],
                            )?;
                        }
                        _ => return Err(failure::corrupt("sweep work identity conflict")),
                    }
                }
            } else {
                // No per-object metadata work is generated by metadata cleanup.
                // The single owner has resolved every prior CAS before this step.
                if !transaction.metadata_protected(object).await? {
                    match objects.clone().delete(object.clone(), deadline).await {
                        Ok(()) => {}
                        Err(error) => {
                            failure = Some(error);
                            break;
                        }
                    }
                }
            }
            // A later, shorter after_key can fit even when this one cannot.
            let mut next = record.clone();
            next.after_key = Some(object.key.clone());
            if accounting::apply(bytes, &[&[cursor(next)]])? <= byte_limit {
                admitted = index + 1;
                work_len = changes.work.len();
            }
        }
        let mut next = sweep::advance(&record, &page, admitted)?;
        if next.state == SweepState::Complete {
            next.retry_at_ms = now.saturating_add(
                transaction
                    .config
                    .sweep_interval
                    .as_millis()
                    .try_into()
                    .map_err(failure::corrupt)?,
            );
        }
        changes.work.truncate(work_len);
        if admitted > 0 || next.state == SweepState::Complete {
            changes.sweep.push(cursor(next));
            if transaction
                .project_bytes(&[&changes.work, &changes.sweep])
                .await?
                > byte_limit
            {
                continue;
            }
            let previous = transaction.current.clone();
            if !registry.epoch_matches(epoch)? {
                result.epoch_changed = true;
                return Ok(result);
            }
            transaction.commit(changes).await?;
            // A stale or capacity-blocked first page has not consumed the hint.
            if let Some(index) = forced {
                result.restarted[index] = true;
            }
            result.scanned += admitted;
            // A cursor rewrite must not create a growing chain of cleanup
            // metadata when list_page is one. Reclaim its superseded snapshot
            // and sweep root pack after the new CURRENT is confirmed. Failed
            // cleanup remains discoverable in a later metadata sweep.
            let snapshot = previous.current().snapshot();
            let mut superseded = vec![ListedObject {
                key: snapshot.key.clone(),
                version: snapshot.version.clone(),
                length: snapshot.length,
            }];
            if let Some(Link::Remote(page)) = previous.sweep().root() {
                let pack = page.pack().object();
                superseded.push(ListedObject {
                    key: ObjectKey::new(pack.key())?,
                    version: crate::object_store::ObjectVersion(pack.version().into()),
                    length: pack.length(),
                });
            }
            drop(previous);
            for object in superseded {
                if !transaction.metadata_protected(&object).await? {
                    objects.clone().delete(object, deadline).await?;
                }
            }
        }
        if let Some(error) = failure {
            return Err(error.into());
        }
    }
    Ok(result)
}
