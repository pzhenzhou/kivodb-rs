//! Chunked manifest retirement import. Cursors and work admission are atomic.
use std::collections::BTreeMap;
use std::slice;
use std::sync::Arc;

use serde::Deserialize;

use super::transaction::{Changes, Transaction};
use super::{accounting, artifact};
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::LeafValue;
use crate::format::page::gc_source::{SourceRecord, Traversal};
use crate::format::page::gc_sweep::SweepPrefix;
use crate::format::page::gc_work::{CandidateOrdinal, WorkRecord, WorkSource, WorkState};
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::{Expectation, Mutation};

pub(super) fn is_manifest(object: &ListedObject) -> bool {
    SweepPrefix::Checkpoint.contains(&object.key) && object.key.as_str().ends_with("/manifest.json")
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Protection {
    Hard { idle: bool },
    Deferred,
    Eligible,
}

/// Only candidate keys are retained. An active traversal can still reach any
/// unnamed ancestor, even when its next parent has already been validated.
pub(super) struct ManifestPage<'page> {
    keys: BTreeMap<&'page str, Protection>,
}

impl ManifestPage<'_> {
    pub(super) fn protection(&self, object: &ListedObject) -> Protection {
        self.keys
            .get(object.key.as_str())
            .copied()
            .unwrap_or(Protection::Eligible)
    }
}

pub(super) async fn classify<'page, S: DataObjects>(
    transaction: &Transaction<S>,
    objects: impl Iterator<Item = &'page ListedObject>,
    sources_ready: bool,
) -> Result<ManifestPage<'page>, EngineError> {
    let mut keys: BTreeMap<_, _> = objects
        .filter(|object| is_manifest(object))
        .map(|object| (object.key.as_str(), Protection::Eligible))
        .collect();
    if keys.is_empty() {
        return Ok(ManifestPage { keys });
    }
    let mut defer = !sources_ready;
    let mut cursor = None;
    #[cfg(test)]
    transaction.record_source_scan();
    loop {
        let rows = transaction
            .scan(
                transaction.current.source(),
                cursor,
                transaction.config.list_page,
            )
            .await?;
        let Some(last) = rows.last() else { break };
        for row in &rows {
            let LeafValue::GcSource(source) = &row.value else {
                return Err(failure::corrupt("source proof row"));
            };
            if let Some(completed) = &source.completed_through
                && let Some(status) = keys.get_mut(completed.key.as_str())
            {
                *status = Protection::Hard {
                    idle: source.traversal.is_none(),
                };
            }
            if let Some(active) = &source.traversal {
                defer = true;
                for named in [&active.target_head, &active.current]
                    .into_iter()
                    .chain(&active.next_parent)
                {
                    if let Some(status) = keys.get_mut(named.key.as_str()) {
                        *status = Protection::Hard { idle: false };
                    }
                }
            }
        }
        let mut next = last.key.clone();
        next.push(0);
        cursor = Some(next);
    }
    if defer {
        for status in keys.values_mut() {
            if *status == Protection::Eligible {
                *status = Protection::Deferred;
            }
        }
    }
    Ok(ManifestPage { keys })
}

#[derive(Deserialize)]
struct Manifest {
    format: String,
    table: String,
    history: String,
    generation: u64,
    publication: String,
    parent: Option<ObjectIdentity>,
    #[serde(default)]
    retired: Vec<ObjectIdentity>,
}
impl Manifest {
    fn identity(&self) -> TableHistory {
        TableHistory {
            table_id: self.table.clone(),
            history_id: self.history.clone(),
        }
    }

    fn validate(&self, object: &ObjectIdentity) -> Result<(), EngineError> {
        if self.format != "kivodb.manifest/analytics-1"
            || self.generation < 2
            || self.table.is_empty()
            || self.history.is_empty()
            || object.key.as_str()
                != format!(
                    "rust-analytics-1/checkpoint/{}/manifest.json",
                    self.publication
                )
        {
            return Err(failure::corrupt("source manifest binding"));
        }
        Ok(())
    }
}
async fn manifest<S: DataObjects>(
    transaction: &Transaction<S>,
    object: &ObjectIdentity,
) -> Result<Manifest, EngineError> {
    let bytes = artifact::bytes(&transaction.writer, object, &transaction.config).await?;
    failure::bound(
        "source manifest decode",
        object.length.saturating_mul(32).saturating_add(4096),
        transaction.config.scan_bytes / 4,
    )?;
    let value: Manifest =
        serde_json::from_slice(bytes.bytes().as_slice()).map_err(failure::corrupt)?;
    value.validate(object)?;
    Ok(value)
}
/// Begin only from a confirmed authority root. An already completed head costs
/// one source lookup and no lineage walk in subsequent rounds.
pub(super) async fn import<S: DataObjects>(
    transaction: &mut Transaction<S>,
    head: &ObjectIdentity,
) -> Result<(), EngineError> {
    let current = manifest(transaction, head).await?;
    let empty = SourceRecord {
        history: current.identity(),
        completed_through: None,
        traversal: None,
    };
    let key = empty.key().map_err(failure::corrupt)?;
    let mut loaded = (head.clone(), current);
    let mut validated = None;
    loop {
        let old = transaction
            .lookup(transaction.current.source(), key.clone())
            .await?;
        let mut source = match &old {
            Some(LeafValue::GcSource(record)) if record.history == empty.history => {
                (**record).clone()
            }
            None => empty.clone(),
            _ => return Err(failure::corrupt("source history binding")),
        };
        if source.completed_through.as_ref() == Some(head) && source.traversal.is_none() {
            return Ok(());
        }
        if source.traversal.is_none() {
            source.traversal = Some(Traversal {
                target_head: head.clone(),
                current: head.clone(),
                next_parent: None,
                next_candidate: CandidateOrdinal(0),
            });
        }
        let active = source
            .traversal
            .as_ref()
            .expect("active source traversal")
            .clone();
        if loaded.0 != active.current {
            loaded = (
                active.current.clone(),
                manifest(transaction, &active.current).await?,
            );
        }
        let current = &loaded.1;
        if current.identity() != source.history {
            return Err(failure::corrupt("source lineage history"));
        }
        let parent = current
            .parent
            .as_ref()
            .ok_or_else(|| failure::corrupt("missing source parent"))?;
        let initial = parent.key.as_str().starts_with("rust-v1/");
        if validated.as_ref() != Some(&active.current) {
            if initial {
                let bytes =
                    artifact::bytes(&transaction.writer, parent, &transaction.config).await?;
                let value: serde_json::Value =
                    serde_json::from_slice(bytes.bytes().as_slice()).map_err(failure::corrupt)?;
                if current.generation != 2
                    || value["format"].as_u64() != Some(1)
                    || value["generation"].as_u64() != Some(1)
                    || value["checkpoint"].as_u64() != Some(0)
                    || value["history"]["table_id"].as_str() != Some(&source.history.table_id)
                    || value["history"]["history_epoch"].as_str()
                        != Some(&source.history.history_id)
                    || value["data"].as_array().is_none_or(|v| !v.is_empty())
                    || value["indexes"].as_array().is_none_or(|v| !v.is_empty())
                {
                    return Err(failure::corrupt("initial source parent"));
                }
            } else {
                let previous = manifest(transaction, parent).await?;
                if previous.identity() != source.history
                    || previous.generation.checked_add(1) != Some(current.generation)
                {
                    return Err(failure::corrupt("source parent generation or history"));
                }
            }
            validated = Some(active.current.clone());
        }
        if active
            .next_parent
            .as_ref()
            .is_some_and(|saved| saved != parent)
        {
            return Err(failure::corrupt("source parent changed"));
        }
        let first = usize::try_from(active.next_candidate.0).map_err(failure::corrupt)?;
        if first > current.retired.len() {
            return Err(failure::corrupt("source candidate cursor"));
        }
        let last = current.retired.len();
        let limit = last.min(first.saturating_add(transaction.config.list_page));
        let count = transaction.work_count()?;
        let used = transaction.durable_bytes().await?;
        let mut bytes = used;
        let mut changes = Changes::default();
        // Only the terminal cursor changes size. It can release enough bytes
        // to admit a prefix whose penultimate cursor would exceed the limit.
        let cursor = |end: usize| -> Result<Mutation, EngineError> {
            let mut next = source.clone();
            if end != last {
                next.traversal = Some(Traversal {
                    next_parent: (!initial).then(|| parent.clone()),
                    next_candidate: CandidateOrdinal(end as u64),
                    ..active.clone()
                });
            } else if initial || source.completed_through.as_ref() == Some(parent) {
                if initial && source.completed_through.is_some() {
                    return Err(failure::corrupt(
                        "source completed boundary missing from lineage",
                    ));
                }
                next.completed_through = Some(active.target_head.clone());
                next.traversal = None;
            } else {
                next.traversal = Some(Traversal {
                    current: parent.clone(),
                    next_parent: None,
                    next_candidate: CandidateOrdinal(0),
                    ..active.clone()
                });
            }
            Ok(Mutation {
                key: key.clone(),
                expected: old.clone().map_or(Expectation::Absent, Expectation::Value),
                value: Some(LeafValue::GcSource(Arc::new(next))),
            })
        };
        let mut best = None;
        let mut blocked = None;
        let mut partial = cursor(first)?;
        let mut pending = BTreeMap::new();
        for (ordinal, object) in current.retired.iter().enumerate().take(limit).skip(first) {
            let key = object.key.as_str().as_bytes().to_vec();
            if !(object
                .key
                .as_str()
                .starts_with("rust-analytics-1/checkpoint/")
                || object.key.as_str().starts_with("rust-analytics-1/pack/"))
            {
                return Err(failure::corrupt("retirement candidate namespace"));
            }
            if let Some(previous) = pending.get(object.key.as_str()) {
                if *previous != object {
                    return Err(failure::corrupt("retirement work identity conflict"));
                }
            } else {
                match transaction
                    .lookup(transaction.current.work(), key.clone())
                    .await?
                {
                    Some(LeafValue::GcWork(record))
                        if record.object.key == object.key
                            && record.object.version == object.version
                            && record.object.length == object.length
                            && record.sha256.is_none_or(|digest| digest == object.sha256) => {}
                    None => {
                        if let Err(error) = failure::bound(
                            "GC retirement candidates",
                            count.saturating_add(changes.work.len() as u64 + 1),
                            transaction.config.durable_objects as u64,
                        ) {
                            blocked.get_or_insert(error);
                            break;
                        }
                        pending.insert(object.key.as_str(), object);
                        changes.work.push(Mutation {
                            key,
                            expected: Expectation::Absent,
                            value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                                object: ListedObject {
                                    key: object.key.clone(),
                                    version: object.version.clone(),
                                    length: object.length,
                                },
                                sha256: Some(object.sha256),
                                source: WorkSource::Manifest {
                                    manifest: active.current.clone(),
                                    ordinal: CandidateOrdinal(ordinal as u64),
                                },
                                state: WorkState::Discovered,
                                attempts: 0,
                                retry_at_ms: 0,
                                error_code: 0,
                            }))),
                        });
                        bytes =
                            accounting::apply(bytes, &[&changes.work[changes.work.len() - 1..]])?;
                    }
                    _ => return Err(failure::corrupt("retirement work identity conflict")),
                }
            }
            let end = ordinal + 1;
            if end == last {
                partial = cursor(end)?;
            }
            let projected = accounting::apply(bytes, &[slice::from_ref(&partial)])?;
            match failure::bound(
                "GC durable records",
                projected,
                used.max(transaction.config.durable_record_bytes),
            ) {
                Ok(()) => best = Some((end, changes.work.len())),
                Err(error) => {
                    blocked.get_or_insert(error);
                    if limit < last {
                        break;
                    }
                }
            }
        }
        let (end, admitted) = match best {
            Some(prefix) => prefix,
            None if first == last => (first, 0),
            None => return Err(blocked.ok_or_else(|| failure::corrupt("empty source page"))?),
        };
        changes.work.truncate(admitted);
        changes.source.push(cursor(end)?);
        transaction.commit(changes).await?;
    }
}
