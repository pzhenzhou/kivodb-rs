//! Chunked manifest retirement import. Cursors and work admission are atomic.
use std::sync::Arc;

use serde::Deserialize;

use super::artifact;
use super::transaction::{Changes, Transaction};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::identity::LogIdentity;
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::storage::analytics::SubtreeSummary;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::page::gc_source::{SourceRecord, Traversal};
use crate::storage::analytics::page::gc_work::{
    CandidateOrdinal, WorkRecord, WorkSource, WorkState,
};
use crate::storage::analytics::tree::{Expectation, Mutation};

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
    fn identity(&self) -> LogIdentity {
        LogIdentity {
            table_id: self.table.clone(),
            history_epoch: self.history.clone(),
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
            return Err(checkpoint::corrupt("source manifest binding"));
        }
        Ok(())
    }
}
async fn manifest<S: DataObjects>(
    transaction: &Transaction<S>,
    object: &ObjectIdentity,
) -> Result<Manifest, EngineError> {
    let bytes = artifact::bytes(&transaction.writer, object, &transaction.config).await?;
    checkpoint::bound(
        "source manifest decode",
        object.length.saturating_mul(32).saturating_add(4096),
        transaction.config.scan_bytes / 4,
    )?;
    let lease = transaction.lease.clone();
    let value: Manifest = tokio::task::spawn_blocking(move || {
        let _lease = lease;
        serde_json::from_slice(bytes.bytes().as_slice()).map_err(checkpoint::corrupt)
    })
    .await
    .map_err(checkpoint::worker_error)??;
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
    let key = empty.key().map_err(checkpoint::corrupt)?;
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
            _ => return Err(checkpoint::corrupt("source history binding")),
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
            return Err(checkpoint::corrupt("source lineage history"));
        }
        let parent = current
            .parent
            .as_ref()
            .ok_or_else(|| checkpoint::corrupt("missing source parent"))?;
        let initial = parent.key.as_str().starts_with("rust-v1/");
        if validated.as_ref() != Some(&active.current) {
            if initial {
                let bytes =
                    artifact::bytes(&transaction.writer, parent, &transaction.config).await?;
                let value: serde_json::Value = serde_json::from_slice(bytes.bytes().as_slice())
                    .map_err(checkpoint::corrupt)?;
                if current.generation != 2
                    || value["format"].as_u64() != Some(1)
                    || value["generation"].as_u64() != Some(1)
                    || value["checkpoint"].as_u64() != Some(0)
                    || value["history"]["table_id"].as_str() != Some(&source.history.table_id)
                    || value["history"]["history_epoch"].as_str()
                        != Some(&source.history.history_epoch)
                    || value["data"].as_array().is_none_or(|v| !v.is_empty())
                    || value["indexes"].as_array().is_none_or(|v| !v.is_empty())
                {
                    return Err(checkpoint::corrupt("initial source parent"));
                }
            } else {
                let previous = manifest(transaction, parent).await?;
                if previous.identity() != source.history
                    || previous.generation.checked_add(1) != Some(current.generation)
                {
                    return Err(checkpoint::corrupt("source parent generation or history"));
                }
            }
            validated = Some(active.current.clone());
        }
        if active
            .next_parent
            .as_ref()
            .is_some_and(|saved| saved != parent)
        {
            return Err(checkpoint::corrupt("source parent changed"));
        }
        let first = usize::try_from(active.next_candidate.0).map_err(checkpoint::corrupt)?;
        if first > current.retired.len() {
            return Err(checkpoint::corrupt("source candidate cursor"));
        }
        let end = current
            .retired
            .len()
            .min(first.saturating_add(transaction.config.list_page));
        let mut changes = Changes::default();
        let mut admitted = 0u64;
        for (ordinal, object) in current.retired.iter().enumerate().take(end).skip(first) {
            let key = object.key.as_str().as_bytes().to_vec();
            if !(object
                .key
                .as_str()
                .starts_with("rust-analytics-1/checkpoint/")
                || object.key.as_str().starts_with("rust-analytics-1/pack/"))
            {
                return Err(checkpoint::corrupt("retirement candidate namespace"));
            }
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
                    admitted += 1;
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
                }
                _ => return Err(checkpoint::corrupt("retirement work identity conflict")),
            }
        }
        if end == current.retired.len() {
            if initial || source.completed_through.as_ref() == Some(parent) {
                if initial && source.completed_through.is_some() {
                    return Err(checkpoint::corrupt(
                        "source completed boundary missing from lineage",
                    ));
                }
                source.completed_through = Some(active.target_head.clone());
                source.traversal = None;
            } else {
                source.traversal = Some(Traversal {
                    current: parent.clone(),
                    next_parent: None,
                    next_candidate: CandidateOrdinal(0),
                    ..active
                });
            }
        } else {
            source.traversal = Some(Traversal {
                next_parent: (!initial).then(|| parent.clone()),
                next_candidate: CandidateOrdinal(end as u64),
                ..active
            });
        }
        let count = match transaction.current.work().summary() {
            Some(SubtreeSummary::Count(count)) => *count,
            None => 0,
            _ => return Err(checkpoint::corrupt("work count summary")),
        };
        checkpoint::bound(
            "GC retirement candidates",
            count.saturating_add(admitted),
            transaction.config.durable_objects as u64,
        )?;
        changes.source.push(Mutation {
            key: key.clone(),
            expected: old.map_or(Expectation::Absent, Expectation::Value),
            value: Some(LeafValue::GcSource(Arc::new(source))),
        });
        transaction.commit(changes).await?;
    }
}
