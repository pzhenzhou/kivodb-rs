//! Logical durable-record accounting. Physical IPC envelopes have format caps.
use crate::api::EngineError;
use crate::checkpoint;
use crate::object_store::ObjectIdentity;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::page::gc_graph::GraphValue;
use crate::storage::analytics::page::gc_work::WorkSource;
use crate::storage::analytics::tree::{Expectation, Mutation};

fn identity(object: &ObjectIdentity) -> u64 {
    object.key.as_str().len() as u64 + object.version.0.len() as u64 + 40
}

/// Count typed record payload and variable offsets. No configured maximum is
/// charged where the actual string or identity is available.
pub(super) fn bytes(key: &[u8], value: &LeafValue) -> Result<u64, EngineError> {
    let value = match value {
        LeafValue::GcWork(record) => {
            let source = match &record.source {
                WorkSource::Manifest { manifest, .. } => identity(manifest),
                WorkSource::Sweep { .. } => 0,
            };
            80 + record.object.key.as_str().len() as u64
                + record.object.version.0.len() as u64
                + source
        }
        LeafValue::GcSource(record) => {
            let traversal = record.traversal.as_ref().map_or(0, |active| {
                identity(&active.target_head)
                    + identity(&active.current)
                    + active.next_parent.as_ref().map_or(0, identity)
                    + 8
            });
            48 + record.history.table_id.len() as u64
                + record.history.history_epoch.len() as u64
                + record.completed_through.as_ref().map_or(0, identity)
                + traversal
        }
        LeafValue::GcGraph(record) => {
            32 + identity(&record.object)
                + match &record.value {
                    GraphValue::Node(_) => 24,
                    GraphValue::Edge { child, .. } => identity(child) + 8,
                }
        }
        LeafValue::GcGraphJob(record) => {
            64 + record.key().len() as u64
                + identity(&record.root)
                + identity(&record.object)
                + record.retained_root.as_ref().map_or(0, identity)
        }
        LeafValue::GcSweep(record) => {
            64 + record
                .after_key
                .as_ref()
                .map_or(0, |key| key.as_str().len() as u64)
        }
        _ => return Err(checkpoint::corrupt("non-GC durable record")),
    };
    Ok(key.len() as u64 + value + 16)
}

pub(super) fn apply(mut used: u64, changes: &[&[Mutation]]) -> Result<u64, EngineError> {
    for change in changes.iter().flat_map(|changes| changes.iter()) {
        let previous = match &change.expected {
            Expectation::Absent => 0,
            Expectation::Value(value) => bytes(&change.key, value)?,
            Expectation::Unchecked => {
                return Err(checkpoint::corrupt("unchecked GC accounting mutation"));
            }
        };
        let added = change
            .value
            .as_ref()
            .map_or(Ok(0), |value| bytes(&change.key, value))?;
        used = used
            .checked_sub(previous)
            .and_then(|used| used.checked_add(added))
            .ok_or_else(|| checkpoint::corrupt("GC durable accounting overflow"))?;
    }
    Ok(used)
}
