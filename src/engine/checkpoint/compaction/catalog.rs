//! Immutable generation-bound metadata. Installation applies only changed files.
use std::mem;
use std::sync::Arc;

use imbl::OrdMap;
use tokio::time::{self, Instant};

use crate::api::{EngineError, LogIdentity};
use crate::checkpoint;
use crate::common::config::CompactionConfig;
use crate::index::base::{DescriptorRequest, DescriptorSource, DirectorySnapshot};
use crate::resources::{Claim, Lease, Ledger};
use crate::storage::analytics::page::{FileKey, LeafValue};
use crate::storage::analytics::tree::Mutation;
use crate::storage::analytics::{FileState, SelectionMode};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Generation(pub u64);

pub(crate) struct Accounting {
    pub ledger: Arc<Ledger>,
    pub limit: u64,
}
impl Accounting {
    pub fn reserve(&self, bytes: u64) -> Result<Arc<Lease>, EngineError> {
        self.ledger
            .reserve(
                &mut self.ledger.lock(),
                vec![Claim::global("compaction state", bytes, self.limit)],
                "compaction state",
            )
            .map(Arc::new)
    }
}

#[derive(Debug)]
pub(crate) struct Entry {
    pub key: FileKey,
    pub state: FileState,
    pub charge: u64,
    _lease: Option<Arc<Lease>>,
}
impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.state == other.state
    }
}
impl Eq for Entry {}
impl Entry {
    pub fn new(
        state: FileState,
        accounting: Option<&Accounting>,
    ) -> Result<Arc<Self>, EngineError> {
        let data = state.data();
        let key = FileKey::from_file(data);
        let (min, max) = data.cluster_bounds();
        // Owned strings and bounds plus map nodes, Arc headers and fixed fields.
        let mut charge = (mem::size_of::<Self>()
            + 512
            + key.encoded().len()
            + min.len()
            + max.len()
            + data.file_id().len()) as u64;
        for object in [data.data(), data.metadata(), data.integrity()] {
            charge += (object.key().len() + object.version().len() + 128) as u64;
        }
        let (table, history, file, _) = state.deleted().domain();
        charge += (table.len() + history.len() + file.len()) as u64;
        if let SelectionMode::Paged(page) = state.deleted().mode() {
            charge += (page.pack().object().key().len()
                + page.pack().object().version().len()
                + 512) as u64;
        }
        let lease = accounting.map(|a| a.reserve(charge)).transpose()?;
        Ok(Arc::new(Self {
            key,
            state,
            charge,
            _lease: lease,
        }))
    }

    pub fn rows(&self) -> u64 {
        self.state.data().row_count()
    }

    pub fn deleted(&self) -> u64 {
        self.state.deleted().cardinality()
    }

    pub fn live(&self) -> u64 {
        self.rows() - self.deleted()
    }

    pub fn bytes(&self) -> u64 {
        self.state.data().data().length()
    }

    pub fn live_bytes(&self) -> f64 {
        self.bytes() as f64 * self.live() as f64 / self.rows() as f64
    }

    pub fn bounds(&self) -> (&[u8], &[u8]) {
        self.state.data().cluster_bounds()
    }
}

#[derive(Clone)]
pub(crate) struct Catalog {
    pub identity: LogIdentity,
    pub generation: Generation,
    pub entries: OrdMap<Vec<u8>, Arc<Entry>>,
    pub bytes: u64,
    accounting: Option<Arc<Accounting>>,
}
impl Catalog {
    pub fn empty(
        identity: LogIdentity,
        generation: Generation,
        accounting: Option<Arc<Accounting>>,
    ) -> Self {
        Self {
            identity,
            generation,
            entries: OrdMap::new(),
            bytes: 0,
            accounting,
        }
    }

    pub fn insert(&mut self, state: FileState, limit: u64) -> Result<(), EngineError> {
        let (table, history, _, _) = state.deleted().domain();
        if table != self.identity.table_id || history != self.identity.history_epoch {
            return Err(checkpoint::corrupt("compaction catalog history"));
        }
        let entry = Entry::new(state, self.accounting.as_deref())?;
        let old = self
            .entries
            .get(&entry.key.encoded())
            .map_or(0, |old| old.charge);
        let bytes = self
            .bytes
            .checked_sub(old)
            .and_then(|v| v.checked_add(entry.charge))
            .filter(|v| *v <= limit)
            .ok_or(EngineError::ResourceExhausted {
                resource: "compaction catalog",
            })?;
        self.entries.insert(entry.key.encoded(), entry);
        self.bytes = bytes;
        Ok(())
    }

    pub fn apply(
        &self,
        generation: Generation,
        changes: &[Mutation],
        limit: u64,
    ) -> Result<Self, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(checkpoint::corrupt("compaction catalog generation"));
        }
        let mut next = self.clone();
        for change in changes {
            match &change.value {
                Some(LeafValue::File(state)) => next.insert(state.clone(), limit)?,
                None => {
                    let old = next.entries.remove(&change.key).ok_or_else(|| {
                        checkpoint::corrupt("compaction catalog missing retirement")
                    })?;
                    next.bytes -= old.charge;
                }
                _ => return Err(checkpoint::corrupt("compaction catalog mutation kind")),
            }
        }
        next.generation = generation;
        Ok(next)
    }

    pub async fn load(
        source: &dyn DescriptorSource,
        snapshot: Arc<DirectorySnapshot>,
        config: &CompactionConfig,
        deadline: Instant,
        lease: Arc<dyn Send + Sync>,
        accounting: Option<Arc<Accounting>>,
    ) -> Result<Self, EngineError> {
        let expired = || EngineError::MaintenanceDeadline {
            phase: "compaction catalog",
        };
        let mut stream = time::timeout_at(
            deadline,
            source.open(DescriptorRequest {
                snapshot: snapshot.clone(),
                max_files: config.max_inputs,
                output_bytes: config.catalog_bytes.min(config.memory_bytes / 16),
                deadline,
                lease,
            }),
        )
        .await
        .map_err(|_| expired())??;
        let mut catalog = Self::empty(
            snapshot.identity.clone(),
            Generation(snapshot.generation),
            accounting,
        );
        let mut previous = None;
        while let Some(batch) = time::timeout_at(deadline, stream.next())
            .await
            .map_err(|_| expired())??
        {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            if batch.snapshot.identity != snapshot.identity
                || batch.snapshot.generation != snapshot.generation
                || batch.snapshot.manifest != snapshot.manifest
                || batch.snapshot.files != snapshot.files
                || batch.files.is_empty()
                || batch.files.len() > config.max_inputs
            {
                return Err(checkpoint::corrupt("compaction descriptor capture"));
            }
            for state in batch.files {
                let key = FileKey::from_file(state.data());
                if previous.as_ref().is_some_and(|p| p >= &key) {
                    return Err(checkpoint::corrupt("compaction descriptor order"));
                }
                previous = Some(key);
                catalog.insert(state, config.catalog_bytes)?;
            }
        }
        let expected = match snapshot.files.as_ref().map(|root| root.summary()) {
            Some(crate::storage::analytics::SubtreeSummary::Files { count, .. }) => *count,
            None => 0,
            _ => return Err(checkpoint::corrupt("compaction file directory summary")),
        };
        if catalog.entries.len() as u64 != expected {
            return Err(checkpoint::corrupt("compaction catalog EOF coverage"));
        }
        Ok(catalog)
    }
}

#[cfg(test)]
mod tests {
    use super::super::tests::{catalog, entry};
    use super::*;
    #[test]
    fn catalog_applies_changes_without_mutating_old_generation() {
        let first = entry("a", 1, 100, 100, 0, 1000);
        let second = entry("b", 200, 300, 100, 0, 1000);
        let old = catalog(&[first.clone(), second.clone()]);
        let replacement = entry("b", 200, 300, 100, 100, 1000);
        let added = entry("c", 400, 500, 100, 0, 1000);
        let changes = vec![
            Mutation {
                expected: Default::default(),
                key: first.key.encoded(),
                value: None,
            },
            Mutation {
                expected: Default::default(),
                key: replacement.key.encoded(),
                value: Some(LeafValue::File(replacement.state.clone())),
            },
            Mutation {
                expected: Default::default(),
                key: added.key.encoded(),
                value: Some(LeafValue::File(added.state.clone())),
            },
        ];
        let new = old.apply(Generation(2), &changes, u64::MAX).unwrap();
        let rebuilt = catalog(&[replacement, added]);
        assert_eq!(new.generation, Generation(2));
        assert_eq!(new.bytes, rebuilt.bytes);
        assert!(
            new.entries
                .values()
                .zip(rebuilt.entries.values())
                .all(|(a, b)| a.state == b.state)
        );
        assert_eq!(old.entries.len(), 2);
        assert_eq!(old.entries.get(&second.key.encoded()).unwrap().deleted(), 0);
        assert!(old.apply(Generation(3), &changes, u64::MAX).is_err());
        assert!(old.apply(Generation(2), &changes, 1).is_err());
        assert_eq!(old.generation, Generation(1));
    }
}
