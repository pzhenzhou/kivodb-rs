//! Immutable generation-bound metadata. Installation applies only changed files.
use std::mem;
use std::sync::{Arc, Mutex};

use imbl::OrdMap;
use tokio::time::{self, Instant};

use crate::checkpoint;
use crate::checkpoint::floor::CanonicalFloor;
use crate::common::config::CompactionConfig;
use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::base::{DescriptorRequest, DescriptorSource, DirectorySnapshot};
use crate::resources::{Claim, Lease, Ledger, Retained};
use crate::storage::analytics::{FileState, SelectionMode};

/// One file insertion, replacement, or removal in a new metadata generation.
pub(crate) struct FileChange {
    pub key: FileKey,
    pub value: Option<FileState>,
    pub floor: Option<CanonicalFloor>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Generation(pub u64);

pub(crate) struct Accounting {
    pub ledger: Arc<Ledger>,
    pub limit: u64,
}

pub(crate) fn commit_bytes(rows: u64, inputs: usize) -> u64 {
    rows.saturating_mul(256)
        .saturating_add(inputs as u64 * 24 * 1024)
}

const STATE_BYTES: &str = "compaction state";

/// The merge worker can exit before freeze. Keep the map allowance with
/// the proposal and its blocking readers, independent of encoder permits.
pub(crate) struct CommitLease {
    charge: Arc<Lease>,
    full: u64,
}

impl CommitLease {
    pub(super) fn verify(&self, rows: u64, inputs: usize) -> Result<(), EngineError> {
        if self.full != commit_bytes(rows, inputs) {
            return Err(checkpoint::corrupt("compaction moved row count"));
        }
        Ok(())
    }

    pub(crate) fn prepare(&mut self) -> Result<Retained, EngineError> {
        if self.charge.amount(STATE_BYTES) < self.full {
            Arc::get_mut(&mut self.charge)
                .ok_or_else(|| checkpoint::corrupt("shared commit lease on retry"))?
                .resize(STATE_BYTES, self.full, "compaction commit retry")?;
        }
        Ok(Retained::from_arc(self.charge.clone()))
    }

    pub(crate) fn keep_deletions(&mut self, rows: u64, inputs: usize) {
        if let Some(charge) = Arc::get_mut(&mut self.charge) {
            charge.shrink(STATE_BYTES, commit_bytes(rows, inputs));
        }
    }
}

impl Accounting {
    pub(crate) fn reserve_commit(
        &self,
        rows: u64,
        inputs: usize,
        limit: u64,
    ) -> Result<CommitLease, EngineError> {
        let full = commit_bytes(rows, inputs);
        checkpoint::bound("compaction commit metadata", full, limit)?;
        Ok(CommitLease {
            charge: self.reserve(full)?,
            full,
        })
    }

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
    // Advisory observations belong to the source version, outside equality
    // and the persisted descriptor. The entry lease includes this storage.
    floor: Mutex<CanonicalFloor>,
    override_changed: Option<Generation>,
    _lease: Option<Retained>,
}
impl Entry {
    pub(super) fn floor(&self) -> CanonicalFloor {
        self.floor.lock().map(|floor| *floor).unwrap_or_default()
    }

    pub(super) fn canonical_bytes(&self, target: u64) -> u64 {
        self.floor().bytes(self.live(), target)
    }

    pub(in crate::checkpoint) fn observe(&self, observation: CanonicalFloor, target: u64) {
        let live = self.live();
        if let Ok(mut current) = self.floor.lock()
            && observation.bytes(live, target) > current.bytes(live, target)
        {
            *current = observation;
        }
    }

    pub(super) fn fresh_override(&self, generation: Generation) -> bool {
        self.override_changed == Some(generation)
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
        self.state
            .overrides()
            .objects()
            .fold(self.state.data().data().length(), |n, o| {
                n.saturating_add(o.length())
            })
    }

    pub fn live_bytes(&self) -> f64 {
        self.bytes() as f64 * self.live() as f64 / self.rows() as f64
    }

    pub fn bounds(&self) -> (&[u8], &[u8]) {
        self.state.data().cluster_bounds()
    }
}
impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.state == other.state
    }
}
impl Eq for Entry {}

pub(crate) fn entry(
    state: FileState,
    accounting: Option<&Accounting>,
) -> Result<Arc<Entry>, EngineError> {
    let data = state.data();
    let key = FileKey::from_file(data);
    let (min, max) = data.cluster_bounds();
    // Owned strings and bounds plus map nodes, Arc headers and fixed fields.
    let mut charge = (mem::size_of::<Entry>()
        + 512
        + key.encoded().len()
        + min.len()
        + max.len()
        + data.file_id().len()) as u64;
    charge += std::mem::size_of_val(state.overrides().fields()) as u64;
    for object in [data.data(), data.metadata()]
        .into_iter()
        .chain(state.overrides().objects())
    {
        charge += (object.key().len() + object.version().len() + 128) as u64;
    }
    let (table, history, file, _) = state.deleted().domain();
    charge += (table.len() + history.len() + file.len()) as u64;
    if let SelectionMode::Flat(object) = state.deleted().mode() {
        charge += object.object_bytes() as u64 + 128;
    }

    let lease = accounting.map(|a| a.reserve(charge)).transpose()?;
    Ok(Arc::new(Entry {
        key,
        state,
        charge,
        floor: Mutex::default(),
        override_changed: None,
        _lease: lease.map(Retained::from_arc),
    }))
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
        self.replace(state, limit, None)
    }

    fn replace(
        &mut self,
        state: FileState,
        limit: u64,
        floor: Option<CanonicalFloor>,
    ) -> Result<(), EngineError> {
        let (table, history, _, _) = state.deleted().domain();
        if table != self.identity.table_id || history != self.identity.history_epoch {
            return Err(checkpoint::corrupt("compaction catalog history"));
        }
        let mut entry = entry(state, self.accounting.as_deref())?;
        let prior = self.entries.get(&entry.key.encoded());
        let bound = floor.or_else(|| prior.map(|old| old.floor().rebase(&old.state, &entry.state)));
        let replacement = Arc::get_mut(&mut entry).expect("new entry");
        if let Some(bound) = bound {
            replacement.floor = Mutex::new(bound);
        }
        // A cold load has no evidence of recent activity. Preserve age on
        // deletion-only replacements, including repeated changes in one cut.
        if let Some(old) = prior {
            replacement.override_changed = if old.state.overrides() != replacement.state.overrides()
            {
                Some(self.generation)
            } else {
                old.override_changed
            };
        }
        let old = prior.map_or(0, |old| old.charge);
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
        changes: &[FileChange],
        limit: u64,
    ) -> Result<Self, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(checkpoint::corrupt("compaction catalog generation"));
        }
        let mut next = self.clone();
        next.generation = generation;
        for change in changes {
            match &change.value {
                Some(state) => next.replace(state.clone(), limit, change.floor)?,
                None => {
                    let old = next.entries.remove(&change.key.encoded()).ok_or_else(|| {
                        checkpoint::corrupt("compaction catalog missing retirement")
                    })?;
                    next.bytes -= old.charge;
                }
            }
        }
        Ok(next)
    }

    pub(crate) fn seed_schema(&self, schema: &crate::common::schema::TableDef, target: u64) {
        let floor = CanonicalFloor::schema(schema);
        for file in self.entries.values() {
            if file.state.data().schema() == schema.fingerprint() {
                file.observe(floor, target);
            }
        }
    }

    pub async fn load(
        source: &dyn DescriptorSource,
        snapshot: Arc<DirectorySnapshot>,
        config: &CompactionConfig,
        deadline: Instant,
        lease: Retained,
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
        let expected = snapshot
            .files
            .as_ref()
            .map_or(0, |files| files.directory.len() as u64);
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
    fn rejected_plan_retains_catalog_lease_until_last_reference_is_released() {
        use super::super::plan::PlanIdentity;

        let ledger = Arc::new(Ledger::default());
        let accounting = Accounting {
            ledger: ledger.clone(),
            limit: u64::MAX,
        };
        let file = entry("a", 1, 100, 100, 0, 1000);
        let retained = super::entry(file.state.clone(), Some(&accounting)).unwrap();
        assert_eq!(retained.as_ref(), file.as_ref());
        let charge = retained.charge;
        let plan = Arc::new(PlanIdentity {
            inputs: vec![retained.key.clone()],
            cuts: Vec::new(),
            layout: vec![retained.clone()],
        });
        let observer = plan.clone();
        drop(retained);
        drop(plan);
        assert_eq!(ledger.used("compaction state"), charge);
        drop(observer);
        assert_eq!(ledger.used("compaction state"), 0);
    }

    #[test]
    fn catalog_applies_changes_without_mutating_old_generation() {
        let first = entry("a", 1, 100, 100, 0, 1000);
        let second = entry("b", 200, 300, 100, 0, 1000);
        let old = catalog(&[first.clone(), second.clone()]);
        let replacement = entry("b", 200, 300, 100, 100, 1000);
        let added = entry("c", 400, 500, 100, 0, 1000);
        let changes = vec![
            FileChange {
                key: first.key.clone(),
                value: None,
                floor: None,
            },
            FileChange {
                key: replacement.key.clone(),
                value: Some(replacement.state.clone()),
                floor: None,
            },
            FileChange {
                key: added.key.clone(),
                value: Some(added.state.clone()),
                floor: None,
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

#[test]
fn m9_unified_commit_co_reservation() {
    let ledger = Arc::new(Ledger::default());
    for (full, resident) in [
        (66_868_224, 288_132),
        (66_892_288, 319_687),
        (66_733_568, 1 << 20),
    ] {
        let rows = (full - 6 * 24576) / 256;
        let account = Accounting {
            ledger: ledger.clone(),
            limit: full,
        };
        let short = Accounting {
            ledger: ledger.clone(),
            limit: full - 1,
        };
        assert!(matches!(
            short.reserve_commit(rows, 6, full),
            Err(EngineError::ReservationRejected(_))
        ));
        assert_eq!(ledger.used(STATE_BYTES), 0);
        assert!(matches!(
            account.reserve_commit(rows, 6, full - 1),
            Err(EngineError::CheckpointCapacity {
                resource: "compaction commit metadata",
                ..
            })
        ));
        assert_eq!(ledger.used(STATE_BYTES), 0);
        let mut commit = account.reserve_commit(rows, 6, full).unwrap();
        commit.verify(rows, 6).unwrap();
        assert!(matches!(
            commit.verify(rows + 1, 6),
            Err(EngineError::Corruption { .. })
        ));
        let metadata = ledger
            .reserve(
                &mut ledger.lock(),
                vec![
                    Claim::global("file metadata", resident, 64 << 20),
                    Claim::global("file footer", 64 << 20, 64 << 20),
                ],
                "file artifacts",
            )
            .unwrap();
        assert_eq!(ledger.used("file metadata"), resident);
        assert_eq!(ledger.used(STATE_BYTES), full);
        let reader = commit.prepare().unwrap();
        commit.keep_deletions(0, 6);
        assert_eq!(ledger.used(STATE_BYTES), full);
        drop(reader);
        commit.keep_deletions(0, 6);
        assert_eq!(ledger.used(STATE_BYTES), 6 * 24576);
        let other = account.reserve(1).unwrap();
        assert!(matches!(
            commit.prepare(),
            Err(EngineError::ReservationRejected(_))
        ));
        drop(other);
        let reader = commit.prepare().unwrap();
        drop(commit);
        assert_eq!(ledger.used(STATE_BYTES), full);
        drop((reader, metadata));
        assert_eq!(ledger.used(STATE_BYTES), 0);
        assert_eq!(ledger.used("file metadata"), 0);
        assert_eq!(ledger.used("file footer"), 0);
    }
}
