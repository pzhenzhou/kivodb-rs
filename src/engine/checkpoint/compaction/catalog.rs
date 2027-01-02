//! Immutable generation-bound metadata. Installation applies only changed files.
use std::mem;
use std::sync::{Arc, Mutex};

use imbl::OrdMap;
use tokio::time::{self, Instant};

use crate::checkpoint;
use crate::checkpoint::floor::CanonicalFloor;
use crate::common::config::CompactionConfig;
use crate::common::identity::TableHistory;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::zonemap::{Directory, Snapshot};
use crate::index::base::{DescriptorRequest, DescriptorSource, DirectorySnapshot};
use crate::resources::{Claim, Lease, Ledger, Retained};
use crate::storage::analytics::file_write::ClosingReason;
use crate::storage::analytics::{FileState, SelectionMode};

/// One file insertion, replacement, or removal in a new metadata generation.
pub(crate) struct FileChange {
    pub closing: Option<ClosingReason>,
    pub key: FileKey,
    pub value: Option<FileState>,
    pub floor: Option<CanonicalFloor>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Generation(pub crate::common::identity::ManifestGeneration);

pub(crate) struct Accounting {
    pub ledger: Arc<Ledger>,
    pub limit: u64,
}

pub(crate) fn commit_bytes(rows: u64, inputs: usize) -> u64 {
    // One sequential reader and bounded validation scratch. The row
    // count determines temporary file sizes, independent of this workspace.
    inputs as u64 * 4096 + u64::from(rows != 0) * (32 << 10)
}

const STATE_BYTES: &str = "compaction state";

/// The merge worker can exit before freeze. Keep the map allowance with
/// the proposal and its blocking readers, independent of encoder permits.
pub(crate) struct CommitLease {
    charge: Arc<Lease>,
    full: u64,
    rows: u64,
}

impl CommitLease {
    pub(super) fn verify(&self, rows: u64, inputs: usize) -> Result<(), EngineError> {
        if rows != self.rows || self.full != commit_bytes(rows, inputs) {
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

    pub(crate) fn keep_mapping(&mut self, inputs: usize) {
        if let Some(charge) = Arc::get_mut(&mut self.charge) {
            charge.shrink(STATE_BYTES, commit_bytes(0, inputs));
        }
    }
}

impl Accounting {
    pub(crate) fn available(&self) -> u64 {
        self.ledger
            .lock()
            .available(&Claim::global(STATE_BYTES, 0, self.limit))
    }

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
            rows,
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
    pub(super) changed: Option<Instant>,
    pub closing: std::sync::OnceLock<ClosingReason>,
    pub key: FileKey,
    pub state: FileState,
    pub charge: u64,
    // Advisory observations belong to the source version, outside equality
    // and the persisted descriptor. The entry lease includes this storage.
    floor: Mutex<CanonicalFloor>,
    pub ordinal: std::sync::OnceLock<super::ordinal::Debt>,
    _lease: Option<Retained>,
}
impl Entry {
    pub(super) fn small(&self, config: &CompactionConfig) -> bool {
        self.live() > 0
            && u128::from(self.live()) * config.merge_base as u128 <= config.target_rows as u128
            && u128::from(self.bytes()) * config.merge_base as u128 <= config.target_bytes as u128
    }

    pub(super) fn packable(&self, config: &CompactionConfig, pack_rows: usize) -> bool {
        self.live() > 0 && self.live() < pack_rows as u64 && self.bytes() < config.target_bytes
    }

    pub(super) fn purge(&self, config: &CompactionConfig) -> bool {
        self.deleted() != 0
            && u128::from(self.deleted()) * 100
                >= u128::from(self.rows()) * u128::from(config.deleted_percent)
    }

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

    pub(super) fn same_layout(&self, other: &Self) -> bool {
        self.state.data() == other.state.data() && self.live() == other.live()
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
            .patches()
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
    charge += state.patches().directory_bytes() as u64;
    // Include the bounded classification memo, including spare Vec capacity.
    charge += state
        .patches()
        .packs()
        .filter(|p| !p.dense())
        .map(|p| p.spans().count() * 2 * size_of::<super::ordinal::Promotion>())
        .sum::<usize>() as u64;
    for object in [data.data(), data.metadata()]
        .into_iter()
        .chain(state.patches().objects())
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
        changed: None,
        closing: Default::default(),
        key,
        state,
        charge,
        floor: Mutex::default(),
        ordinal: Default::default(),
        _lease: lease.map(Retained::from_arc),
    }))
}

#[derive(Clone, Copy, Default)]
struct Debt {
    purge: bool,
    small: usize,
    peak: usize,
}

#[derive(Clone)]
pub(crate) struct Catalog {
    pub identity: TableHistory,
    pub generation: Generation,
    /// Last change to Base geometry or live mass. Patch-only cuts keep it.
    pub layout: Generation,
    pub descriptors: Generation,
    rows_per_file: usize,
    debt: Option<Debt>,
    pub ordinal_due: bool,
    projection: Option<Arc<Snapshot>>,
    pub(crate) window_start: usize,
    pub(super) next: Option<usize>,
    changed: Option<Instant>,
    pub entries: OrdMap<Vec<u8>, Arc<Entry>>,
    pub bytes: u64,
    accounting: Option<Arc<Accounting>>,
}
impl Catalog {
    pub fn empty(
        identity: TableHistory,
        generation: Generation,
        rows_per_file: usize,
        accounting: Option<Arc<Accounting>>,
    ) -> Self {
        Self {
            identity,
            generation,
            layout: generation,
            descriptors: generation,
            rows_per_file,
            debt: None,
            ordinal_due: false,
            projection: None,
            window_start: 0,
            next: None,
            changed: None,
            entries: OrdMap::new(),
            bytes: 0,
            accounting,
        }
    }

    pub fn insert(&mut self, state: FileState, limit: u64) -> Result<(), EngineError> {
        self.replace(state, limit, None, None)
    }

    pub(super) fn replace(
        &mut self,
        state: FileState,
        limit: u64,
        floor: Option<CanonicalFloor>,
        closing: Option<ClosingReason>,
    ) -> Result<(), EngineError> {
        let (table, history, _, _) = state.deleted().domain();
        if table != self.identity.table_id || history != self.identity.history_id {
            return Err(checkpoint::corrupt("compaction catalog history"));
        }
        let mut entry = entry(state, self.accounting.as_deref())?;
        let prior = self.entries.get(&entry.key.encoded());
        let bound = floor.or_else(|| prior.map(|old| old.floor().rebase(&old.state, &entry.state)));
        let replacement = Arc::get_mut(&mut entry).expect("new entry");
        if let Some(reason) = closing.or_else(|| {
            prior
                .filter(|old| old.state.data() == replacement.state.data())
                .and_then(|old| old.closing.get().copied())
        }) {
            replacement.closing = reason.into();
        }
        if let Some(bound) = bound {
            replacement.floor = Mutex::new(bound);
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
        if prior.is_none_or(|old| !old.same_layout(&entry)) {
            self.layout = self.generation;
            self.debt = None;
        }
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
            next.descriptors = generation;
            match &change.value {
                Some(state) => {
                    next.replace(state.clone(), limit, change.floor, change.closing)?;
                    let entry = next
                        .entries
                        .get_mut(&change.key.encoded())
                        .expect("just replaced");
                    Arc::get_mut(entry).expect("fresh descriptor").changed = Some(Instant::now());
                    next.debt = None;
                }
                None => {
                    let old = next.entries.remove(&change.key.encoded()).ok_or_else(|| {
                        checkpoint::corrupt("compaction catalog missing retirement")
                    })?;
                    next.bytes -= old.charge;
                    next.layout = generation;
                    next.debt = None;
                }
            }
        }
        Ok(next)
    }

    // Packing should repair fragmentation without rewriting normal checkpoint files
    // just because overlap reduction has a larger output budget.
    pub(super) fn pack_rows(&self, config: &CompactionConfig) -> usize {
        self.rows_per_file.min(config.target_rows)
    }

    // FileKey order starts with the cluster minimum. Only the largest
    // fan_in ends matter for the trigger. Selection computes the exact peak.
    fn debt(&self, config: &CompactionConfig) -> Debt {
        if let Some(debt) = self.debt {
            return debt;
        }
        let pack_rows = self.pack_rows(config);
        let mut debt = Debt::default();
        let mut ends = Vec::<&[u8]>::with_capacity(config.fan_in);
        for file in self.entries.values() {
            if file.deleted() > 0 {
                debt.purge = true;
                break;
            }
            debt.small += usize::from(file.packable(config, pack_rows));
            let (min, max) = file.bounds();
            ends.retain(|end| *end >= min);
            ends.push(max);
            debt.peak = debt.peak.max(ends.len());
            if debt.peak >= config.fan_in || debt.small >= config.fan_in.max(config.merge_base) {
                break;
            }
        }
        debt
    }

    pub(crate) fn recover_ordinals(&mut self, schema: &crate::common::schema::TableDef) {
        for entry in self.entries.values() {
            let debt = entry
                .ordinal
                .get_or_init(|| super::ordinal::Debt::classify(&entry.state, schema, |_, _| None));
            self.ordinal_due |= debt.due();
        }
    }

    pub(crate) fn update_ordinals(
        &mut self,
        previous: &Self,
        changes: &[FileChange],
        schema: &crate::common::schema::TableDef,
        known: impl Fn(&FileKey, u64, u32) -> Option<bool>,
    ) {
        // Only new descriptors need classification. A retained immutable span
        // inherits the previous observation, including a negative result.
        let mut due = false;
        for change in changes {
            let key = change.key.encoded();
            let Some(next) = self.entries.get(&key) else {
                continue;
            };
            let old = previous.entries.get(&key);
            let debt = next.ordinal.get_or_init(|| {
                super::ordinal::Debt::classify(&next.state, schema, |field, block| {
                    if let Some(value) = known(&change.key, field, block) {
                        return Some(value);
                    }
                    let old = old?;
                    let binding = |entry: &Entry| {
                        entry
                            .state
                            .patches()
                            .block(field, u64::from(block))
                            .map(|(p, span)| (p.source().0.clone(), span))
                    };
                    if binding(old) != binding(next) {
                        return None;
                    }
                    old.ordinal.get()?.decision(field, block)
                })
            });
            due |= debt.due();
        }
        self.ordinal_due = due
            || (previous.ordinal_due
                && self
                    .entries
                    .values()
                    .any(|entry| entry.ordinal.get().is_some_and(|debt| debt.due())));
    }

    pub(crate) fn prepare_debt(&mut self, config: &CompactionConfig) {
        self.debt = Some(self.debt(config));
    }

    pub(crate) fn due(&self, config: &CompactionConfig, threshold: usize) -> bool {
        let debt = self.debt(config);
        self.paged() || debt.purge || debt.small >= threshold || debt.peak >= threshold
    }

    pub(crate) fn seed_schema(
        &mut self,
        schema: &crate::common::schema::TableDef,
        config: &crate::common::config::KivoConfig,
    ) {
        let target = config.compaction_canonical_target();
        let floor = CanonicalFloor::schema(schema);
        for file in self.entries.values() {
            file.closing.get_or_init(|| {
                if file.rows() >= config.checkpoint.rows_per_file as u64 {
                    ClosingReason::RowLimit
                } else if file.state.data().data().length() >= config.analytics_write.file_bytes {
                    ClosingReason::EncodedByteLimit
                } else if file.state.data().schema() == schema.fingerprint()
                    && floor.bytes(file.rows(), config.analytics_write.target_bytes)
                        >= config.analytics_write.target_bytes
                {
                    ClosingReason::CanonicalByteLimit
                } else {
                    ClosingReason::Unknown
                }
            });
            if file.state.data().schema() == schema.fingerprint() {
                file.observe(floor, target);
            }
        }
    }

    pub async fn load(
        source: &dyn DescriptorSource,
        snapshot: Arc<DirectorySnapshot>,
        config: &CompactionConfig,
        rows_per_file: usize,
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
            rows_per_file,
            accounting,
        );
        if let Some(files) = &snapshot.files
            && files.directory.len() > Self::window_size(config)
        {
            catalog.bind(files.clone(), false);
            return Ok(catalog);
        }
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
                match catalog.insert(state, config.catalog_bytes) {
                    Ok(()) => {}
                    Err(EngineError::ResourceExhausted {
                        resource: "compaction catalog",
                    }) if !catalog.entries.is_empty() => {
                        catalog.bind(
                            snapshot
                                .files
                                .clone()
                                .ok_or_else(|| checkpoint::corrupt("catalog without projection"))?,
                            false,
                        );
                        return Ok(catalog);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        let expected = snapshot
            .files
            .as_ref()
            .map_or(0, |files| files.directory.len() as u64);
        if catalog.entries.len() as u64 != expected {
            return Err(checkpoint::corrupt("compaction catalog EOF coverage"));
        }
        catalog.prepare_debt(config);
        Ok(catalog)
    }
}

impl Catalog {
    // Leave enough room for selected input and output cuts during certification.
    pub(crate) fn window_size(config: &CompactionConfig) -> usize {
        (config.max_boundaries / 2).max(1)
    }

    pub(super) fn intervals(&self) -> Option<&Directory> {
        self.projection.as_ref().map(|snapshot| &snapshot.directory)
    }

    pub(super) fn cooling_down(&self, inputs: &[Arc<Entry>], config: &CompactionConfig) -> bool {
        let recent = |at: Instant| at.elapsed() < config.interval;
        self.changed.is_some_and(recent)
            || inputs.iter().any(|input| input.changed.is_some_and(recent))
    }

    pub(crate) fn paged(&self) -> bool {
        self.projection.is_some()
    }

    pub(crate) fn bind(&mut self, files: Arc<Snapshot>, changed: bool) {
        self.entries.clear();
        self.bytes = 0;
        self.projection = Some(files);
        self.window_start = 0;
        self.next = None;
        self.debt = None;
        self.ordinal_due = false;
        if changed {
            self.layout = self.generation;
            self.descriptors = self.generation;
            // Coalesce a burst of flushes. Repeated publication must not
            // indefinitely postpone the entire directory.
            self.changed.get_or_insert_with(Instant::now);
        }
    }

    /// A window owns charged entries. The full directory stays on the sealed
    /// projection. A partial window is never an authority for a missing key.
    pub(crate) fn window(
        &self,
        start: usize,
        config: &CompactionConfig,
    ) -> Result<Self, EngineError> {
        let mut page = Self::empty(
            self.identity.clone(),
            self.generation,
            self.rows_per_file,
            self.accounting.clone(),
        );
        page.layout = self.layout;
        page.descriptors = self.descriptors;
        page.projection = self.projection.clone();
        page.changed = self.changed;
        let count = self
            .projection
            .as_ref()
            .map_or(self.entries.len(), |p| p.directory.len());
        let start = if start < count { start } else { 0 };
        page.window_start = start;
        let end = count.min(start.saturating_add(Self::window_size(config)));
        if let Some(files) = &self.projection {
            for index in start..end {
                let position = files
                    .directory
                    .file_position(index)
                    .map_err(crate::format::format_error)?;
                let stored = files
                    .directory
                    .stored(position.shard)
                    .map_err(crate::format::format_error)?;
                let row = files
                    .scan_row(position, &stored.shard)
                    .map_err(crate::format::format_error)?;
                let state = files
                    .scan_file(row, &stored.shard)
                    .map_err(crate::format::format_error)?;
                match page.insert(state, config.catalog_bytes) {
                    Ok(()) => {}
                    Err(EngineError::ResourceExhausted {
                        resource: "compaction catalog",
                    }) if !page.entries.is_empty() => break,
                    Err(e) => return Err(e),
                }
            }
        } else {
            for (key, file) in self.entries.iter().skip(start).take(end - start) {
                page.bytes += file.charge;
                page.entries.insert(key.clone(), file.clone());
            }
        }
        let len = page.entries.len();
        if start + len < count {
            let overlap = config
                .max_inputs
                .saturating_sub(1)
                .min(len.saturating_sub(1));
            page.next = Some(start + len - overlap);
        }
        page.prepare_debt(config);
        Ok(page)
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
                closing: None,
                key: first.key.clone(),
                value: None,
                floor: None,
            },
            FileChange {
                closing: None,
                key: replacement.key.clone(),
                value: Some(replacement.state.clone()),
                floor: None,
            },
            FileChange {
                closing: None,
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
        let full = commit_bytes(rows, 6);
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
        commit.keep_mapping(6);
        assert_eq!(ledger.used(STATE_BYTES), full);
        drop(reader);
        commit.keep_mapping(6);
        assert_eq!(ledger.used(STATE_BYTES), commit_bytes(0, 6));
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
