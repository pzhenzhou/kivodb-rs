//! Private ordered upserts and immutable, complete index generations.
use std::collections::HashMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_buffer::{BooleanBufferBuilder, bit_util};
use imbl::OrdMap;

use super::{EncodedKey, KeyCodec, LivePage, RowKeys};
use crate::common::config::WriteConfig;
use crate::common::identity::VersionStamp;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::record::{MutationKind, RecordBody};
use crate::storage::runs::RunPin;

/// A memory location, meaningful only in the containing history. Never a file ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemRef {
    pub run: crate::common::identity::RunId,
    pub revision: u64,
    pub row: u64,
}
impl MemRef {
    fn page_id(self) -> MemPageId {
        MemPageId {
            run: self.run,
            revision: self.revision,
            page: self.row / 65536,
        }
    }
}

/// A page in a single raw revision's Arrow payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemPageId {
    pub run: crate::common::identity::RunId,
    pub revision: u64,
    pub page: u64,
}
#[derive(Clone, Debug)]
pub struct TailVersion {
    pub stamp: VersionStamp,
    pub kind: MutationKind,
    pub location: Option<MemRef>,
    pub keys: Option<Arc<RowKeys>>,
    rows: u64,
    cost: u64,
}
/// Sparse file-domain deletion pages added after C. Each page owns its buffers;
/// the containing generation retains the accepted revision's resource lease.
#[derive(Clone)]
pub struct FileOverlay {
    remap_lease: Option<Arc<crate::resources::Lease>>,
    pub domain: crate::format::row_selection::Domain,
    pub pages: OrdMap<u64, Arc<crate::format::row_selection::RowSelection>>,
}

/// Immutable roots. All access paths describe the same complete revision prefix.
#[derive(Clone, Default)]
pub struct IndexSnapshot {
    charges: imbl::Vector<(u64, Arc<crate::resources::Lease>)>,
    pub(crate) handoff: Option<Arc<crate::resources::Lease>>,
    pub(crate) primary: OrdMap<EncodedKey, Arc<TailVersion>>,
    live: OrdMap<MemPageId, Arc<LivePage>>,
    pub(crate) overlay: OrdMap<crate::format::page::FileKey, FileOverlay>,
    pub(crate) estimated_bytes: u64,
}
impl IndexSnapshot {
    pub(crate) fn empty(_def: &TableDef) -> Self {
        Self::default()
    }

    /// Space for new map/vector nodes during speculative anchor preparation.
    /// Keys, versions, bitmaps, and revision leases are shared. Allow for
    /// partially occupied nodes and fixed root allocations on small trees.
    pub(crate) fn rebase_workspace_bytes(&self) -> u64 {
        let entries =
            self.primary.len() as u64 + self.live.len() as u64 + self.charges.len() as u64;
        entries.saturating_mul(192).saturating_add(16 << 10)
    }

    /// Filter this snapshot down to revisions strictly above `checkpoint`
    /// without re-reading or re-encoding raw batches. Surviving revisions keep
    /// their existing `Q retained` leases; revisions `<= checkpoint` are dropped
    /// so their leases release as soon as the old view drops.
    pub(crate) fn rebase_survivors(&self, checkpoint: u64) -> Self {
        if self.primary.is_empty() && self.live.is_empty() && self.charges.is_empty() {
            return Self::default();
        }
        let mut charges = imbl::Vector::new();
        for (revision, lease) in &self.charges {
            if *revision > checkpoint {
                charges.push_back((*revision, lease.clone()));
            }
        }
        let mut primary = OrdMap::new();
        let mut estimated_bytes = 0_u64;
        for (key, version) in &self.primary {
            if version.stamp.revision > checkpoint {
                estimated_bytes = estimated_bytes.saturating_add(version.cost);
                primary.insert(key.clone(), version.clone());
            }
        }
        let mut live = OrdMap::new();
        for (id, page) in &self.live {
            if id.revision > checkpoint {
                estimated_bytes = estimated_bytes.saturating_add(page.bytes());
                live.insert(*id, page.clone());
            }
        }
        Self {
            charges,
            handoff: None,
            primary,
            live,
            overlay: OrdMap::new(),
            estimated_bytes,
        }
    }

    /// Advance roots already resolved against the new base through a bounded
    /// indexed suffix. The paused view owns the final versions and live pages.
    pub(crate) fn advance_survivors(
        &self,
        paused: &Self,
        delta: &RunPin,
        workspace_bytes: u64,
    ) -> Result<Option<Built>, EngineError> {
        let mut remaining = workspace_bytes;
        for raw in delta.records() {
            let Some(rest) = remaining.checked_sub(raw.q_workspace) else {
                return Ok(None);
            };
            remaining = rest;
        }

        let mut roots = self.clone();
        let mut new_keys = Vec::new();
        for raw in delta.records() {
            if let Some(lease) = &raw.q_lease {
                roots
                    .charges
                    .push_back((raw.record.revision, lease.clone()));
            }
            let RecordBody::Data { mutations, .. } = &raw.record.body else {
                continue;
            };
            for mutation in mutations {
                let (key, final_version) = paused
                    .primary
                    .get_key_value(mutation.primary_key.as_slice())
                    .ok_or_else(|| corrupt("indexed suffix key missing from paused roots"))?;
                let old = roots.primary.get(key).cloned();
                if old.as_ref().is_some_and(|v| Arc::ptr_eq(v, final_version)) {
                    continue;
                }
                if let Some(old) = old {
                    roots.estimated_bytes -= old.cost;
                    roots.copy_live_page(old.location, paused);
                } else {
                    new_keys.push(key.clone());
                }
                roots.primary.insert(key.clone(), final_version.clone());
                roots.estimated_bytes += final_version.cost;
                roots.copy_live_page(final_version.location, paused);
            }
        }
        let mut built = Built::from_rebased(roots, delta.interval().1);
        built.new_keys = Some(new_keys);
        Ok(Some(built))
    }

    fn copy_live_page(&mut self, location: Option<MemRef>, paused: &Self) {
        let Some(location) = location else { return };
        let id = location.page_id();
        if let Some(old) = self.live.remove(&id) {
            self.estimated_bytes -= old.bytes();
        }
        if let Some(page) = paused.live.get(&id) {
            self.estimated_bytes += page.bytes();
            self.live.insert(id, page.clone());
        }
    }

    /// Carry forward already-resolved base overlay pages for keys that were
    /// pre-resolved against the same immutable target checkpoint snapshot.
    pub(crate) fn inherit_overlay(&mut self, from: &Self) {
        self.overlay = from.overlay.clone();
    }

    /// Charge only newly constructed base-overlay bitmaps to `index handoff`.
    /// Surviving revisions retain their original `Q retained` leases.
    pub(crate) fn adopt_overlay_handoff(
        &mut self,
        mut lease: crate::resources::Lease,
        overlay_bytes: u64,
    ) -> Result<(), EngineError> {
        if overlay_bytes == 0 {
            self.handoff = None;
            return Ok(());
        }
        lease.resize("index handoff", overlay_bytes, "prepared survivor overlay")?;
        self.handoff = Some(Arc::new(lease));
        Ok(())
    }

    pub fn primary(&self) -> &OrdMap<EncodedKey, Arc<TailVersion>> {
        &self.primary
    }

    pub fn base_overlay(&self) -> &OrdMap<crate::format::page::FileKey, FileOverlay> {
        &self.overlay
    }

    pub(crate) fn hide_base(
        &mut self,
        schema: &TableDef,
        location: &super::base::BaseLocation,
    ) -> Result<(), EngineError> {
        use crate::format::row_selection::{Domain, DomainKind, Membership, RowSelection};
        let file = location.state.data();
        if location.file_key != crate::format::page::FileKey::from_file(file)
            || location.ordinal >= file.row_count()
            || location.stamp.revision == 0
        {
            return Err(corrupt("base PK file key or ordinal"));
        }
        crate::storage::analytics::FileState::new(
            &schema.identity().table_id,
            &schema.identity().history_epoch,
            file.clone(),
            location.state.deleted().clone(),
        )
        .map_err(index_error)?;
        let domain = Domain::new(
            schema.identity().table_id.clone(),
            schema.identity().history_epoch.clone(),
            DomainKind::File(file.file_id().into()),
            file.row_count(),
        )
        .map_err(index_error)?;
        let mut overlay = self
            .overlay
            .get(&location.file_key)
            .cloned()
            .unwrap_or(FileOverlay {
                remap_lease: None,
                domain: domain.clone(),
                pages: OrdMap::new(),
            });
        if overlay.domain != domain {
            return Err(corrupt("base overlay domain changed"));
        }
        let number = location.ordinal / 65536;
        let empty = RowSelection::new(domain, Membership::None)
            .map_err(index_error)?
            .page(number)
            .map_err(index_error)?;
        let page = overlay.pages.get(&number).map_or(&empty, |p| p.as_ref());
        let mut bits = BooleanBufferBuilder::new(page.domain().rows() as usize);
        match page.membership() {
            Membership::Bitmap(previous) => bits.append_buffer(previous),
            Membership::None => bits.append_n(page.domain().rows() as usize, false),
            _ => return Err(corrupt("overlay page encoding")),
        }
        bits.set_bit((location.ordinal % 65536) as usize, true);
        let next = RowSelection::new(page.domain().clone(), Membership::Bitmap(bits.finish()))
            .map_err(index_error)?;
        overlay.pages.insert(number, Arc::new(next));
        self.overlay.insert(location.file_key.clone(), overlay);
        Ok(())
    }

    /// Remap only overlays of replaced input files. Other roots and their leases
    /// remain shared. The caller supplies a bounded, validated position mapping.
    pub(crate) fn remap_overlay(
        &self,
        schema: &TableDef,
        inputs: &[crate::storage::analytics::FileState],
        outputs: &[crate::storage::analytics::FileState],
        mut lookup: impl FnMut(usize, u64) -> Result<(usize, u64), EngineError>,
        mut lease: crate::resources::Lease,
        limit: u64,
    ) -> Result<(Self, u64), EngineError> {
        use crate::format::page::FileKey;
        use crate::format::row_selection::{Domain, DomainKind, Membership, RowSelection};
        let mut roots = self.clone();
        let mut changed = std::collections::BTreeMap::<(usize, u64), BooleanBufferBuilder>::new();
        let mut rows = 0u64;
        let mut cost = 0u64;
        for (index, input) in inputs.iter().enumerate() {
            let key = FileKey::from_file(input.data());
            let Some(overlay) = self.overlay.get(&key) else {
                continue;
            };
            let domain = Domain::new(
                schema.identity().table_id.clone(),
                schema.identity().history_epoch.clone(),
                DomainKind::File(input.data().file_id().into()),
                input.data().row_count(),
            )
            .map_err(index_error)?;
            if overlay.domain != domain {
                return Err(corrupt("compaction input overlay domain"));
            }
            cost = cost.saturating_add(4096);
            for (number, page) in &overlay.pages {
                let expected = RowSelection::new(domain.clone(), Membership::None)
                    .map_err(index_error)?
                    .page(*number)
                    .map_err(index_error)?;
                if page.domain() != expected.domain() {
                    return Err(corrupt("compaction overlay page domain"));
                }
                let Membership::Bitmap(bits) = page.membership() else {
                    return Err(corrupt("compaction overlay encoding"));
                };
                for local in bits.set_indices() {
                    cost = cost.saturating_add(256);
                    if cost > limit {
                        return Err(EngineError::ResourceExhausted {
                            resource: "compaction overlay work",
                        });
                    }
                    let (output, ordinal) = lookup(index, number * 65536 + local as u64)?;
                    let file = outputs
                        .get(output)
                        .ok_or_else(|| corrupt("compaction overlay output"))?;
                    if ordinal >= file.data().row_count() {
                        return Err(corrupt("compaction overlay output ordinal"));
                    }
                    let bits = match changed.entry((output, ordinal / 65536)) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            let span = (file.data().row_count() - ordinal / 65536 * 65536)
                                .min(65536) as usize;
                            // Arrow rounds buffer capacity to 64 bytes. Charge
                            // each new output page before allocating its bits.
                            let bytes = bit_util::round_upto_multiple_of_64(span.div_ceil(8));
                            cost = cost.saturating_add(bytes as u64);
                            if cost > limit {
                                return Err(EngineError::ResourceExhausted {
                                    resource: "compaction overlay work",
                                });
                            }
                            let mut bits = BooleanBufferBuilder::new(span);
                            bits.append_n(span, false);
                            entry.insert(bits)
                        }
                    };
                    bits.set_bit((ordinal % 65536) as usize, true);
                    rows += 1;
                }
            }
            roots.overlay.remove(&key);
        }
        lease.resize("index handoff", cost, "compaction overlay remap")?;
        let lease = Arc::new(lease);
        for ((output, number), mut bits) in changed {
            let file = outputs[output].data();
            let key = FileKey::from_file(file);
            let domain = Domain::new(
                schema.identity().table_id.clone(),
                schema.identity().history_epoch.clone(),
                DomainKind::File(file.file_id().into()),
                file.row_count(),
            )
            .map_err(index_error)?;
            let empty = RowSelection::new(domain.clone(), Membership::None)
                .map_err(index_error)?
                .page(number)
                .map_err(index_error)?;
            let page = RowSelection::new(empty.domain().clone(), Membership::Bitmap(bits.finish()))
                .map_err(index_error)?;
            let mut overlay = roots.overlay.get(&key).cloned().unwrap_or(FileOverlay {
                remap_lease: None,
                domain,
                pages: OrdMap::new(),
            });
            overlay.remap_lease = Some(lease.clone());
            overlay.pages.insert(number, Arc::new(page));
            roots.overlay.insert(key, overlay);
        }
        Ok((roots, rows))
    }

    /// Live raw-run positions at this complete Q prefix. No predicate postings.
    pub fn live(&self) -> &OrdMap<MemPageId, Arc<LivePage>> {
        &self.live
    }
}

struct Builder {
    roots: IndexSnapshot,
    dirty: HashMap<MemPageId, LivePage>,
    work: u64,
    limit: u64,
    revision_live_bytes: u64,
}
impl Builder {
    fn charge(&mut self, bytes: u64) -> Result<(), EngineError> {
        self.work = self.work.saturating_add(bytes);
        if self.work > self.limit {
            return Err(EngineError::ResourceExhausted {
                resource: "index workspace",
            });
        }
        Ok(())
    }

    fn memberships(&mut self, version: &Arc<TailVersion>, insert: bool) -> Result<(), EngineError> {
        let Some(location) = version.location else {
            return Ok(());
        };
        let id = location.page_id();
        if !self.dirty.contains_key(&id) {
            let old = self.roots.live.get(&id).cloned();
            let page_bytes = LivePage::allocation_bytes(version.rows, id.page)? + 256;
            self.charge(page_bytes)?;
            self.revision_live_bytes = self.revision_live_bytes.saturating_add(page_bytes);
            let page = match old {
                Some(p) => p.as_ref().clone(),
                None => LivePage::empty_for(version.rows, id.page).map_err(index_error)?,
            };
            self.dirty.insert(id, page);
        }
        self.dirty
            .get_mut(&id)
            .unwrap()
            .set_member(location.row % 65536, insert)
            .map_err(index_error)?;
        Ok(())
    }

    fn finish(mut self) -> IndexSnapshot {
        for (id, page) in self.dirty {
            if let Some(old) = self.roots.live.get(&id) {
                self.roots.estimated_bytes = self.roots.estimated_bytes.saturating_sub(old.bytes());
            }
            if page.cardinality() == 0 {
                self.roots.live.remove(&id);
            } else {
                self.roots.estimated_bytes =
                    self.roots.estimated_bytes.saturating_add(page.bytes());
                self.roots.live.insert(id, Arc::new(page));
            }
        }
        self.roots
    }
}
pub(crate) struct Built {
    #[cfg(test)]
    pub edits: usize,
    pub roots: IndexSnapshot,
    pub through: u64,
    pub revisions: usize,
    pub rows: u64,
    pub bytes: u64,
    pub cpu: Duration,
    pub overrun: bool,
    pub shrinks: Vec<(Arc<crate::resources::Lease>, u64)>,
    pub retained_bytes: u64,
    pub overlay_bytes: u64,
    /// Keys absent from `previous.primary()` inserted during this build.
    /// `None` means the snapshot was rebased and all keys in `roots.primary()`
    /// must be resolved against the base directory.
    pub new_keys: Option<Vec<EncodedKey>>,
}
impl Built {
    pub(crate) fn from_rebased(roots: IndexSnapshot, through: u64) -> Self {
        Self {
            #[cfg(test)]
            edits: 0,
            roots,
            through,
            revisions: 0,
            rows: 0,
            bytes: 0,
            cpu: Duration::ZERO,
            overrun: false,
            shrinks: Vec::new(),
            retained_bytes: 0,
            overlay_bytes: 0,
            new_keys: None,
        }
    }
}
pub(crate) fn build(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
) -> Result<Built, EngineError> {
    build_mode(previous, def, pin, config, stopped, true)
}
#[cfg(test)]
pub(crate) fn build_sequential(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
) -> Result<Built, EngineError> {
    build_mode(previous, def, pin, config, || false, false)
}
fn build_mode(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
    reduce: bool,
) -> Result<Built, EngineError> {
    let start = Instant::now();
    let mut builder = Builder {
        roots: previous.clone(),
        dirty: HashMap::new(),
        work: 0,
        limit: config.index_workspace_bytes,
        revision_live_bytes: 0,
    };
    let codec = KeyCodec::new(def.limits());
    let mut through = pin.interval().0;
    let mut revisions = 0;
    let mut rows = 0;
    #[cfg(test)]
    let mut edits = 0;
    let mut bytes: u64 = 0;
    let mut reserved_workspace = 0_u64;
    let mut shrinks = Vec::new();
    let mut retained_bytes = 0_u64;
    let mut new_keys = Vec::new();
    for raw in pin.records() {
        builder.revision_live_bytes = 0;
        let mut rev_rows = 0_u64;
        let mut rev_entry_cost = 0_u64;
        let record = &raw.record;
        if record.revision != through + 1 || record.schema_version != def.schema_version() {
            return Err(corrupt("index input revision/schema gap"));
        }
        let size = raw.logical_bytes();
        if raw.q_workspace > config.index_workspace_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "single revision Q workspace",
            });
        }
        if revisions > 0
            && (revisions >= config.index_max_revisions
                || bytes.saturating_add(size) > config.index_max_input_bytes
                || start.elapsed() >= config.index_cpu_budget)
        {
            break;
        }
        if revisions > 0
            && reserved_workspace.saturating_add(raw.q_workspace) > config.index_workspace_bytes
        {
            break;
        }
        reserved_workspace = reserved_workspace.saturating_add(raw.q_workspace);
        builder.charge(size)?;
        if stopped() {
            return Err(EngineError::Closed);
        }
        match &record.body {
            RecordBody::Schema { definition } => {
                if serde_json::to_value(def).map_err(index_error)? != definition.definition {
                    return Err(corrupt("unsupported index schema transition"));
                }
            }
            RecordBody::Data {
                mutations, payload, ..
            } => {
                let bound = payload
                    .as_ref()
                    .map(|b| codec.bind(def, b))
                    .transpose()
                    .map_err(key_error)?;
                // Strictly ordered keys are unique. Other revisions retain one
                // final position per PK while validation still visits every row.
                let reduce = reduce
                    && mutations.len() > 1
                    && !mutations
                        .windows(2)
                        .all(|pair| pair[0].primary_key < pair[1].primary_key);
                let mut finals = HashMap::new();
                if reduce {
                    for (ordinal, mutation) in mutations.iter().enumerate() {
                        builder.charge(mutation.primary_key.len() as u64 + 64)?;
                        finals.insert(mutation.primary_key.as_slice(), ordinal);
                    }
                }
                let has_duplicates = reduce && finals.len() < mutations.len();
                for (ordinal, mutation) in mutations.iter().enumerate() {
                    if ordinal % 256 == 0 && stopped() {
                        return Err(EngineError::Closed);
                    }
                    let stamp = VersionStamp {
                        revision: record.revision,
                        mutation_ordinal: ordinal as u64,
                    };
                    let primary = EncodedKey::from_record(&mutation.primary_key)?;
                    let keys = if mutation.kind == MutationKind::Put {
                        let key = bound
                            .as_ref()
                            .ok_or_else(|| corrupt("missing index payload"))?
                            .encode_row_bounded(
                                mutation
                                    .payload_row
                                    .ok_or_else(|| corrupt("missing payload ordinal"))?,
                                usize::try_from(builder.limit.saturating_sub(builder.work) / 2)
                                    .unwrap_or(usize::MAX),
                            )
                            .map_err(key_error)?;
                        if key.primary != primary {
                            return Err(corrupt("index PK differs from decided mutation"));
                        }
                        Some(Arc::new(key))
                    } else {
                        None
                    };
                    if builder
                        .roots
                        .primary
                        .get(&primary)
                        .is_some_and(|old| stamp <= old.stamp)
                    {
                        return Err(corrupt("non-increasing mutation stamp"));
                    }
                    rows += 1;
                    if has_duplicates
                        && finals.get(mutation.primary_key.as_slice()) != Some(&ordinal)
                    {
                        continue;
                    }
                    let cost = 128
                        + mutation.primary_key.len() as u64
                        + keys.as_ref().map_or(0, |k| {
                            k.named
                                .iter()
                                .map(|(_, k)| k.as_bytes().len() as u64 + 48)
                                .sum::<u64>()
                                + k.fields
                                    .iter()
                                    .map(|(_, k)| k.as_bytes().len() as u64 + 48)
                                    .sum::<u64>()
                        });
                    // Persistent path allocations consume the revision lease.
                    // Temporary key and bitmap buffers remain in workspace.
                    builder.charge(mutation.primary_key.len() as u64)?;
                    if let Some(old) = builder.roots.primary.get(&primary).cloned() {
                        if stamp <= old.stamp {
                            return Err(corrupt("non-increasing mutation stamp"));
                        }
                        builder.memberships(&old, false)?;
                        builder.roots.estimated_bytes =
                            builder.roots.estimated_bytes.saturating_sub(old.cost);
                    } else {
                        builder.charge(size_of::<EncodedKey>() as u64)?;
                        new_keys.push(primary.clone());
                    }
                    builder.roots.estimated_bytes =
                        builder.roots.estimated_bytes.saturating_add(cost);
                    rev_rows = rev_rows.saturating_add(1);
                    rev_entry_cost = rev_entry_cost.saturating_add(cost);
                    let version = Arc::new(TailVersion {
                        stamp,
                        kind: mutation.kind,
                        location: mutation.payload_row.map(|row| MemRef {
                            run: raw.run,
                            revision: record.revision,
                            row,
                        }),
                        keys,
                        rows: payload.as_ref().map_or(0, |b| b.num_rows() as u64),
                        cost,
                    });
                    builder.memberships(&version, true)?;
                    builder.roots.primary.insert(primary, version);
                    #[cfg(test)]
                    {
                        edits += 1;
                    }
                }
            }
        }
        let ordmap_nodes = rev_rows.saturating_mul(96).saturating_add(4096);
        let actual = rev_entry_cost
            .saturating_add(builder.revision_live_bytes)
            .saturating_add(ordmap_nodes)
            .saturating_add(1024);
        retained_bytes = retained_bytes.saturating_add(actual);
        if let Some(lease) = &raw.q_lease {
            shrinks.push((lease.clone(), actual));
            builder
                .roots
                .charges
                .push_back((record.revision, lease.clone()));
        }
        through = record.revision;
        revisions += 1;
        bytes = bytes.saturating_add(size);
    }
    let roots = builder.finish();
    let cpu = start.elapsed();
    Ok(Built {
        #[cfg(test)]
        edits,
        roots,
        through,
        revisions,
        rows,
        bytes,
        cpu,
        overrun: bytes > config.index_max_input_bytes || cpu > config.index_cpu_budget,
        shrinks,
        retained_bytes,
        overlay_bytes: 0,
        new_keys: Some(new_keys),
    })
}
fn corrupt(reason: &str) -> EngineError {
    EngineError::Corruption {
        reason: reason.into(),
    }
}
fn index_error(error: impl std::fmt::Display) -> EngineError {
    corrupt(&error.to_string())
}

fn key_error(error: super::KeyError) -> EngineError {
    match error {
        super::KeyError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "index key workspace",
        },
        super::KeyError::Unsupported(_) => EngineError::Unsupported {
            operation: "index key type",
        },
        error => index_error(error),
    }
}
