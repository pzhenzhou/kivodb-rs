//! Private ordered upserts and immutable, complete index generations.
use std::collections::HashMap;
use std::collections::btree_map::Entry;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_buffer::BooleanBufferBuilder;
use imbl::OrdMap;

use super::overlay::OverlayPage;
use super::{EncodedKey, KeyCodec, LivePage, RowKeys};
use crate::common::config::WriteConfig;
use crate::common::identity::{CommitSeq, MutationStamp};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::record::{CommitBody, MutationKind};
use crate::storage::runs::RunPin;

#[path = "remap.rs"]
pub(crate) mod remap;
use crate::format::page::FileKey;
use crate::storage::analytics::FileState;

pub(crate) struct RemapPlan {
    pub required: u64,
    pub pricing: remap::RemapPricing,
    fixed: u64,
    map: remap::MapCost,
}

#[path = "update_segment.rs"]
pub(crate) mod update_segment;

const PAGE_ROWS: u64 = crate::format::SELECTION_PAGE_ROWS as u64;

/// A memory location, meaningful only in the containing history. Never a file ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemRef {
    pub run: crate::common::identity::RunId,
    pub csn: CommitSeq,
    pub row: u64,
}
impl MemRef {
    fn page_id(self) -> MemPageId {
        MemPageId {
            run: self.run,
            csn: self.csn,
            page: self.row / 65536,
        }
    }
}

/// A page in a single raw revision's Arrow payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemPageId {
    pub run: crate::common::identity::RunId,
    pub csn: CommitSeq,
    pub page: u64,
}
#[derive(Clone, Debug)]
pub struct TailVersion {
    pub stamp: MutationStamp,
    pub kind: MutationKind,
    pub location: Option<MemRef>,
    pub keys: Option<Arc<RowKeys>>,
    rows: u64,
    cost: u64,
}
/// This generation owns the incremental mask over its installed base.
/// Freeze derives persistent deletion pages. A pinned reader always uses
/// the mask with its original base, including after a newer base installs.
#[derive(Clone)]
pub struct FileOverlay {
    remap_lease: Option<Arc<crate::resources::Lease>>,
    domain: crate::format::row_selection::Domain,
    pages: OrdMap<u64, OverlayPage>,
}

impl FileOverlay {
    const FILE_ENTRY: u64 = 524 + Self::PAGE_ROOT;
    const MUTATION_BYTES: u64 = 4096;
    // Min occupancy of the imbl page map bounds its path cost by
    // 448 + 101 per page. The outer file map adds at most 524 per file.
    const PAGE_ENTRY: u64 = 101;
    const PAGE_ROOT: u64 = 448;

    pub(crate) fn tile_reservation(rows: u64, fields: u64, payload: u64) -> u64 {
        rows.saturating_mul(fields)
            .saturating_mul(1024)
            .saturating_add(payload)
    }

    /// Reserve room for a copied map path and tile. A no-match decision
    /// needs no file or page storage.
    pub(crate) fn reservation(rows: u64) -> u64 {
        if rows == 0 {
            return 0;
        }
        16384u64.saturating_add(rows.saturating_mul(Self::MUTATION_BYTES))
    }

    pub(crate) fn domain(&self) -> &crate::format::row_selection::Domain {
        &self.domain
    }

    pub(crate) fn validate_domain(
        &self,
        domain: &crate::format::row_selection::Domain,
    ) -> Result<(), EngineError> {
        if &self.domain != domain
            || self
                .pages
                .get_max()
                .is_some_and(|(n, _)| *n >= domain.rows().div_ceil(PAGE_ROWS))
        {
            return Err(corrupt("overlay file or page domain"));
        }
        Ok(())
    }

    pub(crate) fn insert(&mut self, ordinal: u64) -> Result<(), EngineError> {
        if ordinal >= self.domain.rows() {
            return Err(corrupt("overlay file ordinal"));
        }
        self.pages
            .entry(ordinal / PAGE_ROWS)
            .or_default()
            .insert((ordinal % PAGE_ROWS) as u16);
        Ok(())
    }

    pub(crate) fn cardinality(&self) -> u64 {
        self.pages.values().map(OverlayPage::cardinality).sum()
    }

    pub(crate) fn page_numbers(&self) -> impl ExactSizeIterator<Item = u64> + '_ {
        self.pages.keys().copied()
    }

    pub(crate) fn has_page(&self, n: u64) -> bool {
        self.pages.contains_key(&n)
    }

    pub(crate) fn merge_page(&self, n: u64, off: usize, words: &mut [u64]) {
        if let Some(page) = self.pages.get(&n) {
            page.merge(off, words);
        }
    }

    pub(crate) fn page_mask(
        &self,
        number: u64,
    ) -> impl Fn(u64) -> Result<bool, crate::format::FormatError> + '_ {
        let page = self.pages.get(&number);
        move |offset| match page {
            Some(page) => page.contains(offset),
            None => Ok(false),
        }
    }

    /// Root and sparse entries, capped at a full directory of dense tiles.
    pub(crate) fn mask_bound(pages: usize, hits: u64) -> u64 {
        let sparse = hits.saturating_mul(Self::PAGE_ENTRY);
        let dense = (pages as u64).saturating_mul(12_288);
        Self::PAGE_ROOT.saturating_add(sparse.min(dense))
    }

    pub(crate) fn empty(root: &crate::format::SelectionRoot) -> Self {
        Self {
            remap_lease: None,
            domain: crate::format::row_selection::Domain::from_root(root),
            pages: OrdMap::new(),
        }
    }
}

/// Pin the winner keys while rebase updates coverage on the same snapshot.
pub(crate) struct RebaseKeys(OrdMap<EncodedKey, Arc<TailVersion>>);

impl RebaseKeys {
    pub(crate) fn iter(&self) -> impl Iterator<Item = &EncodedKey> {
        self.0.keys()
    }
}

/// Immutable roots. All access paths describe the same complete revision prefix.
#[derive(Clone, Default)]
pub struct IndexSnapshot {
    #[cfg(test)]
    pub(crate) remap_sample: remap::Sample,
    updates: Arc<super::UpdateSegment>,
    generations: imbl::Vector<Arc<std::sync::OnceLock<crate::resources::Lease>>>,
    charges: imbl::Vector<(u64, Arc<crate::resources::Lease>)>,
    handoff: Option<Arc<crate::resources::Lease>>,
    predecessors: Option<super::base::Predecessors>,
    primary: OrdMap<EncodedKey, Arc<TailVersion>>,
    live: OrdMap<MemPageId, Arc<LivePage>>,
    overlay: OrdMap<crate::format::page::FileKey, FileOverlay>,
    estimated_bytes: u64,
}
impl IndexSnapshot {
    const ROOT_BYTES: u64 = 64 << 10;

    pub(crate) fn updates(&self) -> Arc<super::UpdateSegment> {
        Arc::clone(&self.updates)
    }

    pub(crate) fn empty(_def: &TableDef) -> Self {
        Self::default()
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
        for (csn, lease) in &self.charges {
            if *csn > checkpoint {
                charges.push_back((*csn, lease.clone()));
            }
        }
        let mut primary = OrdMap::new();
        let mut estimated_bytes = 0_u64;
        for (key, version) in &self.primary {
            if version.stamp.csn > checkpoint {
                estimated_bytes = estimated_bytes.saturating_add(version.cost);
                primary.insert(key.clone(), version.clone());
            }
        }
        let mut live = OrdMap::new();
        for (id, page) in &self.live {
            if id.csn > checkpoint {
                estimated_bytes = estimated_bytes.saturating_add(page.bytes());
                live.insert(*id, page.clone());
            }
        }
        Self {
            #[cfg(test)]
            remap_sample: Default::default(),
            updates: Default::default(),
            generations: Default::default(),
            charges,
            handoff: None,
            predecessors: None,
            primary,
            live,
            overlay: OrdMap::new(),
            estimated_bytes,
        }
    }

    /// The captured endpoint owns the final versions and live bitmaps.
    pub(crate) fn copy_winner(&mut self, source: &Self, primary: &[u8]) -> Result<(), EngineError> {
        let (key, final_version) = source
            .primary
            .get_key_value(primary)
            .ok_or_else(|| corrupt("indexed suffix key missing from source roots"))?;
        let old = self.primary.get(key).cloned();
        if old.as_ref().is_some_and(|v| Arc::ptr_eq(v, final_version)) {
            return Ok(());
        }
        if let Some(old) = old {
            self.estimated_bytes -= old.cost;
            self.copy_live_page(old.location, source);
        }
        self.replace_primary(key.clone(), final_version.clone());
        self.estimated_bytes += final_version.cost;
        self.copy_live_page(final_version.location, source);
        Ok(())
    }

    pub(crate) fn retain_commit(&mut self, raw: &crate::storage::runs::RawRecord) {
        if let Some(lease) = &raw.q_lease {
            self.charges.push_back((raw.record.csn, lease.clone()));
        }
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

    pub(crate) fn begin_coverage(
        &mut self,
        directory: &Arc<super::base::DirectorySnapshot>,
        from_empty: bool,
    ) {
        if from_empty {
            self.predecessors = Some(super::base::Predecessors::new(directory));
        } else if self.predecessors(directory).is_none() {
            self.predecessors = None;
        }
    }

    pub(crate) fn predecessors(
        &self,
        directory: &Arc<super::base::DirectorySnapshot>,
    ) -> Option<&super::base::Predecessors> {
        self.predecessors.as_ref().filter(|p| p.matches(directory))
    }

    /// A lookup slice shares its reservation. A first hit can copy a full
    /// tile. Charge required masks first, then use only the remaining bytes.
    pub(crate) fn remember_batch(
        &mut self,
        directory: &super::base::DirectorySnapshot,
        results: super::base::PkResults,
        mask_bytes: u64,
    ) -> u64 {
        let Some(hits) = &mut self.predecessors else {
            return 0;
        };
        let room = (FileOverlay::MUTATION_BYTES * results.len() as u64).saturating_sub(mask_bytes);
        let mut used = 0;
        for (key, value) in results {
            let Some(location) = value else { continue };
            let Some(cost) = hits.record(directory, key, &location, room - used) else {
                self.predecessors = None;
                return 0;
            };
            used += cost;
        }
        used
    }

    /// Cache only within the unused share of the protected sparse mask.
    /// Dropping optional evidence must never prevent installation.
    pub(crate) fn bound_coverage(&mut self, masks: u64) {
        if self
            .predecessors
            .as_ref()
            .is_some_and(|p| p.bytes + masks > self.primary.len() as u64 * FileOverlay::PAGE_ENTRY)
        {
            self.predecessors = None;
        }
    }

    /// Protect one mutable candidate before dispatch. Each survivor has
    /// at least 224 retained bytes. Its primary path and worst sparse mask need
    /// <=66+101 bytes. A revision costs <=226 per >=4096 retained bytes.
    /// Three quarters covers both. Spend the remaining write/index memory
    /// pool on distinct files. Admission limits new masks until the switch.
    pub(crate) fn completion_bytes(
        write: &WriteConfig,
        files: usize,
    ) -> Result<(u64, u64), EngineError> {
        let retained = write.index_retained_bytes;
        let fixed = Self::ROOT_BYTES.saturating_add(retained - retained / 4);
        let room =
            write
                .index_handoff_bytes
                .checked_sub(fixed)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "checkpoint completion",
                })?;
        let capacity = (room / FileOverlay::FILE_ENTRY).min(files as u64);
        Ok((fixed + FileOverlay::FILE_ENTRY * capacity, capacity))
    }

    /// Transfer protection to the actual private shape. Only this owner
    /// can grow it. Readers share its final lease after the equal-Q swap.
    pub(crate) fn fund_handoff(
        &mut self,
        available: &mut crate::resources::Lease,
        masks: u64,
    ) -> Result<(), EngineError> {
        if self.charges.is_empty() && self.primary.is_empty() {
            return Ok(());
        }
        self.bound_coverage(masks);
        let bytes = Self::ROOT_BYTES
            + self.predecessors.as_ref().map_or(0, |p| p.bytes)
            + self.primary.len() as u64 * 66
            + self.charges.len() as u64 * 226
            + self.overlay.len() as u64 * FileOverlay::FILE_ENTRY
            + masks;
        let paid = self
            .handoff
            .as_ref()
            .map_or(0, |l| l.amount("index handoff"));
        if bytes <= paid {
            // A large or invalidated evidence set can disappear mid-round.
            if let Some(lease) = &self.handoff
                && paid > bytes
            {
                available.merge(lease.split_amount("index handoff", paid - bytes));
            }
            return Ok(());
        }
        let delta = bytes - paid;
        if delta > available.amount("index handoff") {
            return Err(corrupt("handoff exceeds protected capacity"));
        }
        let part = available.split_amount("index handoff", delta);
        match &mut self.handoff {
            Some(lease) => Arc::get_mut(lease)
                .ok_or_else(|| corrupt("shared private handoff"))?
                .merge(part),
            None => self.handoff = Some(Arc::new(part)),
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn charged_revisions(&self) -> Vec<u64> {
        self.charges.iter().map(|(csn, _)| *csn).collect()
    }

    pub(crate) fn retain_generation(
        &mut self,
        generation: Arc<std::sync::OnceLock<crate::resources::Lease>>,
    ) {
        self.generations.push_back(generation);
    }

    #[cfg(test)]
    pub(crate) fn generations(
        &self,
    ) -> &imbl::Vector<Arc<std::sync::OnceLock<crate::resources::Lease>>> {
        &self.generations
    }

    fn replace_primary(&mut self, key: EncodedKey, version: Arc<TailVersion>) {
        self.updates.invalidate(&key);
        self.primary.insert(key, version);
    }

    pub(crate) fn winner(&self, key: &[u8]) -> Option<&Arc<TailVersion>> {
        self.primary.get(key)
    }

    pub(crate) fn winner_key(&self, key: &[u8]) -> Option<&EncodedKey> {
        self.primary.get_key_value(key).map(|(key, _)| key)
    }

    pub(crate) fn winners(
        &self,
    ) -> impl ExactSizeIterator<Item = (&EncodedKey, &Arc<TailVersion>)> {
        self.primary.iter()
    }

    pub(crate) fn has_no_winners(&self) -> bool {
        self.primary.is_empty()
    }

    pub(crate) fn rebase_keys(&self) -> RebaseKeys {
        RebaseKeys(self.primary.clone())
    }

    #[cfg(test)]
    pub(crate) fn estimated_bytes(&self) -> u64 {
        self.estimated_bytes
    }

    pub(crate) fn hidden_at(&self, file: &crate::format::page::FileKey, ordinal: u64) -> bool {
        self.overlay.get(file).is_some_and(|h| {
            h.page_mask(ordinal / PAGE_ROWS)(ordinal % PAGE_ROWS).expect("in-page ordinal")
        })
    }

    pub(crate) fn overlay_for(&self, file: &crate::format::page::FileKey) -> Option<&FileOverlay> {
        self.overlay.get(file)
    }

    pub(crate) fn overlays(
        &self,
    ) -> impl ExactSizeIterator<Item = (&crate::format::page::FileKey, &FileOverlay)> {
        self.overlay.iter()
    }

    #[cfg(test)]
    pub(crate) fn corrupt_overlay_count(&mut self) {
        let key = self.overlay.keys().next().unwrap().clone();
        let overlay = self.overlay.get_mut(&key).unwrap();
        for i in 0..3 {
            overlay.insert(i).unwrap();
        }
        overlay.pages.insert(1, overlay.pages[&0].clone());
    }

    /// Count paths and tile storage once per generation, even when logical
    /// key order alternates between files. The base root remains pinned.
    fn mask_cost(&self, base: &Self, location: &super::base::BaseLocation) -> u64 {
        let key = &location.file_key;
        let number = location.ordinal / PAGE_ROWS;
        let Some(file) = self.overlay.get(key) else {
            return 3072;
        };
        let prior = base.overlay.get(key);
        let file_bytes = if prior.is_some_and(|old| file.pages.ptr_eq(&old.pages)) {
            2560
        } else {
            0
        };
        let page_bytes = file.pages.get(&number).map_or(512, |page| {
            page.copy_cost(
                prior.and_then(|old| old.pages.get(&number)),
                location.ordinal as u16,
            )
        });
        file_bytes + page_bytes
    }

    /// The private candidate has no shared page paths. Count only the
    /// changed page, including promotions, once per successful insertion.
    pub(crate) fn hide_survivor(
        &mut self,
        schema: &TableDef,
        location: &super::base::BaseLocation,
    ) -> Result<u64, EngineError> {
        let page = location.ordinal / PAGE_ROWS;
        let prior = self
            .overlay
            .get(&location.file_key)
            .and_then(|f| f.pages.get(&page))
            .map_or(0, |p| FileOverlay::PAGE_ENTRY + p.heap_bytes());
        let file = self.validated_mask(schema, location)?;
        let mask = file.pages.entry(page).or_default();
        mask.insert(location.ordinal as u16);
        Ok(FileOverlay::PAGE_ENTRY + mask.heap_bytes() - prior)
    }

    pub(crate) fn hide_base(
        &mut self,
        schema: &TableDef,
        location: &super::base::BaseLocation,
        prior: &Self,
    ) -> Result<u64, EngineError> {
        let cost = self.mask_cost(prior, location);
        self.validated_mask(schema, location)?
            .insert(location.ordinal)?;
        Ok(cost)
    }

    fn validated_mask(
        &mut self,
        schema: &TableDef,
        location: &super::base::BaseLocation,
    ) -> Result<&mut FileOverlay, EngineError> {
        use crate::format::row_selection::Domain;
        let file = location.state.data();
        if location.file_key.cluster_min() != file.cluster_bounds().0
            || location.file_key.file_id() != file.file_id()
            || location.ordinal >= file.row_count()
            || location.stamp.csn == 0
        {
            return Err(corrupt("base PK file key or ordinal"));
        }
        crate::storage::analytics::FileState::new(
            &schema.identity().table_id,
            &schema.identity().history_id,
            file.clone(),
            location.state.deleted().clone(),
        )
        .map_err(index_error)?;
        let domain = Domain::from_root(location.state.deleted());
        let overlay = self
            .overlay
            .entry(location.file_key.clone())
            .or_insert_with(|| FileOverlay {
                remap_lease: None,
                domain: domain.clone(),
                pages: OrdMap::new(),
            });
        if overlay.domain != domain {
            return Err(corrupt("base overlay domain changed"));
        }
        Ok(overlay)
    }

    /// Count every possible output selection page, including its rounded
    /// Boolean builder. The input mask and position vector are separate.
    pub(crate) fn physical_plan(
        &self,
        inputs: &[FileState],
        outputs: &[FileState],
        allowance: u64,
    ) -> Result<RemapPlan, EngineError> {
        let members = self
            .updates
            .member_remap_bytes(inputs, Some(outputs), allowance)?;
        let mut fixed =
            Self::ROOT_BYTES as u128 + members.owners as u128 + 4096 * inputs.len() as u128;
        for file in outputs {
            fixed += remap::file_bytes(file.data().row_count().div_ceil(PAGE_ROWS));
        }
        let mut required = fixed + members.bytes - members.owners as u128;
        for file in inputs {
            let key = FileKey::from_file(file.data());
            if let Some(overlay) = self.overlay.get(&key) {
                for page in overlay.pages.values() {
                    required += page.offsets().count() as u128 * remap::DELETION as u128;
                }
            }
            required += u128::from(remap::mask_bytes(file.data().row_count()));
            required += self.updates.remap_bytes(&key);
        }
        Ok(RemapPlan {
            required: required.try_into().map_err(|_| remap::exhausted())?,
            pricing: members.pricing,
            fixed: fixed as u64,
            map: members.map,
        })
    }

    pub(crate) fn retained_remap(&self, outputs: &[FileState]) -> u64 {
        let Ok(members) = self.updates.member_remap_bytes(outputs, None, 0) else {
            return u64::MAX;
        };
        let mut bytes = Self::ROOT_BYTES as u128 + members.bytes;
        for file in outputs {
            let key = FileKey::from_file(file.data());
            let pages = self.overlay.get(&key).map_or(0, |o| o.pages.len());
            bytes += remap::file_bytes(pages as u64) + self.updates.remap_bytes(&key);
        }
        u64::try_from(bytes).unwrap_or(u64::MAX)
    }

    /// Remap only overlays of replaced input files. Other roots and their leases
    /// remain shared. The caller supplies a bounded, validated position mapping.
    pub(crate) fn remap_overlay(
        &self,
        schema: &TableDef,
        inputs: &[crate::storage::analytics::FileState],
        outputs: &[crate::storage::analytics::FileState],
        mut lookup: impl FnMut(usize, u64) -> Result<(usize, u64), EngineError>,
        lease: impl Into<Arc<crate::resources::Lease>>,
        limit: u64,
    ) -> Result<(Self, u64), EngineError> {
        use crate::format::row_selection::Domain;
        let lease = lease.into();
        let plan = self.physical_plan(inputs, outputs, 0)?;
        if plan.required > limit.min(lease.amount("index handoff")) {
            return Err(remap::exhausted());
        }
        let mut budget = remap::RemapBudget::new(plan.required, plan.map);
        budget.charge(plan.fixed)?;
        let mut moved = update_segment::MovedColumns::default();
        let mut roots = self.clone();
        roots.predecessors = None;
        let mut changed = std::collections::BTreeMap::<(usize, u64), BooleanBufferBuilder>::new();
        let mut rows = 0u64;
        for (index, input) in inputs.iter().enumerate() {
            let key = FileKey::from_file(input.data());
            if self.updates.contains(&super::Container::Base(key.clone())) {
                Arc::make_mut(&mut roots.updates).remap(
                    &mut moved,
                    input,
                    outputs,
                    |ord| lookup(index, ord),
                    &mut budget,
                    &lease,
                )?;
            }
            let Some(overlay) = self.overlay.get(&key) else {
                continue;
            };
            let domain = Domain::from_root(input.deleted());
            if input.deleted().domain().0 != schema.identity().table_id
                || input.deleted().domain().1 != schema.identity().history_id
            {
                return Err(corrupt("compaction overlay history"));
            }
            if overlay.domain != domain {
                return Err(corrupt("compaction input overlay domain"));
            }
            for (number, page) in &overlay.pages {
                for local in page.offsets() {
                    budget.charge(remap::DELETION)?;
                    let (output, ordinal) = lookup(index, number * PAGE_ROWS + local as u64)?;
                    let file = outputs
                        .get(output)
                        .ok_or_else(|| corrupt("compaction overlay output"))?;
                    if ordinal >= file.data().row_count() {
                        return Err(corrupt("compaction overlay output ordinal"));
                    }
                    let bits = match changed.entry((output, ordinal / PAGE_ROWS)) {
                        Entry::Occupied(entry) => entry.into_mut(),
                        Entry::Vacant(entry) => {
                            let span = (file.data().row_count() - ordinal / PAGE_ROWS * PAGE_ROWS)
                                .min(PAGE_ROWS) as usize;
                            let mut bits = BooleanBufferBuilder::new(span);
                            bits.append_n(span, false);
                            entry.insert(bits)
                        }
                    };
                    bits.set_bit((ordinal % PAGE_ROWS) as usize, true);
                    rows += 1;
                }
            }
            roots.overlay.remove(&key);
        }
        if !Arc::ptr_eq(&roots.updates, &self.updates) {
            moved.finish(Arc::make_mut(&mut roots.updates), schema, &lease)?;
        }
        for ((output, number), mut bits) in changed {
            let file = outputs[output].data();
            let key = FileKey::from_file(file);
            let domain = Domain::from_root(outputs[output].deleted());
            let mut page = OverlayPage::default();
            for bit in bits.finish().set_indices() {
                page.insert(bit as u16);
            }
            let mut overlay = roots.overlay.get(&key).cloned().unwrap_or(FileOverlay {
                remap_lease: None,
                domain,
                pages: OrdMap::new(),
            });
            overlay.remap_lease = Some(lease.clone());
            overlay.pages.insert(number, page);
            roots.overlay.insert(key, overlay);
        }
        #[cfg(test)]
        {
            roots.remap_sample = remap::Sample {
                charged: budget.charged,
                reserved: lease.amount("index handoff"),
                limit,
                retained: roots.retained_remap(outputs),
            };
        }
        Ok((roots, rows))
    }

    /// Live raw-run positions at this complete Q prefix. No predicate postings.
    pub(crate) fn live_pages(&self) -> impl ExactSizeIterator<Item = (&MemPageId, &Arc<LivePage>)> {
        self.live.iter()
    }

    pub(crate) fn live_page(&self, id: &MemPageId) -> Option<&Arc<LivePage>> {
        self.live.get(id)
    }

    fn install_live_page(&mut self, id: MemPageId, page: LivePage) {
        if let Some(old) = self.live.get(&id) {
            self.estimated_bytes = self.estimated_bytes.saturating_sub(old.bytes());
        }
        if page.cardinality() == 0 {
            self.live.remove(&id);
        } else {
            self.estimated_bytes = self.estimated_bytes.saturating_add(page.bytes());
            self.live.insert(id, Arc::new(page));
        }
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
    fn new(previous: &IndexSnapshot, limit: u64) -> Self {
        Self {
            roots: previous.clone(),
            dirty: HashMap::new(),
            work: 0,
            limit,
            revision_live_bytes: 0,
        }
    }

    fn charge(&mut self, bytes: u64) -> Result<(), EngineError> {
        self.work = self.work.saturating_add(bytes);
        if self.work > self.limit {
            return Err(EngineError::ResourceExhausted {
                resource: "index workspace",
            });
        }
        Ok(())
    }

    fn prepare_live_page(&mut self, id: MemPageId, rows: u64) -> Result<(), EngineError> {
        let old = self.roots.live_page(&id).cloned();
        let page_bytes = LivePage::allocation_bytes(rows, id.page)? + 256;
        self.charge(page_bytes)?;
        self.revision_live_bytes = self.revision_live_bytes.saturating_add(page_bytes);
        let page = match old {
            Some(p) => p.as_ref().clone(),
            None => LivePage::empty_for(rows, id.page).map_err(index_error)?,
        };
        self.dirty.insert(id, page);
        Ok(())
    }

    fn memberships(&mut self, version: &Arc<TailVersion>, insert: bool) -> Result<(), EngineError> {
        let Some(location) = version.location else {
            return Ok(());
        };
        let id = location.page_id();
        if !self.dirty.contains_key(&id) {
            self.prepare_live_page(id, version.rows)?;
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
            self.roots.install_live_page(id, page);
        }
        self.roots
    }
}
pub(crate) struct Built {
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
    /// New logical keys in this foreground build.
    pub new_keys: Vec<EncodedKey>,
}

/// A rebase resolves every surviving key. A foreground turn only resolves
/// the keys that were absent from the prior generation.
pub(crate) enum BaseInput<'a> {
    Foreground {
        previous: &'a IndexSnapshot,
        new_keys: &'a [EncodedKey],
    },
    Rebased,
}
#[cfg(test)]
pub(crate) fn build(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
) -> Result<Built, EngineError> {
    previous.build_mode(def, None, pin, config, stopped, true)
}
pub(crate) fn build_at(
    previous: &IndexSnapshot,
    def: &TableDef,
    dirs: Option<&crate::directory::DirectorySnapshot>,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
) -> Result<Built, EngineError> {
    previous.build_mode(def, dirs, pin, config, stopped, true)
}
#[cfg(test)]
pub(crate) fn build_sequential(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
) -> Result<Built, EngineError> {
    previous.build_mode(def, None, pin, config, || false, false)
}

impl IndexSnapshot {
    fn build_mode(
        &self,
        def: &TableDef,
        dirs: Option<&crate::directory::DirectorySnapshot>,
        pin: &RunPin,
        config: &WriteConfig,
        stopped: impl Fn() -> bool,
        reduce: bool,
    ) -> Result<Built, EngineError> {
        let start = Instant::now();
        let mut builder = Builder::new(self, config.index_workspace_bytes);
        let codec = KeyCodec::new(def.limits());
        let mut through = pin.interval().0;
        let mut revisions = 0;
        let mut rows = 0;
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
            if record.csn != through + 1 || record.schema_version != def.schema_version() {
                return Err(corrupt("index input revision/schema gap"));
            }
            let size = raw.logical_bytes();
            if raw.q_workspace > config.index_workspace_bytes {
                return Err(EngineError::ResourceExhausted {
                    resource: "single revision Q workspace",
                });
            }
            if revisions > 0
                && config.index_turn_full(revisions, bytes.saturating_add(size), start.elapsed())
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
                CommitBody::Schema { definition } => {
                    if serde_json::to_value(def).map_err(index_error)? != definition.definition {
                        return Err(corrupt("unsupported index schema transition"));
                    }
                }
                CommitBody::Data {
                    mutations, payload, ..
                } => {
                    if record.is_patch() {
                        rev_entry_cost = builder.roots.patch(def, dirs, record, builder.limit)?;
                        rows += mutations.len() as u64;
                        rev_rows = mutations.len() as u64;
                    } else {
                        if let Some(batch) = payload {
                            builder.roots.establish(def, record.csn, batch);
                        }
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
                            let stamp = MutationStamp {
                                csn: record.csn,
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
                                        usize::try_from(
                                            builder.limit.saturating_sub(builder.work) / 2,
                                        )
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
                                    csn: record.csn,
                                    row,
                                }),
                                keys,
                                rows: payload.as_ref().map_or(0, |b| b.num_rows() as u64),
                                cost,
                            });
                            builder.memberships(&version, true)?;
                            builder.roots.replace_primary(primary, version);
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
                builder.roots.charges.push_back((record.csn, lease.clone()));
            }
            through = record.csn;
            revisions += 1;
            bytes = bytes.saturating_add(size);
        }
        let roots = builder.finish();
        let cpu = start.elapsed();
        Ok(Built {
            roots,
            through,
            revisions,
            rows,
            bytes,
            cpu,
            overrun: config.index_overrun(bytes, cpu),
            shrinks,
            retained_bytes,
            overlay_bytes: 0,
            new_keys,
        })
    }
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
