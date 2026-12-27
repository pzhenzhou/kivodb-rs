//! A cut decides placement once per original file, before emitting PK changes.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::Schema;
use tokio::time::Instant;

use super::{DataObjects, EncodedFile, FileWriter, FreezeState, Ready, RetirementCandidates};
use crate::checkpoint::analytics::{format_error, metadata};
use crate::checkpoint::compaction::catalog::FileChange;
use crate::checkpoint::corrupt;
use crate::common::config::CheckpointConfig;
use crate::common::metrics::ElapsedMicros;
use crate::common::schema::LogicalType;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::{FilePatches, ObjectRef, zonemap};
use crate::index::Container;
use crate::storage::analytics::{ceiling, columns};
use crate::visibility::ReadView;
use crate::write::readers::{ObjectReader, Reader};
use crate::write::table_core::{CheckpointTimings, Table};

pub(super) type Changes = BTreeMap<FileKey, Replacement>;
use crate::format::{MAX_PATCH_OBJECTS, PATCH_ROWS, PatchPack};
use crate::write::readers;

type Blocks = BTreeMap<u32, RecordBatch>;
type Fields = BTreeMap<(u64, bool), Blocks>;
mod packing;
use packing::{Domain, Outputs};

struct Binding {
    dense: bool,
    field: u64,
    rows: u32,
    spans: Vec<(u32, u32, u16)>,
}

struct PendingPack {
    extent: (u32, u32),
    bindings: Vec<Binding>,
    file: Option<Arc<EncodedFile>>,
}

impl PendingPack {
    fn bind(&self, object: &Arc<ObjectRef>) -> impl Iterator<Item = PatchPack> {
        self.bindings.iter().map(move |b| {
            PatchPack::new(
                object.clone(),
                b.field,
                b.dense,
                b.rows,
                b.spans.len() as u32,
                self.extent,
                b.spans.clone(),
            )
        })
    }

    fn index_bytes(&self) -> usize {
        self.bindings
            .iter()
            .map(|b| std::mem::size_of::<PatchPack>() + b.spans.len() * 36)
            .sum()
    }
}

pub(super) struct Replacement {
    prior: FilePatches,
    widths: BTreeMap<(u64, u32), bool>,
    kept: Vec<PatchPack>,
    pending: Vec<PendingPack>,
    migrated: bool,
    statistics: RecordBatch,
    removed: BTreeSet<u64>,
    _lease: Option<Arc<crate::resources::Lease>>,
}

// Exercise a real descriptor replacement without involving the selection policy.
#[cfg(test)]
pub(super) fn ordinal_fixture(view: &ReadView) -> Changes {
    let files = view.directories().unwrap().files.as_ref().unwrap();
    let entry = files.directory.shards[0]
        .shard
        .entry(&files.layout, 0, usize::MAX)
        .unwrap();
    BTreeMap::from([(
        FileKey::from_file(&entry.file),
        Replacement {
            kept: entry.patches.packs().cloned().collect(),
            widths: BTreeMap::new(),
            prior: entry.patches,
            pending: Vec::new(),
            migrated: false,
            statistics: entry.statistics,
            removed: BTreeSet::new(),
            _lease: None,
        },
    )])
}

impl Replacement {
    pub(super) fn known(&self, field: u64, block: u32) -> Option<bool> {
        self.widths.get(&(field, block)).copied()
    }

    pub(super) fn stage(&mut self, id: &str, pending: &mut BTreeMap<String, Arc<EncodedFile>>) {
        for (slot, pack) in self.pending.iter_mut().enumerate() {
            if let Some(file) = pack.file.take() {
                pending.insert(format!("data-block-{slot}-{id}"), file);
            }
        }
    }
}

fn debit(remaining: &mut u64, bytes: u64) -> Result<(), EngineError> {
    *remaining = remaining
        .checked_sub(bytes)
        .ok_or(EngineError::ResourceExhausted {
            resource: "column patch workspace",
        })?;
    Ok(())
}

type Edits = BTreeMap<u16, (ArrayRef, usize)>;
#[derive(Default)]
struct ChangesByBlock {
    blocks: BTreeMap<u32, Edits>,
}
impl ChangesByBlock {
    fn insert(
        &mut self,
        ord: u64,
        a: &ArrayRef,
        i: usize,
        remaining: &mut u64,
    ) -> Result<(), EngineError> {
        debit(remaining, ceiling::contribution(a, i, i + 1) + 96)?;
        let b = u32::try_from(ord / PATCH_ROWS).map_err(|_| corrupt("patch block number"))?;
        self.blocks
            .entry(b)
            .or_default()
            .insert((ord % PATCH_ROWS) as u16, (a.clone(), i));
        Ok(())
    }
}

fn materialize(
    base: &ArrayRef,
    values: &ArrayRef,
    positions: &[u16],
) -> Result<ArrayRef, EngineError> {
    let mut picks = (0..base.len()).map(|i| (0, i)).collect::<Vec<_>>();
    for (i, &offset) in positions.iter().enumerate() {
        *picks
            .get_mut(offset as usize)
            .ok_or_else(|| corrupt("dense offset"))? = (1, i);
    }
    arrow_select::interleave::interleave(&[base.as_ref(), values.as_ref()], &picks).map_err(corrupt)
}
mod background;
pub(super) use background::maintain;

use crate::checkpoint::compaction::ordinal::prefer_dense;

struct Builder<'a, S: DataObjects> {
    view: &'a ReadView,
    timings: Option<&'a CheckpointTimings>,
    writer: &'a Arc<FileWriter<S>>,
    reader: Arc<ObjectReader<S>>,
    budget: u64,
    defer: bool,
    deadline: Instant,
}
pub(super) async fn prepare<S: DataObjects>(
    table: &Table,
    view: &ReadView,
    writer: &Arc<FileWriter<S>>,
    cfg: &CheckpointConfig,
    deadline: Instant,
) -> Result<Changes, EngineError> {
    let mut result = Changes::new();
    if table
        .publication
        .lock()
        .map_err(|_| crate::write::failed())?
        .index
        .retry_cut
        == Some((view.indexed_csn(), true))
    {
        return Ok(result);
    }
    let updates = view.roots().updates();
    let Some(files) = view.directories().and_then(|d| d.files.as_ref()) else {
        return Ok(result);
    };
    let timings = &table.checkpoint_timings;
    let builder = Builder {
        timings: Some(timings),
        view,
        writer,
        reader: Reader {
            objects: writer.objects(),
            schema: view.schema().clone(),
            format: view.history_format().unwrap().clone(),
            selection_cache: Some(table.service.queries.read_cache()),
        }
        .object_reader(),
        defer: crate::write::table_core::compaction_lock(table)?
            .enabled(&table.service.config.compaction),
        budget: cfg.analytics_materialize_bytes() / 2,
        deadline,
    };
    let mut seen = BTreeSet::new();
    for (id, c) in updates.base_files() {
        let Container::Base(key) = c else { continue };
        if !seen.insert(id) {
            continue;
        }
        let pos = files
            .directory
            .position(id)
            .ok_or_else(|| corrupt("assignment file absent"))?;
        let entry = files.directory.shards[pos.shard]
            .shard
            .entry(&files.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
        timings
            .prepare_columns_files
            .fetch_add(1, Ordering::Relaxed);
        let started = std::time::Instant::now();
        match builder.file(c, &entry).await {
            Ok(Some(change)) => {
                result.insert(key.clone(), change);
            }
            Ok(None)
            | Err(EngineError::ResourceExhausted {
                resource:
                    "column patch workspace"
                    | "analytics encoding shape"
                    | "flat Vortex encoding"
                    | "analytics file count"
                    | "single analytics row"
                    | "analytics file limit"
                    | "data file footer",
            })
            | Err(EngineError::CheckpointCapacity {
                resource: "override projection" | "analytics range",
                ..
            }) => {
                timings
                    .prepare_columns_rejected_files
                    .fetch_add(1, Ordering::Relaxed);
                timings
                    .prepare_columns_rejected_us
                    .fetch_add(started.elapsed().as_micros() as u64, Ordering::Relaxed);
            }
            Err(e) => return Err(e),
        }
    }
    Ok(result)
}

impl<S: DataObjects> Builder<'_, S> {
    fn read_timer(&self) -> Option<ElapsedMicros<'_>> {
        self.timings
            .map(|t| ElapsedMicros::start(&t.prepare_columns_read_decode_us))
    }

    async fn encode(&self, batch: RecordBatch) -> Result<Option<Arc<EncodedFile>>, EngineError> {
        let _timer = self
            .timings
            .map(|t| ElapsedMicros::start(&t.prepare_columns_encode_us));
        if batch.get_array_memory_size() as u64 > self.budget {
            return Ok(None);
        }
        let files = self.writer.encode(batch)?.wait().await?;
        Ok(match files.as_slice() {
            [file] => Some(file.clone()),
            _ => None,
        })
    }

    async fn file(
        &self,
        c: &Container,
        entry: &zonemap::Entry,
    ) -> Result<Option<Replacement>, EngineError> {
        let def = self.view.schema();
        let format = self
            .view
            .history_format()
            .ok_or_else(|| corrupt("patch history"))?;
        let updates = self.view.roots().updates();
        let mut plan = Replacement {
            widths: BTreeMap::new(),
            prior: entry.patches.clone(),
            kept: Vec::new(),
            pending: Vec::new(),
            statistics: entry.statistics.clone(),
            removed: BTreeSet::new(),
            migrated: false,
            _lease: None,
        };
        let mut remaining = self.budget;
        let mut outputs = Outputs::new();
        let mut touched = BTreeSet::new();
        for f in def.fields().iter().filter(|f| updates.touches(c, f.id)) {
            touched.insert(f.id);
            if !self
                .field(c, entry, f, &mut plan, &mut remaining, &mut outputs)
                .await?
            {
                return Ok(None);
            }
        }
        for &key in format.layout().bloom_keys() {
            if def
                .key(key)
                .ok_or_else(|| corrupt("patch bloom key"))?
                .fields
                .iter()
                .any(|p| touched.contains(&p.0[0]))
            {
                plan.removed.insert(key);
            }
        }
        let legacy = usize::from(
            entry
                .patches
                .legacy(crate::format::LegacyPatch::Fixed)
                .is_some(),
        ) + usize::from(
            !plan.migrated
                && entry
                    .patches
                    .legacy(crate::format::LegacyPatch::Dynamic)
                    .is_some(),
        );
        self.finish(entry, plan, outputs, legacy, &mut remaining, false)
            .await
    }

    async fn finish(
        &self,
        entry: &zonemap::Entry,
        mut plan: Replacement,
        mut outputs: Outputs,
        legacy: usize,
        remaining: &mut u64,
        preventive: bool,
    ) -> Result<Option<Replacement>, EngineError> {
        self.consolidate(&mut plan, &mut outputs, legacy, remaining, preventive)
            .await?;
        background::remember_widths(
            self.view.schema(),
            entry.file.row_count(),
            &outputs,
            &mut plan,
            remaining,
        )?;

        let slots = MAX_PATCH_OBJECTS - legacy - PatchPack::groups(&plan.kept).count();
        let slots = if preventive {
            slots.saturating_sub(2)
        } else {
            slots
        };
        for fields in packing::plan(outputs, slots, remaining)? {
            let (packed, bindings) = packing::pack_fields(fields)?;
            let extent = (
                packed.num_rows() as u32,
                bindings.iter().map(|b| b.spans.len() as u32).sum(),
            );
            let Some(file) = self.encode(packed).await? else {
                return Ok(None);
            };
            plan.pending.push(PendingPack {
                extent,
                bindings,
                file: Some(file),
            });
        }
        if preventive {
            let before = entry.patches.groups().count();
            let after = PatchPack::groups(&plan.kept).count() + plan.pending.len();
            let promoted = plan
                .pending
                .iter()
                .flat_map(|pack| &pack.bindings)
                .any(|binding| {
                    binding.dense
                        && entry.patches.packs().any(|old| {
                            !old.dense()
                                && old.field() == binding.field
                                && old.spans().any(|(block, _, _)| {
                                    binding.spans.iter().any(|span| span.0 == block)
                                })
                        })
                });
            let fragmented = |group: &[PatchPack]| {
                PatchPack::needs_repack(group)
                    || crate::checkpoint::compaction::ordinal::at_risk(group)
            };
            // New bindings cover exactly the blocks in each new object.
            let repaired = after <= before
                && entry.patches.groups().filter(|g| fragmented(g)).count()
                    > PatchPack::groups(&plan.kept)
                        .filter(|g| fragmented(g))
                        .count();
            if !promoted && !repaired && after >= before {
                return Ok(None);
            }
        }
        let bytes = plan.widths.len() * size_of::<((u64, u32), bool)>()
            + plan.statistics.get_array_memory_size()
            + entry.patches.directory_bytes()
            + plan
                .pending
                .iter()
                .map(PendingPack::index_bytes)
                .sum::<usize>();
        plan._lease = Some(self.writer.reserve_artifact_metadata(bytes as u64)?);
        Ok(Some(plan))
    }

    async fn field(
        &self,
        c: &Container,
        entry: &zonemap::Entry,
        f: &crate::common::schema::Field,
        plan: &mut Replacement,
        remaining: &mut u64,
        packed: &mut Outputs,
    ) -> Result<bool, EngineError> {
        let id = f.id;
        let dynamic = matches!(f.logical_type, LogicalType::Dynamic);
        let rows = entry.file.row_count();
        let prior = &entry.patches;
        let updates = self.view.roots().updates();
        let Container::Base(key) = c else {
            return Err(corrupt("patch domain"));
        };
        let mut changes = ChangesByBlock::default();
        let mut legacy_values = None;
        if dynamic && let Some(object) = prior.legacy(crate::format::LegacyPatch::Dynamic) {
            let timer = self.read_timer();
            let saved = readers::project_columns(
                &self.reader,
                object,
                columns::sparse_schema(self.view.schema())?,
                None,
                None,
                *remaining,
                self.deadline,
            )
            .await?;
            let old = columns::SparseValues::decode(&saved, rows)?;
            drop(timer);
            legacy_values = Some(saved.column(1).clone());
            for (ord, a, i) in old.assignments() {
                changes.insert(ord, a, i, remaining)?;
            }
            plan.migrated = true;
        }
        for (ord, a, i) in updates.patched_rows(id, c) {
            changes.insert(ord, a, i, remaining)?;
        }
        let mut outputs = BTreeMap::<bool, BTreeMap<u32, RecordBatch>>::new();
        for (block, mut edits) in changes.blocks {
            if let Some(t) = self.timings {
                t.prepare_columns_blocks.fetch_add(1, Ordering::Relaxed);
            }
            let mut carried_values = None;
            let origin = u64::from(block) * PATCH_ROWS;
            let end = rows.min(origin + PATCH_ROWS);
            if origin >= end {
                return Err(corrupt("patch block range"));
            }
            let old = prior.block(id, u64::from(block));
            let mut dense = prior.fields().contains(&id);
            let mut source = None;
            if let Some((pack, _)) = old {
                let timer = self.read_timer();
                let batch = readers::project_block(
                    &self.reader,
                    pack,
                    u64::from(block),
                    *remaining,
                    self.deadline,
                )
                .await?;
                if pack.dense() {
                    dense = true;
                    source = Some(batch.column(0).clone());
                } else {
                    let previous = columns::block_values(&batch, u64::from(block), rows, false)?;
                    drop(timer);
                    carried_values = Some(batch.column(1).clone());
                    for (ord, a, i) in previous.assignments() {
                        if let std::collections::btree_map::Entry::Vacant(slot) =
                            edits.entry((ord - origin) as u16)
                        {
                            debit(remaining, ceiling::contribution(a, i, i + 1) + 96)?;
                            slot.insert((a.clone(), i));
                        }
                    }
                }
            }
            // The edit map keeps Arc clones of each source. Count winners after
            // both update precedence and visibility, without tagging every edit.
            let mut carried = 0;
            edits.retain(|&offset, (array, _)| {
                if self.view.roots().hidden_at(key, origin + u64::from(offset)) {
                    return false;
                }
                if carried_values
                    .as_ref()
                    .is_some_and(|v| Arc::ptr_eq(v, array))
                    || legacy_values
                        .as_ref()
                        .is_some_and(|v| Arc::ptr_eq(v, array))
                {
                    carried += 1;
                }
                true
            });
            if let Some(t) = self.timings {
                t.prepare_columns_carried_rows
                    .fetch_add(carried, Ordering::Relaxed);
                t.prepare_columns_new_rows
                    .fetch_add(edits.len() as u64 - carried, Ordering::Relaxed);
            }
            if edits.is_empty() {
                continue;
            }
            let local = arrow_array::UInt16Array::from_iter_values(edits.keys().copied());
            let mut arrays: Vec<ArrayRef> = Vec::new();
            let mut indices = Vec::with_capacity(edits.len());
            for (_, (a, i)) in edits {
                if arrays.last().is_none_or(|p| !Arc::ptr_eq(p, &a)) {
                    arrays.push(a)
                }
                indices.push((arrays.len() - 1, i));
            }
            let values = arrow_select::interleave::interleave(
                &arrays.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
                &indices,
            )
            .map_err(corrupt)?;
            let width = (end - origin) as usize;
            let complete = values.len() == width;
            dense |=
                complete || ((dynamic || !self.defer) && prefer_dense(&values, width, f.nullable));
            if dense && dynamic {
                if let Some(t) = self.timings {
                    t.prepare_columns_dense_rejections
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Ok(false);
            }
            let def = self.view.schema();
            let batch = if complete {
                vec![values]
            } else if dense {
                let base = if let Some(a) = source {
                    a
                } else {
                    let object = if prior.fields().contains(&id) {
                        prior
                            .legacy(crate::format::LegacyPatch::Fixed)
                            .ok_or_else(|| corrupt("legacy dense source"))?
                    } else {
                        entry.file.data()
                    };
                    let _timer = self.read_timer();
                    let batch = readers::project_columns(
                        &self.reader,
                        object,
                        columns::fixed_schema(def, &[id])?,
                        Some(rows),
                        Some(origin..end),
                        *remaining,
                        self.deadline,
                    )
                    .await?;
                    batch.column(0).clone()
                };
                debit(
                    remaining,
                    base.get_array_memory_size() as u64 + width as u64 * 16,
                )?;
                let all = materialize(&base, &values, local.values())?;
                vec![all]
            } else {
                vec![Arc::new(local) as ArrayRef, values]
            };
            let logical = RecordBatch::try_new(
                Arc::new(Schema::new(vec![crate::storage::relation::arrow_field(f)])),
                vec![batch.last().expect("value column").clone()],
            )
            .map_err(corrupt)?;
            plan.statistics = metadata::widened(
                def,
                &plan.statistics,
                &logical,
                self.view
                    .history_format()
                    .expect("validated history")
                    .limits()
                    .file_descriptor,
            )?;
            let batch =
                RecordBatch::try_new(Arc::new(columns::block_schema(def, id, dense)?), batch)
                    .map_err(corrupt)?;
            debit(remaining, batch.get_array_memory_size() as u64)?;
            outputs.entry(dense).or_default().insert(block, batch);
        }

        if dynamic {
            // Count the old spans only if the cut did not supersede them.
            let kept = prior
                .packs()
                .filter(|p| p.field() == id)
                .flat_map(|p| p.spans())
                .filter(|(b, _, _)| !outputs.values().any(|parts| parts.contains_key(b)))
                .map(|s| u64::from(s.2))
                .sum::<u64>();
            let new = outputs
                .values()
                .flat_map(|parts| parts.values())
                .map(|b| b.num_rows() as u64)
                .sum::<u64>();
            if kept + new > rows / 8 {
                if let Some(t) = self.timings {
                    t.prepare_columns_density_rejections
                        .fetch_add(1, Ordering::Relaxed);
                }
                return Ok(false);
            }
        }
        for (dense, blocks) in outputs {
            packed
                .entry(Domain::of(f))
                .or_default()
                .insert((id, dense), blocks);
        }
        Ok(true)
    }

    // Choose victims before encoding. A projection can be superseded without
    // retiring its siblings. Count each source once even if it has many fields.
    async fn consolidate(
        &self,
        plan: &mut Replacement,
        outputs: &mut Outputs,
        legacy: usize,
        remaining: &mut u64,
        preventive: bool,
    ) -> Result<(), EngineError> {
        let mut groups = Vec::new();
        for group in plan.prior.groups() {
            let domain = Domain::of(
                self.view
                    .schema()
                    .fields()
                    .iter()
                    .find(|f| f.id == group[0].field())
                    .ok_or_else(|| corrupt("patch field"))?,
            );
            let mut retained = Vec::new();
            for p in group {
                let replacements = |block: u32| {
                    outputs.get(&domain).is_some_and(|fields| {
                        [false, true].into_iter().any(|dense| {
                            fields
                                .get(&(p.field(), dense))
                                .is_some_and(|parts| parts.contains_key(&block))
                        })
                    })
                };
                if !p.spans().any(|(block, _, _)| replacements(block)) {
                    retained.push(p.clone());
                } else if let Some(keep) = p.retain(|b| !replacements(b)) {
                    retained.push(keep);
                }
            }
            if !retained.is_empty() {
                groups.push((domain, retained));
            }
        }
        while let Some(index) = if preventive {
            packing::preventive_victim(&groups, outputs, legacy)
        } else {
            packing::victim(&groups, outputs, legacy)
        } {
            let (domain, retained) = groups.remove(index);
            for p in retained {
                let blocks = outputs
                    .entry(domain)
                    .or_default()
                    .entry((p.field(), p.dense()))
                    .or_default();
                for (block, _, _) in p.spans() {
                    let timer = self.read_timer();
                    let batch = readers::project_block(
                        &self.reader,
                        &p,
                        u64::from(block),
                        *remaining,
                        self.deadline,
                    )
                    .await?;
                    drop(timer);
                    if !p.dense()
                        && let Some(t) = self.timings
                    {
                        t.prepare_columns_carried_rows
                            .fetch_add(batch.num_rows() as u64, Ordering::Relaxed);
                    }
                    debit(remaining, batch.get_array_memory_size() as u64)?;
                    if blocks.insert(block, batch).is_some() {
                        return Err(corrupt("duplicate retained patch block"));
                    }
                }
            }
        }
        plan.kept
            .extend(groups.into_iter().flat_map(|(_, group)| group));
        Ok(())
    }
}

fn visible(mask: &crate::index::snapshot::FileOverlay, n: u64) -> bool {
    let rows = crate::format::SELECTION_PAGE_ROWS as u64;
    !mask.page_mask(n / rows)(n % rows).expect("in-page ordinal")
}

impl<S: DataObjects> Ready<S> {
    /// Remove sparse values for the positions hidden by this cut, including
    /// rows relocated by the bounded full-row path.
    pub(super) async fn trim_sparse(
        &self,
        state: &mut FreezeState,
        file: &crate::format::FileState,
        overlay: &crate::index::snapshot::FileOverlay,
        previous: &Arc<DirectorySnapshot>,
        staged: Option<&Changes>,
        retired: &mut RetirementCandidates,
    ) -> Result<Option<zonemap::Entry>, EngineError> {
        let patches = file.patches();
        if patches
            .legacy(crate::format::LegacyPatch::Dynamic)
            .is_none()
            && patches.packs().next().is_none()
        {
            return Ok(None);
        }
        let key = FileKey::from_file(file.data());
        if staged
            .and_then(|changes| changes.get(&key))
            .is_some_and(|change| change.migrated)
        {
            return Ok(None);
        }
        let dirs = self
            .view
            .directories()
            .and_then(|d| d.files.as_ref())
            .ok_or_else(|| corrupt("sparse directory"))?;
        let pos = dirs
            .directory
            .position(key.file_id())
            .ok_or_else(|| corrupt("sparse file"))?;
        let mut entry = dirs.directory.shards[pos.shard]
            .shard
            .entry(&dirs.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
        let reader = Reader {
            objects: self.writer.objects(),
            schema: self.view.schema().clone(),
            format: self.view.history_format().unwrap().clone(),
            selection_cache: Some(self.table()?.service.queries.read_cache()),
        }
        .object_reader();
        let limit = self.config.analytics_materialize_bytes() / 2;
        let Some(object) = patches.legacy(crate::format::LegacyPatch::Dynamic) else {
            // A shared object can outlive some of its rows across multiple cuts.
            // Check both masks, keeping at most one prior selection page pinned.
            let deadline = state.deadline.ok_or_else(|| corrupt("patch deadline"))?;
            let mut prior = None;
            let mut kept = Vec::new();
            let mut removed = false;
            for group in patches.groups() {
                let mut live = false;
                // Dense spans cover their full window. For sparse spans the
                // position column alone determines whether a live row remains.
                for pack in group {
                    for (block, start, len) in pack.spans() {
                        let origin = u64::from(block) * PATCH_ROWS;
                        let saved;
                        let positions = if pack.dense() {
                            None
                        } else {
                            let schema =
                                columns::block_schema(self.view.schema(), pack.field(), false)?;
                            let (source, rows) = pack.source();
                            let start = u64::from(start);
                            saved = readers::project_columns(
                                &reader,
                                source,
                                schema.project(&[0]).map_err(corrupt)?,
                                Some(rows),
                                Some(start..start + u64::from(len)),
                                limit,
                                deadline,
                            )
                            .await?;
                            Some(columns::sparse_positions(
                                &saved,
                                (file.data().row_count() - origin).min(PATCH_ROWS),
                            )?)
                        };
                        for i in 0..usize::from(len) {
                            let n = origin
                                + positions.map_or(i as u64, |offsets| u64::from(offsets[i]));
                            if !visible(overlay, n) {
                                continue;
                            }
                            let page = n / crate::format::SELECTION_PAGE_ROWS as u64;
                            if prior.as_ref().is_none_or(|(number, _)| *number != page) {
                                drop(prior.take());
                                let mask =
                                    self.prior_deletions(previous, file, page, deadline).await?;
                                if !mask.belongs_to(overlay.domain()) {
                                    return Err(corrupt("patch deletion domain"));
                                }
                                prior = Some((page, mask));
                            }
                            if !prior
                                .as_ref()
                                .unwrap()
                                .1
                                .contains(n)
                                .map_err(format_error)?
                            {
                                live = true;
                                break;
                            }
                        }
                        if live {
                            break;
                        }
                    }
                    if live {
                        break;
                    }
                }
                if live {
                    kept.extend_from_slice(group);
                } else {
                    retired.push(&self.writer, group[0].source().0)?;
                    removed = true;
                }
            }
            if !removed {
                return Ok(None);
            }
            entry.patches = patches
                .clone()
                .bind(kept, file.data().row_count())
                .map_err(format_error)?;
            return Ok(Some(entry));
        };
        let dynamic = self
            .view
            .schema()
            .fields()
            .iter()
            .find(|f| matches!(f.logical_type, LogicalType::Dynamic))
            .ok_or_else(|| corrupt("missing Dynamic field"))?;
        let maximum = dirs.directory.maximum(dynamic.id, Some(key.file_id()));
        let mut cursor = crate::write::readers::SparseCursor::open(
            &reader,
            object,
            file.data().row_count(),
            if maximum == u64::MAX {
                crate::format::SELECTION_PAGE_ROWS as u64
            } else {
                (limit / maximum.max(1)).clamp(1, crate::format::SELECTION_PAGE_ROWS as u64)
            },
            self.config.memory_bytes,
            state.deadline.ok_or_else(|| corrupt("sparse deadline"))?,
        )
        .await?;
        let mut kept = Vec::new();
        let mut changed = false;
        let mut bytes = 0;
        while let Some(saved) = cursor.next().await? {
            let ords = saved
                .column(0)
                .as_primitive::<arrow_array::types::UInt64Type>();
            let keep = arrow_array::BooleanArray::from_iter(
                ords.values().iter().map(|&n| Some(visible(overlay, n))),
            );
            changed |= keep.true_count() != saved.num_rows();
            if keep.true_count() > 0 {
                let part =
                    arrow_select::filter::filter_record_batch(&saved, &keep).map_err(corrupt)?;
                bytes += part.get_array_memory_size() as u64;
                // The deletion mask remains authoritative if the replacement
                // cannot be encoded in this workspace. Compaction removes it.
                if bytes > limit {
                    return Ok(None);
                }
                kept.push(part);
            }
        }
        if !changed {
            return Ok(None);
        }
        let dynamic = if kept.is_empty() {
            None
        } else {
            let batch =
                arrow_select::concat::concat_batches(&kept[0].schema(), &kept).map_err(corrupt)?;
            drop(kept);
            let files = self.writer.encode(batch)?.wait().await?;
            let [one] = files.as_slice() else {
                return Ok(None);
            };
            Some(
                self.upload_column(state, format!("data-trim-{}", key.file_id()), one)
                    .await?,
            )
        };
        retired.push(&self.writer, object)?;
        let prior = &entry.patches;
        entry.patches = FilePatches::new(
            prior.legacy(crate::format::LegacyPatch::Fixed).cloned(),
            prior.fields().into(),
            dynamic,
        )
        .and_then(|v| v.bind(prior.packs().cloned().collect(), file.data().row_count()))
        .map_err(format_error)?;
        Ok(Some(entry))
    }

    async fn upload_column(
        &self,
        state: &mut FreezeState,
        name: String,
        file: &Arc<EncodedFile>,
    ) -> Result<Arc<ObjectRef>, EngineError> {
        if let Some(object) = state.objects.get(&name) {
            return Ok(object.clone());
        }
        let object = self
            .writer
            .upload_before(
                crate::storage::analytics::file_write::DataRole::Patch,
                file.clone(),
                self.key(&name)?,
                state.deadline.ok_or_else(|| corrupt("override deadline"))?,
                Some(self.output.clone()),
            )?
            .wait()
            .await?
            .data;
        state.objects.insert(name, object.clone());
        Ok(object)
    }

    pub(super) async fn publish_columns(
        &self,
        staged: &Changes,
        state: &mut FreezeState,
        previous: &DirectorySnapshot,
        entries: &mut Vec<zonemap::Entry>,
        changes: &mut Vec<FileChange>,
        retired: &mut RetirementCandidates,
    ) -> Result<(), EngineError> {
        let Some(files) = &previous.files else {
            return Ok(());
        };
        let table = self.table()?;
        let _upload =
            crate::common::metrics::ElapsedMicros::start(&table.checkpoint_timings.upload_files_us);
        let trimmed: BTreeMap<_, _> = entries
            .iter()
            .enumerate()
            .map(|(i, e)| (e.file.file_id().to_owned(), i))
            .collect();
        let changed: BTreeMap<_, _> = changes
            .iter()
            .enumerate()
            .map(|(i, e)| (e.key.clone(), i))
            .collect();
        for (key, change) in staged {
            let id = key.file_id();
            let pos = files
                .directory
                .position(id)
                .ok_or_else(|| corrupt("override head file"))?;
            let mut entry = files.directory.shards[pos.shard]
                .shard
                .entry(&files.layout, pos.row, usize::MAX)
                .map_err(format_error)?;
            if entry.patches != change.prior {
                return Err(corrupt("override head changed"));
            }
            let trim = trimmed.get(id).copied();
            let old = trim.map_or(&change.prior, |i| &entries[i].patches);
            let mut packs = change
                .kept
                .iter()
                .filter(|p| old.objects().any(|o| o == p.source().0))
                .cloned()
                .collect::<Vec<_>>();
            for (slot, p) in change.pending.iter().enumerate() {
                let object = state
                    .objects
                    .get(&format!("data-block-{slot}-{id}"))
                    .ok_or_else(|| corrupt("missing patch upload"))?;
                packs.extend(p.bind(object));
            }
            for key in &change.removed {
                if let Some(object) = entry.blooms.remove(key) {
                    retired.push(&self.writer, &object)?;
                }
            }
            let dynamic = if change.migrated {
                None
            } else {
                old.legacy(crate::format::LegacyPatch::Dynamic).cloned()
            };
            entry.patches = FilePatches::new(
                old.legacy(crate::format::LegacyPatch::Fixed).cloned(),
                old.fields().into(),
                dynamic,
            )
            .and_then(|v| v.bind(packs, entry.file.row_count()))
            .map_err(format_error)?;
            for object in old.objects() {
                if !entry.patches.objects().any(|p| p == object) {
                    retired.push(&self.writer, object)?;
                }
            }
            entry.statistics = change.statistics.clone();
            if let Some(&i) = changed.get(key) {
                let update = &mut changes[i];
                update.value = update
                    .value
                    .take()
                    .map(|f| f.with_patches(entry.patches.clone()));
            } else {
                let file = files
                    .file(key)
                    .map_err(format_error)?
                    .ok_or_else(|| corrupt("override file domain"))?;
                changes.push(FileChange {
                    closing: None,
                    key: key.clone(),
                    value: Some(file.with_patches(entry.patches.clone())),
                    floor: None,
                });
            }
            if let Some(i) = trim {
                entries[i] = entry;
            } else {
                entries.push(entry);
            }
        }
        Ok(())
    }
}
pub(super) mod remap;
