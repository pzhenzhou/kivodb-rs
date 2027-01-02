//! A cut decides placement once per original file, before emitting PK changes.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array};
use arrow_schema::Schema;
use arrow_select::take::take_record_batch;
use tokio::time::Instant;

use super::attachments::SelectionPages;
use super::{DataObjects, EncodedFile, FileWriter, FreezeState, Ready, RetirementCandidates};
use crate::checkpoint::analytics::{format_error, metadata};
use crate::checkpoint::compaction::catalog::FileChange;
use crate::checkpoint::corrupt;
use crate::common::config::CheckpointConfig;
use crate::common::schema::LogicalType;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::{FilePatches, ObjectRef, zonemap};
use crate::index::Container;
use crate::resources::{Lease, arrow_memory};
use crate::storage::analytics::file_write::EncodePurpose;
use crate::storage::analytics::{ceiling, columns};
use crate::visibility::ReadView;
use crate::write::readers::{ObjectReader, Reader};
use crate::write::table_core::Table;

pub(super) type Changes = BTreeMap<FileKey, Replacement>;
use crate::format::{MAX_PATCH_OBJECTS, PATCH_ROWS, PatchPack};
use crate::write::readers;

type Blocks = BTreeMap<u32, RecordBatch>;
type Fields = BTreeMap<(u64, bool), Blocks>;
mod members;
mod packing;
use packing::{Domain, Outputs};

struct Binding {
    stream: crate::format::Stream,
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
            .with_stream(b.stream.clone())
        })
    }

    fn index_bytes(&self) -> usize {
        self.bindings
            .iter()
            .map(|b| std::mem::size_of::<PatchPack>() + b.spans.len() * 48)
            .sum()
    }
}

pub(super) struct Replacement {
    prior: FilePatches,
    proof: Arc<crate::format::PatchProof>,
    widths: BTreeMap<(u64, u32), bool>,
    kept: Vec<PatchPack>,
    pending: Vec<PendingPack>,
    migrated: bool,
    statistics: RecordBatch,
    removed: BTreeSet<u64>,
    _lease: Option<Arc<Lease>>,
}

// Exercise a real descriptor replacement without involving the selection policy.
#[cfg(test)]
pub(super) fn ordinal_fixture(view: &ReadView) -> Changes {
    let files = view.directories().unwrap().files.as_ref().unwrap();
    let entry = files
        .directory
        .stored(0)
        .unwrap()
        .shard
        .entry(&files.layout, 0, usize::MAX)
        .unwrap();
    BTreeMap::from([(
        FileKey::from_file(&entry.file),
        Replacement {
            kept: entry.patches.packs().cloned().collect(),
            widths: BTreeMap::new(),
            proof: entry.patches.proof().clone(),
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

/// A sliced string or binary column still owns the whole shard values buffer.
/// Gathering one row also detaches validity bits and rebases variable offsets.
fn compact_statistics(statistics: &RecordBatch) -> Result<RecordBatch, EngineError> {
    if statistics.num_rows() != 1 {
        return Err(corrupt("file statistics row count"));
    }
    take_record_batch(statistics, &UInt32Array::from(vec![0])).map_err(corrupt)
}

/// A simultaneous column replacement already owns the final statistics and
/// its lease. A trim alone must keep its own copy through directory construction.
pub(super) fn retain_trimmed_statistics<S: DataObjects>(
    entry: &mut zonemap::Entry,
    staged: Option<&Replacement>,
    writer: &FileWriter<S>,
    reservations: &mut Vec<Arc<Lease>>,
) -> Result<(), EngineError> {
    entry.statistics = if let Some(change) = staged {
        change.statistics.clone()
    } else {
        let statistics = compact_statistics(&entry.statistics)?;
        let bytes = arrow_memory::retained_bytes(statistics.columns());
        reservations.push(writer.reserve_artifact_metadata(bytes as u64)?);
        statistics
    };
    Ok(())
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
    let builder = Builder {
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
        let entry = files
            .directory
            .stored(pos.shard)
            .map_err(format_error)?
            .shard
            .entry(&files.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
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
            }) => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(result)
}

impl<S: DataObjects> Builder<'_, S> {
    async fn encode(
        &self,
        batch: RecordBatch,
        purpose: EncodePurpose,
    ) -> Result<Option<Arc<EncodedFile>>, EngineError> {
        if batch.get_array_memory_size() as u64 > self.budget {
            return Ok(None);
        }
        let files = self.writer.encode_patch(batch, purpose)?.wait().await?;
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
            proof: entry.patches.proof().clone(),
            kept: Vec::new(),
            pending: Vec::new(),
            statistics: entry.statistics.clone(),
            removed: BTreeSet::new(),
            migrated: false,
            _lease: None,
        };
        let dynamic = def
            .fields()
            .iter()
            .any(|f| f.logical_type == LogicalType::Dynamic && updates.touches(c, f.id));
        let mut remaining = self.budget;
        let mut outputs = Outputs::new();
        let mut touched = BTreeSet::new();
        if dynamic {
            let Some(updated) = self.members(c, entry, plan, &mut remaining).await? else {
                return Ok(None);
            };
            plan = updated;
        } else {
            plan.kept.extend(
                entry
                    .patches
                    .packs()
                    .filter(|p| p.stream().selector != crate::format::Selector::Fixed)
                    .cloned(),
            );
        }
        for f in def.fields().iter().filter(|f| updates.touches(c, f.id)) {
            touched.insert(f.id);
            if f.logical_type == LogicalType::Dynamic {
                continue;
            }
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

        let slots =
            MAX_PATCH_OBJECTS - legacy - plan.pending.len() - PatchPack::groups(&plan.kept).count();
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
            let purpose = if bindings.iter().all(|b| {
                !b.dense
                    && self
                        .view
                        .schema()
                        .fields()
                        .iter()
                        .any(|f| f.id == b.field && Domain::of(f) == Domain::Dynamic)
            }) {
                EncodePurpose::SparseDynamic(bindings.len())
            } else {
                EncodePurpose::Standard
            };
            let Some(file) = self.encode(packed, purpose).await? else {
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
        plan.statistics = compact_statistics(&plan.statistics)?;
        let bytes = plan.widths.len() * size_of::<((u64, u32), bool)>()
            + arrow_memory::retained_bytes(plan.statistics.columns())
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
        if dynamic && let Some(object) = prior.legacy(crate::format::LegacyPatch::Dynamic) {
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
            for (ord, a, i) in old.assignments() {
                changes.insert(ord, a, i, remaining)?;
            }
            plan.migrated = true;
        }
        for (ord, a, i) in updates.patched_rows(id, c) {
            if dynamic {
                let shape = Arc::make_mut(&mut plan.proof)
                    .fields
                    .get_mut(&id)
                    .ok_or_else(|| corrupt("missing Dynamic shape"))?;
                let (s, w) = crate::storage::members::stored_shape(a, i)?;
                shape.root = (shape.root.0.join(s), shape.root.1.max(w));
            }
            changes.insert(ord, a, i, remaining)?;
        }
        let mut outputs = BTreeMap::<bool, BTreeMap<u32, RecordBatch>>::new();
        for (block, mut edits) in changes.blocks {
            let origin = u64::from(block) * PATCH_ROWS;
            let end = rows.min(origin + PATCH_ROWS);
            if origin >= end {
                return Err(corrupt("patch block range"));
            }
            let old = prior.block(id, u64::from(block));
            let mut dense = prior.fields().contains(&id);
            let mut source = None;
            if let Some((pack, _)) = old {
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
            edits
                .retain(|&offset, _| !self.view.roots().hidden_at(key, origin + u64::from(offset)));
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
        // The Dynamic planner owns all its previous bindings, including
        // partially retained objects. Reserve those slots before Fixed packing.
        let occupied = plan.pending.len() + PatchPack::groups(&plan.kept).count();
        let legacy = legacy + occupied;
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
            if !preventive && domain == Domain::Dynamic {
                continue;
            }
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
            if domain == Domain::Dynamic {
                return Err(EngineError::ResourceExhausted {
                    resource: "column patch workspace",
                });
            }
            for p in retained {
                let blocks = outputs
                    .entry(domain)
                    .or_default()
                    .entry((p.field(), p.dense()))
                    .or_default();
                for (block, _, _) in p.spans() {
                    let batch = readers::project_block(
                        &self.reader,
                        &p,
                        u64::from(block),
                        *remaining,
                        self.deadline,
                    )
                    .await?;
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
    fn patch_reader(
        &self,
        table: &Arc<Table>,
        format: &Arc<crate::format::HistoryFormat>,
    ) -> Arc<ObjectReader<S>> {
        Reader {
            objects: self.writer.objects(),
            schema: self.view.schema().clone(),
            format: format.clone(),
            selection_cache: Some(table.service.queries.read_cache()),
        }
        .object_reader()
    }

    async fn live_packs<'a>(
        &self,
        reader: &Arc<ObjectReader<S>>,
        deadline: Instant,
        file: &crate::format::FileState,
        groups: impl Iterator<Item = &'a [PatchPack]> + Send,
        deletions: &SelectionPages,
    ) -> Result<Vec<PatchPack>, EngineError> {
        let limit = self.config.analytics_materialize_bytes() / 2;
        // A shared object can outlive some of its rows across multiple cuts.
        // Each block fits within one page of the merged selection.
        const { assert!((crate::format::SELECTION_PAGE_ROWS as u64).is_multiple_of(PATCH_ROWS)) };

        let mut kept = Vec::new();

        for group in groups {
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
                        let schema = if pack.stream().selector == crate::format::Selector::Fixed {
                            columns::block_schema(self.view.schema(), pack.field(), false)?
                        } else {
                            pack.member_schema()
                        };
                        let (source, rows) = pack.source();
                        let start = u64::from(start);
                        saved = readers::project_columns(
                            reader,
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
                    let rows = crate::format::SELECTION_PAGE_ROWS as u64;
                    let deleted = deletions.page_mask(origin / rows);
                    for i in 0..usize::from(len) {
                        let n =
                            origin + positions.map_or(i as u64, |offsets| u64::from(offsets[i]));
                        if !deleted(n % rows) {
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
            }
        }

        Ok(kept)
    }

    /// Remove sparse values for the positions hidden by this cut, including
    /// rows relocated by the bounded full-row path.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn trim_sparse(
        &self,
        state: Option<&mut FreezeState>,
        deadline: Instant,
        file: &crate::format::FileState,
        overlay: &crate::index::snapshot::FileOverlay,
        deletions: &SelectionPages,
        staged: Option<&Changes>,
        retired: &mut Vec<Arc<ObjectRef>>,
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
        let staged = staged.and_then(|changes| changes.get(&key));
        if staged.is_some_and(|change| change.migrated) {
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
        let mut entry = dirs
            .directory
            .stored(pos.shard)
            .map_err(format_error)?
            .shard
            .entry(&dirs.layout, pos.row, usize::MAX)
            .map_err(format_error)?;
        let reader = self.patch_reader(
            &self.table()?,
            self.view.history_format().expect("patch history"),
        );
        let limit = self.config.analytics_materialize_bytes() / 2;
        let Some(object) = patches.legacy(crate::format::LegacyPatch::Dynamic) else {
            // Evaluate the remaining spans of each shared object. Superseded
            // spans must not keep an otherwise deleted object alive.
            let kept = if let Some(change) = staged {
                self.live_packs(
                    &reader,
                    deadline,
                    file,
                    PatchPack::groups(&change.kept),
                    deletions,
                )
                .await?
            } else {
                self.live_packs(&reader, deadline, file, patches.groups(), deletions)
                    .await?
            };
            for group in patches.groups() {
                let object = group[0].source().0;
                if !kept.iter().any(|pack| pack.source().0 == object) {
                    retired.push(object.clone());
                }
            }
            if retired.is_empty() {
                return Ok(None);
            }
            entry.patches = patches
                .clone()
                .bind(kept, file.data().row_count())
                .map_err(format_error)?;
            return Ok(Some(entry));
        };
        // Legacy Dynamic rewriting uses only this cut's overlay.
        let state = state.ok_or_else(|| corrupt("legacy trim owner"))?;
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
        retired.push(object.clone());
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
            let mut entry = files
                .directory
                .stored(pos.shard)
                .map_err(format_error)?
                .shard
                .entry(&files.layout, pos.row, usize::MAX)
                .map_err(format_error)?;
            if entry.patches != change.prior {
                return Err(corrupt("override head changed"));
            }
            let trim = trimmed.get(id).copied();
            let old = trim.map_or(&change.prior, |i| &entries[i].patches);
            let position = changed.get(key).copied();
            let mut file = if let Some(i) = position {
                changes[i]
                    .value
                    .take()
                    .ok_or_else(|| corrupt("override file removed"))?
            } else {
                files
                    .file(key)
                    .map_err(format_error)?
                    .ok_or_else(|| corrupt("override file domain"))?
            };
            let mut packs = if position.is_none()
                && file.deleted().cardinality() > 0
                && !change.kept.is_empty()
            {
                // A previous cut may have deleted the last surviving span.
                let pages = self
                    .selection_pages(
                        state.deadline,
                        &file,
                        self.decode_lease(previous.format.limits().zonemap.decoded)?,
                    )
                    .await?;
                let reader = self.patch_reader(&table, &previous.format);
                self.live_packs(
                    &reader,
                    state.deadline.ok_or_else(|| corrupt("patch deadline"))?,
                    &file,
                    PatchPack::groups(&change.kept),
                    &pages,
                )
                .await?
            } else if trim.is_some() {
                change
                    .kept
                    .iter()
                    .filter(|pack| old.objects().any(|o| o == pack.source().0))
                    .cloned()
                    .collect()
            } else {
                change.kept.clone()
            };
            for (slot, p) in change.pending.iter().enumerate() {
                let object = state
                    .objects
                    .get(&format!("data-block-{slot}-{id}"))
                    .ok_or_else(|| corrupt("missing patch upload"))?;
                packs.extend(p.bind(object));
            }
            let before = entry.blooms.len();
            for key in &change.removed {
                if let Some(object) = entry.blooms.remove(key) {
                    retired.push(&self.writer, &object)?;
                }
            }
            if before != entry.blooms.len() {
                let refs = std::iter::once((None, &entry.sparse))
                    .chain(
                        entry
                            .blooms
                            .iter()
                            .map(|(&key, object)| (Some(key), object)),
                    )
                    .collect::<Vec<_>>();
                let metadata = self
                    .object(
                        state,
                        &format!("metadata-live-{id}"),
                        crate::format::ObjectKind::FileMetadata,
                        serde_json::to_vec(&refs).map_err(corrupt)?,
                        previous.format.limits().file_descriptor,
                    )
                    .await?;
                retired.push(&self.writer, entry.file.metadata())?;
                file.replace_metadata(metadata);
                entry.file = file.data().clone();
            }
            entry.patches = old
                .clone()
                .with_proof(change.proof.clone())
                .bind(packs, entry.file.row_count())
                .map_err(format_error)?;
            for object in old.objects() {
                if !entry.patches.objects().any(|p| p == object) {
                    retired.push(&self.writer, object)?;
                }
            }
            entry.statistics = change.statistics.clone();
            let value = Some(file.with_patches(entry.patches.clone()));
            if let Some(i) = position {
                changes[i].value = value;
            } else {
                changes.push(FileChange {
                    closing: None,
                    key: key.clone(),
                    value,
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

#[cfg(test)]
#[tokio::test(start_paused = true)]
async fn capacity_repro_projected_replacements_leave_selection_headroom() {
    use crate::api::ServiceLifecycle;
    use crate::common::config::FileWriteConfig;
    use crate::resources::Ledger;
    use crate::write::{analytics_tests, publication_tests};

    let (layout, shard) = zonemap::Shard::projected_statistics_fixture().await;
    let dir = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&dir);
    let (service, table, _) = analytics_tests::fixture(&config).await;
    let view = table.read_view().unwrap();
    let ledger = Arc::new(Ledger::default());
    let writer = FileWriter::new(
        Arc::new(publication_tests::Memory::default()),
        ledger.clone(),
        FileWriteConfig {
            jobs: 1,
            footer_bytes: 64 << 20,
            ..Default::default()
        },
        dir.path().join("files"),
        view.identity().clone(),
    )
    .unwrap();
    let builder = Builder {
        view: &view,
        writer: &writer,
        reader: Reader {
            objects: writer.objects(),
            schema: view.schema().clone(),
            format: view.history_format().unwrap().clone(),
            selection_cache: None,
        }
        .object_reader(),
        budget: 64 << 20,
        defer: false,
        deadline: Instant::now() + std::time::Duration::from_secs(30),
    };
    let mut accepted = Vec::new();
    let mut pinned = 0;
    let mut shared_cost = 0;
    for row in 1..=15 {
        let entry = shard.entry(&layout, row, usize::MAX).unwrap();
        let plan = Replacement {
            prior: entry.patches.clone(),
            proof: entry.patches.proof().clone(),
            widths: BTreeMap::new(),
            kept: Vec::new(),
            pending: Vec::new(),
            migrated: false,
            statistics: entry.statistics.clone(),
            removed: BTreeSet::new(),
            _lease: None,
        };
        shared_cost += arrow_memory::retained_bytes(entry.statistics.columns());
        let mut remaining = builder.budget;
        let change = builder
            .finish(&entry, plan, Outputs::new(), 0, &mut remaining, false)
            .await
            .unwrap_or_else(|e| panic!("replacement {row}, pinned={pinned}: {e:?}"))
            .unwrap();
        assert_eq!(entry.statistics, change.statistics);
        for (old, new) in entry
            .statistics
            .columns()
            .iter()
            .zip(change.statistics.columns())
        {
            let old = old.to_data();
            let new = new.to_data();
            for buffer in new.buffers().iter().chain(new.nulls().map(|n| n.buffer())) {
                if !buffer.is_empty()
                    && old
                        .buffers()
                        .iter()
                        .chain(old.nulls().map(|n| n.buffer()))
                        .any(|source| source.data_ptr() == buffer.data_ptr())
                {
                    pinned += 1;
                }
            }
        }
        accepted.push(change);
    }
    assert!(
        shared_cost > 32 << 20,
        "fixture must reject per-row dedup alone"
    );
    assert_eq!(pinned, 0);
    let mut trimmed = shard.entry(&layout, 1, usize::MAX).unwrap();
    let mut reservations = Vec::new();
    retain_trimmed_statistics(&mut trimmed, Some(&accepted[0]), &writer, &mut reservations)
        .unwrap();
    assert!(reservations.is_empty());
    assert!(Arc::ptr_eq(
        trimmed.statistics.column(0),
        accepted[0].statistics.column(0)
    ));
    let mut standalone = shard.entry(&layout, 16, usize::MAX).unwrap();
    let prior = ledger.used("file metadata");
    retain_trimmed_statistics(&mut standalone, None, &writer, &mut reservations).unwrap();
    assert_eq!(
        ledger.used("file metadata") - prior,
        arrow_memory::retained_bytes(standalone.statistics.columns()) as u64
    );
    assert_eq!(reservations.len(), 1);
    let selection = writer.reserve_artifact_metadata(32 << 20).unwrap();
    assert!(writer.reserve_artifact_metadata(32 << 20).is_err());
    drop((trimmed, standalone, reservations, selection, accepted));
    assert_eq!(ledger.used("file metadata"), 0);
    drop(view);
    table.close().await.unwrap();
    service.close_wal().await.unwrap();
}
