//! A cut decides placement once per original file, before emitting PK changes.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::Schema;
use tokio::time::Instant;

use super::{DataObjects, EncodedFile, FileWriter, FreezeState, Ready, RetirementCandidates};
use crate::checkpoint::analytics::{format_error, metadata};
use crate::checkpoint::compaction::catalog::FileChange;
use crate::checkpoint::{corrupt, key_error};
use crate::common::config::CheckpointConfig;
use crate::common::schema::LogicalType;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::{ColumnOverrides, ObjectKind, ObjectRef, zonemap};
use crate::index::{Container, KeyCodec};
use crate::storage::analytics::{ceiling, columns};
use crate::visibility::ReadView;
use crate::write::readers::{ObjectReader, Reader};
use crate::write::table_core::Table;

pub(super) type Changes = BTreeMap<FileKey, Replacement>;
pub(super) struct Replacement {
    prior: ColumnOverrides,
    dense: Option<Arc<EncodedFile>>,
    fields: Arc<[u64]>,
    sparse: Option<Arc<EncodedFile>>,
    statistics: RecordBatch,
    blooms: BTreeMap<u64, Vec<u8>>,
    _lease: Arc<crate::resources::Lease>,
}

impl Replacement {
    pub(super) fn stage(&mut self, id: &str, pending: &mut BTreeMap<String, Arc<EncodedFile>>) {
        for (tag, slot) in [("fixed", &mut self.dense), ("dynamic", &mut self.sparse)] {
            if let Some(file) = slot.take() {
                pending.insert(format!("data-{tag}-{id}"), file);
            }
        }
    }
}

struct Builder<'a, S: DataObjects> {
    view: &'a ReadView,
    writer: &'a Arc<FileWriter<S>>,
    reader: Arc<ObjectReader<S>>,
    budget: u64,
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
        == Some((view.queryable(), true))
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
        match builder.file(c, &entry).await {
            Ok(Some(change)) => {
                result.insert(key.clone(), change);
            }
            Ok(None)
            | Err(EngineError::ResourceExhausted {
                resource:
                    "analytics encoding shape"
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
    async fn encode(&self, batch: RecordBatch) -> Result<Option<Arc<EncodedFile>>, EngineError> {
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
        let format = self.view.history_format().unwrap();
        let caps = format.limits().file_descriptor;
        let updates = self.view.roots().updates();
        let prior = &entry.overrides;
        let count = entry.file.row_count();
        let mut fixed = BTreeSet::new();
        let mut dynamic = None;
        for f in def.fields().iter().filter(|f| updates.touches(c, f.id)) {
            if matches!(f.logical_type, LogicalType::Dynamic) {
                dynamic = Some(f.id);
            } else {
                fixed.insert(f.id);
            }
        }
        let mut statistics = entry.statistics.clone();
        let mut blooms = BTreeMap::new();
        let mut dense = None;
        let mut dense_fields = Arc::from(prior.fields());
        if !fixed.is_empty() {
            let mut needed = fixed.clone();
            let mut affected = Vec::new();
            for &key in format.layout().bloom_keys() {
                let paths = &def
                    .key(key)
                    .ok_or_else(|| corrupt("missing bloom key"))?
                    .fields;
                if paths.iter().any(|p| fixed.contains(&p.0[0])) {
                    affected.push(key);
                    needed.extend(paths.iter().map(|p| p.0[0]));
                }
            }
            fixed.extend(prior.fields());
            needed.extend(&fixed);
            let ids: Arc<[u64]> = fixed.into_iter().collect();
            let base: Vec<_> = needed
                .iter()
                .filter(|id| !prior.fields().contains(id))
                .copied()
                .collect();
            let mut physical = BTreeMap::new();
            let mut available = self.budget;
            if count.saturating_mul(16 * needed.len() as u64) > self.budget {
                return Ok(None);
            }
            for (source, fields) in [
                (Some(entry.file.data()), base.as_slice()),
                (prior.fixed(), prior.fields()),
            ] {
                if fields.is_empty() {
                    continue;
                }
                let batch = crate::write::readers::project_columns(
                    &self.reader,
                    source.unwrap(),
                    columns::fixed_schema(def, fields)?,
                    Some(count),
                    available,
                    self.deadline,
                )
                .await?;
                for (&id, a) in fields.iter().zip(batch.columns()) {
                    let value = updates.overlay_range(id, c, a.clone(), 0..count)?;
                    let Some(remaining) =
                        available.checked_sub(value.get_array_memory_size() as u64)
                    else {
                        return Ok(None);
                    };
                    available = remaining;
                    physical.insert(id, value);
                }
            }
            let mut fields = vec![];
            let mut values = vec![];
            for f in def.fields() {
                if let Some(a) = physical.get(&f.id) {
                    fields.push(crate::storage::relation::arrow_field(f));
                    values.push(a.clone());
                }
            }
            let logical =
                RecordBatch::try_new(Arc::new(Schema::new(fields)), values).map_err(corrupt)?;
            statistics = metadata::refreshed(def, &statistics, &logical, caps)?;
            for key in affected {
                let codec = KeyCodec::new(def.limits());
                let bytes = zonemap::bloom::encode_with(count, caps.encoded, |insert| {
                    codec
                        .visit_projected_key(def, &logical, key, insert)
                        .map_err(key_error)
                })?;
                blooms.insert(key, bytes);
            }
            let output = RecordBatch::try_new(
                Arc::new(columns::fixed_schema(def, &ids)?),
                ids.iter().map(|id| physical[id].clone()).collect(),
            )
            .map_err(corrupt)?;
            let Some(file) = self.encode(output).await? else {
                return Ok(None);
            };
            dense = Some(file);
            dense_fields = ids;
        }
        let sparse = if let Some(id) = dynamic {
            let mut values: Vec<ArrayRef> = Vec::new();
            let mut positions = BTreeMap::new();
            let mut remaining = self.budget;
            let schema = columns::sparse_schema(def)?;
            if let Some(object) = prior.dynamic() {
                let saved = crate::write::readers::project_columns(
                    &self.reader,
                    object,
                    schema.clone(),
                    None,
                    self.budget,
                    self.deadline,
                )
                .await?;
                columns::Sparse::decode(&saved, count)?;
                let Some(rest) = remaining.checked_sub(
                    saved.get_array_memory_size() as u64 + saved.num_rows() as u64 * 96,
                ) else {
                    return Ok(None);
                };
                remaining = rest;
                values.push(saved.column(1).clone());
                for (i, &ord) in saved
                    .column(0)
                    .as_primitive::<arrow_array::types::UInt64Type>()
                    .values()
                    .iter()
                    .enumerate()
                {
                    positions.insert(ord, (0, i));
                }
            }
            for (ord, a, i) in updates.assigned_rows(id, c) {
                let Some(rest) = remaining.checked_sub(ceiling::contribution(a, i, i + 1) + 96)
                else {
                    return Ok(None);
                };
                remaining = rest;
                if values.last().is_none_or(|last| !Arc::ptr_eq(last, a)) {
                    values.push(a.clone());
                }
                positions.insert(ord, (values.len() - 1, i));
            }
            if let Container::Base(key) = c {
                positions.retain(|ord, _| !self.view.roots().hidden_at(key, *ord));
            }
            // Above one eighth, let the bounded replacement path reclaim these rows.
            if positions.is_empty() || positions.len() as u64 > count / 8 {
                return Ok(None);
            }
            let ord = UInt64Array::from_iter_values(positions.keys().copied());
            let array = arrow_select::interleave::interleave(
                &values.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
                &positions.into_values().collect::<Vec<_>>(),
            )
            .map_err(corrupt)?;
            let mut stats = statistics.columns().to_vec();
            let idx = statistics
                .schema_ref()
                .index_of(&format!("max_bytes_{id}"))
                .map_err(corrupt)?;
            let max = stats[idx]
                .as_primitive::<arrow_array::types::UInt64Type>()
                .value(0)
                .max(ceiling::maximum(&array));
            stats[idx] = Arc::new(UInt64Array::from(vec![max]));
            let idx = statistics
                .schema_ref()
                .index_of(crate::storage::shredding::statistics::COLUMN)
                .map_err(corrupt)?;
            stats[idx] = arrow_array::new_null_array(stats[idx].data_type(), 1);
            statistics = RecordBatch::try_new(statistics.schema(), stats).map_err(corrupt)?;
            let batch = RecordBatch::try_new(Arc::new(schema), vec![Arc::new(ord), array])
                .map_err(corrupt)?;
            let Some(file) = self.encode(batch).await? else {
                return Ok(None);
            };
            Some(file)
        } else {
            None
        };
        let bytes =
            statistics.get_array_memory_size() + blooms.values().map(Vec::len).sum::<usize>();
        Ok(Some(Replacement {
            fields: dense_fields,
            prior: prior.clone(),
            statistics,
            dense,
            sparse,
            blooms,
            _lease: self.writer.reserve_artifact_metadata(bytes as u64)?,
        }))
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

        retired: &mut RetirementCandidates,
    ) -> Result<Option<zonemap::Entry>, EngineError> {
        let Some(object) = file.overrides().dynamic() else {
            return Ok(None);
        };
        let key = FileKey::from_file(file.data());
        if state
            .objects
            .contains_key(&format!("data-dynamic-{}", key.file_id()))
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
        let prior = &entry.overrides;
        entry.overrides =
            ColumnOverrides::new(prior.fixed().cloned(), prior.fields().into(), dynamic)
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
            if entry.overrides != change.prior {
                return Err(corrupt("override head changed"));
            }
            let mut fixed = change.prior.fixed().cloned();
            let fields = change.fields.clone();
            let trim = trimmed.get(id).copied();
            let mut dynamic = match trim {
                Some(i) => entries[i].overrides.dynamic().cloned(),
                None => change.prior.dynamic().cloned(),
            };
            for (tag, slot) in [("fixed", &mut fixed), ("dynamic", &mut dynamic)] {
                if let Some(object) = state.objects.get(&format!("data-{tag}-{id}"))
                    && let Some(old) = slot.replace(object.clone())
                {
                    retired.push(&self.writer, &old)?;
                }
            }
            for (&key, bytes) in &change.blooms {
                let object = self
                    .object(
                        state,
                        &format!("bloom-override-{id}-{key}"),
                        ObjectKind::Bloom,
                        bytes.clone(),
                        previous.format.limits().file_descriptor,
                    )
                    .await?;
                if let Some(old) = entry.blooms.insert(key, object) {
                    retired.push(&self.writer, &old)?;
                }
            }
            entry.overrides = ColumnOverrides::new(fixed, fields, dynamic).map_err(format_error)?;
            entry.statistics = change.statistics.clone();
            if let Some(&i) = changed.get(key) {
                let update = &mut changes[i];
                update.value = update
                    .value
                    .take()
                    .map(|f| f.with_overrides(entry.overrides.clone()));
            } else {
                let file = files
                    .file(key)
                    .map_err(format_error)?
                    .ok_or_else(|| corrupt("override file domain"))?;
                changes.push(FileChange {
                    key: key.clone(),
                    value: Some(file.with_overrides(entry.overrides.clone())),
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
