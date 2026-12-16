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
use crate::checkpoint::{bound, corrupt, key_error};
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
    dense: Option<(Arc<EncodedFile>, Arc<[u64]>)>,
    sparse: Option<Arc<EncodedFile>>,
    statistics: RecordBatch,
    blooms: BTreeMap<u64, Vec<u8>>,
    _lease: Arc<crate::resources::Lease>,
}

impl Replacement {
    pub(super) fn lengths(&self) -> impl Iterator<Item = u64> {
        self.dense
            .iter()
            .map(|(file, _)| file.length())
            .chain(self.sparse.iter().map(|file| file.length()))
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
        if !seen.insert(id) || result.len() >= cfg.max_files {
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
            Ok(change) => {
                result.insert(key.clone(), change);
            }
            Err(EngineError::ResourceExhausted { .. }) => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(result)
}

impl<S: DataObjects> Builder<'_, S> {
    async fn encode(&self, batch: RecordBatch) -> Result<Arc<EncodedFile>, EngineError> {
        bound(
            "override input",
            batch.get_array_memory_size() as u64,
            self.budget,
        )?;
        let files = self.writer.encode(batch)?.wait().await?;
        let [file] = files.as_slice() else {
            return Err(EngineError::ResourceExhausted {
                resource: "split override",
            });
        };
        Ok(file.clone())
    }

    async fn file(
        &self,
        c: &Container,
        entry: &zonemap::Entry,
    ) -> Result<Replacement, EngineError> {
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
            bound(
                "dense row workspace",
                count.saturating_mul(16 * needed.len() as u64),
                self.budget,
            )?;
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
                    self.budget,
                    self.deadline,
                )
                .await?;
                for (&id, a) in fields.iter().zip(batch.columns()) {
                    physical.insert(id, updates.overlay_range(id, c, a.clone(), 0..count)?);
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
            dense = Some((self.encode(output).await?, ids));
        }
        let sparse = if let Some(id) = dynamic {
            let mut values: Vec<ArrayRef> = Vec::new();
            let mut positions = BTreeMap::new();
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
                return Err(EngineError::ResourceExhausted {
                    resource: "sparse override density",
                });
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
            Some(self.encode(batch).await?)
        } else {
            None
        };
        let bytes =
            statistics.get_array_memory_size() + blooms.values().map(Vec::len).sum::<usize>();
        Ok(Replacement {
            prior: prior.clone(),
            statistics,
            dense,
            sparse,
            blooms,
            _lease: self.writer.reserve_artifact_metadata(bytes as u64)?,
        })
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
        replacement: Option<&Replacement>,
        retired: &mut RetirementCandidates,
    ) -> Result<Option<zonemap::Entry>, EngineError> {
        let Some(object) = file.overrides().dynamic() else {
            return Ok(None);
        };
        let key = FileKey::from_file(file.data());
        if replacement.is_some_and(|c| c.sparse.is_some()) {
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
        let saved = crate::write::readers::project_columns(
            &reader,
            object,
            columns::sparse_schema(self.view.schema())?,
            None,
            self.config.analytics_materialize_bytes() / 2,
            state.deadline.ok_or_else(|| corrupt("sparse deadline"))?,
        )
        .await?;
        columns::Sparse::decode(&saved, file.data().row_count())?;
        let keep = arrow_array::BooleanArray::from_iter(
            saved
                .column(0)
                .as_primitive::<arrow_array::types::UInt64Type>()
                .values()
                .iter()
                .map(|&n| Some(visible(overlay, n))),
        );
        if keep.true_count() == saved.num_rows() {
            return Ok(None);
        }
        let dynamic = if keep.true_count() == 0 {
            None
        } else {
            let batch =
                arrow_select::filter::filter_record_batch(&saved, &keep).map_err(corrupt)?;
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
            let mut fields = Arc::from(change.prior.fields());
            let mut dynamic = if let Some(i) = entries.iter().position(|e| e.file.file_id() == id) {
                entries.swap_remove(i).overrides.dynamic().cloned()
            } else {
                change.prior.dynamic().cloned()
            };
            if let Some((file, ids)) = &change.dense {
                if let Some(old) = &fixed {
                    retired.push(&self.writer, old)?;
                }
                fixed = Some(
                    self.upload_column(state, format!("data-fixed-{id}"), file)
                        .await?,
                );
                fields = ids.clone();
            }
            if let Some(file) = &change.sparse {
                if let Some(old) = &dynamic {
                    retired.push(&self.writer, old)?;
                }
                dynamic = Some(
                    self.upload_column(state, format!("data-dynamic-{id}"), file)
                        .await?,
                );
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
            if let Some(update) = changes.iter_mut().find(|item| &item.key == key) {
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
                });
            }
            entries.push(entry);
        }
        Ok(())
    }
}
