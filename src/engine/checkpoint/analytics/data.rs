//! Physical rows and admission share the same encoder shape and history limits.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::concat::concat_batches;
use arrow_select::interleave::interleave_record_batch;
use arrow_select::take::take_record_batch;

use crate::checkpoint::floor::CanonicalFloor;
use crate::common::config::FileWriteConfig;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::key::PreparedKeys;
use crate::format::zonemap::bloom;
use crate::index::KeyCodec;
use crate::storage::analytics::HistoryFormat;
use crate::storage::analytics::file_write::{self, ArtifactBytes, ClosingReason};
use crate::storage::data_write::DataInput;
use crate::storage::shredding::statistics;

/// Vectorized micro-batch size for checkpoint materialization, amortizing per-batch
/// Arrow buffer overhead via a single interleave across interleaved tail commits.
const MATERIALIZE_MICROBATCH_ROWS: usize = 4_096;
const ROW_SORT_OVERHEAD_BYTES: u64 = 128;
const BATCH_MATERIALIZE_OVERHEAD_BYTES: u64 = 256;

/// Keep user arrays and their extension metadata. FieldID determines the
/// physical top-level name; nested container names and types remain unchanged.
pub(crate) fn physical(
    definition: &TableDef,
    rows: &RecordBatch,
    revisions: UInt64Array,
    ordinals: UInt64Array,
) -> Result<RecordBatch, EngineError> {
    if rows.num_columns() != definition.fields().len()
        || revisions.len() != rows.num_rows()
        || ordinals.len() != rows.num_rows()
    {
        return Err(super::super::corrupt("analytics physical row shape"));
    }
    let mut fields = Vec::with_capacity(rows.num_columns() + 2);
    let mut arrays = Vec::with_capacity(rows.num_columns() + 2);
    for (declared, (field, array)) in definition
        .fields()
        .iter()
        .zip(rows.schema_ref().fields().iter().zip(rows.columns()))
    {
        if field.name() != &declared.name {
            return Err(super::super::corrupt("analytics input field order"));
        }
        fields.push(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(format!("f_{}", declared.id)),
        ));
        arrays.push(array.clone());
    }
    fields.push(Arc::new(Field::new(
        "__kivo_revision",
        DataType::UInt64,
        false,
    )));
    fields.push(Arc::new(Field::new(
        "__kivo_mutation_ordinal",
        DataType::UInt64,
        false,
    )));
    arrays.push(Arc::new(revisions) as ArrayRef);
    arrays.push(Arc::new(ordinals) as ArrayRef);
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            rows.schema_ref().metadata().clone(),
        )),
        arrays,
    )
    .map_err(super::super::corrupt)
}

/// Prove that each accepted row has a legal one-row fallback. This runs in the
/// existing bounded preparation worker before a WAL decision. Taking a compact
/// row avoids charging a slice for all of its original backing buffers.
pub(crate) fn admit_rows(
    keys: &PreparedKeys<'_>,
    format: &HistoryFormat,
    writer: &FileWriteConfig,
    checkpoint: &crate::common::config::CheckpointConfig,
) -> Result<(), EngineError> {
    let definition = keys.definition();
    if !format.layout().matches(definition) {
        return Err(super::super::corrupt("analytics admission history"));
    }
    let batch = keys.batch();
    let key_bytes = keys
        .physical_bytes(format.layout())
        .map_err(super::super::key_error)?;
    let sort_limit = checkpoint.analytics_sort_chunk_bytes();
    let materialize_limit = checkpoint.analytics_materialize_bytes();
    let max_key_bytes = key_bytes.iter().copied().max().unwrap_or(0);
    if max_key_bytes.saturating_add(ROW_SORT_OVERHEAD_BYTES) > sort_limit {
        return Err(EngineError::ResourceExhausted {
            resource: "analytics single-row representation",
        });
    }
    let complete = physical(
        definition,
        batch,
        UInt64Array::from(vec![u64::MAX; batch.num_rows()]),
        UInt64Array::from(vec![u64::MAX; batch.num_rows()]),
    )?;
    let row_overhead = ROW_SORT_OVERHEAD_BYTES + BATCH_MATERIALIZE_OVERHEAD_BYTES;
    if fits(&complete, format, writer)?
        && (complete.get_array_memory_size() as u64)
            .saturating_add(row_overhead)
            .saturating_add(max_key_bytes)
            <= materialize_limit
    {
        return Ok(());
    }
    drop(complete);
    for (row, key_len) in key_bytes.iter().enumerate() {
        let selected = take_record_batch(batch, &UInt64Array::from(vec![row as u64]))
            .map_err(super::super::corrupt)?;
        let physical = physical(
            definition,
            &selected,
            UInt64Array::from(vec![u64::MAX]),
            UInt64Array::from(vec![u64::MAX]),
        )?;
        if !fits(&physical, format, writer)?
            || (physical.get_array_memory_size() as u64)
                .saturating_add(row_overhead)
                .saturating_add(*key_len)
                > materialize_limit
        {
            return Err(EngineError::ResourceExhausted {
                resource: "analytics single-row representation",
            });
        }
    }
    Ok(())
}

fn fits(
    batch: &RecordBatch,
    format: &HistoryFormat,
    writer: &FileWriteConfig,
) -> Result<bool, EngineError> {
    let shape = DataInput::inspect(batch).map_err(storage)?;
    // The file sink enforces `file_bytes` while the file is written.
    Ok(shape.depth <= u64::from(format.limits().data_depth)
        && shape.array_nodes <= u64::from(format.limits().data_nodes)
        && shape.canonical_bytes() <= writer.file_bytes
        && file_write::admits(&shape, writer))
}

fn storage(error: crate::storage::StorageError) -> EngineError {
    match error {
        crate::storage::StorageError::Unsupported(_) => EngineError::Unsupported {
            operation: "analytics physical row type",
        },
        crate::storage::StorageError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "analytics row encoding",
        },
        error => EngineError::InvalidInput {
            reason: error.to_string(),
        },
    }
}

#[derive(Clone)]
pub(crate) struct LocalFile {
    pub proof: Arc<crate::format::PatchProof>,
    pub closing: ClosingReason,
    pub floor: CanonicalFloor,
    pub id: String,
    pub rows: u64,
    pub length: u64,
    pub data: Option<Arc<crate::storage::analytics::file_write::EncodedFile>>,
    pub statistics: Arc<crate::storage::analytics::file_write::EncodedFile>,
    pub statistics_bytes: u64,
    pub statistics_block: std::ops::Range<usize>,
    pub sparse: Option<Arc<crate::storage::analytics::file_write::EncodedFile>>,
    pub blooms: Vec<(
        u64,
        Option<Arc<crate::storage::analytics::file_write::EncodedFile>>,
    )>,
    pub cluster_min: Vec<u8>,
    pub cluster_max: Vec<u8>,
}
pub(crate) struct LocalData {
    pub files: Vec<LocalFile>,
    pub sorted: super::sort::Run,
}
struct Materializer {
    assignments: super::sort::Assignments,
    reader: super::sort::Reader,
    view: Arc<crate::visibility::ReadView>,
    pending: VecDeque<super::sort::Row>,
}

fn row_metadata_bytes(rows: &[super::sort::Row]) -> u64 {
    rows.iter()
        .map(|row| (row.cluster.len() + row.primary.len()) as u64 + ROW_SORT_OVERHEAD_BYTES)
        .sum()
}

impl Materializer {
    async fn take_microbatch(&self, rows: &[super::sort::Row]) -> Result<RecordBatch, EngineError> {
        let mut source_map = HashMap::new();
        let mut sources = Vec::new();
        let mut groups = std::collections::BTreeMap::<usize, Vec<(usize, u64)>>::new();
        let mut indices = Vec::with_capacity(rows.len());
        for row in rows {
            let raw = self
                .view
                .tail()
                .record(row.csn)
                .ok_or_else(|| super::super::corrupt("missing captured winner revision"))?;
            if raw.record.is_patch() {
                let (chunk, offset) = self.assignments.locate(row.payload_row);
                groups
                    .entry(chunk)
                    .or_default()
                    .push((indices.len(), offset));
                indices.push((0, 0));
                continue;
            }
            let crate::domain::record::CommitBody::Data {
                payload: Some(payload),
                mutations,
                ..
            } = &raw.record.body
            else {
                return Err(super::super::corrupt("winner without payload"));
            };
            if row.payload_row >= payload.num_rows() as u64
                || mutations
                    .get(row.mutation as usize)
                    .is_none_or(|m| m.payload_row != Some(row.payload_row))
            {
                return Err(super::super::corrupt("winner payload ordinal"));
            }
            let idx = *source_map.entry(row.csn).or_insert_with(|| {
                sources.push(payload.clone());
                sources.len() - 1
            });
            indices.push((idx, row.payload_row as usize));
        }
        for (chunk, group) in groups {
            let mut ids = Vec::with_capacity(group.len());
            for (i, (slot, offset)) in group.into_iter().enumerate() {
                indices[slot] = (sources.len(), i);
                ids.push(offset);
            }
            sources.push(self.assignments.gather(chunk, ids).await?);
        }
        if sources.len() == 1 {
            let source = &sources[0];
            let start = indices[0].1;
            let contiguous = indices
                .iter()
                .enumerate()
                .all(|(offset, &(_, row_idx))| row_idx == start + offset);
            if start == 0 && indices.len() == source.num_rows() && contiguous {
                return Ok(source.clone());
            }
            let take_ids = UInt64Array::from_iter_values(
                indices.into_iter().map(|(_, row_idx)| row_idx as u64),
            );
            return take_record_batch(source, &take_ids).map_err(super::super::corrupt);
        }
        interleave_record_batch(&sources.iter().collect::<Vec<_>>(), &indices)
            .map_err(super::super::corrupt)
    }

    async fn fill_stage(&mut self, limit: usize) -> Result<Vec<super::sort::Row>, EngineError> {
        let mut stage = Vec::with_capacity(limit);
        while stage.len() < limit {
            if let Some(row) = self.pending.pop_front() {
                stage.push(row);
                continue;
            }
            let Some(row) = self.reader.next_async().await? else {
                break;
            };
            stage.push(row);
        }
        Ok(stage)
    }

    fn push_pending_front(&mut self, stage: Vec<super::sort::Row>) {
        for row in stage.into_iter().rev() {
            self.pending.push_front(row);
        }
    }

    async fn next(
        &mut self,
        max_bytes: u64,
        max_rows: usize,
    ) -> Result<Option<(Vec<super::sort::Row>, RecordBatch, ClosingReason)>, EngineError> {
        let mut rows = Vec::new();
        let mut batches = Vec::new();
        let mut used = 0_u64;
        let mut closing = ClosingReason::EarlyFlush;
        let mut target_chunk = MATERIALIZE_MICROBATCH_ROWS;
        if self.assignments.next_offset() > 0 {
            target_chunk = target_chunk.min(self.assignments.chunk_rows());
        }
        while rows.len() < max_rows {
            let limit = (max_rows - rows.len()).min(target_chunk);
            let stage = self.fill_stage(limit).await?;
            if stage.is_empty() {
                break;
            }
            let batch = self.take_microbatch(&stage).await?;
            let charge = (batch.get_array_memory_size() as u64)
                .saturating_add(row_metadata_bytes(&stage))
                .saturating_add(BATCH_MATERIALIZE_OVERHEAD_BYTES);
            if used.saturating_add(charge) > max_bytes {
                if !rows.is_empty() {
                    self.push_pending_front(stage);
                    closing = ClosingReason::MaterializeLimit;
                    break;
                }
                if stage.len() == 1 {
                    super::super::bound("checkpoint single-row workspace", charge, max_bytes)?;
                }
                let next_chunk = (stage.len() / 2).max(1);
                self.push_pending_front(stage);
                target_chunk = next_chunk;
                continue;
            }
            used = used.saturating_add(charge);
            rows.extend(stage);
            batches.push(batch);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let joined = if batches.len() == 1 {
            batches.pop().expect("single materialized batch")
        } else {
            let schema = batches[0].schema();
            concat_batches(&schema, batches.iter()).map_err(super::super::corrupt)?
        };
        if rows.len() == max_rows {
            closing = ClosingReason::RowLimit;
        } else if used == max_bytes {
            closing = ClosingReason::MaterializeLimit;
        }
        Ok(Some((rows, joined, closing)))
    }
}

/// The caller owns the checkpoint workspace and temporary directory until this
/// operation and all encoding observers finish. Files carry independent leases.
pub(crate) async fn encode<S: crate::storage::analytics::file_write::DataObjects + 'static>(
    view: Arc<crate::visibility::ReadView>,
    sorted: super::sort::Run,
    assignments: super::sort::Assignments,
    writer: Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    config: crate::common::config::CheckpointConfig,
) -> Result<LocalData, EngineError> {
    let format = view
        .history_format()
        .ok_or_else(|| super::super::corrupt("analytics format"))?;
    let rows_per_file = config.rows_per_file.min(
        crate::format::zonemap::selection::file_rows(format.limits())
            .map_err(super::format_error)?,
    );
    let sort_chunk = config.analytics_sort_chunk_bytes();
    let materialize_limit = config.analytics_materialize_bytes();
    let mut materializer = Materializer {
        assignments,
        reader: sorted.open_async(sort_chunk).await?,
        view: view.clone(),
        pending: VecDeque::new(),
    };
    let mut files = Vec::new();
    while let Some((rows, batch, closing)) =
        materializer.next(materialize_limit, rows_per_file).await?
    {
        let physical = physical(
            materializer.view.schema(),
            &batch,
            UInt64Array::from_iter_values(rows.iter().map(|row| row.csn)),
            UInt64Array::from_iter_values(rows.iter().map(|row| row.mutation)),
        )?;
        encode_block(
            &view,
            &writer,
            &mut files,
            &rows,
            batch,
            physical,
            (closing, None),
        )
        .await?;
    }
    Ok(LocalData { files, sorted })
}

/// Encode one bounded, ordered batch and retain final split-file metadata.
pub(crate) async fn encode_block<
    S: crate::storage::analytics::file_write::DataObjects + 'static,
>(
    view: &Arc<crate::visibility::ReadView>,
    writer: &Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    files: &mut Vec<LocalFile>,
    rows: &[super::sort::Row],
    batch: RecordBatch,
    physical: RecordBatch,
    (closing, rewrite): (
        ClosingReason,
        Option<crate::storage::analytics::file_write::RewritePolicy>,
    ),
) -> Result<(), EngineError> {
    let format = view
        .history_format()
        .ok_or_else(|| super::super::corrupt("analytics format"))?;
    let caps = format.limits().file_descriptor;
    let encoded = writer
        .encode_with_stats(physical, statistics::capacity(caps), rewrite)?
        .wait()
        .await?;
    let mut offset = 0_usize;
    for data in encoded {
        let length = data.rows() as usize;
        let end = offset
            .checked_add(length)
            .filter(|n| *n <= rows.len())
            .ok_or_else(|| super::super::corrupt("file split row coverage"))?;
        if length == 0 {
            return Err(super::super::corrupt("empty split data file"));
        }
        let file_rows = rows[offset..end].to_vec();
        let logical = batch.slice(offset, length);
        let definition = view.schema().clone();
        let floor = CanonicalFloor::batch(&definition, &logical, data.dynamic_layout.is_some());
        let encoded_file = data.clone();
        let statistics = writer
            .encode_artifact(caps.encoded, caps.decoded, move || {
                let mut proof = crate::format::PatchProof::default();
                for field in definition
                    .fields()
                    .iter()
                    .filter(|f| f.logical_type == crate::common::schema::LogicalType::Dynamic)
                {
                    let values = logical
                        .column_by_name(&field.name)
                        .ok_or_else(|| crate::checkpoint::corrupt("missing Dynamic base"))?;
                    let shape = proof.fields.entry(field.id).or_default();
                    for i in 0..values.len() {
                        let (s, w) = crate::storage::members::stored_shape(values, i)?;
                        shape.base = (shape.base.0.join(s), shape.base.1.max(w));
                    }
                }
                let stats = super::metadata::statistics(
                    &definition,
                    &logical,
                    caps,
                    encoded_file.dynamic_layout.as_ref(),
                    encoded_file.dynamic_stats.as_deref(),
                )?;
                let bytes = super::metadata::ipc(&stats, caps)?;
                // The file writer already bounded the encoded input. Measure the
                // staging decoder's own allocation bound before reserving it at freeze.
                let metadata = crate::format::zonemap::codec::inspect(
                    &bytes,
                    stats.schema_ref(),
                    crate::common::config::ArtifactCaps {
                        encoded: u64::MAX,
                        decoded: u64::MAX,
                    },
                    1,
                )
                .map_err(super::format_error)?;
                Ok(ArtifactBytes {
                    bytes,
                    metadata: (metadata, Arc::new(proof)),
                })
            })?
            .wait()
            .await?;
        let sparse_rows = file_rows.clone();
        let sparse = writer
            .encode_artifact(caps.encoded, caps.decoded, move || {
                Ok(ArtifactBytes {
                    bytes: super::metadata::ipc(&super::metadata::sparse(&sparse_rows)?, caps)?,
                    metadata: (),
                })
            })?
            .wait()
            .await?
            .file;
        let mut blooms = Vec::new();
        for key_id in format.layout().bloom_keys() {
            let logical = batch.slice(offset, length);
            let definition = view.schema().clone();
            let key_id = *key_id;
            let bloom = writer
                .encode_artifact(caps.encoded, caps.decoded, move || {
                    let codec = KeyCodec::new(definition.limits());
                    let bound = codec
                        .bind(&definition, &logical)
                        .map_err(super::super::key_error)?;
                    let mut scratch = Vec::new();
                    let bytes =
                        bloom::encode_with(logical.num_rows() as u64, caps.encoded, |insert| {
                            for row in 0..logical.num_rows() {
                                bound
                                    .encode_named_key_into(key_id, row, &mut scratch)
                                    .map_err(super::super::key_error)?;
                                insert(&scratch);
                            }
                            Ok(())
                        })?;
                    Ok(ArtifactBytes {
                        bytes,
                        metadata: (),
                    })
                })?
                .wait()
                .await?
                .file;
            blooms.push((key_id, Some(bloom)));
        }
        let rows_count = data.rows();
        let data_length = data.length();
        files.push(LocalFile {
            closing: data.closing.unwrap_or(closing),
            floor,
            id: crate::common::identity::fresh_id(),
            rows: rows_count,
            length: data_length,
            data: Some(data),
            statistics: statistics.file,
            proof: statistics.metadata.1,
            statistics_block: statistics.metadata.0.0,
            statistics_bytes: statistics.metadata.0.1,
            sparse: Some(sparse),
            blooms,
            cluster_min: file_rows[0].cluster.clone(),
            cluster_max: file_rows[length - 1].cluster.clone(),
        });
        offset = end;
    }
    if offset != rows.len() {
        return Err(super::super::corrupt("incomplete encoded winner rows"));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::OnceLock;

    use arrow_array::BinaryArray;

    use super::*;
    use crate::common::config::CheckpointConfig;
    use crate::domain::record::{
        CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    };
    use crate::storage::runs::{RawRecord, RunPin};
    use crate::visibility::ReadView;

    #[tokio::test]
    async fn t4_materializer_single_row_fallback_does_not_overcharge_parent_batch() {
        let dir = tempfile::tempdir().unwrap();
        let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
            "name": "mat_single_row",
            "columns": {"id": {"type": "int64"}, "blob": {"type": "binary"}},
            "keys": {"pk": ["id"]},
            "primary_key": "pk"
        }))
        .unwrap();
        let identity = crate::api::TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        };
        let definition = Arc::new(spec.compile(identity.clone(), &Default::default()).unwrap());
        // 64 rows * 4 KiB = ~256 KiB total parent batch, ~4 KiB per single compact row.
        let ids: Vec<i64> = (0..64).collect();
        let blobs: Vec<Vec<u8>> = (0..64).map(|i| vec![i as u8; 4096]).collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("blob", DataType::Binary, false),
        ]));
        let payload = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(ids)),
                Arc::new(BinaryArray::from_iter_values(
                    blobs.iter().map(Vec::as_slice),
                )),
            ],
        )
        .unwrap();
        let parent_bytes = payload.get_array_memory_size() as u64;
        assert!(parent_bytes > 200_000);
        let mutations: Vec<Mutation> = (0..64_u64)
            .map(|row| Mutation {
                primary_key: vec![1, 3, 0, 0, 0, 0, 0, 0, 0, row as u8],
                kind: MutationKind::Put,
                payload_row: Some(row),
            })
            .collect();
        let raw = Arc::new(RawRecord {
            record: CommitRecord {
                csn: 1,
                schema_version: 1,
                body: CommitBody::Data {
                    path_effect: None,
                    operation_id: "op-1".into(),
                    request_digest: [0; 32],
                    effect_digest: None,
                    result: OperationResult {
                        status: OperationStatus::Succeeded,
                        csn: 1,
                        observed_checkpoint: 0,
                        affected_rows: 64,
                    },
                    mutations,
                    payload: Some(payload),
                },
            },
            q_workspace: 0,
            q_lease: None,
            run: crate::common::identity::RunId::fresh(),
            logical_bytes: parent_bytes,
            cumulative_bytes: parent_bytes,
            cumulative_remap: Default::default(),
            cumulative_mutations: 64,
            cumulative_results: 1,
            retention: Arc::new(crate::storage::Retention::new(None)),
            committed_at: std::time::Instant::now(),
            tail_bounds: OnceLock::new(),
        });
        let tail = RunPin::from_records(identity, 0, vec![raw]);
        let view = Arc::new(ReadView {
            reader: None,
            schema: definition,
            history_format: None,
            base: None,
            protection: None,
            directories: None,
            view_generation: 0,
            indexed_csn: 1,
            roots: Arc::new(crate::index::IndexSnapshot::default()),
            tail,
        });

        let rows: Vec<super::super::sort::Row> = (0..4_u64)
            .map(|i| super::super::sort::Row {
                cluster: vec![i as u8],
                primary: vec![i as u8],
                csn: 1,
                mutation: i,
                payload_row: i,
            })
            .collect();
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let mut build_dir =
            super::super::super::build::Directory::reserved(dir.path().join("runs"), permit);
        std::fs::create_dir(&build_dir.path).unwrap();
        let mut iter = rows.into_iter();
        let run =
            super::super::sort::emit(&mut build_dir, &CheckpointConfig::default(), 4096, || {
                Ok(iter.next())
            })
            .unwrap();

        let mut materializer = Materializer {
            assignments: Default::default(),
            reader: run.open_async(4096).await.unwrap(),
            view,
            pending: VecDeque::new(),
        };
        // Budget fits compact single-row batches (~4 KiB) easily, but is far smaller than
        // the ~256 KiB parent batch. A zero-copy slice(start, 1) overcharges parent_bytes.
        let max_bytes = 32_768_u64;
        let mut total = 0usize;
        while let Some((got_rows, batch, _)) = materializer.next(max_bytes, 64).await.unwrap() {
            assert_eq!(got_rows.len(), batch.num_rows());
            assert!((batch.get_array_memory_size() as u64) <= max_bytes);
            total += batch.num_rows();
        }
        assert_eq!(total, 4);
        build_dir.cleanup().unwrap();
    }
}
