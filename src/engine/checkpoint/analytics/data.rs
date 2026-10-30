//! Physical rows and admission share the same encoder shape and history limits.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};

use crate::common::config::{FileWriteConfig, FlatEncodingBound};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::index::KeyCodec;
use crate::storage::analytics::HistoryFormat;
use crate::storage::analytics::file_write::ArtifactBytes;
use crate::storage::flat_probe::FlatInput;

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
    definition: &TableDef,
    batch: &RecordBatch,
    format: &HistoryFormat,
    writer: &FileWriteConfig,
    checkpoint: &crate::common::config::CheckpointConfig,
) -> Result<(), EngineError> {
    if !format.layout().matches(definition) {
        return Err(super::super::corrupt("analytics admission history"));
    }
    let codec = KeyCodec::new(definition.limits());
    // Keep only actual tuple lengths after validating each permutation.
    let mut key_bytes: Vec<u64> = codec
        .encode_layout_primary(definition, batch, format.layout())
        .map_err(super::super::key_error)?
        .into_iter()
        .map(|r| r.key.as_bytes().len() as u64)
        .collect();
    for (bytes, row) in key_bytes.iter_mut().zip(
        codec
            .encode_layout_cluster(definition, batch, format.layout())
            .map_err(super::super::key_error)?,
    ) {
        *bytes += row.key.as_bytes().len() as u64;
    }
    let complete = physical(
        definition,
        batch,
        UInt64Array::from(vec![u64::MAX; batch.num_rows()]),
        UInt64Array::from(vec![u64::MAX; batch.num_rows()]),
    )?;
    if fits(&complete, format, writer)?
        && complete.get_array_memory_size() as u64
            + 256
            + key_bytes.iter().copied().max().unwrap_or(0)
            <= checkpoint.analytics_sort_chunk_bytes()
    {
        return Ok(());
    }
    drop(complete);
    for (row, key_bytes) in key_bytes.iter().enumerate() {
        let selected =
            arrow_select::take::take_record_batch(batch, &UInt64Array::from(vec![row as u64]))
                .map_err(super::super::corrupt)?;
        let physical = physical(
            definition,
            &selected,
            UInt64Array::from(vec![u64::MAX]),
            UInt64Array::from(vec![u64::MAX]),
        )?;
        if !fits(&physical, format, writer)?
            || physical.get_array_memory_size() as u64 + 256 + key_bytes
                > checkpoint.analytics_sort_chunk_bytes()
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
    let shape = FlatInput::inspect(batch).map_err(storage)?;
    let bound = FlatEncodingBound::derive(
        shape.retained_input,
        shape.array_nodes,
        shape.schema_bytes,
        shape.depth,
    )
    .map_err(|error| EngineError::InvalidInput {
        reason: error.to_string(),
    })?;
    let scratch = bound
        .scratch_bytes
        .saturating_add(shape.retained_input)
        .saturating_add(shape.array_elements.saturating_mul(16));
    Ok(shape.depth <= u64::from(format.limits().data_depth)
        && shape.array_nodes <= u64::from(format.limits().data_nodes)
        && bound.file_bytes <= writer.file_bytes
        && bound.footer_bytes <= writer.footer_bytes
        && shape.retained_input <= writer.input_bytes
        && scratch <= writer.scratch_bytes)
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
    pub id: String,
    pub data: Arc<crate::storage::analytics::file_write::EncodedFile>,
    pub statistics: RecordBatch,
    pub _statistics_lease: Arc<crate::resources::Lease>,
    pub sparse: Arc<crate::storage::analytics::file_write::EncodedFile>,
    pub blooms: Vec<(u64, Arc<crate::storage::analytics::file_write::EncodedFile>)>,
    pub cluster_min: Vec<u8>,
    pub cluster_max: Vec<u8>,
}
pub(crate) struct LocalData {
    pub files: Vec<LocalFile>,
    pub sorted: super::sort::Run,
}
struct Materializer {
    reader: super::sort::Reader,
    view: Arc<crate::visibility::ReadView>,
    pending: Option<(super::sort::Row, RecordBatch)>,
}
impl Materializer {
    fn next(
        &mut self,
        bytes: u64,
        count: usize,
    ) -> Result<Option<(Vec<super::sort::Row>, RecordBatch)>, EngineError> {
        let mut rows = Vec::new();
        let mut batches = Vec::new();
        let mut used = 0_u64;
        while rows.len() < count {
            let next = match self.pending.take() {
                Some(value) => Some(value),
                None => self
                    .reader
                    .next()?
                    .map(|row| {
                        let raw = self.view.tail().record(row.revision).ok_or_else(|| {
                            super::super::corrupt("missing captured winner revision")
                        })?;
                        let crate::domain::record::RecordBody::Data {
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
                        let compact = arrow_select::take::take_record_batch(
                            payload,
                            &UInt64Array::from(vec![row.payload_row]),
                        )
                        .map_err(super::super::corrupt)?;
                        Ok((row, compact))
                    })
                    .transpose()?,
            };
            let Some((row, batch)) = next else { break };
            let charge = batch.get_array_memory_size() as u64
                + row.cluster.len() as u64
                + row.primary.len() as u64
                + 256;
            super::super::bound("checkpoint single-row workspace", charge, bytes)?;
            if !rows.is_empty() && used.saturating_add(charge) > bytes {
                self.pending = Some((row, batch));
                break;
            }
            used += charge;
            rows.push(row);
            batches.push(batch);
        }
        if rows.is_empty() {
            return Ok(None);
        }
        let schema = batches[0].schema();
        let joined = arrow_select::concat::concat_batches(&schema, batches.iter())
            .map_err(super::super::corrupt)?;
        Ok(Some((rows, joined)))
    }
}

/// The caller owns the checkpoint workspace and temporary directory until this
/// operation and all encoding tickets finish. Files carry independent leases.
pub(crate) async fn encode<S: crate::storage::analytics::file_write::DataObjects + 'static>(
    view: Arc<crate::visibility::ReadView>,
    sorted: super::sort::Run,
    writer: Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    config: crate::common::config::CheckpointConfig,
) -> Result<LocalData, EngineError> {
    let chunk = config.analytics_sort_chunk_bytes();
    let materialized_view = view.clone();
    let (sorted, mut materializer) = tokio::task::spawn_blocking(move || {
        let reader = sorted.open(chunk)?;
        Ok::<_, EngineError>((
            sorted,
            Materializer {
                reader,
                view: materialized_view,
                pending: None,
            },
        ))
    })
    .await
    .map_err(super::super::worker_error)??;
    let mut files = Vec::new();
    loop {
        let rows_per_file = config.rows_per_file;
        let (returned, next) = tokio::task::spawn_blocking(move || {
            let next = materializer.next(chunk, rows_per_file).and_then(|next| {
                next.map(|(rows, batch)| {
                    let encoded = physical(
                        materializer.view.schema(),
                        &batch,
                        UInt64Array::from_iter_values(rows.iter().map(|r| r.revision)),
                        UInt64Array::from_iter_values(rows.iter().map(|r| r.mutation)),
                    )?;
                    Ok((rows, batch, encoded))
                })
                .transpose()
            });
            (materializer, next)
        })
        .await
        .map_err(super::super::worker_error)?;
        materializer = returned;
        let Some((rows, batch, physical)) = next? else {
            break;
        };
        encode_block(&view, &writer, &config, &mut files, rows, batch, physical).await?;
    }
    Ok(LocalData { files, sorted })
}

/// Encode one bounded, ordered batch and retain final split-file metadata.
pub(crate) async fn encode_block<
    S: crate::storage::analytics::file_write::DataObjects + 'static,
>(
    view: &Arc<crate::visibility::ReadView>,
    writer: &Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    config: &crate::common::config::CheckpointConfig,
    files: &mut Vec<LocalFile>,
    rows: Vec<super::sort::Row>,
    batch: RecordBatch,
    physical: RecordBatch,
) -> Result<(), EngineError> {
    let format = view
        .history_format()
        .ok_or_else(|| super::super::corrupt("analytics format"))?;
    let encoded = writer.encode(physical)?.wait().await?;
    let mut offset = 0_usize;
    for data in encoded {
        super::super::bound(
            "incremental data files",
            files.len() as u64 + 1,
            config.max_files as u64,
        )?;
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
        let caps = format.limits().file_descriptor;
        let statistics = writer
            .encode_artifact(caps.encoded, caps.decoded, move || {
                let stats = super::metadata::statistics(&definition, &logical, caps)?;
                Ok(ArtifactBytes {
                    bytes: super::metadata::ipc(&stats, caps)?,
                    metadata: stats,
                })
            })?
            .wait()
            .await?
            .metadata;
        let statistics_lease =
            writer.reserve_artifact_metadata(statistics.get_array_memory_size() as u64)?;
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
                    let keys = (0..logical.num_rows()).map(|row| {
                        bound
                            .encode_row(row as u64)
                            .map_err(super::super::key_error)?
                            .named
                            .into_iter()
                            .find(|(id, _)| *id == key_id)
                            .map(|(_, key)| key.as_bytes().to_vec())
                            .ok_or_else(|| super::super::corrupt("missing declared Bloom key"))
                    });
                    Ok(ArtifactBytes {
                        bytes: super::metadata::bloom(
                            logical.num_rows() as u64,
                            keys,
                            caps.encoded,
                        )?,
                        metadata: (),
                    })
                })?
                .wait()
                .await?
                .file;
            blooms.push((key_id, bloom));
        }
        files.push(LocalFile {
            id: crate::common::identity::fresh_id(),
            data,
            statistics,
            _statistics_lease: statistics_lease,
            sparse,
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
