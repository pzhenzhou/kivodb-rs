//! Segmented, compressed Vortex data file writer with per-segment CRC32C.
//! Admission and resource claims: docs/index-flat-write-bound.md.
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use vortex::arrow::ArrowSessionExt;
use vortex::file::{WriteOptionsSessionExt, WriteStrategyBuilder, WriteSummary};
use vortex::session::VortexSession;

use super::StorageError;
use super::segment_checksum::ChecksumStrategy;

/// Physical shape of one input batch. Admission compares it with configured
/// caps; it is not a quota or a process RSS estimate.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DataInput {
    pub retained_input: u64,
    pub array_nodes: u64,
    pub array_elements: u64,
    pub depth: u64,
}
impl DataInput {
    pub fn inspect(batch: &RecordBatch) -> Result<Self, StorageError> {
        if batch.num_rows() == 0 || batch.num_columns() == 0 {
            return Err(StorageError::Unsupported(
                "data write requires a nonempty batch".into(),
            ));
        }
        fn visit(
            data: &arrow_data::ArrayData,
            nodes: &mut u64,
            elements: &mut u64,
            depth: u64,
            maximum_depth: &mut u64,
        ) -> Result<(), StorageError> {
            *maximum_depth = (*maximum_depth).max(depth);
            if depth > u64::from(crate::common::config::MAX_ANALYTICS_DATA_DEPTH) {
                return Err(StorageError::Unsupported("data write depth".into()));
            }
            match data.data_type() {
                DataType::Null
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::UInt32
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
                | DataType::Utf8
                | DataType::Binary
                | DataType::Decimal128(_, _)
                | DataType::Timestamp(_, _)
                | DataType::Struct(_)
                | DataType::List(_) => {}
                _ => return Err(StorageError::Unsupported("data write input type".into())),
            }
            *nodes = nodes
                .checked_add(1)
                .ok_or(StorageError::ResourceExhausted {
                    resource: "data array nodes",
                    limit: usize::MAX,
                })?;
            if *nodes > 4096 {
                return Err(StorageError::ResourceExhausted {
                    resource: "data physical nodes",
                    limit: 4096,
                });
            }
            *elements =
                elements
                    .checked_add(data.len() as u64)
                    .ok_or(StorageError::ResourceExhausted {
                        resource: "data elements",
                        limit: usize::MAX,
                    })?;
            for child in data.child_data() {
                visit(child, nodes, elements, depth + 1, maximum_depth)?;
            }
            Ok(())
        }
        fn extensions(field: &arrow_schema::Field, depth: u16) -> Result<(), StorageError> {
            if depth > crate::common::config::MAX_ANALYTICS_DATA_DEPTH {
                return Err(StorageError::Unsupported("data write schema depth".into()));
            }
            if let Some(name) = field.metadata().get("ARROW:extension:name") {
                if name != "arrow.parquet.variant" {
                    return Err(StorageError::Unsupported("data write extension".into()));
                }
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(StorageError::Unsupported("data Variant storage".into()));
                };
                if fields.len() != 2
                    || fields[0].name() != "metadata"
                    || fields[1].name() != "value"
                    || fields.iter().any(|f| *f.data_type() != DataType::Binary)
                {
                    return Err(StorageError::Unsupported(
                        "data write requires unshredded Variant".into(),
                    ));
                }
            }
            match field.data_type() {
                DataType::Struct(fields) => {
                    for child in fields {
                        extensions(child, depth + 1)?;
                    }
                }
                DataType::List(child) => extensions(child, depth + 1)?,
                _ => {}
            }
            Ok(())
        }
        for field in batch.schema_ref().fields() {
            extensions(field, 1)?;
        }
        let (mut nodes, mut elements) = (1, batch.num_rows() as u64);
        let mut depth = 0;
        for array in batch.columns() {
            visit(&array.to_data(), &mut nodes, &mut elements, 1, &mut depth)?;
        }
        Ok(Self {
            retained_input: batch.get_array_memory_size() as u64,
            array_nodes: nodes,
            array_elements: elements,
            depth,
        })
    }

    /// Upper bound of the canonical Vortex form of this input. Vortex strings
    /// use 16-byte views where Arrow uses offsets. The encoded output is never
    /// larger than the canonical form, because the compressor keeps a scheme
    /// only when its result is smaller.
    pub fn canonical_bytes(&self) -> u64 {
        self.retained_input
            .saturating_add(self.array_elements.saturating_mul(16))
    }
}

#[cfg(test)]
pub(super) async fn encode(
    session: &VortexSession,
    batch: RecordBatch,
) -> Result<(Vec<u8>, u64), StorageError> {
    let mut output = Vec::new();
    let summary = encode_into(session, batch, &mut output).await?;
    Ok((output, summary.row_count()))
}

#[cfg(test)]
pub(super) async fn encode_into<W: vortex::io::VortexWrite>(
    session: &VortexSession,
    batch: RecordBatch,
    output: &mut W,
) -> Result<WriteSummary, StorageError> {
    encode_bounded(session, batch, output, 64 << 20).await
}

/// Write `batch` as one data file. `output` enforces the file byte cap; this
/// function checks the written footer against `footer_bytes`.
pub(super) async fn encode_bounded<W: vortex::io::VortexWrite>(
    session: &VortexSession,
    batch: RecordBatch,
    output: &mut W,
    footer_bytes: u64,
) -> Result<WriteSummary, StorageError> {
    DataInput::inspect(&batch)?;
    let schema = batch.schema();
    let mut metadata = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut metadata, &schema)
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    writer
        .finish()
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    drop(writer);
    let array = session
        .arrow()
        .from_arrow_record_batch(batch, &super::variant::storage_schema(&schema))
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    let mut draining = DrainSink {
        inner: output,
        first_error: None,
    };
    let result = session
        .write_options()
        // Nested Variant has no min/max builder in Vortex 0.90. Zone maps
        // inside the layout keep per-block statistics.
        .with_file_statistics(Vec::new())
        .with_metadata_segment(
            "kivodb.arrow-schema/1",
            vortex::buffer::ByteBuffer::from(metadata),
        )
        .with_strategy(Arc::new(ChecksumStrategy::new(
            WriteStrategyBuilder::from_session(session).build(),
        )))
        .write(&mut draining, array.to_array_stream())
        .await;
    // Every sink failure is deferred until Vortex has awaited its layout task.
    // Other writer errors occur before spawning, at the join, or after joining.
    if let Some(error) = draining.first_error {
        return Err(StorageError::Encoding(error.to_string()));
    }
    let summary = result.map_err(|e| StorageError::Encoding(e.to_string()))?;
    let data_end = summary
        .footer()
        .segment_map()
        .iter()
        .map(|segment| segment.offset + u64::from(segment.length))
        .max()
        .unwrap_or(0);
    if summary.size().saturating_sub(data_end) > footer_bytes {
        return Err(StorageError::ResourceExhausted {
            resource: "data file footer",
            limit: footer_bytes.min(usize::MAX as u64) as usize,
        });
    }
    Ok(summary)
}

/// Deferred errors prevent early writer return while a layout task owns
/// buffers. Callers must retain and join the outer task too.
struct DrainSink<'a, W> {
    inner: &'a mut W,
    first_error: Option<std::io::Error>,
}
impl<W: vortex::io::VortexWrite> vortex::io::VortexWrite for DrainSink<'_, W> {
    async fn write_all<B: vortex::io::IoBuf>(&mut self, buffer: B) -> std::io::Result<B> {
        if self.first_error.is_none() {
            // Keep the original IoBuf so an error cannot consume its ownership.
            // A fixed copy buffer also bounds the Tokio file adapter's copy.
            for chunk in buffer.as_slice().chunks(64 << 10) {
                let copy = vortex::buffer::ByteBuffer::copy_from(chunk);
                if let Err(error) = self.inner.write_all(copy).await {
                    self.first_error = Some(error);
                    break;
                }
            }
        }
        Ok(buffer)
    }

    async fn flush(&mut self) -> std::io::Result<()> {
        if self.first_error.is_none()
            && let Err(error) = self.inner.flush().await
        {
            self.first_error = Some(error);
        }
        Ok(())
    }

    async fn shutdown(&mut self) -> std::io::Result<()> {
        if self.first_error.is_none()
            && let Err(error) = self.inner.shutdown().await
        {
            self.first_error = Some(error);
        }
        Ok(())
    }
}
