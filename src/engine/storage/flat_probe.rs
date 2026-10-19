//! Minimal uncompressed Vortex writer experiment. No production format switch.
use std::sync::Arc;

use arrow_array::{Array, RecordBatch};
use arrow_schema::DataType;
use vortex::arrow::ArrowSessionExt;
use vortex::file::WriteOptionsSessionExt;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::session::VortexSession;

use super::StorageError;

/// Structural input bounds for the single-chunk strategy. This tracks byte
/// components separately; it is not a quota or a process RSS estimate.
#[derive(Clone, Copy, Debug)]
pub(crate) struct FlatInput {
    pub retained_input: u64,
    pub array_nodes: u64,
    pub array_elements: u64,
    pub schema_bytes: u64,
    pub depth: u64,
}
impl FlatInput {
    pub fn inspect(batch: &RecordBatch) -> Result<Self, StorageError> {
        if batch.num_rows() == 0 || batch.num_columns() == 0 {
            return Err(StorageError::Unsupported(
                "flat probe requires a nonempty batch".into(),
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
                return Err(StorageError::Unsupported("flat probe depth".into()));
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
                _ => return Err(StorageError::Unsupported("flat probe input type".into())),
            }
            *nodes = nodes
                .checked_add(1)
                .ok_or(StorageError::ResourceExhausted {
                    resource: "flat array nodes",
                    limit: usize::MAX,
                })?;
            if *nodes > 4096 {
                return Err(StorageError::ResourceExhausted {
                    resource: "flat physical nodes",
                    limit: 4096,
                });
            }
            *elements =
                elements
                    .checked_add(data.len() as u64)
                    .ok_or(StorageError::ResourceExhausted {
                        resource: "flat elements",
                        limit: usize::MAX,
                    })?;
            for child in data.child_data() {
                visit(child, nodes, elements, depth + 1, maximum_depth)?;
            }
            Ok(())
        }
        fn extensions(field: &arrow_schema::Field, depth: u16) -> Result<(), StorageError> {
            if depth > crate::common::config::MAX_ANALYTICS_DATA_DEPTH {
                return Err(StorageError::Unsupported("flat probe schema depth".into()));
            }
            if let Some(name) = field.metadata().get("ARROW:extension:name") {
                if name != "arrow.parquet.variant" {
                    return Err(StorageError::Unsupported("flat probe extension".into()));
                }
                let DataType::Struct(fields) = field.data_type() else {
                    return Err(StorageError::Unsupported("flat Variant storage".into()));
                };
                if fields.len() != 2
                    || fields[0].name() != "metadata"
                    || fields[1].name() != "value"
                    || fields.iter().any(|f| *f.data_type() != DataType::Binary)
                {
                    return Err(StorageError::Unsupported(
                        "flat probe requires unshredded Variant".into(),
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
        // Bound schema serialization before building an IPC buffer. Arrow's
        // field size includes nested types, names and metadata capacities.
        let mut schema_memory = batch.schema_ref().fields().size() as u64;
        for (key, value) in batch.schema_ref().metadata() {
            schema_memory = schema_memory
                .checked_add((key.capacity() + value.capacity() + 64) as u64)
                .ok_or_else(|| StorageError::Encoding("schema size overflow".into()))?;
        }
        let schema_bytes = schema_memory
            .checked_mul(4)
            .and_then(|v| v.checked_add(nodes * 256))
            .and_then(|v| v.checked_add(4096))
            .ok_or_else(|| StorageError::Encoding("schema bound overflow".into()))?;
        Ok(Self {
            retained_input: batch.get_array_memory_size() as u64,
            array_nodes: nodes,
            array_elements: elements,
            schema_bytes,
            depth,
        })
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
) -> Result<vortex::file::WriteSummary, StorageError> {
    encode_bounded(
        session,
        batch,
        output,
        crate::common::config::FlatWriteLimits::correctness_profile(),
    )
    .await
}

pub(super) async fn encode_bounded<W: vortex::io::VortexWrite>(
    session: &VortexSession,
    batch: RecordBatch,
    output: &mut W,
    limits: crate::common::config::FlatWriteLimits,
) -> Result<vortex::file::WriteSummary, StorageError> {
    let input = FlatInput::inspect(&batch)?;
    let bound = crate::common::config::FlatEncodingBound::derive(
        input.retained_input,
        input.array_nodes,
        input.schema_bytes,
        input.depth,
    )
    .map_err(|e| StorageError::Encoding(e.to_string()))?;
    if !limits.admits(bound) {
        return Err(StorageError::ResourceExhausted {
            resource: "flat write admission",
            limit: limits.file_bytes.min(usize::MAX as u64) as usize,
        });
    }
    let schema = batch.schema();
    let mut metadata = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut metadata, &schema)
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    writer
        .finish()
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    drop(writer);
    if metadata.len() as u64 > input.schema_bytes {
        return Err(StorageError::Encoding(
            "IPC schema exceeds structural bound".into(),
        ));
    }
    let array = session
        .arrow()
        .from_arrow_record_batch(batch, &schema)
        .map_err(|e| StorageError::Encoding(e.to_string()))?;
    let audited = audit_array(session, &array, 0)?;
    if audited.nodes > bound.canonical_nodes
        || audited.buffers > 65535
        || audited.buffer_bytes > input.retained_input + bound.canonical_nodes * 128
    {
        return Err(StorageError::Unsupported(
            "flat serialization shape exceeds audited model".into(),
        ));
    }
    let mut draining = DrainSink {
        inner: output,
        first_error: None,
    };
    let result = session
        .write_options()
        .with_file_statistics(Vec::new())
        .with_metadata_segment(
            "kivodb.arrow-schema/1",
            vortex::buffer::ByteBuffer::from(metadata),
        )
        .with_strategy(Arc::new(FlatLayoutStrategy::default()))
        .write(&mut draining, array.to_array_stream())
        .await;
    // Every sink failure is deferred until Vortex has awaited its layout task.
    // Other writer errors occur before spawning, at the join, or after joining.
    if let Some(error) = draining.first_error {
        return Err(StorageError::Encoding(error.to_string()));
    }
    let summary = result.map_err(|e| StorageError::Encoding(e.to_string()))?;
    if summary.footer().segment_map().len() != 1 || summary.size() > bound.file_bytes {
        return Err(StorageError::Encoding(
            "flat file exceeds structural model".into(),
        ));
    }
    let segment = &summary.footer().segment_map()[0];
    let footer_bytes = summary.size() - segment.offset - u64::from(segment.length);
    if footer_bytes > bound.footer_bytes {
        return Err(StorageError::Encoding(
            "flat footer exceeds structural model".into(),
        ));
    }
    Ok(summary)
}

#[derive(Default)]
struct AuditedArray {
    nodes: u64,
    buffers: u64,
    buffer_bytes: u64,
}
fn audit_array(
    session: &VortexSession,
    array: &vortex::array::ArrayRef,
    depth: u64,
) -> Result<AuditedArray, StorageError> {
    use vortex::array::session::ArraySessionExt;
    use vortex::expr::stats::Stat;
    let id = array.encoding_id();
    if depth > 128
        || !matches!(
            id.as_str(),
            "vortex.struct"
                | "vortex.primitive"
                | "vortex.bool"
                | "vortex.varbin"
                | "vortex.list"
                | "vortex.ext"
                | "vortex.decimal"
                | "vortex.null"
                | "vortex.variant"
                | "vortex.parquet.variant"
                | "vortex.constant"
        )
    {
        return Err(StorageError::Unsupported(format!(
            "unaudited flat encoding {id}"
        )));
    }
    if id.as_str() == "vortex.constant" && !matches!(array.dtype(), vortex::dtype::DType::Bool(_)) {
        return Err(StorageError::Unsupported(
            "only boolean validity constants are audited".into(),
        ));
    }
    // Fresh imports belong exclusively to this experiment. Remove import-time
    // stats so arbitrary ScalarValue payloads cannot enter array serialization.
    for stat in [
        Stat::IsConstant,
        Stat::IsSorted,
        Stat::IsStrictSorted,
        Stat::Max,
        Stat::Min,
        Stat::Sum,
        Stat::NullCount,
        Stat::UncompressedSizeInBytes,
        Stat::NaNCount,
    ] {
        array.statistics().clear(stat);
    }
    let wire = session
        .array_serialize(array)
        .map_err(|e| StorageError::Encoding(e.to_string()))?
        .ok_or_else(|| StorageError::Unsupported("flat array serializer".into()))?;
    if wire.serialized_id != id || wire.metadata.len() > 32 || wire.buffers.len() > 2 {
        return Err(StorageError::Unsupported(format!(
            "unaudited flat wire representation {id}"
        )));
    }
    let mut result = AuditedArray {
        nodes: 1,
        buffers: wire.buffers.len() as u64,
        buffer_bytes: 0,
    };
    for buffer in wire.buffers {
        if buffer.alignment().as_usize() > 64 {
            return Err(StorageError::Unsupported("flat buffer alignment".into()));
        }
        result.buffer_bytes = result
            .buffer_bytes
            .checked_add(buffer.len() as u64)
            .ok_or_else(|| StorageError::Encoding("flat buffer size overflow".into()))?;
    }
    for child in wire.children {
        let child = audit_array(session, &child, depth + 1)?;
        result.nodes += child.nodes;
        result.buffers += child.buffers;
        result.buffer_bytes = result
            .buffer_bytes
            .checked_add(child.buffer_bytes)
            .ok_or_else(|| StorageError::Encoding("flat buffer size overflow".into()))?;
    }
    Ok(result)
}

/// Test prototype only. Deferred errors prevent early writer return while a
/// layout task owns buffers. Callers must retain and join the outer task too.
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
