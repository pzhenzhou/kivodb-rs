use std::io::{self, Write};
use std::sync::Arc;

use arrow_array::{Array, RecordBatch, RecordBatchOptions, StructArray};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use thiserror::Error;
use vortex::array::VortexSessionExecute;
use vortex::array::stream::ArrayStreamExt;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex::io::runtime::Handle;
use vortex::io::{IoBuf, VortexWrite};
use vortex::session::VortexSession;

use super::segment_checksum::{self, ChecksumStrategy};
use crate::common::config::StorageLimits;

const SCHEMA_KEY: &str = "kivodb.arrow-schema/1";

/// Failures do not publish an artifact or advance any checkpoint boundary.
#[derive(Debug, Error)]
pub enum StorageError {
    #[error("invalid storage input: {0}")]
    InvalidInput(String),
    #[error("unsupported storage type: {0}")]
    Unsupported(String),
    #[error("checkpoint {resource} exceeds limit {limit}")]
    ResourceExhausted {
        resource: &'static str,
        limit: usize,
    },
    #[error("checkpoint encoding failed: {0}")]
    Encoding(String),
    #[error("corrupt checkpoint artifact: {0}")]
    Corruption(String),
}

pub(super) fn bound(resource: &'static str, size: usize, limit: usize) -> Result<(), StorageError> {
    if size > limit {
        return Err(StorageError::ResourceExhausted { resource, limit });
    }
    Ok(())
}

pub(super) fn invalid(error: impl std::fmt::Display) -> StorageError {
    StorageError::InvalidInput(error.to_string())
}

fn corrupt(error: impl std::fmt::Display) -> StorageError {
    StorageError::Corruption(error.to_string())
}

/// A reusable codec with an injected execution owner. It creates no runtime.
///
/// The owner must keep `runtime` alive, bound CPU work before scheduling, and
/// retain accepted codec calls through completion. Invoke the codec on bounded
/// maintenance workers: Arrow import/export and validation also consume CPU in
/// the calling task. These methods perform no remote I/O or publication.
pub struct VortexCodec {
    session: VortexSession,
    limits: StorageLimits,
}

impl VortexCodec {
    /// Bind validated limits to the execution handle owned by composition.
    pub fn new(limits: StorageLimits, runtime: Handle) -> Result<Self, StorageError> {
        limits.validate().map_err(invalid)?;
        Ok(Self {
            session: segment_checksum::vortex_session(runtime),
            limits,
        })
    }

    /// Encode an already normalized physical batch in its supplied row order.
    /// The checkpoint owner chooses winners and final file ordinals beforehand.
    /// Dynamic columns must use unshredded Variant; this is not Put conversion.
    pub async fn encode(&self, batch: RecordBatch) -> Result<Vec<u8>, StorageError> {
        self.validate_batch(&batch)?;
        let schema = batch.schema();
        let metadata = self.encode_schema(&schema)?;
        let array = self
            .session
            .arrow()
            .from_arrow_record_batch(batch, &super::variant::storage_schema(&schema))
            .map_err(|e| StorageError::Encoding(e.to_string()))?;
        let mut sink = BoundedSink::new(self.limits.max_file_bytes);
        let result = self
            .session
            .write_options()
            .with_metadata_segment(SCHEMA_KEY, ByteBuffer::from(metadata))
            .with_strategy(Arc::new(ChecksumStrategy::new(
                WriteStrategyBuilder::from_session(&self.session).build(),
            )))
            .write(&mut sink, array.to_array_stream())
            .await;
        if sink.exceeded {
            return Err(StorageError::ResourceExhausted {
                resource: "file bytes",
                limit: self.limits.max_file_bytes,
            });
        }
        result.map_err(|e| StorageError::Encoding(e.to_string()))?;
        Ok(sink.bytes)
    }

    /// Restore a complete checkpoint file against a pinned manifest descriptor.
    /// The caller must verify object identity and digest before this call. Schema,
    /// row count, and physical dtype must all agree before data materialization.
    /// This is a recovery primitive, not a query execution interface.
    pub async fn restore(
        &self,
        bytes: Vec<u8>,
        schema: SchemaRef,
        rows: usize,
    ) -> Result<RecordBatch, StorageError> {
        bound("file bytes", bytes.len(), self.limits.max_file_bytes)?;
        bound("rows", rows, self.limits.max_rows)?;
        self.validate_schema(&schema)?;
        let file = self
            .session
            .open_options()
            .include_metadata()
            .open_buffer(ByteBuffer::from(bytes))
            .map_err(corrupt)?;
        segment_checksum::require_checksums(&file).map_err(corrupt)?;
        let metadata = file
            .metadata_segment(SCHEMA_KEY)
            .ok_or_else(|| corrupt("missing physical schema"))?;
        bound("schema bytes", metadata.len(), self.limits.max_schema_bytes)?;
        // The pinned Arrow writer sorts metadata keys. Compare the complete
        // versioned encoding instead of parsing untrusted IPC lengths or
        // allowing the file to supply its own schema authority.
        if metadata.as_slice() != self.encode_schema(&schema)?.as_slice() {
            return Err(corrupt("physical schema mismatch"));
        }
        let expected = Arc::new(super::variant::storage_schema(&schema));
        let physical = self
            .session
            .arrow()
            .to_arrow_schema(file.dtype())
            .map_err(corrupt)?;
        let storage = super::shredding::file_schema(&expected, &physical);
        let dtype = self
            .session
            .arrow()
            .from_arrow_schema(&storage)
            .map_err(corrupt)?;
        if file.row_count() != rows as u64 || file.dtype() != &dtype {
            return Err(corrupt("manifest rows or dtype mismatch"));
        }
        if rows == 0 {
            // The verified empty relation is fully described by the pinned
            // schema; no scan is needed.
            return Ok(RecordBatch::new_empty(schema));
        }
        let array = file
            .scan()
            .map_err(corrupt)?
            .into_array_stream()
            .map_err(corrupt)?
            .read_all()
            .await
            .map_err(corrupt)?;
        // Export the plain storage struct; the batch below attaches the
        // pinned schema, including the Variant extension, without a copy.
        let target = Field::new("", DataType::Struct(storage.fields().clone()), false);
        let arrow = self
            .session
            .arrow()
            .execute_arrow(
                array,
                Some(&target),
                &mut self.session.create_execution_ctx(),
            )
            .map_err(corrupt)?;
        let root = arrow
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| corrupt("data root is not a struct"))?;
        if root.null_count() != 0 || root.len() != rows {
            return Err(corrupt("invalid data root validity or length"));
        }
        let options = RecordBatchOptions::new().with_row_count(Some(rows));
        let batch = RecordBatch::try_new_with_options(
            schema.clone(),
            root.columns()
                .iter()
                .zip(schema.fields())
                .map(|(c, f)| super::shredding::decode(c.clone(), f))
                .collect::<Result<Vec<_>, _>>()
                .map_err(corrupt)?,
            &options,
        )
        .map_err(corrupt)?;
        self.validate_batch(&batch).map_err(|e| match e {
            StorageError::ResourceExhausted { .. } => e,
            _ => corrupt(e),
        })?;
        Ok(batch)
    }

    fn encode_schema(&self, schema: &Schema) -> Result<Vec<u8>, StorageError> {
        let mut sink = BoundedSink::new(self.limits.max_schema_bytes);
        let result = (|| {
            let mut writer = StreamWriter::try_new(&mut sink, schema)?;
            writer.finish()
        })();
        if sink.exceeded {
            return Err(StorageError::ResourceExhausted {
                resource: "schema bytes",
                limit: self.limits.max_schema_bytes,
            });
        }
        result.map_err(|e| StorageError::Encoding(e.to_string()))?;
        Ok(sink.bytes)
    }

    fn validate_schema(&self, schema: &Schema) -> Result<(), StorageError> {
        let mut fields = 0;
        let mut bytes = 0;
        count_metadata(schema.metadata(), &mut bytes, &self.limits)?;
        for field in schema.fields() {
            validate_field(field, 0, &mut fields, &mut bytes, &self.limits)?;
        }
        Ok(())
    }

    fn validate_batch(&self, batch: &RecordBatch) -> Result<(), StorageError> {
        self.validate_schema(&batch.schema())?;
        bound("rows", batch.num_rows(), self.limits.max_rows)?;
        // Conservative: Arrow can count shared buffers more than once. This is
        // an input-size check, not resource-lease accounting or an RSS limit.
        bound(
            "Arrow input bytes",
            batch.get_array_memory_size(),
            self.limits.max_input_bytes,
        )?;
        for (field, array) in batch.schema().fields().iter().zip(batch.columns()) {
            array.to_data().validate_full().map_err(invalid)?;
            super::variant::validate_array(field, array, &self.limits)?;
        }
        Ok(())
    }
}

fn validate_field(
    field: &Field,
    depth: usize,
    fields: &mut usize,
    bytes: &mut usize,
    limits: &StorageLimits,
) -> Result<(), StorageError> {
    bound("schema depth", depth, limits.max_depth)?;
    *fields = fields.saturating_add(1);
    bound("schema fields", *fields, limits.max_fields)?;
    *bytes = bytes.saturating_add(field.name().len());
    count_metadata(field.metadata(), bytes, limits)?;
    if let Some(extension) = field.metadata().get("ARROW:extension:name") {
        return super::variant::validate_field(field, extension);
    }
    match field.data_type() {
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
        | DataType::Binary => Ok(()),
        DataType::Decimal128(precision, scale)
            if (1..=38).contains(precision) && *scale >= 0 && *scale as u8 <= *precision =>
        {
            Ok(())
        }
        DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, zone)
            if zone.as_deref().is_none_or(|z| z == "UTC") =>
        {
            Ok(())
        }
        DataType::Struct(children) => {
            for child in children {
                validate_field(child, depth + 1, fields, bytes, limits)?;
            }
            Ok(())
        }
        DataType::List(child) => validate_field(child, depth + 1, fields, bytes, limits),
        _ => Err(StorageError::Unsupported(format!(
            "Arrow type of {}",
            field.name()
        ))),
    }
}

fn count_metadata(
    metadata: &std::collections::HashMap<String, String>,
    bytes: &mut usize,
    limits: &StorageLimits,
) -> Result<(), StorageError> {
    for (key, value) in metadata {
        *bytes = bytes.saturating_add(key.len()).saturating_add(value.len());
        bound("schema bytes", *bytes, limits.max_schema_bytes)?;
    }
    bound("schema bytes", *bytes, limits.max_schema_bytes)
}

struct BoundedSink {
    bytes: Vec<u8>,
    limit: usize,
    exceeded: bool,
}

impl BoundedSink {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::new(),
            limit,
            exceeded: false,
        }
    }

    fn append(&mut self, bytes: &[u8]) -> io::Result<()> {
        if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
            self.exceeded = true;
            return Err(io::Error::other("checkpoint output limit exceeded"));
        }
        self.bytes
            .try_reserve(bytes.len())
            .map_err(io::Error::other)?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

impl Write for BoundedSink {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.append(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl VortexWrite for BoundedSink {
    async fn write_all<B: IoBuf>(&mut self, bytes: B) -> io::Result<B> {
        self.append(bytes.as_slice())?;
        Ok(bytes)
    }

    async fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }

    async fn shutdown(&mut self) -> io::Result<()> {
        Ok(())
    }
}
