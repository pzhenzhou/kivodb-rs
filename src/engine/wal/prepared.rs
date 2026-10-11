//! Crate-private checked bridge for undecided Engine preparation.
use super::backend::KivoWalEntry;
use super::codec::{DataInput, PreparedData, invalid, limit};
use super::store::{PreparedAppend, RecordBinding};
use super::*;
use crate::common::config::WalConfig;

pub(crate) struct PutPayload {
    data: PreparedData,
    identity: LogIdentity,
    schema_version: u64,
}
pub(crate) struct EncodedPut {
    identity: LogIdentity,
    schema_version: u64,
    revision: u64,
    bytes: Vec<u8>,
}
impl EncodedPut {
    pub(crate) fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}
impl PutPayload {
    pub(crate) fn new(
        identity: LogIdentity,
        schema_version: u64,
        operation: String,
        digest: [u8; 32],
        mutations: Vec<Mutation>,
        batch: arrow_array::RecordBatch,
        config: &WalConfig,
    ) -> Result<Self, WalError> {
        let data = PreparedData::new(
            DataInput {
                identity: identity.clone(),
                schema_version,
                operation_id: operation,
                request_digest: digest,
                mutations,
                payload: Some(batch),
            },
            config,
        )?;
        Ok(Self {
            data,
            identity,
            schema_version,
        })
    }

    pub(crate) fn size_hint(&self) -> Result<u64, WalError> {
        self.data.size_hint()
    }

    // Borrowing permits FIFO suffix reassignment without reencoding IPC.
    pub(crate) fn finalize(&self, result: OperationResult) -> Result<EncodedPut, WalError> {
        Ok(EncodedPut {
            identity: self.identity.clone(),
            schema_version: self.schema_version,
            revision: result.revision,
            bytes: self.data.finalize(result)?,
        })
    }
}
pub(super) fn group(
    records: Vec<EncodedPut>,
    config: &WalConfig,
) -> Result<PreparedAppend, WalError> {
    let identity = records
        .first()
        .ok_or_else(|| invalid("empty prepared group"))?
        .identity
        .clone();
    limit(
        "group records",
        records.len() as u64,
        config.max_group_records as u64,
    )?;
    let mut entries = Vec::with_capacity(records.len());
    let mut bindings = Vec::with_capacity(records.len());
    let mut encoded_bytes = 0_u64;
    for record in records {
        if record.identity != identity {
            return Err(invalid("mixed prepared history"));
        }
        encoded_bytes = encoded_bytes
            .checked_add(record.len())
            .ok_or_else(|| invalid("prepared size overflow"))?;
        limit("group bytes", encoded_bytes, config.max_group_bytes)?;
        limit(
            "backend bytes",
            encoded_bytes.saturating_add(16 * (entries.len() as u64 + 1)),
            i32::MAX as u64,
        )?;
        bindings.push(RecordBinding {
            revision: record.revision,
            schema_version: record.schema_version,
            definition: None,
        });
        let mut entry = KivoWalEntry::new();
        entry.index = record.revision;
        entry.record = record.bytes;
        entries.push(entry);
    }
    Ok(PreparedAppend {
        identity,
        bindings,
        entries,
        encoded_bytes,
    })
}
