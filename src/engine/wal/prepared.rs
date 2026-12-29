//! Crate-private checked bridge for undecided Engine preparation.
use super::backend::KivoWalEntry;
use super::codec::{DataInput, PreparedData, invalid, limit};
use super::{codec, *};
use crate::common::config::WalConfig;
use crate::common::identity::CommitSeq;
use crate::storage::ValidatedBatch;

pub(crate) struct PutPayload {
    data: PreparedData,
}
pub(crate) struct EncodedPut {
    identity: TableHistory,
    schema_version: u64,
    csn: CommitSeq,
    bytes: Vec<u8>,
}
impl EncodedPut {
    pub(crate) fn len(&self) -> u64 {
        self.bytes.len() as u64
    }
}
impl PutPayload {
    #[cfg(test)]
    pub(crate) fn new(
        identity: TableHistory,
        schema_version: u64,
        operation: String,
        digest: [u8; 32],
        mutations: Vec<Mutation>,
        batch: arrow_array::RecordBatch,
        config: &WalConfig,
    ) -> Result<Self, WalError> {
        Self::materialized(
            DataInput {
                path_effect: None,
                identity,
                schema_version,
                operation_id: operation,
                request_digest: digest,
                effect_digest: None,
                mutations,
                payload: Some(batch),
            },
            config,
        )
    }

    #[cfg(test)]
    pub(crate) fn materialized(input: DataInput, config: &WalConfig) -> Result<Self, WalError> {
        let data = PreparedData::new(input, config)?;
        Ok(Self { data })
    }

    pub(crate) fn validated(
        input: DataInput<ValidatedBatch>,
        config: &WalConfig,
    ) -> Result<Self, WalError> {
        let data = PreparedData::validated(input, config)?;
        Ok(Self { data })
    }

    pub(crate) fn patch(
        input: DataInput<ValidatedBatch>,
        config: &WalConfig,
    ) -> Result<Self, WalError> {
        Ok(Self {
            data: PreparedData::checked(input, config, true)?,
        })
    }

    pub(crate) fn primary_keys(&self) -> impl ExactSizeIterator<Item = &[u8]> {
        self.data
            .mutations()
            .iter()
            .map(|mutation| mutation.primary_key.as_slice())
    }

    /// Only a selected envelope transfers its checked effects to the run.
    /// A deferred suffix still owns the input for revision reassignment.
    pub(crate) fn into_record(self, result: OperationResult) -> CommitRecord {
        let input = self.data.into_input();
        CommitRecord {
            csn: result.csn,
            schema_version: input.schema_version,
            body: CommitBody::Data {
                path_effect: input.path_effect,
                operation_id: input.operation_id,
                request_digest: input.request_digest,
                effect_digest: input.effect_digest,
                mutations: input.mutations,
                payload: input.payload,
                result,
            },
        }
    }

    pub(crate) fn retained_bytes(&self) -> u64 {
        self.data.retained_bytes()
    }

    pub(crate) fn size_hint(&self) -> Result<u64, WalError> {
        self.data.size_hint()
    }

    // Borrowing permits FIFO suffix reassignment without reencoding IPC.
    pub(crate) fn finalize(&self, result: OperationResult) -> Result<EncodedPut, WalError> {
        let (identity, schema_version) = self.data.binding();
        Ok(EncodedPut {
            identity,
            schema_version,
            csn: result.csn,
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
            csn: record.csn,
            schema_version: record.schema_version,
            definition: None,
        });
        let mut entry = KivoWalEntry::new();
        entry.index = record.csn;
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

/// State-dependent checks retained after the original rows have been encoded.
pub(super) struct RecordBinding {
    pub(super) csn: CommitSeq,
    pub(super) schema_version: u64,
    pub(super) definition: Option<SchemaDefinition>,
}

/// Checked envelopes retain schema bindings, but do not retain raw input rows.
/// Construction depends only on immutable input and the store's fixed limits.
pub(super) struct PreparedAppend {
    pub(super) identity: TableHistory,
    pub(super) bindings: Vec<RecordBinding>,
    pub(super) entries: Vec<KivoWalEntry>,
    pub(super) encoded_bytes: u64,
}

enum PendingEncoding {
    Data(codec::PreparedData, OperationResult),
    Schema(CommitRecord),
}
/// Payload preparation and decision finalization have independent CPU capacity.
pub(super) struct PreparedGroup {
    identity: TableHistory,
    records: Vec<(RecordBinding, PendingEncoding)>,
    config: WalConfig,
}
impl PreparedGroup {
    pub(super) fn new(input: AppendGroup, config: &WalConfig) -> Result<Self, WalError> {
        codec::identity(&input.identity)?;
        if input.records.is_empty() {
            return Err(invalid("empty append group"));
        }
        limit(
            "group records",
            input.records.len() as u64,
            config.max_group_records as u64,
        )?;
        let mut records = Vec::with_capacity(input.records.len());
        let mut ipc_bytes = 0_u64;
        for record in input.records {
            let binding = RecordBinding {
                csn: record.csn,
                schema_version: record.schema_version,
                definition: match &record.body {
                    CommitBody::Schema { definition } => Some(definition.clone()),
                    _ => None,
                },
            };
            let body = match record.body {
                CommitBody::Data {
                    path_effect,
                    operation_id,
                    request_digest,
                    effect_digest,
                    result,
                    mutations,
                    payload,
                } => {
                    if result.csn != record.csn {
                        return Err(invalid("record/result revision mismatch"));
                    }
                    PendingEncoding::Data(
                        codec::PreparedData::new(
                            codec::DataInput {
                                path_effect,
                                identity: input.identity.clone(),
                                schema_version: record.schema_version,
                                operation_id,
                                request_digest,
                                effect_digest,
                                mutations,
                                payload,
                            },
                            config,
                        )?,
                        result,
                    )
                }
                body => PendingEncoding::Schema(CommitRecord { body, ..record }),
            };
            if let PendingEncoding::Data(data, _) = &body {
                ipc_bytes = ipc_bytes.saturating_add(data.ipc_bytes() as u64);
                limit(
                    "prepared group IPC bytes",
                    ipc_bytes,
                    config.max_group_bytes,
                )?;
            }
            records.push((binding, body));
        }
        Ok(Self {
            identity: input.identity,
            records,
            config: config.clone(),
        })
    }

    pub(super) fn finalize(self) -> Result<PreparedAppend, WalError> {
        let config = &self.config;
        let mut encoded_bytes = 0u64;
        let mut wrapped_bytes = 0u64;
        let mut entries = Vec::with_capacity(self.records.len());
        let mut bindings = Vec::with_capacity(self.records.len());
        for (binding, body) in self.records {
            let bytes = match body {
                PendingEncoding::Data(data, result) => data.finalize(result)?,
                PendingEncoding::Schema(record) => {
                    codec::encode_owned(self.identity.clone(), record, config)?
                }
            };
            encoded_bytes = encoded_bytes
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("group byte overflow"))?;
            limit("group bytes", encoded_bytes, config.max_group_bytes)?;
            // Protobuf adds at most 16 bytes per entry (tag, index, length).
            wrapped_bytes = wrapped_bytes
                .checked_add(bytes.len() as u64 + 16)
                .ok_or_else(|| invalid("backend byte overflow"))?;
            limit("backend entry bytes", wrapped_bytes, i32::MAX as u64)?;
            let mut entry = KivoWalEntry::new();
            entry.index = binding.csn;
            entry.record = bytes;
            entries.push(entry);
            bindings.push(binding);
        }
        Ok(PreparedAppend {
            identity: self.identity,
            bindings,
            entries,
            encoded_bytes,
        })
    }
}

impl PreparedAppend {
    pub(super) fn new(input: AppendGroup, config: &WalConfig) -> Result<Self, WalError> {
        codec::identity(&input.identity)?;
        if input.records.is_empty() {
            return Err(invalid("empty append group"));
        }
        limit(
            "group records",
            input.records.len() as u64,
            config.max_group_records as u64,
        )?;
        let mut encoded_bytes = 0u64;
        let mut wrapped_bytes = 0u64;
        let mut entries = Vec::with_capacity(input.records.len());
        let mut bindings = Vec::with_capacity(input.records.len());
        for record in input.records {
            let binding = RecordBinding {
                csn: record.csn,
                schema_version: record.schema_version,
                definition: match &record.body {
                    CommitBody::Schema { definition } => Some(definition.clone()),
                    CommitBody::Data { .. } => None,
                },
            };
            let bytes = codec::encode_owned(input.identity.clone(), record, config)?;
            encoded_bytes = encoded_bytes
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("group byte overflow"))?;
            limit("group bytes", encoded_bytes, config.max_group_bytes)?;
            // Protobuf adds at most 16 bytes per entry (tag, index, length).
            wrapped_bytes = wrapped_bytes
                .checked_add(bytes.len() as u64 + 16)
                .ok_or_else(|| invalid("backend byte overflow"))?;
            limit("backend entry bytes", wrapped_bytes, i32::MAX as u64)?;
            let mut entry = KivoWalEntry::new();
            entry.index = binding.csn;
            entry.record = bytes;
            entries.push(entry);
            bindings.push(binding);
        }
        Ok(Self {
            identity: input.identity,
            bindings,
            entries,
            encoded_bytes,
        })
    }
}
