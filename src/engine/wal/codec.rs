//! Versioned logical records. Backend framing and protobuf remain separate.
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fmt::Formatter;
use std::io::{self, Write};

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use serde::de::{DeserializeOwned, MapAccess, SeqAccess};
use serde::ser::SerializeSeq;
use serde::{Deserialize, Serialize};

use super::{
    CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    SchemaDefinition, TableHistory, WalError,
};
use crate::common::config::WalConfig;
use crate::common::identity::CommitSeq;
use crate::storage::ValidatedBatch;

#[path = "codec/decode.rs"]
mod decode;
mod path;
use decode::{check_ipc, decode_inner};

/// The envelope version changes mutation semantics, not metadata or IPC layout.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum EnvelopeVersion {
    DistinctKeys = 1,
    OrderedMutations = 2,
    MaterializedEffect = 3,
    Assignment = 4,
    Paths = 5,
}

impl TryFrom<u16> for EnvelopeVersion {
    type Error = WalError;

    fn try_from(version: u16) -> Result<Self, Self::Error> {
        match version {
            1 => Ok(Self::DistinctKeys),
            2 => Ok(Self::OrderedMutations),
            3 => Ok(Self::MaterializedEffect),
            4 => Ok(Self::Assignment),
            5 => Ok(Self::Paths),
            _ => Err(WalError::UnsupportedVersion {
                format: "envelope",
                version: version.into(),
            }),
        }
    }
}

pub(super) fn invalid(reason: impl Into<String>) -> WalError {
    WalError::InvalidInput {
        reason: reason.into(),
    }
}

pub(super) fn corrupt(reason: impl Into<String>) -> WalError {
    WalError::Corruption {
        identity: None,
        csn: None,
        reason: reason.into(),
    }
}

pub(super) fn limit(resource: &'static str, requested: u64, limit: u64) -> Result<(), WalError> {
    if requested > limit {
        Err(WalError::ResourceExhausted {
            resource,
            requested,
            limit,
        })
    } else {
        Ok(())
    }
}

pub(super) fn identity(id: &TableHistory) -> Result<(), WalError> {
    if id.table_id.is_empty() || id.history_id.is_empty() {
        return Err(invalid("empty table or history identity"));
    }
    Ok(())
}

pub(super) fn schema(schema: &SchemaDefinition) -> Result<(), WalError> {
    if schema.format_version != 1 {
        return Err(WalError::UnsupportedVersion {
            format: "schema",
            version: schema.format_version.into(),
        });
    }
    if !schema.definition.is_object() {
        return Err(invalid("schema definition must be an object"));
    }
    Ok(())
}

pub(super) fn apply_schema(
    schemas: &mut HashMap<u64, SchemaDefinition>,
    record: &CommitRecord,
) -> Result<(), WalError> {
    apply_schema_binding(
        schemas,
        record.schema_version,
        match &record.body {
            CommitBody::Schema { definition } => Some(definition),
            CommitBody::Data { .. } => None,
        },
    )
}

pub(super) fn apply_schema_binding(
    schemas: &mut HashMap<u64, SchemaDefinition>,
    version: u64,
    definition: Option<&SchemaDefinition>,
) -> Result<(), WalError> {
    match definition {
        Some(definition) => {
            if let Some(previous) = schemas.get(&version) {
                if previous != definition {
                    return Err(invalid("conflicting schema definition"));
                }
            } else {
                schemas.insert(version, definition.clone());
            }
        }
        None if !schemas.contains_key(&version) => {
            return Err(invalid("unknown schema version"));
        }
        _ => {}
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DataMetadata {
    table_id: String,
    #[serde(rename = "history_epoch")]
    history_id: String,
    #[serde(rename = "revision")]
    csn: CommitSeq,
    schema_version: u64,
    operation_id: String,
    request_digest: String,
    effect_digest: Option<String>,
    result: OperationResult,
    mutations: Vec<WireMutation>,
    payload_rows: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaMetadata {
    table_id: String,
    #[serde(rename = "history_epoch")]
    history_id: String,
    #[serde(rename = "revision")]
    csn: CommitSeq,
    schema_version: u64,
    schema_definition: SchemaDefinition,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct WireMutation {
    primary_key: String,
    kind: MutationKind,
    // Option accepts an explicit null. A missing field is rejected below by
    // deserializing through a required wrapper.
    #[serde(deserialize_with = "required_option")]
    payload_row: Option<u64>,
}

fn required_option<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    Option::deserialize(d)
}

/// Borrowed encoding has the same field order and values as owned decode values.
/// Mutation metadata and hexadecimal strings stream to the bounded JSON sink.
#[derive(Serialize)]
struct DataMetadataRef<'a> {
    table_id: &'a str,
    #[serde(rename = "history_epoch")]
    history_id: &'a str,
    #[serde(rename = "revision")]
    csn: CommitSeq,
    schema_version: u64,
    operation_id: &'a str,
    request_digest: Hex<'a>,
    #[serde(skip_serializing_if = "Option::is_none")]
    effect_digest: Option<Hex<'a>>,
    result: &'a OperationResult,
    mutations: MutationSequence<'a>,
    payload_rows: u64,
}

struct Hex<'a>(&'a [u8]);

impl fmt::Display for Hex<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        const DIGITS: &[u8] = b"0123456789abcdef";
        let mut buffer = [0; 512];
        for chunk in self.0.chunks(buffer.len() / 2) {
            for (byte, pair) in chunk.iter().zip(buffer.chunks_exact_mut(2)) {
                pair[0] = DIGITS[(byte >> 4) as usize];
                pair[1] = DIGITS[(byte & 15) as usize];
            }
            let text = std::str::from_utf8(&buffer[..chunk.len() * 2]).map_err(|_| fmt::Error)?;
            formatter.write_str(text)?;
        }
        Ok(())
    }
}

impl Serialize for Hex<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

struct MutationSequence<'a>(&'a [Mutation]);

impl Serialize for MutationSequence<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct MutationRef<'a> {
            primary_key: Hex<'a>,
            kind: MutationKind,
            payload_row: Option<u64>,
        }
        let mut sequence = serializer.serialize_seq(Some(self.0.len()))?;
        for mutation in self.0 {
            sequence.serialize_element(&MutationRef {
                primary_key: Hex(&mutation.primary_key),
                kind: mutation.kind,
                payload_row: mutation.payload_row,
            })?;
        }
        sequence.end()
    }
}

/// A bounded sink stops output growth during serialization, not after allocation.
struct Bounded {
    bytes: Vec<u8>,
    max: u64,
    exceeded: bool,
}

impl Bounded {
    fn new(max: u64) -> Self {
        Self {
            bytes: Vec::new(),
            max,
            exceeded: false,
        }
    }
}

impl Write for Bounded {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if (self.bytes.len() as u64).saturating_add(buf.len() as u64) > self.max {
            self.exceeded = true;
            return Err(io::Error::other("WAL encoding limit"));
        }
        self.bytes.extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(super) fn json<T: Serialize>(value: &T, max: u64) -> Result<Vec<u8>, WalError> {
    let mut output = Bounded::new(max);
    let result = serde_json::to_writer(&mut output, value);
    if output.exceeded {
        return Err(WalError::ResourceExhausted {
            resource: "record bytes",
            requested: max.saturating_add(1),
            limit: max,
        });
    }
    result.map_err(|_| invalid("cannot encode metadata JSON"))?;
    Ok(output.bytes)
}

// Check duplicate keys recursively, including caller-defined schema objects.
// The normal typed decode below also rejects unknown fields and wrong numbers.
struct UniqueJson;
impl<'de> Deserialize<'de> for UniqueJson {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Visitor;
        impl<'de> serde::de::Visitor<'de> for Visitor {
            type Value = UniqueJson;

            fn expecting(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
                f.write_str("JSON without duplicate keys")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<UniqueJson, A::Error> {
                let mut keys = HashSet::new();
                while let Some(key) = map.next_key::<String>()? {
                    if !keys.insert(key) {
                        return Err(serde::de::Error::custom("duplicate JSON field"));
                    }
                    map.next_value::<UniqueJson>()?;
                }
                Ok(UniqueJson)
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<UniqueJson, A::Error> {
                while seq.next_element::<UniqueJson>()?.is_some() {}
                Ok(UniqueJson)
            }

            fn visit_bool<E: serde::de::Error>(self, _: bool) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }

            fn visit_i64<E: serde::de::Error>(self, _: i64) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }

            fn visit_u64<E: serde::de::Error>(self, _: u64) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }

            fn visit_f64<E: serde::de::Error>(self, _: f64) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }

            fn visit_str<E: serde::de::Error>(self, _: &str) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }

            fn visit_unit<E: serde::de::Error>(self) -> Result<UniqueJson, E> {
                Ok(UniqueJson)
            }
        }
        d.deserialize_any(Visitor)
    }
}

pub(super) fn parse_json<T: DeserializeOwned>(
    bytes: &[u8],
    config: &WalConfig,
) -> Result<T, WalError> {
    limit("record bytes", bytes.len() as u64, config.max_record_bytes)?;
    serde_json::from_slice::<UniqueJson>(bytes)
        .map_err(|_| corrupt("invalid or duplicate JSON fields"))?;
    serde_json::from_slice(bytes).map_err(|_| corrupt("invalid metadata fields"))
}

fn validate(
    record: &CommitRecord,
    config: &WalConfig,
    version: EnvelopeVersion,
) -> Result<(), WalError> {
    if record.csn == 0 || record.schema_version == 0 {
        return Err(invalid("zero revision or schema version"));
    }
    match &record.body {
        CommitBody::Schema { definition } => schema(definition)?,
        CommitBody::Data {
            operation_id,
            result,
            mutations,
            payload,
            ..
        } => {
            if let CommitBody::Data {
                path_effect: Some(effect),
                ..
            } = &record.body
            {
                path::check(effect, mutations, payload.as_ref())?;
            }
            validate_result(version, record.csn, result, mutations, payload.as_ref())?;
            validate_data(operation_id, mutations, payload.as_ref(), config, version)?;
        }
    }
    Ok(())
}

fn validate_result(
    version: EnvelopeVersion,
    csn: CommitSeq,
    result: &OperationResult,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
) -> Result<(), WalError> {
    if csn == 0 || result.csn != csn || result.observed_checkpoint > csn {
        return Err(invalid("invalid result revision"));
    }
    if matches!(
        version,
        EnvelopeVersion::Assignment | EnvelopeVersion::Paths
    ) && result.affected_rows != mutations.len() as u64
    {
        return Err(invalid("assignment result count"));
    }
    if result.status == OperationStatus::ConditionNotMet
        && (!mutations.is_empty() || payload.is_some() || result.affected_rows != 0)
    {
        return Err(invalid("condition_not_met cannot have effects"));
    }
    Ok(())
}

fn validate_data(
    operation_id: &str,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
    config: &WalConfig,
    version: EnvelopeVersion,
) -> Result<(), WalError> {
    validate_data_shape(operation_id, mutations, payload, config, version)?;
    validate_arrays(payload)
}

fn validate_data_shape(
    operation_id: &str,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
    config: &WalConfig,
    version: EnvelopeVersion,
) -> Result<(), WalError> {
    if operation_id.is_empty() {
        return Err(invalid("empty operation identity"));
    }
    limit(
        "mutations",
        mutations.len() as u64,
        config.max_mutations as u64,
    )?;
    let rows = payload.map_or(0, RecordBatch::num_rows);
    if payload.is_some() && rows == 0 {
        return Err(invalid("empty payload must be absent"));
    }
    if matches!(
        version,
        EnvelopeVersion::Assignment | EnvelopeVersion::Paths
    ) {
        if (rows != mutations.len() && !(version == EnvelopeVersion::Paths && payload.is_none()))
            || mutations.iter().enumerate().any(|(i, m)| {
                m.kind != MutationKind::Patch
                    || m.primary_key.is_empty()
                    || m.payload_row != Some(i as u64)
            })
        {
            return Err(invalid("assignment payload order"));
        }
        if version == EnvelopeVersion::Paths {
            return Ok(());
        }
        if let Some(batch) = payload {
            let mut ids = HashSet::new();
            if batch.num_columns() == 0
                || batch.schema_ref().fields().iter().any(|field| {
                    field
                        .metadata()
                        .get("kivodb.field_id")
                        .and_then(|id| id.parse::<u64>().ok())
                        .is_none_or(|id| !ids.insert(id))
                })
            {
                return Err(invalid("assignment field identity"));
            }
        }
        return Ok(());
    }
    // Ordered records need no foreground duplicate-key index.
    let mut keys = (version == EnvelopeVersion::DistinctKeys).then(HashSet::new);
    let mut refs = HashSet::new();
    for m in mutations {
        if m.primary_key.is_empty()
            || keys
                .as_mut()
                .is_some_and(|keys| !keys.insert(&m.primary_key))
        {
            return Err(invalid("empty or duplicate primary key"));
        }
        match (m.kind, m.payload_row) {
            (MutationKind::Put, Some(row)) if row < rows as u64 && refs.insert(row) => {}
            (MutationKind::Delete, None) => {}
            _ => return Err(invalid("invalid or repeated payload row")),
        }
    }
    if refs.len() != rows {
        return Err(invalid("payload rows are not fully referenced"));
    }
    Ok(())
}

fn validate_arrays(payload: Option<&RecordBatch>) -> Result<(), WalError> {
    if let Some(batch) = payload {
        for array in batch.columns() {
            #[cfg(test)]
            crate::storage::batch_validation_probe::array();
            array
                .to_data()
                .validate_full()
                .map_err(|_| invalid("invalid Arrow array"))?;
        }
    }
    Ok(())
}

/// Immutable Data input before the table commit owner assigns a revision/result.
/// It contains every ordered mutation, including repeated keys.
pub struct DataInput<Payload = RecordBatch> {
    pub path_effect: Option<std::sync::Arc<crate::domain::path::PathEffect>>,
    pub identity: TableHistory,
    pub schema_version: u64,
    pub operation_id: String,
    pub request_digest: [u8; 32],
    pub effect_digest: Option<[u8; 32]>,
    pub mutations: Vec<Mutation>,
    pub payload: Option<Payload>,
}

/// Checked, owned IPC plus the exact input and limits that produced it.
/// No field can be replaced after preparation. This value owns no write lease
/// and reserves no revision; it can move between bounded CPU execution turns.
pub struct PreparedData {
    input: DataInput,
    ipc: Vec<u8>,
    ipc_decode_work: u64,
    config: WalConfig,
    version: EnvelopeVersion,
}

impl PreparedData {
    pub(super) fn mutations(&self) -> &[Mutation] {
        &self.input.mutations
    }

    pub(super) fn binding(&self) -> (TableHistory, u64) {
        (self.input.identity.clone(), self.input.schema_version)
    }

    pub(super) fn into_input(self) -> DataInput {
        self.input
    }

    pub(super) fn retained_bytes(&self) -> u64 {
        self.ipc.capacity() as u64
            + self
                .input
                .mutations
                .iter()
                .map(|m| m.primary_key.capacity() as u64 + 128)
                .sum::<u64>()
            + (self.input.identity.table_id.capacity()
                + self.input.identity.history_id.capacity()
                + self.input.operation_id.capacity()) as u64
            + 1024
    }

    pub(super) fn size_hint(&self) -> Result<u64, WalError> {
        struct Counter(u64);
        impl Write for Counter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.0 = self.0.saturating_add(bytes.len() as u64);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let input = &self.input;
        let result = OperationResult {
            status: OperationStatus::Succeeded,
            csn: u64::MAX,
            observed_checkpoint: 0,
            affected_rows: input.mutations.len() as u64,
        };
        let metadata = DataMetadataRef {
            table_id: &input.identity.table_id,
            history_id: &input.identity.history_id,
            csn: result.csn,
            schema_version: input.schema_version,
            operation_id: &input.operation_id,
            request_digest: Hex(&input.request_digest),
            effect_digest: input.effect_digest.as_ref().map(|d| Hex(d)),
            result: &result,
            mutations: MutationSequence(if input.path_effect.is_some() {
                &[]
            } else {
                &input.mutations
            }),
            payload_rows: input.payload.as_ref().map_or(0, |b| b.num_rows() as u64),
        };
        let mut count = Counter(28 + self.ipc.len() as u64);
        serde_json::to_writer(&mut count, &metadata).map_err(|_| invalid("metadata size hint"))?;
        Ok(count.0)
    }

    pub(super) fn ipc_bytes(&self) -> usize {
        self.ipc.len()
    }

    pub fn new(input: DataInput, config: &WalConfig) -> Result<Self, WalError> {
        let version = if input.path_effect.is_some() {
            EnvelopeVersion::Paths
        } else if input
            .mutations
            .first()
            .is_some_and(|m| m.kind == MutationKind::Patch)
        {
            EnvelopeVersion::Assignment
        } else if input.effect_digest.is_some() {
            EnvelopeVersion::MaterializedEffect
        } else {
            EnvelopeVersion::OrderedMutations
        };
        Self::with_version(input, config, version)
    }

    fn with_version(
        input: DataInput,
        config: &WalConfig,
        version: EnvelopeVersion,
    ) -> Result<Self, WalError> {
        Self::validate_input(&input, config, version)?;
        validate_arrays(input.payload.as_ref())?;
        Self::encode(input, config, version)
    }

    pub(super) fn validated(
        input: DataInput<ValidatedBatch>,
        config: &WalConfig,
    ) -> Result<Self, WalError> {
        Self::checked(input, config, false)
    }

    pub(super) fn checked(
        input: DataInput<ValidatedBatch>,
        config: &WalConfig,
        patch: bool,
    ) -> Result<Self, WalError> {
        let version = if input.path_effect.is_some() {
            EnvelopeVersion::Paths
        } else if patch {
            EnvelopeVersion::Assignment
        } else if input.effect_digest.is_some() {
            EnvelopeVersion::MaterializedEffect
        } else {
            EnvelopeVersion::OrderedMutations
        };
        let input = DataInput {
            path_effect: input.path_effect,
            identity: input.identity,
            schema_version: input.schema_version,
            operation_id: input.operation_id,
            request_digest: input.request_digest,
            effect_digest: input.effect_digest,
            mutations: input.mutations,
            payload: input.payload.map(ValidatedBatch::into_batch),
        };
        Self::validate_input(&input, config, version)?;
        Self::encode(input, config, version)
    }

    fn validate_input(
        input: &DataInput,
        config: &WalConfig,
        version: EnvelopeVersion,
    ) -> Result<(), WalError> {
        identity(&input.identity)?;
        if let Some(effect) = &input.path_effect {
            path::check(effect, &input.mutations, input.payload.as_ref())?;
        }
        if input.effect_digest.is_some()
            != matches!(
                version,
                EnvelopeVersion::MaterializedEffect
                    | EnvelopeVersion::Assignment
                    | EnvelopeVersion::Paths
            )
        {
            return Err(invalid("effect digest and envelope version differ"));
        }
        if input.schema_version == 0 {
            return Err(invalid("zero schema version"));
        }
        validate_data_shape(
            &input.operation_id,
            &input.mutations,
            input.payload.as_ref(),
            config,
            version,
        )?;
        Ok(())
    }

    fn encode(
        input: DataInput,
        config: &WalConfig,
        version: EnvelopeVersion,
    ) -> Result<Self, WalError> {
        // Reject oversized hexadecimal key metadata before encoding IPC.
        let key_bytes = input
            .mutations
            .iter()
            .try_fold(0u64, |n, m| {
                n.checked_add((m.primary_key.len() as u64).saturating_mul(2))
            })
            .ok_or_else(|| invalid("metadata size overflow"))?;
        limit("record bytes", key_bytes, config.max_record_bytes)?;

        let mut ipc = Bounded::new(body_limit(config)?);
        let mut ipc_decode_work = 0;
        if let Some(batch) = &input.payload {
            let encoded = (|| {
                let mut writer = StreamWriter::try_new(&mut ipc, batch.schema().as_ref())?;
                writer.write(batch)?;
                writer.finish()
            })();
            if ipc.exceeded {
                return Err(WalError::ResourceExhausted {
                    resource: "record bytes",
                    requested: config.max_record_bytes.saturating_add(1),
                    limit: config.max_record_bytes,
                });
            }
            encoded.map_err(|_| invalid("cannot encode Arrow IPC"))?;
            // Cache array decode work now. Finalization adds the exact envelope
            // length without encoding or scanning the IPC a second time.
            ipc_decode_work = check_ipc(&ipc.bytes, batch.num_rows() as u64, 0, config)?;
        }
        let ipc = match &input.path_effect {
            Some(effect) => {
                path::encode(effect, &input.mutations, &ipc.bytes, body_limit(config)?)?
            }
            None => ipc.bytes,
        };
        Ok(Self {
            input,
            ipc,
            ipc_decode_work,
            config: config.clone(),
            version,
        })
    }

    /// Bind a decision without new IPC work. A deferred FIFO suffix can be rebound.
    pub fn finalize(&self, result: OperationResult) -> Result<Vec<u8>, WalError> {
        let input = &self.input;
        validate_result(
            self.version,
            result.csn,
            &result,
            &input.mutations,
            input.payload.as_ref(),
        )?;
        let metadata = DataMetadataRef {
            table_id: &input.identity.table_id,
            history_id: &input.identity.history_id,
            csn: result.csn,
            schema_version: input.schema_version,
            operation_id: &input.operation_id,
            request_digest: Hex(&input.request_digest),
            effect_digest: input.effect_digest.as_ref().map(|d| Hex(d)),
            result: &result,
            mutations: MutationSequence(if input.path_effect.is_some() {
                &[]
            } else {
                &input.mutations
            }),
            payload_rows: input.payload.as_ref().map_or(0, |b| b.num_rows() as u64),
        };
        // Reserve the already-owned IPC size before constructing JSON output.
        let available = body_limit(&self.config)?
            .checked_sub(self.ipc.len() as u64)
            .ok_or_else(|| invalid("prepared IPC exceeds record limit"))?;
        // Serialize directly into the final envelope. The wire bytes stay the
        // same, but no temporary JSON Vec or metadata-to-envelope copy exists.
        let mut output = Bounded::new(24 + available);
        // Reserve from the known IPC and a conservative JSON size estimate.
        // Exact byte/decode limits still apply; this is only an allocation hint.
        let names = input
            .identity
            .table_id
            .len()
            .saturating_add(input.identity.history_id.len())
            .saturating_add(input.operation_id.len()) as u64;
        let reserve = input
            .mutations
            .iter()
            .fold(
                28_u64
                    .saturating_add(self.ipc.len() as u64)
                    .saturating_add(512)
                    .saturating_add(names.saturating_mul(6)),
                |size, mutation| {
                    size.saturating_add(100)
                        .saturating_add((mutation.primary_key.len() as u64).saturating_mul(2))
                },
            )
            .min(self.config.max_record_bytes);
        output
            .bytes
            .try_reserve_exact(reserve as usize)
            .map_err(|_| WalError::ResourceExhausted {
                resource: "envelope allocation",
                requested: reserve,
                limit: self.config.max_record_bytes,
            })?;
        output.bytes.resize(24, 0);
        let encoded = serde_json::to_writer(&mut output, &metadata);
        if output.exceeded {
            return Err(WalError::ResourceExhausted {
                resource: "record bytes",
                requested: self.config.max_record_bytes.saturating_add(1),
                limit: self.config.max_record_bytes,
            });
        }
        encoded.map_err(|_| invalid("cannot encode record metadata"))?;
        let metadata_len = output.bytes.len() - 24;

        let total = 28u64 + metadata_len as u64 + self.ipc.len() as u64;
        if input.payload.is_some() {
            let decode_work = total
                .checked_add(self.ipc_decode_work)
                .ok_or_else(|| invalid("decode size overflow"))?;
            limit("decode bytes", decode_work, self.config.max_decode_bytes)?;
        }
        let total = u32::try_from(total).map_err(|_| invalid("envelope size overflow"))?;
        let bytes = &mut output.bytes;
        bytes[..8].copy_from_slice(b"KIVOWAL1");
        bytes[8..10].copy_from_slice(&(self.version as u16).to_le_bytes());
        bytes[10..12].copy_from_slice(&1_u16.to_le_bytes());
        bytes[12..16].copy_from_slice(&total.to_le_bytes());
        bytes[16..20].copy_from_slice(&(metadata_len as u32).to_le_bytes());
        bytes[20..24].copy_from_slice(&(self.ipc.len() as u32).to_le_bytes());
        bytes
            .try_reserve_exact(self.ipc.len() + 4)
            .map_err(|_| invalid("cannot reserve envelope memory"))?;
        bytes.extend_from_slice(&self.ipc);
        bytes.extend_from_slice(&crc32c::crc32c(bytes).to_le_bytes());
        Ok(output.bytes)
    }
}

fn body_limit(config: &WalConfig) -> Result<u64, WalError> {
    limit("record bytes", config.max_record_bytes, u32::MAX as u64)?;
    config
        .max_record_bytes
        .checked_sub(28)
        .ok_or_else(|| invalid("record limit below envelope header"))
}

fn envelope(
    version: EnvelopeVersion,
    kind: u16,
    metadata: &[u8],
    payload: &[u8],
    config: &WalConfig,
) -> Result<Vec<u8>, WalError> {
    let total = 28u64
        .checked_add(metadata.len() as u64)
        .and_then(|n| n.checked_add(payload.len() as u64))
        .ok_or_else(|| invalid("envelope size overflow"))?;
    limit("record bytes", total, config.max_record_bytes)?;
    let total = u32::try_from(total).map_err(|_| invalid("envelope size overflow"))?;
    let mut output = Vec::with_capacity(total as usize);
    output.extend_from_slice(b"KIVOWAL1");
    output.extend_from_slice(&(version as u16).to_le_bytes());
    output.extend_from_slice(&kind.to_le_bytes());
    for len in [total, metadata.len() as u32, payload.len() as u32] {
        output.extend_from_slice(&len.to_le_bytes());
    }
    output.extend_from_slice(metadata);
    output.extend_from_slice(payload);
    output.extend_from_slice(&crc32c::crc32c(&output).to_le_bytes());
    Ok(output)
}

/// Consume input without cloning mutation vectors or keeping raw rows for fsync.
pub(super) fn encode_owned(
    id: TableHistory,
    record: CommitRecord,
    config: &WalConfig,
) -> Result<Vec<u8>, WalError> {
    encode_version(id, record, config, EnvelopeVersion::OrderedMutations)
}

fn encode_version(
    id: TableHistory,
    record: CommitRecord,
    config: &WalConfig,
    version: EnvelopeVersion,
) -> Result<Vec<u8>, WalError> {
    identity(&id)?;
    if record.csn == 0 || record.schema_version == 0 {
        return Err(invalid("zero revision or schema version"));
    }
    match record.body {
        CommitBody::Data {
            path_effect,
            operation_id,
            request_digest,
            effect_digest,
            result,
            mutations,
            payload,
        } => {
            validate_result(version, record.csn, &result, &mutations, payload.as_ref())?;
            let input = DataInput {
                path_effect,
                identity: id,
                schema_version: record.schema_version,
                operation_id,
                request_digest,
                effect_digest,
                mutations,
                payload,
            };
            let prepared = match version {
                EnvelopeVersion::OrderedMutations
                | EnvelopeVersion::MaterializedEffect
                | EnvelopeVersion::Assignment
                | EnvelopeVersion::Paths => PreparedData::new(input, config)?,
                EnvelopeVersion::DistinctKeys => {
                    PreparedData::with_version(input, config, version)?
                }
            };
            prepared.finalize(result)
        }
        CommitBody::Schema { definition } => {
            schema(&definition)?;
            let metadata = json(
                &SchemaMetadata {
                    table_id: id.table_id,
                    history_id: id.history_id,
                    csn: record.csn,
                    schema_version: record.schema_version,
                    schema_definition: definition,
                },
                body_limit(config)?,
            )?;
            envelope(version, 2, &metadata, &[], config)
        }
    }
}

#[cfg(test)]
pub(super) fn encode(
    id: &TableHistory,
    record: &CommitRecord,
    config: &WalConfig,
) -> Result<Vec<u8>, WalError> {
    encode_owned(id.clone(), record.clone(), config)
}

#[cfg(test)]
pub(super) fn encode_v1(
    id: &TableHistory,
    record: &CommitRecord,
    config: &WalConfig,
) -> Result<Vec<u8>, WalError> {
    encode_version(
        id.clone(),
        record.clone(),
        config,
        EnvelopeVersion::DistinctKeys,
    )
}

pub(super) fn decode(
    id: &TableHistory,
    csn: CommitSeq,
    bytes: &[u8],
    config: &WalConfig,
) -> Result<CommitRecord, WalError> {
    let result = decode_inner(id, csn, bytes, config);
    result.map_err(|error| match error {
        WalError::InvalidInput { reason } | WalError::Corruption { reason, .. } => {
            WalError::Corruption {
                identity: Some(id.clone()),
                csn: Some(csn),
                reason,
            }
        }
        other => other,
    })
}
