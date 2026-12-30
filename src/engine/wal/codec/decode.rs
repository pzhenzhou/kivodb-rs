//! Check the IPC framing and recover one logical record from a WAL envelope.
use std::io::Cursor;

use arrow_ipc::MessageHeader;
use arrow_ipc::reader::StreamReader;

use super::{
    CommitBody, CommitRecord, DataMetadata, EnvelopeVersion, Mutation, SchemaMetadata,
    TableHistory, WalConfig, WalError, corrupt, limit, parse_json, validate,
};
use crate::common::identity::CommitSeq;

fn unhex(text: &str) -> Result<Vec<u8>, WalError> {
    fn digit(byte: u8) -> Result<u8, WalError> {
        match byte {
            b'0'..=b'9' => Ok(byte - b'0'),
            b'a'..=b'f' => Ok(byte - b'a' + 10),
            _ => Err(corrupt("invalid lowercase hexadecimal value")),
        }
    }
    if !text.len().is_multiple_of(2) {
        return Err(corrupt("odd hexadecimal length"));
    }
    text.as_bytes()
        .chunks_exact(2)
        .map(|pair| Ok(digit(pair[0])? * 16 + digit(pair[1])?))
        .collect()
}

/// Validate framing and body sizes before Arrow allocates from encoded lengths.
pub(super) fn check_ipc(
    bytes: &[u8],
    rows: u64,
    envelope_bytes: u64,
    config: &WalConfig,
) -> Result<u64, WalError> {
    let mut rest = bytes;
    let mut messages = 0;
    let mut batches = 0;
    let mut decode_work = envelope_bytes;
    loop {
        if rest.len() < 8 || rest[..4] != [255; 4] {
            return Err(corrupt("incomplete IPC stream"));
        }
        let len =
            u32::from_le_bytes(rest[4..8].try_into().map_err(|_| corrupt("IPC length"))?) as usize;
        rest = &rest[8..];
        if len == 0 {
            if !rest.is_empty() || batches != 1 {
                return Err(corrupt("IPC must contain one batch and a final end marker"));
            }
            return Ok(decode_work);
        }
        let meta = rest
            .get(..len)
            .ok_or_else(|| corrupt("truncated IPC metadata"))?;
        let msg = arrow_ipc::root_as_message(meta).map_err(|_| corrupt("invalid IPC message"))?;
        let body_len =
            usize::try_from(msg.bodyLength()).map_err(|_| corrupt("negative IPC body length"))?;
        rest = rest
            .get(len..)
            .and_then(|r| r.get(body_len..))
            .ok_or_else(|| corrupt("truncated IPC body"))?;
        let batch = match msg.header_type() {
            MessageHeader::Schema if messages == 0 && body_len == 0 => None,
            MessageHeader::DictionaryBatch if messages > 0 && batches == 0 => {
                let dict = msg
                    .header_as_dictionary_batch()
                    .ok_or_else(|| corrupt("invalid IPC dictionary"))?;
                if dict.isDelta() {
                    return Err(corrupt("delta dictionary is not independent"));
                }
                Some(
                    dict.data()
                        .ok_or_else(|| corrupt("missing IPC dictionary data"))?,
                )
            }
            MessageHeader::RecordBatch if messages > 0 && batches == 0 => {
                batches += 1;
                let batch = msg
                    .header_as_record_batch()
                    .ok_or_else(|| corrupt("invalid IPC batch"))?;
                if batch.length() < 0 || batch.length() as u64 != rows {
                    return Err(corrupt("IPC row count mismatch"));
                }
                Some(batch)
            }
            _ => return Err(corrupt("unexpected IPC message")),
        };
        if let Some(batch) = batch {
            let rows =
                u64::try_from(batch.length()).map_err(|_| corrupt("negative IPC batch length"))?;
            limit("IPC array length", rows, config.max_decode_bytes / 8)?;
            if batch.compression().is_some() {
                return Err(corrupt("compressed IPC is unsupported"));
            }
            if let Some(nodes) = batch.nodes() {
                for node in nodes {
                    let n = u64::try_from(node.length())
                        .map_err(|_| corrupt("negative IPC node length"))?;
                    // Include element work even for zero-buffer arrays (for example Null).
                    decode_work = decode_work
                        .checked_add(
                            n.checked_mul(8)
                                .ok_or_else(|| corrupt("decode size overflow"))?,
                        )
                        .ok_or_else(|| corrupt("decode size overflow"))?;
                }
            }
            limit("decode bytes", decode_work, config.max_decode_bytes)?;
            if let Some(buffers) = batch.buffers() {
                for buffer in buffers {
                    let end = buffer
                        .offset()
                        .checked_add(buffer.length())
                        .ok_or_else(|| corrupt("IPC buffer overflow"))?;
                    if buffer.offset() < 0 || buffer.length() < 0 || end > body_len as i64 {
                        return Err(corrupt("invalid IPC buffer range"));
                    }
                }
            }
        }
        messages += 1;
    }
}

pub(super) fn decode_inner(
    id: &TableHistory,
    csn: CommitSeq,
    bytes: &[u8],
    config: &WalConfig,
) -> Result<CommitRecord, WalError> {
    limit("record bytes", bytes.len() as u64, config.max_record_bytes)?;
    limit("decode bytes", bytes.len() as u64, config.max_decode_bytes)?;
    if bytes.len() < 28 || &bytes[..8] != b"KIVOWAL1" {
        return Err(corrupt("invalid envelope header"));
    }
    let u16_at = |i| u16::from_le_bytes([bytes[i], bytes[i + 1]]);
    let u32_at =
        |i| u32::from_le_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize;
    let version = EnvelopeVersion::try_from(u16_at(8))?;
    let (total, meta, payload_len) = (u32_at(12), u32_at(16), u32_at(20));
    if total != bytes.len()
        || meta
            .checked_add(payload_len)
            .and_then(|n| n.checked_add(28))
            != Some(total)
    {
        return Err(corrupt("envelope lengths disagree"));
    }
    if u32_at(total - 4) as u32 != crc32c::crc32c(&bytes[..total - 4]) {
        return Err(corrupt("envelope CRC32C mismatch"));
    }
    let metadata = &bytes[24..24 + meta];
    let payload_bytes = &bytes[24 + meta..total - 4];
    let (actual_id, record) = match u16_at(10) {
        1 => {
            let data_metadata: DataMetadata = parse_json(metadata, config)?;
            limit(
                "mutations",
                data_metadata.mutations.len() as u64,
                config.max_mutations as u64,
            )?;
            limit(
                "payload rows",
                data_metadata.payload_rows,
                config.max_mutations as u64,
            )?;
            let digest: [u8; 32] = unhex(&data_metadata.request_digest)?
                .try_into()
                .map_err(|_| corrupt("invalid digest size"))?;
            if data_metadata.effect_digest.is_some()
                != matches!(
                    version,
                    EnvelopeVersion::MaterializedEffect
                        | EnvelopeVersion::Assignment
                        | EnvelopeVersion::Paths
                )
            {
                return Err(corrupt("effect digest and envelope version differ"));
            }
            let effect_digest = data_metadata
                .effect_digest
                .as_deref()
                .map(|d| -> Result<[u8; 32], WalError> {
                    unhex(d)?
                        .try_into()
                        .map_err(|_| corrupt("effect digest size"))
                })
                .transpose()?;
            let decoded = if version == EnvelopeVersion::Paths {
                if !data_metadata.mutations.is_empty() {
                    return Err(corrupt("path effects duplicate metadata keys"));
                }
                Some(super::path::decode(payload_bytes, config)?)
            } else {
                None
            };
            let payload_bytes = decoded.as_ref().map_or(payload_bytes, |d| d.ipc);
            let payload = if payload_bytes.is_empty() {
                if data_metadata.payload_rows != 0 {
                    return Err(corrupt("missing payload rows"));
                }
                None
            } else {
                check_ipc(
                    payload_bytes,
                    data_metadata.payload_rows,
                    bytes.len() as u64,
                    config,
                )?;
                let mut reader = StreamReader::try_new(Cursor::new(payload_bytes), None)
                    .map_err(|_| corrupt("invalid IPC schema"))?;
                let batch = reader
                    .next()
                    .ok_or_else(|| corrupt("missing IPC batch"))?
                    .map_err(|_| corrupt("invalid IPC data"))?;
                if reader
                    .next()
                    .transpose()
                    .map_err(|_| corrupt("invalid IPC end"))?
                    .is_some()
                {
                    return Err(corrupt("extra IPC batch"));
                }
                Some(batch)
            };
            let (path_effect, mutations) = if let Some(decoded) = decoded {
                (Some(decoded.effect), decoded.mutations)
            } else {
                let mutations = data_metadata
                    .mutations
                    .into_iter()
                    .map(|m| {
                        Ok(Mutation {
                            primary_key: unhex(&m.primary_key)?,
                            kind: m.kind,
                            payload_row: m.payload_row,
                        })
                    })
                    .collect::<Result<_, WalError>>()?;
                (None, mutations)
            };
            (
                TableHistory {
                    table_id: data_metadata.table_id,
                    history_id: data_metadata.history_id,
                },
                CommitRecord {
                    csn: data_metadata.csn,
                    schema_version: data_metadata.schema_version,
                    body: CommitBody::Data {
                        path_effect,
                        operation_id: data_metadata.operation_id,
                        effect_digest,
                        request_digest: digest,
                        result: data_metadata.result,
                        mutations,
                        payload,
                    },
                },
            )
        }
        2 => {
            if matches!(
                version,
                EnvelopeVersion::MaterializedEffect
                    | EnvelopeVersion::Assignment
                    | EnvelopeVersion::Paths
            ) {
                return Err(corrupt("unexpected schema record version"));
            }
            if payload_len != 0 {
                return Err(corrupt("Schema record has payload"));
            }
            let schema_metadata: SchemaMetadata = parse_json(metadata, config)?;
            (
                TableHistory {
                    table_id: schema_metadata.table_id,
                    history_id: schema_metadata.history_id,
                },
                CommitRecord {
                    csn: schema_metadata.csn,
                    schema_version: schema_metadata.schema_version,
                    body: CommitBody::Schema {
                        definition: schema_metadata.schema_definition,
                    },
                },
            )
        }
        _ => return Err(corrupt("unknown record kind")),
    };
    if actual_id != *id {
        return Err(WalError::IdentityMismatch {
            expected: id.clone(),
            actual: actual_id,
        });
    }
    if record.csn != csn {
        return Err(WalError::RevisionMismatch {
            identity: id.clone(),
            expected: csn,
            actual: record.csn,
        });
    }
    validate(&record, config, version)?;
    Ok(record)
}
