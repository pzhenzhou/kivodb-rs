//! Binary path effects inside the existing checksummed WAL envelope.
use std::sync::Arc;

use arrow_array::RecordBatch;

use super::{Mutation, MutationKind, WalConfig, WalError, corrupt, invalid, limit};
use crate::domain::path::{CanonicalPath, MAX_EDITS, PathEffect, disjoint};

#[test]
fn m9_path_wal_replay() {
    use super::{CommitBody, CommitRecord, OperationResult, OperationStatus, TableHistory};
    let id = TableHistory {
        table_id: "table".into(),
        history_id: "history".into(),
    };
    let config = WalConfig::default();
    for count in [0u32, 1, 100] {
        let path = CanonicalPath::new(vec!["k".into()], 64).unwrap();
        let record = CommitRecord {
            csn: 1,
            schema_version: 1,
            body: CommitBody::Data {
                operation_id: "paths".into(),
                request_digest: [1; 32],
                effect_digest: Some([2; 32]),
                path_effect: Some(Arc::new(PathEffect {
                    field: 3,
                    edits: if count == 0 {
                        Vec::new()
                    } else {
                        vec![(path, false)]
                    },
                    ordinals: (0..count).collect(),
                    bound: (count != 0).then_some([1, 0, 0, 0, 0, 0, 64]),
                })),
                result: OperationResult {
                    csn: 1,
                    observed_checkpoint: 0,
                    status: OperationStatus::Succeeded,
                    affected_rows: count as u64,
                },
                mutations: (0..count)
                    .map(|i| Mutation {
                        primary_key: vec![8],
                        kind: MutationKind::Patch,
                        payload_row: Some(i.into()),
                    })
                    .collect(),
                payload: None,
            },
        };
        let mut wire = super::encode_owned(id.clone(), record.clone(), &config).unwrap();
        assert_eq!(&wire[8..10], &5u16.to_le_bytes());
        let body = wire.windows(4).position(|b| b == b"KPE1").unwrap();
        assert_eq!(
            wire.len() - 4 - body,
            28 + if count == 0 {
                0
            } else {
                12 + 9 * count as usize + 56
            }
        );
        assert_eq!(super::decode(&id, 1, &wire, &config).unwrap(), record);
        wire[body + 4] ^= 1;
        assert!(super::decode(&id, 1, &wire, &config).is_err());
        if count > 0 {
            let end = wire.len() - 4;
            wire[end - 56..end - 48].fill(0);
            let crc = crc32c::crc32c(&wire[..end]);
            wire[end..].copy_from_slice(&crc.to_le_bytes());
            assert!(super::decode(&id, 1, &wire, &config).is_err());
        }
    }
}

pub(super) fn check(
    effect: &PathEffect,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
) -> Result<(), WalError> {
    let n = mutations.len();
    if effect.ordinals.len() != n
        || effect.ordinals.windows(2).any(|w| w[0] >= w[1])
        || (n == 0) != effect.edits.is_empty()
        || (n == 0) != effect.bound.is_none()
        || effect.edits.len() > MAX_EDITS
        || (n > 0
            && !disjoint(
                &effect
                    .edits
                    .iter()
                    .map(|(p, _)| p.clone())
                    .collect::<Vec<_>>(),
            ))
    {
        return Err(invalid("path effect shape"));
    }
    if let Some([nodes, depth, names, keys, longest, scalars, width]) = effect.bound
        && (nodes == 0
            || depth >= nodes
            || depth > 64
            || longest > scalars
            || width > i32::MAX as u64
            || u128::from(width)
                < 32 * u128::from(nodes)
                    + 8 * u128::from(names)
                    + u128::from(keys)
                    + u128::from(scalars)
                    + 32)
    {
        return Err(invalid("path effect certificate"));
    }
    let sets = effect.edits.iter().filter(|e| e.1).count();
    if payload.is_some() != (sets > 0) {
        return Err(invalid("path Set payload presence"));
    }
    if let Some(batch) = payload {
        if batch.num_columns() != sets || batch.num_rows() != n {
            return Err(invalid("path Set dimensions"));
        }
        for (i, (field, array)) in batch
            .schema_ref()
            .fields()
            .iter()
            .zip(batch.columns())
            .enumerate()
        {
            if **field != crate::storage::variant_field(&format!("s_{i}"), false)
                || array.null_count() != 0
            {
                return Err(invalid("path Set field"));
            }
        }
    }
    Ok(())
}

pub(super) fn encode(
    effect: &PathEffect,
    mutations: &[Mutation],
    ipc: &[u8],
    cap: u64,
) -> Result<Vec<u8>, WalError> {
    let size = 28u64
        + effect
            .edits
            .iter()
            .map(|(p, _)| 5 + p.encoded().len() as u64)
            .sum::<u64>()
        + mutations
            .iter()
            .map(|m| 8 + m.primary_key.len() as u64)
            .sum::<u64>()
        + 56 * u64::from(effect.bound.is_some())
        + ipc.len() as u64;
    limit("path record bytes", size, cap)?;
    let mut bytes = Vec::with_capacity(size as usize);
    bytes.extend_from_slice(b"KPE1");
    bytes.extend_from_slice(&effect.field.to_le_bytes());
    bytes.extend_from_slice(&(mutations.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&(effect.edits.len() as u16).to_le_bytes());
    bytes.extend_from_slice(&[0; 2]);
    bytes.extend_from_slice(&(ipc.len() as u64).to_le_bytes());
    for (path, set) in &effect.edits {
        bytes.extend_from_slice(&(path.encoded().len() as u32).to_le_bytes());
        bytes.extend_from_slice(path.encoded());
        bytes.push(if *set { 1 } else { 2 });
    }
    for (m, i) in mutations.iter().zip(&effect.ordinals) {
        bytes.extend_from_slice(&(m.primary_key.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&m.primary_key);
        bytes.extend_from_slice(&i.to_le_bytes());
    }
    if let Some(bound) = effect.bound {
        for n in bound {
            bytes.extend_from_slice(&n.to_le_bytes());
        }
    }
    bytes.extend_from_slice(ipc);
    Ok(bytes)
}

pub(super) struct Decoded<'a> {
    pub effect: Arc<PathEffect>,
    pub mutations: Vec<Mutation>,
    pub ipc: &'a [u8],
}
pub(super) fn decode<'a>(mut bytes: &'a [u8], config: &WalConfig) -> Result<Decoded<'a>, WalError> {
    fn take<const N: usize>(data: &mut &[u8]) -> Result<[u8; N], WalError> {
        let (bytes, rest) = data
            .split_first_chunk()
            .ok_or_else(|| corrupt("short path effect"))?;
        *data = rest;
        Ok(*bytes)
    }
    fn block<'a>(data: &mut &'a [u8]) -> Result<&'a [u8], WalError> {
        let len = u32::from_le_bytes(take(data)?) as usize;
        data.split_off(..len)
            .ok_or_else(|| corrupt("short path item"))
    }
    if take::<4>(&mut bytes)? != *b"KPE1" {
        return Err(corrupt("path effect magic"));
    }
    let field = u64::from_le_bytes(take(&mut bytes)?);
    let count = u32::from_le_bytes(take(&mut bytes)?) as usize;
    limit("path matches", count as u64, config.max_mutations as u64)?;
    let n = u16::from_le_bytes(take(&mut bytes)?) as usize;
    if n > MAX_EDITS || take::<2>(&mut bytes)? != [0; 2] || count > bytes.len() / 9 {
        return Err(corrupt("path effect counts"));
    }
    let ipc = u64::from_le_bytes(take(&mut bytes)?);
    let mut edits = Vec::with_capacity(n);
    for _ in 0..n {
        let path = CanonicalPath::decode(block(&mut bytes)?).map_err(|_| corrupt("path bytes"))?;
        let set = match take::<1>(&mut bytes)?[0] {
            1 => true,
            2 => false,
            _ => return Err(corrupt("path opcode")),
        };
        edits.push((path, set));
    }
    let mut ordinals = Vec::with_capacity(count);
    let mut mutations = Vec::with_capacity(count);
    for i in 0..count {
        let primary_key = block(&mut bytes)?.to_vec();
        ordinals.push(u32::from_le_bytes(take(&mut bytes)?));
        mutations.push(Mutation {
            primary_key,
            kind: MutationKind::Patch,
            payload_row: Some(i as u64),
        });
    }
    let bound = if count == 0 {
        None
    } else {
        let mut proof = [0; 7];
        for value in &mut proof {
            *value = u64::from_le_bytes(take(&mut bytes)?);
        }
        Some(proof)
    };
    if bytes.len() as u64 != ipc {
        return Err(corrupt("path IPC length"));
    }
    Ok(Decoded {
        effect: Arc::new(PathEffect {
            field,
            edits,
            ordinals,
            bound,
        }),
        mutations,
        ipc: bytes,
    })
}
