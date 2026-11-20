//! Resolve partial writes at the table commit position. Only decided effects
//! reach WAL; recovery never re-reads old rows to decide a mutation.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use arrow_array::RecordBatch;
use sha2::{Digest, Sha256};

use super::{Accepted, WriteSample, WriteTable, failed, input, wal_rejected, worker};
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::query::{Increment, MutationRows, QuerySnapshot, Visibility};
use crate::wal::{Mutation, MutationKind, PutPayload};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Kind {
    Delete,
    Update,
}

pub(super) fn delete_digest(mutations: &[Mutation]) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(b"kivodb.deleted-keys/1");
    for m in mutations {
        hash.update((m.primary_key.len() as u64).to_le_bytes());
        hash.update(&m.primary_key);
    }
    hash.finalize().into()
}

fn merge(
    source: &MutationRows,
    patch: &RecordBatch,
    keys: &[EncodedKey],
    definition: &crate::common::schema::TableDef,
) -> Result<Option<RecordBatch>, EngineError> {
    let codec = KeyCodec::new(definition.limits());
    let mut positions = BTreeMap::new();
    for (batch_index, batch) in source.batches.iter().enumerate() {
        for key in codec
            .bind(definition, batch)
            .map_err(input::invalid)?
            .encode_primary()
            .map_err(input::invalid)?
        {
            if !source.present.contains(&key.key)
                || positions
                    .insert(key.key, (batch_index, key.input_ordinal as usize))
                    .is_some()
            {
                return Err(crate::checkpoint::corrupt("mutation lookup key mismatch"));
            }
        }
    }
    if positions.len() != source.present.len() {
        return Err(crate::checkpoint::corrupt("mutation lookup missing row"));
    }
    let mut rows = Vec::new();
    let mut old = Vec::new();
    for (i, key) in keys.iter().enumerate() {
        if let Some(&position) = positions.get(key) {
            rows.push(i as u64);
            old.push(position);
        }
    }
    if rows.is_empty() {
        return Ok(None);
    }
    let schema = crate::storage::relation::table_schema(definition);
    let indices = arrow_array::UInt64Array::from(rows);
    let primary = definition
        .key(definition.primary_key())
        .ok_or_else(|| input::invalid("missing primary key"))?;
    let mut columns = Vec::new();
    for (i, field) in schema.fields().iter().enumerate() {
        let locator = primary
            .fields
            .iter()
            .any(|path| path.0[0] == definition.fields()[i].id);
        columns.push(
            if let Some(col) = patch.column_by_name(field.name()).filter(|_| !locator) {
                arrow_select::take::take(col.as_ref(), &indices, None).map_err(input::invalid)?
            } else {
                let arrays = source
                    .batches
                    .iter()
                    .map(|b| b.column(i).as_ref())
                    .collect::<Vec<_>>();
                arrow_select::interleave::interleave(&arrays, &old).map_err(input::invalid)?
            },
        );
    }
    Ok(Some(
        RecordBatch::try_new(schema, columns).map_err(input::invalid)?,
    ))
}

pub(super) async fn prepare(
    accepted: Arc<Accepted>,
    kind: Kind,
    records: RecordBatch,
) -> Result<worker::Prepared, EngineError> {
    let table = &accepted.table;
    let config = &table.service.config;
    let started = Instant::now();
    let permit = table
        .service
        .cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| failed())?;
    let (patch, keys, digest) = input::partial(&table.definition, &records, &config.dynamic, kind)?;
    let distinct = keys.iter().cloned().collect::<BTreeSet<_>>();
    drop(permit);
    let handle = WriteTable {
        inner: table.clone(),
    };
    let (view, delta) = handle.pin_active_write(Visibility::RealTime)?;
    let snapshot = QuerySnapshot::new(view, delta.map(Increment::new));
    let mut found = table
        .service
        .queries
        .mutation_rows(
            snapshot,
            distinct.into_iter().collect(),
            kind == Kind::Update,
        )
        .await?;
    let _permit = table
        .service
        .cpu
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| failed())?;
    let (batch, mutations, effect_digest) = match kind {
        Kind::Delete => {
            let mutations: Vec<_> = keys
                .iter()
                .filter(|key| found.present.remove(*key))
                .map(|k| Mutation {
                    primary_key: k.as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect();
            let effect = delete_digest(&mutations);
            (None, mutations, effect)
        }
        Kind::Update => {
            // Repeated input keys can duplicate a large stored row in the output.
            // Reserve a conservative bound before allocating the merged arrays.
            let mut counts = BTreeMap::new();
            for key in keys.iter().filter(|key| found.present.contains(*key)) {
                *counts.entry(key).or_insert(0u64) += 1;
            }
            let repetitions = counts.values().copied().max().unwrap_or(1);
            let key_fields = table
                .definition
                .keys()
                .iter()
                .map(|key| key.fields.len() as u64)
                .sum();
            let mut required = accepted.bytes.load(Ordering::Acquire);
            for batch in &found.batches {
                required = required.saturating_add(
                    input::shape(batch)?
                        .reservation(
                            table.definition.value_mode()
                                == crate::common::schema::ValueMode::Dynamic,
                            key_fields,
                            config.wal.max_record_bytes,
                        )
                        .saturating_mul(repetitions),
                );
            }
            let previous = accepted.bytes.load(Ordering::Acquire);
            accepted.lease.lock().map_err(|_| failed())?.resize(
                "accepted bytes",
                required,
                "update materialization",
            )?;
            {
                let mut gate = table.gate.lock().map_err(|_| failed())?;
                let pending = gate.pending_bytes.saturating_add(required - previous);
                if config.backlog.enabled && pending > config.backlog.pending_bytes {
                    return Err(EngineError::Backlog {
                        reason: "update materialization headroom",
                    });
                }
                gate.pending_bytes = pending;
                accepted.bytes.store(required, Ordering::Release);
            }
            if let Some(batch) = merge(&found, &patch, &keys, &table.definition)? {
                let limits = crate::common::config::DynamicLimits {
                    max_input_bytes: usize::try_from(required).unwrap_or(usize::MAX),
                    ..config.dynamic.clone()
                };
                let (batch, mutations, effect) = input::prepare(&table.definition, batch, &limits)?;
                if let Some(format) = &table.history_format {
                    crate::checkpoint::analytics::data::admit_rows(
                        &table.definition,
                        &batch,
                        format,
                        &config.analytics_write,
                        &config.checkpoint,
                    )?;
                }
                (Some(batch), mutations, effect)
            } else {
                (None, Vec::new(), delete_digest(&[]))
            }
        }
    };
    let original_rows = mutations.len() as u64;
    let key_bytes = mutations
        .iter()
        .map(|m| m.primary_key.capacity() as u64 + 128)
        .sum::<u64>();
    let raw = batch
        .as_ref()
        .map_or(0, input::input_bytes)
        .saturating_add(key_bytes)
        .saturating_add(2048);
    let (state, scratch) = match &batch {
        Some(batch) => {
            input::index_cost(&table.definition, batch, config.write.index_retained_bytes)?
        }
        None => crate::common::config::index_revision_cost(
            original_rows,
            key_bytes,
            0,
            0,
            0,
            config.write.index_retained_bytes,
        ),
    };
    let workspace = scratch.saturating_add(raw);
    if workspace > config.write.index_workspace_bytes {
        return Err(EngineError::ResourceExhausted {
            resource: "mutation Q workspace",
        });
    }
    {
        let mut lease = accepted.lease.lock().map_err(|_| failed())?;
        lease.resize("raw retained", raw, "decided mutation")?;
        lease.resize("Q retained", state, "decided mutation")?;
    }
    accepted.q_workspace.store(workspace, Ordering::Release);
    let payload = PutPayload::materialized(
        crate::wal::DataInput {
            identity: table.definition.identity().clone(),
            schema_version: table.definition.schema_version(),
            operation_id: accepted.operation().as_str().into(),
            request_digest: digest,
            effect_digest: Some(effect_digest),
            mutations: mutations.clone(),
            payload: batch.clone(),
        },
        &config.wal,
    )
    .map_err(wal_rejected)?;
    let size_hint = payload.size_hint().map_err(wal_rejected)?;
    let sample = WriteSample {
        validation_digest: started.elapsed(),
        ..Default::default()
    };
    Ok(worker::Prepared {
        accepted,
        batch,
        effect_digest: Some(effect_digest),
        mutations,
        digest,
        size_hint,
        payload,
        ready: tokio::time::Instant::now(),
        sample,
    })
}
