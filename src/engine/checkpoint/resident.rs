//! Resident base ownership prepared before remote authority can change.
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use arrow_array::{RecordBatch, UInt64Array};
use tokio::sync::OwnedSemaphorePermit;

use super::{ArtifactKind, Manifest, bound, corrupt};
use crate::api::EngineError;
use crate::common::config::{CheckpointConfig, SchemaLimits};
use crate::common::identity::VersionStamp;
use crate::index::{EncodedKey, KeyCodec};
use crate::object_store::ObjectIdentity;

/// Persistent row location. Its ordinal never refers to an ingestion run.
#[derive(Clone, Debug)]
pub struct FileRow {
    pub file: String,
    pub ordinal: u64,
    pub stamp: VersionStamp,
}
/// Immutable verified base. Readers retain this owner across install and Close.
/// Cold index objects use the fixed identities in `objects`.
pub struct BaseState {
    pub manifest: Manifest,
    pub objects: Vec<ObjectIdentity>,
    pub primary: BTreeMap<EncodedKey, FileRow>,
    pub data: BTreeMap<String, RecordBatch>,
    pub(crate) results: super::ResultSegment,
    pub(crate) bytes: u64,
    pub(crate) _admission: Option<Arc<OwnedSemaphorePermit>>,
    pub(crate) _lease: Arc<crate::storage::Retention>,
}
pub(crate) fn load_resident(
    path: &Path,
    manifest: Manifest,
    objects: Vec<ObjectIdentity>,
    c: &CheckpointConfig,
    schema_limits: &SchemaLimits,
    lease: Arc<OwnedSemaphorePermit>,
) -> Result<BaseState, EngineError> {
    let verified = super::validate(path, c, schema_limits)?;
    if serde_json::to_value(&verified).map_err(corrupt)?
        != serde_json::to_value(&manifest).map_err(corrupt)?
    {
        return Err(corrupt("local proposal changed before preparation"));
    }
    let def = manifest.validate(c, schema_limits)?;
    let codec = super::build::codec(c)?;
    let result = manifest
        .artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::Results)
        .ok_or_else(|| corrupt("missing resident results"))?;
    let result_bytes = super::build::read(&path.join(&result.name), c.max_result_bytes as u64)?;
    let result_charge = result_bytes.len() as u64 * 16;
    bound("resident results", result_charge, c.memory_bytes)?;
    let results: super::ResultSegment = serde_json::from_slice(&result_bytes).map_err(corrupt)?;
    results.validate(&manifest, c, schema_limits)?;
    drop(result_bytes);
    let mut base = BaseState {
        results,
        bytes: manifest.encode(c, schema_limits)?.len() as u64 * 4 + result_charge,
        manifest,
        objects,
        primary: BTreeMap::new(),
        data: BTreeMap::new(),
        _lease: Arc::new(crate::storage::Retention::new(Some(lease))),
        _admission: None,
    };
    bound("resident metadata/results", base.bytes, c.memory_bytes)?;
    let runtime = tokio::runtime::Handle::current();
    for a in &base.manifest.artifacts {
        if let ArtifactKind::Data { file, row_schema } = &a.kind {
            bound(
                "resident decode",
                base.bytes.saturating_add(a.decoded_bytes),
                c.memory_bytes,
            )?;
            let bytes = super::build::read(&path.join(&a.name), c.max_object_bytes as u64)?;
            if bytes.len() as u64 != a.bytes || crate::object_store::digest(&bytes) != a.sha256 {
                return Err(corrupt("resident artifact identity"));
            }
            let data = runtime
                .block_on(codec.restore(
                    bytes,
                    Arc::new(a.schema.clone().ok_or_else(|| corrupt("data schema"))?),
                    a.rows as usize,
                ))
                .map_err(corrupt)?;
            let rows = super::physical::rows(&data, row_schema)?;
            let revisions = data
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("revision column"))?;
            let ordinals = data
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("ordinal column"))?;
            base.bytes = base
                .bytes
                .saturating_add(data.get_array_memory_size() as u64);
            let keys = KeyCodec::new(def.limits());
            let binding = keys.bind(&def, &rows).map_err(corrupt)?;
            for row in 0..rows.num_rows() {
                let primary = binding
                    .encode_row_bounded(row as u64, c.memory_bytes as usize / 16)
                    .map_err(super::key_error)?
                    .primary;
                base.bytes = base
                    .bytes
                    .saturating_add(primary.as_bytes().len() as u64 * 4 + 256);
                bound("resident base", base.bytes, c.memory_bytes)?;
                base.primary.insert(
                    primary,
                    FileRow {
                        file: file.clone(),
                        ordinal: row as u64,
                        stamp: VersionStamp {
                            revision: revisions.value(row),
                            mutation_ordinal: ordinals.value(row),
                        },
                    },
                );
            }
            base.data.insert(
                file.clone(),
                crate::storage::retain_reservation(rows, base._lease.clone()).map_err(corrupt)?,
            );
        }
    }
    Ok(base)
}
