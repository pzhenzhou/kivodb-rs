//! Catalog snapshot and CURRENT publication protocol.
use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::{CatalogError, DdlReceipt, MetadataObjects};
use crate::common::config::{CURRENT_POINTER_BYTES, CatalogConfig, ObjectLimits, SchemaLimits};
use crate::common::identity::fresh_id;
use crate::common::schema::{Definition, TableDef};
use crate::object_store::control::{self, ControlBounds};
use crate::object_store::*;

pub(crate) const CURRENT: &str = "rust-v1/catalog/CURRENT.json";
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub format: u32,
    pub database: String,
    pub generation: super::contracts::CatalogGeneration,
    pub tables: Vec<Definition>,
    pub receipts: Vec<DdlReceipt>,
    #[serde(default)]
    pub drops: Vec<super::DropReceipt>,
    #[serde(default)]
    pub retired: Vec<super::RetiredHistory>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Pointer {
    pub format: u32,
    pub database: String,
    pub generation: super::contracts::CatalogGeneration,
    pub publication: String,
    pub fence: String,
    pub snapshot: ObjectIdentity,
}
pub(crate) struct View {
    pub pointer: Pointer,
    pub version: ObjectVersion,
    pub snapshot: Snapshot,
    pub definitions: Vec<Arc<TableDef>>,
}
#[derive(Clone)]
pub(crate) struct Limits {
    pub catalog: CatalogConfig,
    pub objects: ObjectLimits,
    pub schema: SchemaLimits,
}
impl Limits {
    pub fn max(&self) -> usize {
        self.catalog.max_snapshot_bytes as usize
    }

    pub fn deadline(&self) -> Instant {
        Instant::now() + self.catalog.operation_timeout
    }

    /// Per-request bounds for Catalog control objects.
    pub fn control(&self) -> ControlBounds {
        ControlBounds {
            attempts: self.objects.resolution_attempts,
            io_timeout: self.catalog.io_timeout,
        }
    }
}
pub(crate) fn key(key: impl Into<String>) -> Result<ObjectKey, CatalogError> {
    Ok(ObjectKey::new(key)?)
}
pub(crate) fn encode<T: Serialize>(value: &T, max: usize) -> Result<ObjectBytes, CatalogError> {
    Ok(control::encode(value, max)?)
}
pub(crate) fn decode<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    max: usize,
) -> Result<T, CatalogError> {
    Ok(control::decode(bytes, max)?)
}
pub(crate) async fn read<O: MetadataObjects>(
    objects: &O,
    target: ReadTarget,
    max: usize,
    limits: &Limits,
    deadline: Instant,
) -> Result<Object, CatalogError> {
    Ok(control::read(objects, target, max, &limits.control(), deadline).await?)
}
pub(crate) async fn put<O: MetadataObjects>(
    objects: &O,
    key: ObjectKey,
    bytes: ObjectBytes,
    condition: WriteCondition,
    limits: &Limits,
    deadline: Instant,
) -> Result<ObjectIdentity, ObjectError> {
    control::put(objects, key, bytes, condition, &limits.control(), deadline).await
}
/// Create-only object resolution may confirm matching bytes. Absence after an
/// unknown write is not a rejection. Never delete a possibly committed artifact.
pub(crate) async fn immutable<O: MetadataObjects>(
    objects: &O,
    key: ObjectKey,
    bytes: ObjectBytes,
    limits: &Limits,
    deadline: Instant,
) -> Result<ObjectIdentity, CatalogError> {
    Ok(control::immutable(objects, key, bytes, &limits.control(), deadline).await?)
}
pub(crate) fn definitions(
    snapshot: &Snapshot,
    limits: &Limits,
) -> Result<Vec<Arc<TableDef>>, CatalogError> {
    if snapshot.format != 1 {
        return Err(CatalogError::Unsupported("catalog snapshot format".into()));
    }
    if snapshot.database.is_empty() || snapshot.generation == 0 {
        return Err(CatalogError::Corruption("snapshot identity".into()));
    }
    let mut names = HashSet::new();
    let mut ids = HashSet::new();
    let mut histories = HashSet::new();
    let restore = |wire: &Definition| {
        crate::format::HistoryFormat::restore_table(wire.clone(), &limits.schema).map_err(|error| {
            match error {
                crate::common::schema::SchemaError::Unsupported(reason) => {
                    CatalogError::Unsupported(reason)
                }
                other => CatalogError::Corruption(other.to_string()),
            }
        })
    };
    let mut defs = Vec::new();
    for wire in &snapshot.tables {
        let def = restore(wire)?;
        if !names.insert(def.name().to_owned())
            || !ids.insert(def.identity().table_id.clone())
            || !histories.insert(def.identity().history_id.clone())
            || def.schema_version() != 1
        {
            return Err(CatalogError::Corruption(
                "duplicate or invalid table authority".into(),
            ));
        }
        defs.push(Arc::new(def));
    }
    let mut retired_ids = HashSet::new();
    for retired in &snapshot.retired {
        let def = restore(&retired.definition)?;
        if !retired_ids.insert(def.identity().clone())
            || !ids.insert(def.identity().table_id.clone())
            || !histories.insert(def.identity().history_id.clone())
            || retired.operation.is_empty()
            || retired.publication.is_empty()
        {
            return Err(CatalogError::Corruption(
                "invalid retirement authority".into(),
            ));
        }
    }
    let mut receipts = HashSet::new();
    for receipt in &snapshot.receipts {
        if receipt.operation_id.is_empty()
            || !receipts.insert(&receipt.operation_id)
            || receipt.generation == 0
            || receipt.generation > snapshot.generation
            || receipt.publication_id.is_empty()
            || receipt.expires_at_ms == 0
            || (!defs.iter().any(|d| d.identity() == &receipt.identity)
                && !retired_ids.contains(&receipt.identity))
        {
            return Err(CatalogError::Corruption("invalid DDL receipt".into()));
        }
    }
    for receipt in &snapshot.drops {
        if receipt.operation_id.is_empty()
            || !receipts.insert(&receipt.operation_id)
            || receipt.generation == 0
            || receipt.generation > snapshot.generation
            || receipt.publication_id.is_empty()
            || receipt.expires_at_ms == 0
            || receipt
                .identity
                .as_ref()
                .is_some_and(|id| !retired_ids.contains(id))
        {
            return Err(CatalogError::Corruption("invalid DROP receipt".into()));
        }
    }
    Ok(defs)
}
pub(crate) async fn load<O: MetadataObjects>(
    objects: &O,
    database: &str,
    limits: &Limits,
    deadline: Instant,
) -> Result<View, CatalogError> {
    let current = read(
        objects,
        ReadTarget::Latest(key(CURRENT)?),
        CURRENT_POINTER_BYTES,
        limits,
        deadline,
    )
    .await?;
    let pointer: Pointer = decode(current.bytes.as_slice(), CURRENT_POINTER_BYTES)?;
    if pointer.format != 1 {
        return Err(CatalogError::Unsupported("catalog CURRENT format".into()));
    }
    if pointer.database != database
        || pointer.generation == 0
        || pointer.publication.is_empty()
        || pointer.fence.is_empty()
        || pointer.snapshot.key.as_str()
            != format!("rust-v1/catalog/snapshots/{}.json", pointer.publication)
    {
        return Err(CatalogError::Corruption("catalog CURRENT identity".into()));
    }
    let object = read(
        objects,
        ReadTarget::Pinned(pointer.snapshot.clone()),
        limits.max(),
        limits,
        deadline,
    )
    .await
    .map_err(CatalogError::required)?;
    let snapshot: Snapshot = decode(object.bytes.as_slice(), limits.max())?;
    if snapshot.database != database || snapshot.generation != pointer.generation {
        return Err(CatalogError::Corruption(
            "snapshot generation or database".into(),
        ));
    }
    let definitions = definitions(&snapshot, limits)?;
    Ok(View {
        pointer,
        version: current.identity.version,
        snapshot,
        definitions,
    })
}
pub(crate) async fn fence<O: MetadataObjects>(
    objects: &O,
    database: &str,
    limits: &Limits,
) -> Result<View, CatalogError> {
    let deadline = limits.deadline();
    for _ in 0..limits.objects.resolution_attempts {
        let mut view = load(objects, database, limits, deadline).await?;
        view.pointer.fence = fresh_id();
        let bytes = encode(&view.pointer, CURRENT_POINTER_BYTES)?;
        match put(
            objects,
            key(CURRENT)?,
            bytes.clone(),
            WriteCondition::IfVersion(view.version.clone()),
            limits,
            deadline,
        )
        .await
        {
            Ok(id) => {
                view.version = id.version;
                return Ok(view);
            }
            Err(ObjectError::PreconditionFailed) => continue,
            Err(
                ObjectError::OutcomeUnknown(_) | ObjectError::Unclassified { writing: true, .. },
            ) => {
                let current = read(
                    objects,
                    ReadTarget::Latest(key(CURRENT)?),
                    CURRENT_POINTER_BYTES,
                    limits,
                    deadline,
                )
                .await?;
                if current.bytes.as_slice() == bytes.as_slice() {
                    view.version = current.identity.version;
                    return Ok(view);
                }
                // Re-read and issue a fresh fence. Old delayed attempts now use
                // an obsolete condition, or can win only before the next fence.
            }
            Err(e) => return Err(e.into()),
        }
    }
    Err(CatalogError::OutcomeUnknown {
        operation: "catalog startup fence".into(),
    })
}
pub(crate) async fn initialize<O: MetadataObjects>(
    objects: &O,
    database: &str,
    limits: &Limits,
) -> Result<(), CatalogError> {
    if database.is_empty() {
        return Err(CatalogError::InvalidInput("empty database identity".into()));
    }
    let deadline = limits.deadline();
    let publication = fresh_id();
    let snapshot = Snapshot {
        format: 1,
        database: database.into(),
        generation: 1,
        tables: vec![],
        receipts: vec![],
        drops: vec![],
        retired: vec![],
    };
    let descriptor = immutable(
        objects,
        key(format!("rust-v1/catalog/snapshots/{publication}.json"))?,
        encode(&snapshot, limits.max())?,
        limits,
        deadline,
    )
    .await?;
    let pointer = Pointer {
        format: 1,
        database: database.into(),
        generation: 1,
        publication,
        fence: fresh_id(),
        snapshot: descriptor,
    };
    let bytes = encode(&pointer, CURRENT_POINTER_BYTES)?;
    match put(
        objects,
        key(CURRENT)?,
        bytes.clone(),
        WriteCondition::IfAbsent,
        limits,
        deadline,
    )
    .await
    {
        Ok(_) => Ok(()),
        Err(ObjectError::OutcomeUnknown(_) | ObjectError::Unclassified { writing: true, .. }) => {
            if let Ok(current) = read(
                objects,
                ReadTarget::Latest(key(CURRENT)?),
                CURRENT_POINTER_BYTES,
                limits,
                deadline,
            )
            .await
                && current.bytes.as_slice() == bytes.as_slice()
            {
                return Ok(());
            }
            Err(CatalogError::OutcomeUnknown {
                operation: "initialize".into(),
            })
        }
        Err(e) => Err(e.into()),
    }
}
