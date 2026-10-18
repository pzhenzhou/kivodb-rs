//! Catalog snapshot and CURRENT publication protocol.
use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use super::{CatalogError, DdlReceipt, MetadataObjects};
use crate::common::config::{CatalogConfig, ObjectLimits, SchemaLimits};
use crate::common::identity::fresh_id;
use crate::common::schema::{Definition, TableDef};
use crate::object_store::*;

pub(crate) const CURRENT: &str = "rust-v1/catalog/CURRENT.json";
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Snapshot {
    pub format: u32,
    pub database: String,
    pub generation: u64,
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
    pub generation: u64,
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
}
pub(crate) fn key(key: impl Into<String>) -> Result<ObjectKey, CatalogError> {
    Ok(ObjectKey::new(key)?)
}
pub(crate) fn encode<T: Serialize>(value: &T, max: usize) -> Result<ObjectBytes, CatalogError> {
    // Enforce the limit while serializing, before an oversized snapshot exists.
    struct Bounded {
        bytes: Vec<u8>,
        max: usize,
        exhausted: bool,
    }
    impl std::io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.max.saturating_sub(self.bytes.len()) {
                self.exhausted = true;
                return Err(std::io::Error::other("metadata capacity exceeded"));
            }
            let required = self.bytes.len() + bytes.len();
            if required > self.bytes.capacity() {
                let capacity = required
                    .max(self.bytes.capacity().saturating_mul(2))
                    .min(self.max);
                if self
                    .bytes
                    .try_reserve_exact(capacity - self.bytes.len())
                    .is_err()
                {
                    self.exhausted = true;
                    return Err(std::io::Error::other("metadata allocation failed"));
                }
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Bounded {
        bytes: Vec::new(),
        max,
        exhausted: false,
    };
    if let Err(error) = serde_json::to_writer(&mut output, value) {
        return Err(if output.exhausted {
            CatalogError::ResourceExhausted
        } else {
            CatalogError::InvalidInput(error.to_string())
        });
    }
    ObjectBytes::new(output.bytes, max).map_err(CatalogError::from)
}
pub(crate) fn decode<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    max: usize,
) -> Result<T, CatalogError> {
    let limits = SchemaLimits {
        max_definition_bytes: max,
        ..SchemaLimits::default()
    };
    crate::common::schema::decode_json(bytes, &limits)
        .map_err(|e| CatalogError::Corruption(e.to_string()))
}
pub(crate) async fn read<O: MetadataObjects>(
    objects: &O,
    target: ReadTarget,
    max: usize,
    limits: &Limits,
    deadline: Instant,
) -> Result<Object, CatalogError> {
    let mut last = ObjectError::Transient("read deadline".into());
    for _ in 0..limits.objects.resolution_attempts {
        if Instant::now() >= deadline {
            break;
        }
        match tokio::time::timeout_at(
            deadline.min(Instant::now() + limits.catalog.io_timeout),
            objects.read(target.clone(), max),
        )
        .await
        {
            Ok(Ok(object)) => return Ok(object),
            Ok(Err(e @ ObjectError::Transient(_))) => last = e,
            Ok(Err(e)) => return Err(e.into()),
            Err(_) => last = ObjectError::Transient("read deadline".into()),
        }
    }
    Err(last.into())
}
pub(crate) async fn put<O: MetadataObjects>(
    objects: &O,
    key: ObjectKey,
    bytes: ObjectBytes,
    condition: WriteCondition,
    limits: &Limits,
    deadline: Instant,
) -> Result<ObjectIdentity, ObjectError> {
    if Instant::now() >= deadline {
        return Err(ObjectError::OutcomeUnknown("operation deadline".into()));
    }
    tokio::time::timeout_at(
        deadline.min(Instant::now() + limits.catalog.io_timeout),
        objects.put(key, bytes, condition),
    )
    .await
    .map_err(|_| ObjectError::OutcomeUnknown("write deadline".into()))?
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
    let mut unknown = false;
    for _ in 0..limits.objects.resolution_attempts {
        match put(
            objects,
            key.clone(),
            bytes.clone(),
            WriteCondition::IfAbsent,
            limits,
            deadline,
        )
        .await
        {
            Ok(id) => return Ok(id),
            Err(ObjectError::OutcomeUnknown(_)) => unknown = true,
            Err(e @ ObjectError::Unclassified { .. }) => return Err(e.into()),
            Err(ObjectError::PreconditionFailed) => {}
            Err(e) if !unknown => return Err(e.into()),
            Err(_) => {}
        }
        match read(
            objects,
            ReadTarget::Latest(key.clone()),
            bytes.len(),
            limits,
            deadline,
        )
        .await
        {
            Ok(object) if object.bytes.as_slice() == bytes.as_slice() => return Ok(object.identity),
            Ok(_) => {
                return Err(CatalogError::Conflict(
                    "immutable object bytes differ".into(),
                ));
            }
            Err(e) if !unknown => return Err(e),
            Err(_) => {}
        }
    }
    Err(CatalogError::OutcomeUnknown {
        operation: key.as_str().into(),
    })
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
    let mut defs = Vec::new();
    for wire in &snapshot.tables {
        let def = TableDef::new(wire.clone(), &limits.schema)
            .map_err(|e| CatalogError::Corruption(e.to_string()))?;
        if !names.insert(def.name().to_owned())
            || !ids.insert(def.identity().table_id.clone())
            || !histories.insert(def.identity().history_epoch.clone())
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
        let def = TableDef::new(retired.definition.clone(), &limits.schema)
            .map_err(|e| CatalogError::Corruption(e.to_string()))?;
        if !retired_ids.insert(def.identity().clone())
            || !ids.insert(def.identity().table_id.clone())
            || !histories.insert(def.identity().history_epoch.clone())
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
        64 << 10,
        limits,
        deadline,
    )
    .await?;
    let pointer: Pointer = decode(current.bytes.as_slice(), 64 << 10)?;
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
    .map_err(required)?;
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
pub(crate) fn required(error: CatalogError) -> CatalogError {
    match error {
        CatalogError::Object(ObjectError::NotFound | ObjectError::PreconditionFailed) => {
            CatalogError::Corruption("required authority missing or replaced".into())
        }
        e => e,
    }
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
        let bytes = encode(&view.pointer, 64 << 10)?;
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
                    64 << 10,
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
    let bytes = encode(&pointer, 64 << 10)?;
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
                64 << 10,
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
