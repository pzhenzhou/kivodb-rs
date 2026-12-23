//! Engine-owned C=0 manifest authority. Catalog CURRENT is a separate protocol.
use serde::{Deserialize, Serialize};

use crate::catalog::CatalogError;
use crate::catalog::persistence::Limits;
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::{TableHistory, fresh_id};
use crate::common::schema::{Definition, TableDef};
use crate::object_store::{control, *};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Current {
    pub format: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub index_format: Option<String>,
    pub history: TableHistory,
    pub generation: crate::common::identity::ManifestGeneration,
    pub checkpoint: u64,
    pub publication: String,
    pub fence: String,
    pub manifest: ObjectIdentity,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InitialManifest {
    format: u32,
    history: TableHistory,
    generation: crate::common::identity::ManifestGeneration,
    checkpoint: u64,
    publication: String,
    definition: Definition,
    data: Vec<ObjectIdentity>,
    indexes: Vec<ObjectIdentity>,
    results_from: u64,
    results_through: u64,
}
pub(crate) fn current_key(id: &TableHistory) -> Result<ObjectKey, ObjectError> {
    ObjectKey::new(format!(
        "rust-v1/tables/{}/{}/CURRENT.json",
        id.table_id, id.history_id
    ))
}
pub(crate) fn manifest_key(id: &TableHistory, publication: &str) -> Result<ObjectKey, ObjectError> {
    ObjectKey::new(format!(
        "rust-v1/tables/{}/{}/manifests/{publication}.json",
        id.table_id, id.history_id
    ))
}
pub(crate) async fn initialize<O: MetadataObjects>(
    objects: &O,
    def: &TableDef,
    limits: &Limits,
) -> Result<Head, CatalogError> {
    let deadline = limits.deadline();
    let publication = fresh_id();
    let manifest = InitialManifest {
        format: 1,
        history: def.identity().clone(),
        generation: 1,
        checkpoint: 0,
        publication: publication.clone(),
        definition: def.definition(),
        data: vec![],
        indexes: vec![],
        results_from: 0,
        results_through: 0,
    };
    let descriptor = control::immutable(
        objects,
        manifest_key(def.identity(), &publication)?,
        control::encode(&manifest, limits.max())?,
        &limits.control(),
        deadline,
    )
    .await?;
    let current = Current {
        format: 1,
        index_format: def
            .history_format_control()
            .map(|_| "rust-analytics-1".into()),
        history: def.identity().clone(),
        generation: 1,
        checkpoint: 0,
        publication,
        fence: fresh_id(),
        manifest: descriptor.clone(),
    };
    // Initial table CURRENT is create-only. It cannot adopt some other history.
    let identity = control::immutable(
        objects,
        current_key(def.identity())?,
        control::encode(&current, CURRENT_POINTER_BYTES)?,
        &limits.control(),
        deadline,
    )
    .await?;
    Ok(Head::bootstrap(current, identity.version))
}
pub(crate) async fn restore<O: MetadataObjects>(
    objects: &O,
    def: &TableDef,
    limits: &Limits,
) -> Result<Head, CatalogError> {
    let deadline = limits.deadline();
    for _ in 0..limits.objects.resolution_attempts {
        let object = control::read(
            objects,
            ReadTarget::Latest(current_key(def.identity())?),
            CURRENT_POINTER_BYTES,
            &limits.control(),
            deadline,
        )
        .await
        .map_err(|e| CatalogError::Object(e).required())?;
        let mut current: Current = control::decode(object.bytes.as_slice(), CURRENT_POINTER_BYTES)?;
        if current.format != 1 {
            return Err(CatalogError::Unsupported("table CURRENT format".into()));
        }
        let expected_format = def.history_format_control().map(|_| "rust-analytics-1");
        if current.index_format.as_deref() != expected_format {
            return Err(CatalogError::Unsupported(
                "table index discriminator".into(),
            ));
        }
        if current.history != *def.identity()
            || current.generation == 0
            || current.publication.is_empty()
            || current.fence.is_empty()
            || current.manifest.key != expected_manifest_key(def, &current)?
        {
            return Err(CatalogError::Corruption("table CURRENT identity".into()));
        }
        // Fence before trusting the chosen manifest as stable authority.
        current.fence = fresh_id();
        let bytes = control::encode(&current, CURRENT_POINTER_BYTES)?;
        let confirmed = match control::put(
            objects,
            current_key(def.identity())?,
            bytes.clone(),
            WriteCondition::IfVersion(object.identity.version),
            &limits.control(),
            deadline,
        )
        .await
        {
            Ok(id) => Some(id.version),
            Err(ObjectError::PreconditionFailed) => None,
            Err(
                ObjectError::OutcomeUnknown(_) | ObjectError::Unclassified { writing: true, .. },
            ) => control::read(
                objects,
                ReadTarget::Latest(current_key(def.identity())?),
                CURRENT_POINTER_BYTES,
                &limits.control(),
                deadline,
            )
            .await
            .ok()
            .filter(|observed| observed.bytes.as_slice() == bytes.as_slice())
            .map(|o| o.identity.version),
            Err(e) => return Err(e.into()),
        };
        let Some(version) = confirmed else {
            continue;
        };
        if current.checkpoint != 0 {
            return Ok(Head::bootstrap(current, version));
        }
        let object = control::read(
            objects,
            ReadTarget::Pinned(current.manifest.clone()),
            limits.max(),
            &limits.control(),
            deadline,
        )
        .await
        .map_err(|e| CatalogError::Object(e).required())?;
        if object.identity != current.manifest
            || object.bytes.len() as u64 != current.manifest.length
            || digest(object.bytes.as_slice()) != current.manifest.sha256
        {
            return Err(CatalogError::Corruption("initial manifest identity".into()));
        }
        let manifest: InitialManifest = control::decode(object.bytes.as_slice(), limits.max())?;
        if manifest.format != 1 {
            return Err(CatalogError::Unsupported("manifest format".into()));
        }
        let stored =
            crate::format::HistoryFormat::restore_table(manifest.definition, &limits.schema)
                .map_err(|e| CatalogError::Corruption(e.to_string()))?;
        if manifest.history != current.history
            || manifest.generation != current.generation
            || manifest.generation != 1
            || manifest.checkpoint != 0
            || manifest.publication != current.publication
            || stored != *def
            || !manifest.data.is_empty()
            || !manifest.indexes.is_empty()
            || manifest.results_from != 0
            || manifest.results_through != 0
        {
            return Err(CatalogError::Corruption("C=0 manifest authority".into()));
        }
        return Ok(Head::bootstrap(current, version));
    }
    Err(CatalogError::OutcomeUnknown {
        operation: "table startup fence".into(),
    })
}

#[derive(Clone)]
pub(crate) struct Head {
    pub bootstrap: Option<BootstrapRoot>,
    pub current: Current,
    pub version: ObjectVersion,
}

/// Only confirmed creation or a startup fence can issue this authority.
#[derive(Clone)]
pub(crate) struct BootstrapRoot {
    object: ObjectIdentity,
}
impl BootstrapRoot {
    pub(crate) fn object(&self) -> &ObjectIdentity {
        &self.object
    }
}
impl Head {
    fn bootstrap(current: Current, version: ObjectVersion) -> Self {
        Self {
            bootstrap: Some(BootstrapRoot {
                object: current.manifest.clone(),
            }),
            current,
            version,
        }
    }
}

/// C=0 uses the existing create-only bootstrap. Nonempty analytics histories
/// use a disjoint manifest prefix and cannot fall through to the legacy decoder.
fn expected_manifest_key(def: &TableDef, current: &Current) -> Result<ObjectKey, CatalogError> {
    let analytics = crate::format::HistoryFormat::from_definition(def)
        .map_err(|e| CatalogError::Unsupported(e.to_string()))?
        .is_some();
    if analytics && current.checkpoint > 0 {
        Ok(ObjectKey::new(format!(
            "rust-analytics-1/checkpoint/{}/manifest.json",
            current.publication
        ))?)
    } else {
        Ok(manifest_key(def.identity(), &current.publication)?)
    }
}
