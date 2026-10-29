//! Owning object references. Parent lineage and retirement hints are not edges.
use std::collections::BTreeMap;

use serde::Deserialize;

use crate::api::EngineError;
use crate::checkpoint;
use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};
use crate::storage::analytics::page::{Entries, LeafValue, Page};
use crate::storage::analytics::{ObjectKind, ObjectRef, SelectionMode};

/// Object names are assigned by the checkpoint and pack writers. A name
/// determines whether the object can contain owning references.
pub(crate) fn role(key: &str) -> Result<ObjectKind, EngineError> {
    if key.starts_with("rust-analytics-1/pack/") {
        return Ok(ObjectKind::DirectoryPack);
    }
    if !key.starts_with("rust-analytics-1/checkpoint/") {
        return Err(checkpoint::corrupt("graph artifact namespace"));
    }
    let name = key
        .rsplit('/')
        .next()
        .ok_or_else(|| checkpoint::corrupt("graph artifact name"))?;
    let kind = if name == "manifest.json" {
        ObjectKind::Manifest
    } else if name == "pk-index" {
        ObjectKind::PkIndex
    } else if name.starts_with("pk-delta-") {
        ObjectKind::PkDelta
    } else if name.starts_with("pk-shard-") {
        ObjectKind::PkShard
    } else if name == "schema" || name.starts_with("schema-revision-") {
        ObjectKind::Schema
    } else if name.starts_with("data-") && name.ends_with(".integrity") {
        ObjectKind::Integrity
    } else if name.starts_with("data-") {
        ObjectKind::Data
    } else if name.starts_with("metadata-")
        || name.starts_with("stats-")
        || name.starts_with("zonemap-")
        || name == "deletions"
    {
        ObjectKind::FileMetadata
    } else if name.starts_with("deleted-")
        || name.starts_with("relocated-delete-")
        || name.starts_with("selection-")
    {
        ObjectKind::Selection
    } else if name.starts_with("results-") {
        ObjectKind::Results
    } else if name.starts_with("bloom-") {
        ObjectKind::Bloom
    } else if name.starts_with("sparse-") {
        ObjectKind::Sparse
    } else {
        return Err(checkpoint::corrupt("unknown graph artifact name"));
    };
    Ok(kind)
}

pub(crate) fn identity(reference: &ObjectRef) -> Result<ObjectIdentity, EngineError> {
    if role(reference.key())? != reference.kind() {
        return Err(checkpoint::corrupt(
            "graph artifact role differs from reference",
        ));
    }
    Ok(ObjectIdentity {
        key: ObjectKey::new(reference.key())?,
        version: ObjectVersion(reference.version().into()),
        length: reference.length(),
        sha256: *reference.digest(),
    })
}

pub(crate) fn page(page: &Page) -> Result<Vec<ObjectIdentity>, EngineError> {
    let mut objects = Vec::new();
    match page.entries() {
        Entries::Internal(children) => {
            for child in children {
                objects.push(identity(child.page.pack().object())?);
            }
        }
        Entries::Leaf(entries) => {
            for entry in entries {
                match &entry.value {
                    LeafValue::Primary(_) => {}
                    LeafValue::File(file) => {
                        for reference in [
                            file.data().data(),
                            file.data().integrity(),
                            file.data().metadata(),
                        ] {
                            objects.push(identity(reference)?);
                        }
                        if let SelectionMode::Flat(object) = file.deleted().mode() {
                            objects.push(identity(object)?);
                        }
                        if let SelectionMode::Paged(root) = file.deleted().mode() {
                            objects.push(identity(root.pack().object())?);
                        }
                    }
                    LeafValue::Operation { segment, .. } | LeafValue::Revision { segment, .. } => {
                        objects.push(identity(segment)?);
                    }
                    LeafValue::Selection { page, .. } => objects.push(identity(page)?),
                    LeafValue::GcWork(_)
                    | LeafValue::GcSource(_)
                    | LeafValue::GcGraph(_)
                    | LeafValue::GcGraphJob(_)
                    | LeafValue::GcSweep(_) => {
                        return Err(checkpoint::corrupt("GC page in analytics object graph"));
                    }
                }
            }
        }
    }
    unique(objects)
}

pub(crate) fn unique(
    objects: impl IntoIterator<Item = ObjectIdentity>,
) -> Result<Vec<ObjectIdentity>, EngineError> {
    let mut identities = BTreeMap::new();
    for object in objects {
        if let Some(old) = identities.insert(object.key.as_str().to_owned(), object.clone())
            && old != object
        {
            return Err(checkpoint::corrupt("conflicting immutable graph identity"));
        }
    }
    Ok(identities.into_values().collect())
}

#[derive(Deserialize)]
struct Reference {
    key: String,
    version: String,
    length: u64,
    sha256: [u8; 32],
}
fn reference(value: &serde_json::Value) -> Result<ObjectIdentity, EngineError> {
    let reference: Reference =
        serde_json::from_value(value.clone()).map_err(checkpoint::corrupt)?;
    if reference.version.is_empty() || reference.version.len() > 4096 || reference.length == 0 {
        return Err(checkpoint::corrupt("graph object reference"));
    }
    Ok(ObjectIdentity {
        key: ObjectKey::new(reference.key)?,
        version: ObjectVersion(reference.version),
        length: reference.length,
        sha256: reference.sha256,
    })
}

pub(crate) fn manifest(bytes: &[u8]) -> Result<Vec<ObjectIdentity>, EngineError> {
    let value: serde_json::Value = serde_json::from_slice(bytes).map_err(checkpoint::corrupt)?;
    if value["format"].as_str() != Some("kivodb.manifest/analytics-1") {
        if value["format"].as_u64() == Some(1) && value["checkpoint"].as_u64() == Some(0) {
            return Ok(Vec::new());
        }
        return Err(EngineError::Unsupported {
            operation: "GC manifest format",
        });
    }
    let schema = reference(&value["schema"])?;
    if role(schema.key.as_str())? != ObjectKind::Schema {
        return Err(checkpoint::corrupt("manifest schema role"));
    }
    let mut objects = vec![schema];
    for name in ["primary", "files", "operations", "revisions"] {
        let root = match value.get(name) {
            Some(root) => root,
            None if name == "files" && value.get("zonemap_index").is_some() => continue,
            None => return Err(checkpoint::corrupt("missing manifest root")),
        };
        if !root.is_null() {
            let pack = reference(&root["pack"]["object"])?;
            if role(pack.key.as_str())? != ObjectKind::DirectoryPack {
                return Err(checkpoint::corrupt("manifest directory role"));
            }
            objects.push(pack);
        }
    }
    if value.get("zonemap_index").is_some() {
        for name in ["zonemap_index", "deletions"] {
            let object = reference(&value[name])?;
            if role(object.key.as_str())? != ObjectKind::FileMetadata {
                return Err(checkpoint::corrupt("file metadata role"));
            }
            objects.push(object);
        }
    }
    if let Some(pk) = value.get("pk")
        && !pk.is_null()
    {
        if !pk["snapshot"].is_null() {
            let object = reference(&pk["snapshot"])?;
            if role(object.key.as_str())? != ObjectKind::PkIndex {
                return Err(checkpoint::corrupt("PK snapshot role"));
            }
            objects.push(object);
        }
        if let Some(delta) = pk.get("covered_delta").filter(|delta| !delta.is_null()) {
            let object = reference(delta)?;
            if role(object.key.as_str())? != ObjectKind::PkDelta {
                return Err(checkpoint::corrupt("covered PK delta role"));
            }
            objects.push(object);
        }
        for delta in pk["deltas"]
            .as_array()
            .ok_or_else(|| checkpoint::corrupt("PK delta list"))?
        {
            let object = reference(delta)?;
            if role(object.key.as_str())? != ObjectKind::PkDelta {
                return Err(checkpoint::corrupt("PK delta role"));
            }
            objects.push(object);
        }
    }
    unique(objects)
}

pub(crate) fn attachments(bytes: &[u8]) -> Result<Vec<ObjectIdentity>, EngineError> {
    let values: Vec<(Option<u64>, serde_json::Value)> =
        serde_json::from_slice(bytes).map_err(checkpoint::corrupt)?;
    unique(
        values
            .iter()
            .map(|(_, value)| reference(value))
            .collect::<Result<Vec<_>, _>>()?,
    )
}
