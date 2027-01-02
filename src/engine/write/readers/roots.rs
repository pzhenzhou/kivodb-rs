use serde::Deserialize;
use serde_json::Value;

use super::*;
use crate::checkpoint::analytics::metadata;
use crate::directory::DirectorySnapshot;
use crate::format::{Coverage, DirectoryKind, ObjectKind, PackRef, PageRef, SubtreeSummary};
use crate::index::base::PkSnapshot;
use crate::object_store::ObjectIdentity;
use crate::storage::analytics::zonemap;
use crate::wal::SchemaDefinition;
use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};

pub(crate) struct Recovery<S> {
    pub resources: Arc<crate::directory::bbtree::ExactResources>,
    pub directory: std::path::PathBuf,
    pub work: Arc<tokio::sync::Semaphore>,
    pub reader: Arc<Reader<S>>,
    pub primary: Arc<dyn PkSnapshot>,
    pub ledger: Arc<crate::resources::Ledger>,
    pub limits: crate::common::config::WriteConfig,
}

fn reference(identity: ObjectIdentity, kind: ObjectKind) -> Result<Arc<ObjectRef>, EngineError> {
    ObjectRef::new(
        identity.key.as_str().into(),
        identity.version.0,
        identity.length,
        identity.sha256,
        kind,
    )
    .map(Arc::new)
    .map_err(format_error)
}

fn root(value: &Value) -> Result<Option<Arc<PageRef>>, EngineError> {
    if value.is_null() {
        return Ok(None);
    }
    let number = |v: &Value| {
        v.as_u64()
            .ok_or_else(|| corrupt("directory reference integer"))
    };
    let hash = |v: &Value| <[u8; 32]>::deserialize(v).map_err(corrupt);
    let range = |v: &Value, limit| {
        ByteRange::new(number(&v["offset"])?, number(&v["length"])?, limit).map_err(format_error)
    };
    let pack = &value["pack"];
    let object = ObjectRef::deserialize(&pack["object"]).map_err(corrupt)?;
    let length = object.length();
    let pack = PackRef::new(
        Arc::new(object),
        range(&pack["footer"], length)?,
        hash(&pack["footer_digest"])?,
    )
    .map_err(format_error)?;
    let summary = &value["summary"];
    let summary = if let Some(count) = summary["Count"].as_u64() {
        SubtreeSummary::Count(count)
    } else {
        let c = &summary["Revisions"];
        SubtreeSummary::Revisions(
            Coverage::new(
                number(&c["first"])?,
                number(&c["last"])?,
                number(&c["revisions"])?,
                number(&c["data"])?,
                number(&c["schema"])?,
            )
            .map_err(format_error)?,
        )
    };
    PageRef::new(
        Arc::new(pack),
        range(&value["range"], length)?,
        hash(&value["sha256"])?,
        hash(&value["schema"])?,
        number(&value["decoded_bytes"])?,
        number(&value["entries"])?,
        summary,
    )
    .map(Arc::new)
    .map(Some)
    .map_err(format_error)
}

impl<S: MetadataObjects> RecoverySource for Recovery<S> {
    fn load(&self, r: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async move {
            let value: Value = serde_json::from_slice(r.bytes.as_slice()).map_err(corrupt)?;
            let limits = self.reader.format.limits();
            let schema = ObjectRef::deserialize(&value["schema"]).map_err(corrupt)?;
            if schema.kind() != ObjectKind::Schema {
                return Err(corrupt("manifest schema role"));
            }
            let bytes = self
                .reader
                .object(&schema, limits.schema.encoded, r.progress.deadline())
                .await?;
            let stored: SchemaDefinition = serde_json::from_slice(&bytes).map_err(corrupt)?;
            if stored.format_version != 1
                || stored.definition != serde_json::to_value(r.schema.as_ref()).map_err(corrupt)?
            {
                return Err(corrupt("recovered schema identity"));
            }
            r.progress.advance();
            let operations = root(&value["operations"])?;
            let revisions = root(&value["revisions"])?;
            for (kind, root) in [
                (DirectoryKind::Operation, &operations),
                (DirectoryKind::Revision, &revisions),
            ] {
                if let Some(root) = root {
                    self.reader
                        .page(kind, root.clone(), r.progress.deadline(), r.lease.clone())
                        .await?
                        .page()
                        .map_err(format_error)?;
                    r.progress.advance();
                }
            }
            let id = r.schema.identity();
            let layout = zonemap::Layout::new(
                &id.table_id,
                &id.history_id,
                metadata::statistics_schema(&r.schema),
                self.reader.format.layout().bloom_keys().to_vec(),
            )
            .map_err(format_error)?
            .for_table(r.schema.clone());
            let reserve = |dimension, amount, table_limit, global_limit| {
                use crate::resources::Claim;
                self.ledger
                    .reserve(
                        &mut self.ledger.lock(),
                        vec![
                            Claim::global(dimension, amount, global_limit),
                            Claim::history(dimension, id, amount, table_limit),
                        ],
                        "file directory recovery",
                    )
                    .map(Retained::new)
            };
            let (files, _) = zonemap::load_charged(
                self.reader.objects.as_ref(),
                zonemap::LoadRequest {
                    pages: self.reader.as_ref(),
                    generation: r.generation,
                    schema: *r.schema.fingerprint(),
                    project: Some(&|bytes, lease| {
                        self.resources
                            .project(&self.directory, &self.work, bytes, lease)
                    }),
                    index: Arc::new(
                        ObjectRef::deserialize(&value["zonemap_index"]).map_err(corrupt)?,
                    ),
                    deletions: Arc::new(
                        ObjectRef::deserialize(&value["deletions"]).map_err(corrupt)?,
                    ),
                    layout,
                    caps: limits.zonemap,
                    budget: self.limits.index_retained_bytes,
                    retention: Retained::new(()),
                },
                || r.progress.advance(),
                || r.progress.deadline(),
                |bytes| {
                    reserve(
                        "Q retained",
                        bytes,
                        self.limits.index_retained_bytes,
                        self.limits.index_retained_global_bytes,
                    )
                },
                |bytes| {
                    reserve(
                        "recovery decode",
                        bytes,
                        self.limits.index_handoff_bytes,
                        self.limits.index_handoff_pool_bytes,
                    )
                },
            )
            .await?;
            Ok(RecoveryRoots {
                snapshot: Arc::new(DirectorySnapshot {
                    identity: id.clone(),
                    manifest: Some(reference(r.manifest, ObjectKind::Manifest)?),
                    generation: r.generation,
                    checkpoint: r.checkpoint,
                    operations,
                    revisions,
                    files: Some(files),
                    exact: None,
                    format: self.reader.format.clone(),
                    lease: None,
                }),
                primary: self.primary.clone(),
                operations: self.reader.clone(),
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_page_rejects_incomplete_and_overflowing_ranges() {
        assert!(root(&Value::Null).unwrap().is_none());
        assert!(root(&serde_json::json!({})).is_err());
        let value = serde_json::json!({"pack":{
            "object":{"key":"rust-analytics-1/pack/k","version":"v","kind":"DirectoryPack","length":128,"sha256":vec![0;32]},
            "footer":{"offset":u64::MAX,"length":2},"footer_digest":vec![0;32]
        }});
        assert!(root(&value).is_err());
    }
}
