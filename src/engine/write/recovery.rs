//! Fixed-manifest analytics recovery. Remote decoding belongs to injected readers.
use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde::Deserialize;

use super::*;
use crate::domain::error::EngineError;
use crate::index::base::{DirectorySnapshot, OperationSource, PkSnapshot};
use crate::object_store::{MetadataObjects, ObjectBytes, ObjectIdentity, control};
use crate::resources::Retained;
use crate::storage::analytics::{Coverage, ObjectKind, ObjectRef, SubtreeSummary};
#[cfg(test)]
use crate::wal::LogIdentity;

/// Authenticated control bytes under the fenced CURRENT identity. The reader
/// validates schema and the four necessary root pages, without walking all
/// leaves or reading data files. Escaped roots retain the supplied allocation.
pub struct RecoveryRequest {
    pub manifest: ObjectIdentity,
    pub bytes: ObjectBytes,
    pub schema: Arc<TableDef>,
    pub generation: u64,
    pub checkpoint: u64,
    pub deadline: tokio::time::Instant,
    pub output_bytes: u64,
    pub lease: Retained,
}
/// Same-capture root decoding and lazy lookup dependencies. A missing reader
/// is Unsupported, never an empty history or a missing operation.
pub struct RecoveryRoots {
    pub snapshot: Arc<DirectorySnapshot>,
    pub primary: Arc<dyn PkSnapshot>,
    pub operations: Arc<dyn OperationSource>,
}
pub trait RecoverySource: Send + Sync {
    fn load(&self, request: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>>;
}
pub struct UnavailableRecoverySource;
impl RecoverySource for UnavailableRecoverySource {
    fn load(&self, _: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics recovery reader",
            })
        })
    }
}

impl WriteTable {
    /// Restore only a fenced, inactive history. The publication lock is acquired
    /// after all remote reads and validation. WAL replay follows this baseline.
    pub(crate) async fn recover_analytics(
        &self,
        source: &dyn RecoverySource,
        objects: &impl MetadataObjects,
    ) -> Result<(u64, u64), EngineError> {
        let (head, remote) = {
            let state = self
                .inner
                .checkpoint
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            (
                state.head.clone().ok_or_else(super::failed)?,
                state.remote.clone().ok_or_else(super::failed)?,
            )
        };
        let format = self
            .inner
            .history_format
            .as_ref()
            .ok_or(EngineError::Unsupported {
                operation: "analytics recovery on legacy history",
            })?;
        if head.current.checkpoint == 0 {
            return Ok((0, head.current.generation));
        }
        let caps = format.limits().manifest;
        let max =
            (caps.encoded as usize).min(self.inner.service.config.checkpoint.max_manifest_bytes);
        let allocation = head
            .current
            .manifest
            .length
            .saturating_mul(32)
            .saturating_add(4096);
        crate::checkpoint::bound("recovery control metadata", allocation, caps.decoded)?;
        let root_budget = allocation
            .saturating_add(format.limits().schema.decoded)
            .saturating_add(format.limits().directory_page.decoded.saturating_mul(4))
            .saturating_add(format.limits().pack_footer.decoded.saturating_mul(4));
        let ledger = &self.inner.service.resources;
        let limits = &self.inner.service.config.write;
        let reserve = |name, bytes, table_cap, global_cap| {
            use crate::resources::Claim;
            ledger.reserve(
                &mut ledger.lock(),
                vec![
                    Claim::history(name, self.identity(), bytes, table_cap),
                    Claim::global(name, bytes, global_cap),
                ],
                "analytics recovery roots",
            )
        };
        let lease = Arc::new(reserve(
            "recovery decode",
            root_budget,
            limits.index_handoff_bytes,
            limits.index_handoff_pool_bytes,
        )?);
        let deadline = remote.bounds.deadline();
        let object = control::read(
            objects,
            crate::object_store::ReadTarget::Pinned(head.current.manifest.clone()),
            max,
            &remote.bounds.control,
            deadline,
        )
        .await?;
        let pin = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .index
            .view
            .protection
            .clone()
            .ok_or_else(|| crate::checkpoint::corrupt("missing recovered root capability"))?;
        if object.identity != head.current.manifest || pin.object() != &head.current.manifest {
            return Err(crate::checkpoint::corrupt("fenced manifest identity"));
        }
        pin.authenticate(object.bytes.as_slice())?;
        let value: serde_json::Value =
            control::decode(object.bytes.as_slice(), max).map_err(publication::remote_error)?;
        check_header(&value, &head.current, format.limits())?;
        let coverage = coverage(&value["coverage"])?;
        let operations = value["operation_count"]
            .as_u64()
            .ok_or_else(|| crate::checkpoint::corrupt("operation count"))?;
        coverage
            .check_root(head.current.checkpoint, operations)
            .map_err(crate::checkpoint::corrupt)?;
        let roots = tokio::time::timeout_at(
            deadline,
            source.load(RecoveryRequest {
                manifest: head.current.manifest.clone(),
                bytes: object.bytes.clone(),
                schema: self.inner.definition.clone(),
                generation: head.current.generation,
                checkpoint: head.current.checkpoint,
                deadline,
                output_bytes: root_budget,
                lease: Retained::from_arc(lease.clone()),
            }),
        )
        .await
        .map_err(|_| EngineError::MaintenanceDeadline {
            phase: "analytics recovery roots",
        })??;
        if tokio::time::Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "analytics recovery roots",
            });
        }
        let snapshot = &roots.snapshot;
        snapshot.validate(&self.inner.definition)?;
        let manifest = snapshot
            .manifest
            .as_ref()
            .ok_or_else(|| crate::checkpoint::corrupt("missing recovered manifest"))?;
        if snapshot.generation != head.current.generation
            || snapshot.checkpoint != head.current.checkpoint
            || snapshot.format.layout() != format.layout()
            || snapshot.format.limits() != format.limits()
            || manifest.key() != head.current.manifest.key.as_str()
            || manifest.version() != head.current.manifest.version.0
            || manifest.length() != head.current.manifest.length
            || manifest.digest() != &head.current.manifest.sha256
            || manifest.kind() != crate::storage::analytics::ObjectKind::Manifest
        {
            return Err(crate::checkpoint::corrupt("recovered root capture"));
        }
        for (name, root) in [
            ("operations", &snapshot.operations),
            ("revisions", &snapshot.revisions),
        ] {
            if serde_json::to_value(root).map_err(crate::checkpoint::corrupt)? != value[name] {
                return Err(crate::checkpoint::corrupt(
                    "recovered root differs from manifest",
                ));
            }
        }
        let files = snapshot
            .files
            .as_ref()
            .ok_or_else(|| crate::checkpoint::corrupt("recovered file metadata missing"))?;
        if serde_json::to_value(&files.index).map_err(crate::checkpoint::corrupt)?
            != value["zonemap_index"]
            || serde_json::to_value(&files.deletions).map_err(crate::checkpoint::corrupt)?
                != value["deletions"]
        {
            return Err(crate::checkpoint::corrupt(
                "recovered file metadata differs from manifest",
            ));
        }
        if snapshot.revisions.as_ref().map(|r| r.summary())
            != Some(&SubtreeSummary::Revisions(coverage))
            || match snapshot.operations.as_ref().map(|r| r.summary()) {
                None => operations != 0,
                Some(SubtreeSummary::Count(count)) => *count != operations,
                _ => true,
            }
        {
            return Err(crate::checkpoint::corrupt("recovered root coverage"));
        }
        if !roots.primary.available() || !roots.operations.available() {
            return Err(EngineError::Unsupported {
                operation: "analytics recovered lookup readers",
            });
        }
        let mut snapshot = (**snapshot).clone();
        snapshot.exact = Some(Arc::new(
            super::exact::recover(
                &self.inner,
                objects,
                remote.bounds,
                &value["pk"],
                head.current.generation,
                head.current.checkpoint,
                deadline,
            )
            .await?,
        ));
        super::recovery_coverage::verify(&self.inner, &snapshot, objects, remote.bounds, deadline)
            .await?;
        super::exact::install_snapshot(&self.inner, &snapshot).await?;
        // The manifest bounds the decoded root references and the pin's child list.
        // Custom sources retain their own lease if they keep decoded pages.
        let retained = reserve(
            "Q retained",
            allocation,
            limits.index_retained_bytes,
            limits.index_retained_global_bytes,
        )?;
        snapshot.lease = Some(Retained::new((snapshot.lease.take(), retained, pin)));
        let snapshot = Arc::new(snapshot);
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.active || gate.closed {
            return Err(EngineError::Conflict {
                reason: "recovery requires private history".into(),
            });
        }
        let mut p = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if p.runs.ingested != 0 || p.index.view.queryable != 0 {
            return Err(crate::checkpoint::corrupt(
                "recovery baseline already installed",
            ));
        }
        let c = snapshot.checkpoint;
        let mut runs = super::RunStore::default();
        runs.ingested = c;
        runs.covered = c;
        let mut view = (*p.index.view).clone();
        view.queryable = c;
        view.tail = runs.pin(self.identity().clone(), c, c)?;
        view.directories = Some(snapshot);
        view.epoch += 1;
        // Explicit recovery supplies the lookup readers. Automatic composition
        // installed these same handles when it prepared the private table.
        let mut primary = self.inner.pk_source.lock().map_err(|_| super::failed())?;
        if !Arc::ptr_eq(&primary, &roots.primary) {
            *primary = roots.primary;
        }
        let mut operations = self
            .inner
            .operation_source
            .lock()
            .map_err(|_| super::failed())?;
        if !operations
            .as_ref()
            .is_some_and(|source| Arc::ptr_eq(source, &roots.operations))
        {
            *operations = Some(roots.operations);
        }
        p.runs = runs;
        let old = std::mem::replace(&mut p.index.view, Arc::new(view));
        drop(p);
        drop(gate);
        drop(old);
        Ok((c, head.current.generation))
    }
}

fn coverage(v: &serde_json::Value) -> Result<Coverage, EngineError> {
    let n = |name: &str| {
        v[name]
            .as_u64()
            .ok_or_else(|| crate::checkpoint::corrupt("coverage integer"))
    };
    Coverage::new(
        n("first")?,
        n("last")?,
        n("revisions")?,
        n("data")?,
        n("schema")?,
    )
    .map_err(crate::checkpoint::corrupt)
}
/// Retirement candidates are control metadata, not live roots or delete authority.
/// A missing field denotes an older manifest with no recorded candidates.
fn retired_objects(value: &serde_json::Value) -> Result<Vec<ObjectIdentity>, EngineError> {
    let Some(value) = value.get("retired") else {
        return Ok(Vec::new());
    };
    let objects: Vec<ObjectIdentity> =
        Deserialize::deserialize(value).map_err(crate::checkpoint::corrupt)?;
    for object in &objects {
        ObjectRef::new(
            object.key.as_str().into(),
            object.version.0.clone(),
            object.length,
            object.sha256,
            ObjectKind::Data,
        )
        .map_err(crate::checkpoint::corrupt)?;
    }
    Ok(objects)
}

fn check_header(
    v: &serde_json::Value,
    current: &crate::authority::Current,
    limits: &crate::common::config::AnalyticsFormatLimits,
) -> Result<(), EngineError> {
    if v["format"].as_str() != Some("kivodb.manifest/analytics-1") {
        return Err(EngineError::Unsupported {
            operation: "analytics manifest format",
        });
    }
    if v["table"].as_str() != Some(&current.history.table_id)
        || v["history"].as_str() != Some(&current.history.history_epoch)
        || v["generation"].as_u64() != Some(current.generation)
        || v["checkpoint"].as_u64() != Some(current.checkpoint)
        || v["publication"].as_str() != Some(&current.publication)
        || v["parent"].is_null()
        || v["limits"] != serde_json::to_value(limits).map_err(crate::checkpoint::corrupt)?
    {
        return Err(crate::checkpoint::corrupt(
            "analytics recovery manifest identity",
        ));
    }
    retired_objects(v)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::{ObjectKey, ObjectVersion};
    #[test]
    fn analytics_recovery_retired_defaults_and_validates_identities() {
        assert!(retired_objects(&serde_json::json!({})).unwrap().is_empty());
        let object = ObjectIdentity {
            key: ObjectKey::new("rust-analytics-1/checkpoint/old/data").unwrap(),
            version: ObjectVersion("version".into()),
            length: 12,
            sha256: [1; 32],
        };
        assert_eq!(
            retired_objects(&serde_json::json!({"retired": [object]})).unwrap(),
            vec![object.clone()]
        );
        for invalid in [
            serde_json::Value::Null,
            serde_json::json!({}),
            serde_json::json!([{"key": "../bad"}]),
        ] {
            assert!(retired_objects(&serde_json::json!({"retired": invalid})).is_err());
        }
        let mut invalid = object;
        invalid.version = ObjectVersion(String::new());
        assert!(retired_objects(&serde_json::json!({"retired": [invalid]})).is_err());
    }

    #[test]
    fn analytics_recovery_coverage_rejects_gaps_counts_and_unknown_manifest() {
        for value in [
            serde_json::json!({"first":1,"last":3,"revisions":2,"data":2,"schema":0}),
            serde_json::json!({"first":1,"last":2,"revisions":2,"data":2,"schema":1}),
            serde_json::json!({"first":1,"last":2,"revisions":2,"data":2}),
        ] {
            assert!(coverage(&value).is_err());
        }
        let partial =
            coverage(&serde_json::json!({"first":2,"last":3,"revisions":2,"data":1,"schema":1}))
                .unwrap();
        assert!(partial.check_root(3, 1).is_err());
        let valid =
            coverage(&serde_json::json!({"first":1,"last":3,"revisions":3,"data":2,"schema":1}))
                .unwrap();
        assert!(valid.check_root(3, 3).is_err());
        let current = crate::authority::Current {
            format: 1,
            index_format: Some("rust-analytics-1".into()),
            history: LogIdentity {
                table_id: "table".into(),
                history_epoch: "history".into(),
            },
            generation: 2,
            checkpoint: 3,
            publication: "publication".into(),
            fence: "fence".into(),
            manifest: ObjectIdentity {
                key: crate::object_store::ObjectKey::new(
                    "rust-analytics-1/checkpoint/publication/manifest.json",
                )
                .unwrap(),
                version: crate::object_store::ObjectVersion("version".into()),
                length: 1,
                sha256: [0; 32],
            },
        };
        for format in [
            serde_json::json!(1),
            serde_json::json!("kivodb.manifest/analytics-99"),
        ] {
            assert!(matches!(
                check_header(
                    &serde_json::json!({"format":format}),
                    &current,
                    &crate::common::config::AnalyticsFormatLimits::correctness_profile()
                ),
                Err(EngineError::Unsupported { .. })
            ));
        }
    }
}
