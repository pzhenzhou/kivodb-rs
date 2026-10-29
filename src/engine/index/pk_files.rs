//! Bounded whole-object input for the uncovered-file safety net.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, UInt64Array};
use futures_util::future::BoxFuture;
use tokio::runtime::Handle;
use tokio::sync::{Semaphore, oneshot};
use tokio::time::{self, Instant};

use super::KeyCodec;
use super::base::{
    BaseLocation, DeletionRequest, DeletionSource, PkRequest, PkResults, PkSnapshot,
};
use crate::api::EngineError;
use crate::catalog::MetadataObjects;
use crate::common::config::FileWriteConfig;
use crate::common::identity::VersionStamp;
use crate::common::schema::TableDef;
use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion, ReadTarget};
use crate::resources::{Claim, Ledger};
use crate::storage::analytics::SELECTION_PAGE_ROWS;
use crate::storage::analytics::file_write::Registry;
use crate::storage::analytics::page::FileKey;
use crate::storage::pk_columns;

/// Composition shares the ledger and blocking-work limit and drains the registry
/// during Close. Dropping the observer never releases an accepted worker's lease.
pub(crate) struct PkFiles<S> {
    pub objects: Arc<S>,
    pub schema: Arc<TableDef>,
    pub deletions: Arc<dyn DeletionSource>,
    pub ledger: Arc<Ledger>,
    pub limits: FileWriteConfig,
    pub work: Arc<Semaphore>,
    pub registry: Arc<Registry>,
}
impl<S: MetadataObjects> PkSnapshot for PkFiles<S> {
    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        Box::pin(async move {
            request.snapshot.validate(&self.schema)?;
            let deadline = request.deadline;
            let permit = time::timeout_at(deadline, self.work.clone().acquire_owned())
                .await
                .map_err(|_| expired())?
                .map_err(|_| EngineError::Closed)?;
            let active = self.registry.enter()?;
            let objects = self.objects.clone();
            let schema = self.schema.clone();
            let deletions = self.deletions.clone();
            let ledger = self.ledger.clone();
            let limits = self.limits.clone();
            let runtime = Handle::current();
            let (send, receive) = oneshot::channel();
            tokio::task::spawn_blocking(move || {
                let result = runtime.block_on(scan(
                    objects.as_ref(),
                    &schema,
                    deletions.as_ref(),
                    &ledger,
                    &limits,
                    &request,
                    &send,
                ));
                drop(request);
                drop(permit);
                drop(active);
                let _ = send.send(result);
            });
            time::timeout_at(deadline, receive)
                .await
                .map_err(|_| expired())?
                .map_err(|_| EngineError::ComponentFailed {
                    component: "PK file reader",
                    reason: "reader worker ended".into(),
                })?
        })
    }
}

async fn scan<S: MetadataObjects>(
    objects: &S,
    schema: &TableDef,
    deletions: &dyn DeletionSource,
    ledger: &Arc<Ledger>,
    limits: &FileWriteConfig,
    request: &PkRequest,
    observer: &oneshot::Sender<Result<PkResults, EngineError>>,
) -> Result<PkResults, EngineError> {
    let check = || {
        if observer.is_closed() {
            return Err(EngineError::Closed);
        }
        if Instant::now() >= request.deadline {
            return Err(expired());
        }
        Ok(())
    };
    check()?;
    let files = request
        .snapshot
        .files
        .as_ref()
        .ok_or_else(|| corrupt("PK files missing"))?;
    let comparator = request
        .snapshot
        .format
        .layout()
        .cluster_comparator(schema)
        .map_err(corrupt)?
        .identity()
        .map_err(corrupt)?;
    let mut results: BTreeMap<_, Option<BaseLocation>> = BTreeMap::new();
    let mut result_bytes = 0u64;
    for key in &request.keys {
        result_bytes = result_bytes.saturating_add(key.as_bytes().len() as u64 + 256);
        bound(result_bytes, request.output_bytes)?;
        results.insert(key.clone(), None);
    }
    for stored in &files.directory.shards {
        for row in 0..stored.shard.len() {
            check()?;
            let entry = stored
                .shard
                .entry(&files.layout, row, request.output_bytes as usize)
                .map_err(corrupt)?;
            if entry.pk_covered {
                continue;
            }
            let key = FileKey::from_file(&entry.file);
            let state = files
                .file(&key)
                .map_err(corrupt)?
                .ok_or_else(|| corrupt("PK file membership"))?;
            let data = state.data();
            let domain = state.deleted().domain();
            if domain.0 != schema.identity().table_id
                || domain.1 != schema.identity().history_epoch
                || data.schema() != schema.fingerprint()
                || data.comparator() != &comparator
            {
                return Err(corrupt("PK file history/schema"));
            }
            // The flat segment includes non-PK columns. Charge the COMPLETE
            // encoded object, even though projection exports only PK/stamps.
            let length = data.data().length();
            bound(length, limits.file_bytes)?;
            let _input = ledger.reserve(
                &mut ledger.lock(),
                vec![
                    Claim::global("PK encoded input", length, limits.file_bytes),
                    Claim::global(
                        "PK decoded workspace",
                        limits.input_bytes + length,
                        limits.input_bytes + limits.file_bytes,
                    ),
                ],
                "uncovered PK read",
            )?;
            let identity = ObjectIdentity {
                key: ObjectKey::new(data.data().key())?,
                version: ObjectVersion(data.data().version().into()),
                length,
                sha256: *data.data().digest(),
            };
            let object = objects
                .read(ReadTarget::Pinned(identity.clone()), length as usize)
                .await?;
            check()?;
            if object.identity != identity || object.bytes.as_slice().len() as u64 != length {
                return Err(corrupt("PK pinned input identity/length"));
            }
            // The backend verifies the complete digest. Decode holds that input
            // reservation and the captured manifest through actual completion.
            let bytes = object.bytes.as_slice().to_vec();
            drop(object);
            let rows = pk_columns::decode(
                bytes,
                schema,
                request.snapshot.format.layout(),
                data.row_count(),
                limits.input_bytes,
            )
            .await?;
            check()?;
            let count = request.snapshot.format.layout().primary_fields().len();
            let codec = KeyCodec::new(schema.limits());
            let keys = codec
                .bind_projected_primary(
                    schema,
                    request.snapshot.format.layout(),
                    &rows.columns()[..count],
                    rows.num_rows(),
                )
                .map_err(corrupt)?;
            let revisions = rows
                .column(count)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("PK revision type"))?;
            let mutations = rows
                .column(count + 1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("PK mutation type"))?;
            if revisions.null_count() != 0 || mutations.null_count() != 0 {
                return Err(corrupt("PK null stamp"));
            }
            let mut selection = None;
            for ordinal in 0..rows.num_rows() {
                check()?;
                let number = ordinal as u64 / SELECTION_PAGE_ROWS as u64;
                if ordinal % SELECTION_PAGE_ROWS == 0 {
                    selection = Some(
                        deletions
                            .page(DeletionRequest {
                                snapshot: request.snapshot.clone(),
                                file: state.clone(),
                                number,
                                output_bytes: request.output_bytes,
                                deadline: request.deadline,
                                lease: request.lease.clone(),
                            })
                            .await?,
                    );
                }
                let stamp = VersionStamp {
                    revision: revisions.value(ordinal),
                    mutation_ordinal: mutations.value(ordinal),
                };
                if stamp.revision == 0 || stamp.revision > request.snapshot.checkpoint {
                    return Err(corrupt("PK stamp outside checkpoint"));
                }
                if selection
                    .as_ref()
                    .ok_or_else(|| corrupt("PK deletion page"))?
                    .contains(ordinal as u64)
                    .map_err(corrupt)?
                {
                    continue;
                }
                let primary = keys.primary_at(ordinal).map_err(corrupt)?;
                let Some(current) = results.get_mut(&primary) else {
                    continue;
                };
                let candidate = BaseLocation {
                    stamp,
                    file_key: key.clone(),
                    state: state.clone(),
                    ordinal: ordinal as u64,
                };
                if current.as_ref().is_some_and(|old| {
                    old.stamp == stamp && (old.file_key != key || old.ordinal != ordinal as u64)
                }) {
                    return Err(corrupt("conflicting live PK stamp"));
                }
                if current.as_ref().is_none_or(|old| old.stamp < stamp) {
                    if current.is_none() {
                        result_bytes = result_bytes.saturating_add(
                            2 * data.file_id().len() as u64
                                + 2 * data.cluster_bounds().0.len() as u64
                                + 512,
                        );
                        bound(result_bytes, request.output_bytes)?;
                    }
                    *current = Some(candidate);
                }
            }
        }
    }
    check()?;
    Ok(request
        .keys
        .iter()
        .map(|key| (key.clone(), results.get(key).cloned().flatten()))
        .collect())
}
fn bound(bytes: u64, limit: u64) -> Result<(), EngineError> {
    if bytes > limit {
        return Err(EngineError::ResourceExhausted {
            resource: "PK file bytes",
        });
    }
    Ok(())
}
fn corrupt(error: impl std::fmt::Display) -> EngineError {
    EngineError::Corruption {
        reason: error.to_string(),
    }
}
fn expired() -> EngineError {
    EngineError::MaintenanceDeadline {
        phase: "PK file reader",
    }
}

/// Preserve the initial empty-history reader until the first exact version is
/// published. Every published exact version uses the same-manifest adapter.
pub(crate) struct Binding {
    pub initial: Arc<dyn PkSnapshot>,
    pub exact: super::exact_source::ExactPkSource,
}
impl PkSnapshot for Binding {
    fn lookup_batch(&self, request: PkRequest) -> BoxFuture<'_, Result<PkResults, EngineError>> {
        if request.snapshot.exact.is_some() {
            self.exact.lookup_batch(request)
        } else {
            self.initial.lookup_batch(request)
        }
    }
}
