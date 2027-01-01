//! Operation resolution and progress barriers.
use std::sync::atomic::Ordering;

use tokio::time::Instant;

use super::table::WriteTable;
use crate::api::{
    CheckpointTracker, CommitResult, HealthSnapshot, IndexTracker, OperationResolution,
    OperationState, OperationTracker, RetainedResult, Watermarks,
};
use crate::common::identity::{CommitPoint, OperationId};
use crate::domain::error::EngineError;
use crate::index::base::OperationRequest;
use crate::resources::{Claim, Retained};
use crate::storage::analytics::OriginalResult;
use crate::write::{failed, input};

impl OperationTracker for WriteTable {
    async fn resolve_operation(&self, id: OperationId) -> Result<OperationResolution, EngineError> {
        // Capture the installed result root under the same lock as in-memory
        // results. Cleanup can remove covered results only after this handoff.
        let (snapshot, source, committed) = {
            let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
            let publication = self
                .inner
                .publication
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if gate.dropped {
                return Err(EngineError::Dropped);
            }
            let runs = &publication.runs;
            let state = if let Some(result) = runs.lookup_result(&id) {
                Some(OperationState::Committed(result.clone()))
            } else if self.inner.service.health.is_failed() {
                return Err(failed());
            } else if gate.pending.contains_key(&id) {
                Some(OperationState::Pending)
            } else {
                if !gate.active {
                    return Err(EngineError::NotFound);
                }
                None
            };
            // Close may release the object-store client. A missing memory result
            // then requires reopening; it is never a negative commit verdict.
            if state.is_none() && gate.closed {
                return Err(EngineError::Closed);
            }
            let snapshot = publication
                .index
                .view
                .directories
                .clone()
                .filter(|d| d.checkpoint > 0);
            let committed = runs.committed_csn();
            if state.is_some() || snapshot.is_none() {
                return Ok(OperationResolution {
                    identity: self.identity().clone(),
                    operation: id,
                    retained_from: u64::from(committed > 0),
                    retained_through: committed,
                    state: state.unwrap_or(OperationState::NotCommitted),
                });
            }
            let source = self
                .inner
                .operation_source
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .clone()
                .ok_or(EngineError::Unsupported {
                    operation: "analytics original result reader",
                })?;
            (snapshot.ok_or_else(failed)?, source, committed)
        };
        let bytes = snapshot.format.limits().result_segment.decoded;
        let lease = self.inner.service.resources.reserve(
            &mut self.inner.service.resources.lock(),
            vec![Claim::global(
                "result lookup",
                bytes,
                self.inner.service.config.write.index_workspace_bytes,
            )],
            "original operation lookup",
        )?;
        let request = OperationRequest {
            snapshot: snapshot.clone(),
            operation: id.as_str().into(),
            output_bytes: bytes,
            deadline: Instant::now() + self.inner.service.config.checkpoint.retry_round_timeout,
            lease: Retained::new(lease),
        };
        // The source owns a write-runtime client. The task retains its byte lease
        // until lookup completes, even if the API observer is cancelled.
        let record = self
            .inner
            .service
            .executors
            .write
            .spawn(async move { source.lookup(request).await })
            .await
            .map_err(|error| EngineError::ComponentFailed {
                component: "operation lookup",
                reason: error.to_string(),
            })??;
        let state = if let Some(record) = record {
            if record.csn() > snapshot.checkpoint {
                return Err(EngineError::Corruption {
                    reason: "original result beyond capture".into(),
                });
            }
            let OriginalResult::Data {
                operation_id,
                request_digest,
                outcome,
            } = record.body()
            else {
                return Err(EngineError::Corruption {
                    reason: "operation points to schema result".into(),
                });
            };
            if operation_id != id.as_str() {
                return Err(EngineError::Corruption {
                    reason: "operation result identity".into(),
                });
            }
            OperationState::Committed(RetainedResult {
                result: CommitResult {
                    operation: id.clone(),
                    identity: self.identity().clone(),
                    original: outcome.clone(),
                },
                request_digest: *request_digest,
            })
        } else {
            OperationState::NotCommitted
        };
        Ok(OperationResolution {
            identity: self.identity().clone(),
            operation: id,
            retained_from: 1,
            retained_through: committed,
            state,
        })
    }
}
impl IndexTracker for WriteTable {
    fn watermarks(&self) -> Result<Watermarks, EngineError> {
        let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.dropped {
            return Err(EngineError::Dropped);
        }
        let publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let checkpoint = self
            .inner
            .checkpoint
            .lock()
            .map_err(|_| super::table_core::poisoned(&self.inner))?;
        Watermarks::new(
            self.identity().clone(),
            publication.runs.committed_csn(),
            publication.index.view.indexed_csn,
            publication.index.view.checkpoint_csn(),
            HealthSnapshot {
                write: self.inner.service.health.is_failed().then(failed),
                index: publication.index.failure.clone(),
                checkpoint: checkpoint.failure().or_else(|| {
                    self.inner
                        .maintenance
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .active_failure()
                }),
            },
            checkpoint.phase(),
        )
    }

    async fn await_indexed(&self, target: CommitPoint) -> Result<CommitPoint, EngineError> {
        if self
            .inner
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .dropped
        {
            return Err(EngineError::Dropped);
        }
        if target.history != *self.identity() {
            return Err(input::invalid("cross-history barrier"));
        }
        let mut changed = self.inner.index_changed.subscribe();
        let mut health = self.inner.service.health.subscribe();
        loop {
            {
                let gate = self.inner.gate.lock().unwrap_or_else(|e| e.into_inner());
                if gate.dropped {
                    return Err(EngineError::Dropped);
                }
                let publication = self
                    .inner
                    .publication
                    .lock()
                    .unwrap_or_else(|e| e.into_inner());
                // A remote publication barrier only affects unreached Q targets.
                if publication.index.view.indexed_csn >= target.csn {
                    return Ok(target);
                }
                if let Some(error) = self
                    .inner
                    .checkpoint
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?
                    .publication_failure()
                {
                    return Err(error);
                }
                if let Some(error) = &publication.index.failure {
                    return Err(error.clone());
                }
                if self.inner.index_stopped.load(Ordering::Acquire) {
                    return Err(EngineError::Closed);
                }
                if self.inner.service.health.is_failed() {
                    return Err(failed());
                }
            }
            tokio::select! {
                r = changed.changed() => r.map_err(|_| failed())?,
                r = health.changed() => r.map_err(|_| failed())?,
            }
        }
    }
}
impl CheckpointTracker for WriteTable {
    async fn await_checkpointed(&self, target: CommitPoint) -> Result<CommitPoint, EngineError> {
        if self
            .inner
            .gate
            .lock()
            .map_err(|_| super::table_core::poisoned(&self.inner))?
            .dropped
        {
            return Err(EngineError::Dropped);
        }
        if target.history != *self.identity() {
            return Err(input::invalid("cross-history barrier"));
        }
        let mut changed = self.inner.index_changed.subscribe();
        let mut health = self.inner.service.health.subscribe();
        loop {
            {
                let gate = self
                    .inner
                    .gate
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?;
                if gate.dropped {
                    return Err(EngineError::Dropped);
                }
                let publication = self
                    .inner
                    .publication
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?;
                if publication.index.view.checkpoint_csn() >= target.csn {
                    return Ok(target);
                }
                let checkpoint_state = self
                    .inner
                    .checkpoint
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?;
                if let Some(blocked) = checkpoint_state.failure() {
                    return Err(blocked);
                }
                if let Some(blocked) = self
                    .inner
                    .maintenance
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?
                    .active_failure()
                {
                    return Err(blocked);
                }
                if self.inner.service.health.is_failed() {
                    return Err(failed());
                }
                if target.csn > publication.index.view.indexed_csn
                    && let Some(e) = &publication.index.failure
                {
                    return Err(e.clone());
                }
                if self.inner.index_stopped.load(Ordering::Acquire) {
                    return Err(EngineError::Closed);
                }
            }
            tokio::select! {
                r = changed.changed() => r.map_err(|_| failed())?,
                r = health.changed() => r.map_err(|_| failed())?,
            }
        }
    }
}
