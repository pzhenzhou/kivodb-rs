//! Append admission checks and durable decided-batch writes.

#[cfg(test)]
use std::sync::Arc;
use std::time::Instant;

use raft_engine::LogBatch;

#[cfg(test)]
use super::super::filesystem::SyncFault;
use super::super::measure;
use super::metadata::put;
use super::{EnteredAppend, HISTORY, HistoryLog, HistoryState};
use crate::wal::backend::Entries;
use crate::wal::codec::{invalid, limit};
use crate::wal::error::{AppendError, WalError};
use crate::wal::prepared::PreparedAppend;
use crate::wal::{DurableReceipt, backend, codec};

impl HistoryLog {
    pub(crate) fn is_failed(&self) -> bool {
        self.shared
            .gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .failed
    }

    #[cfg(test)]
    pub(crate) fn fail_next_write(&self) {
        self.shared.enter().unwrap().resources().fail_after_write = true;
    }

    pub(in crate::wal) fn admit_append(&self) -> Result<EnteredAppend, WalError> {
        self.shared.enter_append()
    }

    #[cfg(test)]
    pub(crate) fn sync_fault(&self) -> Arc<SyncFault> {
        self.shared.sync_fault.clone()
    }

    pub(in crate::wal) fn append_prepared(
        &self,
        entered: &EnteredAppend,
        prepared: PreparedAppend,
    ) -> Result<DurableReceipt, AppendError> {
        let rejected = |source| AppendError::Rejected {
            source: Box::new(source),
        };
        let wait = Instant::now();
        let mut operation = entered.lease().map_err(rejected)?;
        measure::update(|m| m.lease_wait = wait.elapsed());
        let framing = Instant::now();
        let resources = operation.resources();
        let config = &self.shared.config;
        let prepared = (|| {
            let history = resources
                .history
                .as_ref()
                .filter(|h| h.metadata.identity == prepared.identity)
                .ok_or_else(|| WalError::HistoryNotFound {
                    identity: prepared.identity.clone(),
                })?;
            if history.metadata.retired {
                return Err(WalError::Conflict {
                    reason: "retired history".into(),
                });
            }
            match history.state {
                HistoryState::Ready => {}
                HistoryState::RecoveryFailed => {
                    return Err(WalError::RecoveryFailed {
                        identity: prepared.identity.clone(),
                    });
                }
                _ => {
                    return Err(WalError::RecoveryRequired {
                        identity: prepared.identity.clone(),
                    });
                }
            }
            let mut schemas = history.schemas.clone();
            let mut last = history.metadata.last_revision;
            for record in &prepared.bindings {
                let expected = last
                    .checked_add(1)
                    .ok_or_else(|| invalid("revision overflow"))?;
                if record.revision != expected {
                    return Err(WalError::RevisionMismatch {
                        identity: prepared.identity.clone(),
                        expected,
                        actual: record.revision,
                    });
                }
                codec::apply_schema_binding(
                    &mut schemas,
                    record.schema_version,
                    record.definition.as_ref(),
                )?;
                last = record.revision;
            }
            let mut metadata = history.metadata.clone();
            metadata.last_revision = last;
            let mut batch = LogBatch::default();
            batch
                .add_entries::<Entries>(history.group, &prepared.entries)
                .map_err(|e| backend::error("encode entries", e))?;
            put(&mut batch, history.group, HISTORY, &metadata, config)?;
            // The public upstream bound includes control metadata and footer.
            // Reject before write; never infer backend size from envelopes alone.
            limit(
                "backend framed bytes",
                batch.approximate_size() as u64,
                i32::MAX as u64,
            )?;
            measure::update(|m| {
                m.framing = framing.elapsed();
                m.entry_copy_bytes = prepared.encoded_bytes;
                m.framed_bytes = batch.approximate_size() as u64;
            });
            let receipt = DurableReceipt {
                identity: prepared.identity.clone(),
                first_revision: prepared.bindings[0].revision,
                last_revision: last,
                record_count: prepared.bindings.len(),
                encoded_bytes: prepared.encoded_bytes,
            };
            Ok((batch, metadata, schemas, receipt))
        })();
        let (mut batch, metadata, schemas, receipt) = prepared.map_err(rejected)?;
        let backend_start = Instant::now();
        let result = resources.write(&mut batch);
        measure::update(|m| m.backend = backend_start.elapsed());
        if let Err(source) = result {
            resources.failed = true;
            return Err(AppendError::OutcomeUnknown {
                identity: receipt.identity,
                first_revision: receipt.first_revision,
                last_revision: receipt.last_revision,
                source: Box::new(source),
            });
        }
        let history = resources
            .history
            .as_mut()
            .filter(|h| h.metadata.identity == receipt.identity)
            .expect("validated history under exclusive operation");
        history.metadata = metadata;
        history.schemas = schemas;
        Ok(receipt)
    }
}
