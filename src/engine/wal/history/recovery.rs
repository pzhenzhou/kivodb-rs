//! Recovery cursor validation and session completion.
use super::{HistoryRecoveryReader, HistoryState};
use crate::wal::error::WalError;
use crate::wal::{DecidedRecord, RecoveryReader, RecoverySummary, codec};

impl RecoveryReader for HistoryRecoveryReader {
    fn next(&mut self) -> Result<Option<DecidedRecord>, WalError> {
        let shared = self.shared.upgrade().ok_or(WalError::Closed)?;
        let mut operation = shared.enter()?;
        let resources = operation.resources();
        if self.failed {
            return Err(WalError::RecoveryFailed {
                identity: self.identity.clone(),
            });
        }
        let history = resources
            .history
            .as_mut()
            .filter(|h| h.metadata.identity == self.identity)
            .expect("reader owns an existing history");
        if !history.state.owns_session(&self.session) {
            return Err(WalError::Conflict {
                reason: "recovery session is no longer active".into(),
            });
        }
        if self.summary.is_some() {
            return Ok(None);
        }
        if self.delivered == self.end {
            self.summary = Some(RecoverySummary {
                identity: self.identity.clone(),
                checkpoint_revision: self.checkpoint,
                recovered_revision: self.end,
                replayed_records: self.end - self.checkpoint,
            });
            return Ok(None);
        }
        let revision = self.delivered + 1; // delivered < end, so this cannot overflow.
        let outcome = (|| {
            let entry = resources
                .reader
                .read(history.group, revision)?
                .ok_or_else(|| WalError::Corruption {
                    identity: Some(self.identity.clone()),
                    revision: Some(revision),
                    reason: "missing revision in recovery range".into(),
                })?;
            if entry.index != revision {
                return Err(WalError::RevisionMismatch {
                    identity: self.identity.clone(),
                    expected: revision,
                    actual: entry.index,
                });
            }
            let record = codec::decode(&self.identity, revision, &entry.record, &shared.config)?;
            codec::apply_schema(&mut self.schemas, &record).map_err(|_| WalError::Corruption {
                identity: Some(self.identity.clone()),
                revision: Some(revision),
                reason: "unknown or conflicting schema in recovery".into(),
            })?;
            Ok(record)
        })();
        match outcome {
            Ok(record) => {
                self.delivered = revision;
                Ok(Some(record))
            }
            Err(error) => {
                self.failed = true;
                history.state = HistoryState::RecoveryFailed;
                if matches!(error, WalError::Backend { .. } | WalError::Io { .. }) {
                    resources.failed = true;
                }
                Err(error)
            }
        }
    }

    fn summary(&self) -> Option<&RecoverySummary> {
        self.summary.as_ref()
    }
}
impl Drop for HistoryRecoveryReader {
    fn drop(&mut self) {
        if self.confirmed || self.failed {
            return;
        }
        if let Some(shared) = self.shared.upgrade()
            && let Ok(mut operation) = shared.enter()
            && let Some(history) = operation
                .resources()
                .history
                .as_mut()
                .filter(|h| h.metadata.identity == self.identity)
            && history.state.owns_session(&self.session)
        {
            history.state = HistoryState::NeedsRecovery;
        }
    }
}
