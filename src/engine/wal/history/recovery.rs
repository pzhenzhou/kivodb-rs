//! Recovery cursor validation and session completion.
use super::{HistoryRecoveryReader, HistoryState};
use crate::wal::error::WalError;
use crate::wal::{CommitRecord, RecoveryReader, RecoverySummary, codec};

impl RecoveryReader for HistoryRecoveryReader {
    fn next(&mut self) -> Result<Option<CommitRecord>, WalError> {
        let shared = self.shared.upgrade().ok_or(WalError::Closed)?;
        let mut operation = shared.enter()?;
        let resources = operation.resources();
        if self.failed {
            return Err(WalError::RecoveryFailed {
                identity: self.identity.clone(),
            });
        }
        if !resources
            .history_for(&self.identity)
            .expect("reader owns an existing history")
            .state
            .owns_session(&self.session)
        {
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
                checkpoint_csn: self.checkpoint,
                recovered_csn: self.end,
                replayed_records: self.end - self.checkpoint,
            });
            return Ok(None);
        }
        let csn = self.delivered + 1; // delivered < end, so this cannot overflow.
        let outcome = (|| {
            let entry = resources.read_commit(&self.identity, csn)?;
            if entry.index != csn {
                return Err(WalError::RevisionMismatch {
                    identity: self.identity.clone(),
                    expected: csn,
                    actual: entry.index,
                });
            }
            let record = codec::decode(&self.identity, csn, &entry.record, &shared.config)?;
            codec::apply_schema(&mut self.schemas, &record).map_err(|_| WalError::Corruption {
                identity: Some(self.identity.clone()),
                csn: Some(csn),
                reason: "unknown or conflicting schema in recovery".into(),
            })?;
            Ok(record)
        })();
        match outcome {
            Ok(record) => {
                self.delivered = csn;
                Ok(Some(record))
            }
            Err(error) => {
                self.failed = true;
                resources
                    .history_for_mut(&self.identity)
                    .expect("reader owns an existing history")
                    .state = HistoryState::RecoveryFailed;
                if matches!(error, WalError::Backend { .. } | WalError::Io { .. }) {
                    resources.fail();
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
            && let Some(history) = operation.resources().history_for_mut(&self.identity)
            && history.state.owns_session(&self.session)
        {
            history.state = HistoryState::NeedsRecovery;
        }
    }
}
