use std::time::Instant;

use tokio::sync::watch;

use super::{CommitResult, EngineError, OperationId, TableHistory, UnknownCause};

/// An accepted operation's ID and repeatable completion observer.
///
/// Keep this handle to resume a canceled wait. The service completes accepted
/// work even if all observers drop. Success requires durable WAL and complete
/// publication at I.
#[derive(Clone, Debug)]
pub struct PendingWrite {
    pub(crate) identity: TableHistory,
    pub(crate) operation: OperationId,
    // The service publishes exactly one terminal outcome. It must retain its
    // sender and accepted-work ownership even if every observer is dropped.
    pub(crate) completion: watch::Receiver<Option<Result<CommitResult, EngineError>>>,
}

impl PendingWrite {
    /// The original ID, available before any asynchronous observation.
    pub fn operation_id(&self) -> &OperationId {
        &self.operation
    }

    /// The immutable history that owns this operation.
    pub fn identity(&self) -> &TableHistory {
        &self.identity
    }

    /// Observe the original completion. Repeated waits return the same outcome.
    pub async fn wait(&self) -> Result<CommitResult, EngineError> {
        let mut receiver = self.completion.clone();
        loop {
            // Release the watch guard before await. Marking the value as seen
            // and then waiting cannot miss a publication between these steps.
            let outcome = receiver.borrow_and_update().clone();
            if let Some(outcome) = outcome {
                return outcome;
            }
            if receiver.changed().await.is_err() {
                // A final send followed by sender drop can race with closure.
                return receiver
                    .borrow()
                    .clone()
                    .unwrap_or_else(|| Err(self.unknown(UnknownCause::CompletionLost)));
            }
        }
    }

    /// Observe completion until a caller deadline using the current Tokio runtime.
    ///
    /// An available outcome wins over expiration. Otherwise return OutcomeUnknown
    /// with this observer's original ID. Neither expiration nor outer cancellation
    /// changes the completion cell or revokes accepted work.
    pub async fn wait_until(&self, deadline: Instant) -> Result<CommitResult, EngineError> {
        if let Some(outcome) = self.completion.borrow().clone() {
            return outcome;
        }
        if Instant::now() >= deadline {
            return Err(self.unknown(UnknownCause::Deadline));
        }
        match tokio::time::timeout_at(deadline.into(), self.wait()).await {
            Ok(outcome) => outcome,
            Err(_) => self
                .completion
                .borrow()
                .clone()
                .unwrap_or_else(|| Err(self.unknown(UnknownCause::Deadline))),
        }
    }

    fn unknown(&self, cause: UnknownCause) -> EngineError {
        let error = EngineError::OutcomeUnknown {
            identity: self.identity.clone(),
            operation: self.operation.clone(),
            cause,
        };
        crate::common::log::failure(
            "kivodb::write",
            "PutTicket::unknown",
            &self.identity,
            &self.operation,
            &error,
        );
        error
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    use super::*;
    use crate::wal::{OperationResult, OperationStatus};

    #[test]
    fn canceled_and_expired_observers_retain_original_completion() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(async {
            let identity = TableHistory {
                table_id: "table".into(),
                history_id: "history".into(),
            };
            let operation = OperationId::new("original-operation".into()).unwrap();
            let (sender, receiver) = watch::channel(None);
            let observer = PendingWrite {
                identity: identity.clone(),
                operation: operation.clone(),
                completion: receiver,
            };

            let mut canceled_wait = Box::pin(observer.wait());
            assert!(matches!(
                canceled_wait
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop())),
                Poll::Pending
            ));
            drop(canceled_wait);
            assert!(matches!(
                observer.wait_until(Instant::now()).await,
                Err(EngineError::OutcomeUnknown {
                    identity: found, operation: id, cause: UnknownCause::Deadline
                }) if found == identity && id == operation
            ));

            let original = CommitResult {
                identity,
                operation,
                original: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: 1,
                    affected_rows: 2,
                    observed_checkpoint: 0,
                },
            };
            sender.send_replace(Some(Ok(original.clone())));
            drop(sender);
            assert_eq!(observer.wait().await.unwrap(), original);
            assert_eq!(observer.wait_until(Instant::now()).await.unwrap(), original);

            let (sender, receiver) = watch::channel(None);
            let lost = PendingWrite {
                completion: receiver,
                ..observer
            };
            drop(sender);
            assert!(matches!(
                lost.wait().await,
                Err(EngineError::OutcomeUnknown {
                    cause: UnknownCause::CompletionLost,
                    ..
                })
            ));
        });
    }
}
