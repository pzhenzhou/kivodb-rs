use std::time::Instant;

use tokio::sync::watch;

use super::{CommitResult, EngineError, LogIdentity, OperationId, UnknownCause};

/// An accepted operation's ID and repeatable completion observer.
///
/// Keep the ticket before starting a cancelable wait. Dropping a wait or the last
/// ticket does not cancel service-owned work. A successful result requires both
/// durable WAL and complete publication at I, not Q or C.
#[derive(Clone, Debug)]
pub struct PutTicket {
    pub(crate) identity: LogIdentity,
    pub(crate) operation: OperationId,
    // The service publishes exactly one terminal outcome. It must retain its
    // sender and accepted-work ownership even if every observer is dropped.
    pub(crate) completion: watch::Receiver<Option<Result<CommitResult, EngineError>>>,
}

impl PutTicket {
    /// The original ID, available before any asynchronous observation.
    pub fn operation_id(&self) -> &OperationId {
        &self.operation
    }

    /// The immutable history that owns this operation.
    pub fn identity(&self) -> &LogIdentity {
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
    /// with this ticket's original ID. Neither expiration nor outer cancellation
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
            let identity = LogIdentity {
                table_id: "table".into(),
                history_epoch: "history".into(),
            };
            let operation = OperationId::new("original-operation".into()).unwrap();
            let (sender, receiver) = watch::channel(None);
            let ticket = PutTicket {
                identity: identity.clone(),
                operation: operation.clone(),
                completion: receiver,
            };

            let mut canceled_wait = Box::pin(ticket.wait());
            assert!(matches!(
                canceled_wait
                    .as_mut()
                    .poll(&mut Context::from_waker(Waker::noop())),
                Poll::Pending
            ));
            drop(canceled_wait);
            assert!(matches!(
                ticket.wait_until(Instant::now()).await,
                Err(EngineError::OutcomeUnknown {
                    identity: found, operation: id, cause: UnknownCause::Deadline
                }) if found == identity && id == operation
            ));

            let original = CommitResult {
                identity,
                operation,
                original: OperationResult {
                    status: OperationStatus::Succeeded,
                    revision: 1,
                    affected_rows: 2,
                    observed_checkpoint: 0,
                },
            };
            sender.send_replace(Some(Ok(original.clone())));
            drop(sender);
            assert_eq!(ticket.wait().await.unwrap(), original);
            assert_eq!(ticket.wait_until(Instant::now()).await.unwrap(), original);

            let (sender, receiver) = watch::channel(None);
            let lost = PutTicket {
                completion: receiver,
                ..ticket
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
