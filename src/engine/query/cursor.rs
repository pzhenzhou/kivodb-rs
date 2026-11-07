//! The result stream of one query (HLD 1.1, 3.5, K6).
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc;

use super::registry::{QueryId, QueryState, Registration};
use crate::api::RecordCursor;
use crate::domain::error::EngineError;

/// Batches in flight between the query task and the cursor.
pub(crate) const RESULT_QUEUE: usize = 2;

/// One message from the query task. Only `Finished` ends a stream successfully.
pub(crate) enum Message {
    Batch(RecordBatch),
    Failed(EngineError),
    Finished,
}

/// Exclusive result stream. It holds the query registration, so Close waits
/// until the caller releases it (R8a). Dropping it stops observation only:
/// accepted work keeps its resources until it ends (3.5).
pub struct QueryCursor {
    receiver: mpsc::Receiver<Message>,
    registration: Arc<Registration>,
    terminal: Option<Result<(), EngineError>>,
}

impl fmt::Debug for QueryCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryCursor")
            .field("id", &self.id())
            .field("terminal", &self.terminal)
            .finish_non_exhaustive()
    }
}

impl QueryCursor {
    pub(crate) fn new(receiver: mpsc::Receiver<Message>, registration: Arc<Registration>) -> Self {
        Self {
            receiver,
            registration,
            terminal: None,
        }
    }

    pub fn id(&self) -> QueryId {
        self.registration.id()
    }

    /// Stop the query. The next call to `next` returns `Cancelled` unless the
    /// stream had already ended.
    pub fn cancel(&self) {
        self.registration.cancel();
    }
}

impl RecordCursor for QueryCursor {
    async fn next(&mut self) -> Result<Option<RecordBatch>, EngineError> {
        if let Some(terminal) = &self.terminal {
            return terminal.clone().map(|()| None);
        }
        let terminal = match self.receiver.recv().await {
            Some(Message::Batch(batch)) => return Ok(Some(batch)),
            Some(Message::Finished) => Ok(()),
            Some(Message::Failed(error)) => Err(error),
            // The task ended without a terminal message: a panic, or a
            // runtime shutdown. This is never a successful end of stream.
            None => Err(EngineError::ComponentFailed {
                component: "query task",
                reason: "ended without a result".into(),
            }),
        };
        self.terminal = Some(terminal.clone());
        terminal.map(|()| None)
    }
}

/// Forward a planned stream to the cursor until it ends, fails, is cancelled,
/// or the cursor is released.
pub(crate) async fn forward(
    mut stream: impl Stream<Item = Result<RecordBatch, EngineError>> + Unpin,
    sender: mpsc::Sender<Message>,
    registration: &Registration,
) {
    loop {
        let next = tokio::select! {
            biased;
            () = registration.cancelled() => Err(EngineError::Cancelled),
            next = stream.next() => next.transpose(),
        };
        match next {
            Ok(Some(batch)) => {
                if sender.send(Message::Batch(batch)).await.is_err() {
                    // The caller released the cursor before the end.
                    registration.fail(&EngineError::Cancelled);
                    return;
                }
            }
            Ok(None) => {
                registration.set_state(QueryState::Finishing);
                let _ = sender.send(Message::Finished).await;
                return;
            }
            Err(error) => {
                registration.fail(&error);
                let _ = sender.send(Message::Failed(error)).await;
                return;
            }
        }
    }
}
