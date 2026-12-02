//! The result stream of one query.
use std::fmt;
use std::sync::Arc;

use arrow_array::RecordBatch;
use futures_util::{Stream, StreamExt};
use tokio::sync::mpsc;

use crate::api::RecordCursor;
use crate::domain::error::EngineError;
use crate::query::registry::{QueryId, QueryState, Registration};

/// Batches in flight between the query task and the cursor.
pub(crate) const RESULT_QUEUE: usize = 2;

/// One message from the query task. Only `Finished` ends a stream successfully.
pub(crate) enum Message {
    Batch(RecordBatch),
    Finished,
}

/// An unfinished cursor owns a query registration. A terminal cursor retains only its result.
pub struct QueryCursor {
    receiver: mpsc::Receiver<Message>,
    state: CursorState,
    id: QueryId,
}

enum CursorState {
    Active(Arc<Registration>),
    Finished(Result<(), EngineError>),
}

impl fmt::Debug for QueryCursor {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("QueryCursor")
            .field("id", &self.id())
            .field("finished", &matches!(self.state, CursorState::Finished(_)))
            .finish_non_exhaustive()
    }
}

impl QueryCursor {
    pub(crate) fn new(receiver: mpsc::Receiver<Message>, registration: Arc<Registration>) -> Self {
        Self {
            receiver,
            id: registration.id(),
            state: CursorState::Active(registration),
        }
    }

    pub fn id(&self) -> QueryId {
        self.id
    }

    /// Stop the query. The next call to `next` returns `Cancelled` unless the
    /// stream had already ended.
    pub fn cancel(&self) {
        if let CursorState::Active(registration) = &self.state {
            registration.cancel();
        }
    }
}

impl Drop for QueryCursor {
    fn drop(&mut self) {
        self.cancel();
    }
}

impl RecordCursor for QueryCursor {
    async fn next(&mut self) -> Result<Option<RecordBatch>, EngineError> {
        let registration = match &self.state {
            CursorState::Active(r) => r,
            CursorState::Finished(result) => return result.clone().map(|()| None),
        };
        let terminal = tokio::select! {
            biased;
            () = registration.cancelled() => Err(registration.stop_reason()),
            message = self.receiver.recv() => match message {
            Some(Message::Batch(batch)) => return Ok(Some(batch)),
            Some(Message::Finished) => Ok(()),
            None => Err(closed_error(registration)),
            }
        };
        self.receiver.close();
        while self.receiver.try_recv().is_ok() {}
        self.state = CursorState::Finished(terminal.clone());
        terminal.map(|()| None)
    }
}

// The producer can publish a failure and close its channel between the two
// select polls. Check its recorded reason before reporting an unexpected exit.
fn closed_error(registration: &Registration) -> EngineError {
    if registration.is_cancelled() {
        registration.stop_reason()
    } else {
        let error = EngineError::ComponentFailed {
            component: "query task",
            reason: "ended without a result".into(),
        };
        registration.fail("cursor::next -> closed_error", &error);
        error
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
        let message = tokio::select! {
            biased;
            () = registration.cancelled() => Err(registration.stop_reason()),
            next = stream.next() => next.transpose(),
        };
        let message = match message {
            Ok(Some(batch)) => Message::Batch(batch),
            Ok(None) => Message::Finished,
            Err(error) => {
                registration.fail("query -> forward", &error);
                return;
            }
        };
        let finished = matches!(message, Message::Finished);
        tokio::select! {
            biased;
            () = registration.cancelled() => {
                registration.fail("query -> forward", &registration.stop_reason());
                return;
            }
            sent = sender.send(message) => {
                if sent.is_err() {
                    registration.fail("query -> forward", &EngineError::Cancelled);
                    return;
                }
            }
        }
        if finished {
            log::debug!(target: "kivodb::query", query_id:display = registration.id(); "query stream finished");
            registration.set_state(QueryState::Finishing);
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_schema::Schema;
    use futures_util::{poll, stream};

    use super::*;

    #[tokio::test]
    async fn channel_close_reports_the_producer_failure_if_published() {
        let registration = crate::query::tests::registration();
        let (sender, mut receiver) = mpsc::channel::<Message>(1);
        // Reproduce the order of observations in a single select poll.
        assert!(poll!(Box::pin(registration.cancelled())).is_pending());
        let failure = EngineError::InvalidInput {
            reason: "strict conversion".into(),
        };
        registration.fail("test", &failure);
        drop(sender);
        assert!(receiver.recv().await.is_none());
        assert!(
            matches!(closed_error(&registration), EngineError::InvalidInput { reason } if reason == "strict conversion")
        );

        let registration = crate::query::tests::registration();
        let (sender, receiver) = mpsc::channel(1);
        drop(sender);
        let mut cursor = QueryCursor::new(receiver, registration);
        assert!(matches!(
            cursor.next().await,
            Err(EngineError::ComponentFailed {
                component: "query task",
                ..
            })
        ));
    }

    #[tokio::test]
    async fn a_full_result_queue_releases_the_producer_on_cancel_drop_or_failure() {
        for action in ["cancel", "drop", "failure"] {
            let registration = crate::query::tests::registration();
            let (sender, receiver) = mpsc::channel(1);
            let batch = RecordBatch::new_empty(Arc::new(Schema::empty()));
            let mut producer = Box::pin(forward(stream::repeat(Ok(batch)), sender, &registration));
            let mut cursor = QueryCursor::new(receiver, registration.clone());
            assert!(poll!(&mut producer).is_pending());
            assert_eq!(cursor.receiver.len(), 1);
            match action {
                "drop" => drop(cursor),
                "cancel" => {
                    cursor.cancel();
                    assert!(matches!(cursor.next().await, Err(EngineError::Cancelled)));
                }
                _ => {
                    registration.fail(
                        "test",
                        &EngineError::Corruption {
                            reason: "partition".into(),
                        },
                    );
                    cursor.cancel();
                    assert!(matches!(
                        cursor.next().await,
                        Err(EngineError::Corruption { .. })
                    ));
                }
            }
            assert!(registration.reads().is_cancelled());
            assert!(poll!(&mut producer).is_ready());
        }
    }
}
