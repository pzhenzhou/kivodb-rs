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
        if terminal.is_err() {
            registration.drain_blooms().await;
        }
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

/// Consume the stream before the producer publishes the terminal message.
pub(crate) async fn forward(
    mut stream: impl Stream<Item = Result<RecordBatch, EngineError>> + Unpin,
    sender: &mpsc::Sender<Message>,
    registration: &Registration,
) -> Result<(), EngineError> {
    loop {
        let batch = tokio::select! {
            biased;
            () = registration.cancelled() => return Err(registration.stop_reason()),
            next = stream.next() => next.transpose()?,
        };
        let Some(batch) = batch else {
            return Ok(());
        };
        reserve(sender, registration)
            .await?
            .send(Message::Batch(batch));
    }
}

async fn reserve<'a>(
    sender: &'a mpsc::Sender<Message>,
    registration: &Registration,
) -> Result<mpsc::Permit<'a, Message>, EngineError> {
    tokio::select! {
        biased;
        () = registration.cancelled() => Err(registration.stop_reason()),
        permit = sender.reserve() => permit.map_err(|_| EngineError::Cancelled),
    }
}

pub(crate) async fn finish(sender: &mpsc::Sender<Message>, registration: Arc<Registration>) {
    registration.drain_blooms().await;
    if let Err(error) = registration.finish_scan() {
        registration.fail("query -> retire file identities", &error);
        return;
    }
    let permit = match reserve(sender, &registration).await {
        Ok(permit) => permit,
        Err(error) => {
            registration.fail("query -> finish", &error);
            return;
        }
    };
    registration.set_state(QueryState::Finishing);
    log::debug!(target: "kivodb::query", query_id:display = registration.id(); "query stream finished");
    drop(registration);
    permit.send(Message::Finished);
}

#[cfg(test)]
mod tests {
    use arrow_schema::Schema;
    use futures_util::{poll, stream};

    use super::*;

    #[tokio::test]
    async fn eos_releases_opened_files_while_registration_is_still_observed() {
        let registration = crate::query::tests::registration();
        let object = Arc::new(
            crate::format::ObjectRef::new(
                "rust-analytics-1/checkpoint/budget/file-0".into(),
                "v1".into(),
                512,
                [1; 32],
                crate::format::ObjectKind::Data,
            )
            .unwrap(),
        );
        registration.record_scan_file(&object).unwrap();
        assert!(registration.memory().reserved() > 0);
        let (sender, receiver) = mpsc::channel(1);
        let mut cursor = QueryCursor::new(receiver, registration.clone());
        finish(&sender, registration.clone()).await;
        assert!(cursor.next().await.unwrap().is_none());
        assert_eq!(registration.opened_count(), 0);
        assert_eq!(registration.memory().reserved(), 0);
        assert_eq!(registration.metrics_sample().scan_files, 1);
    }

    #[tokio::test]
    async fn cancellation_waits_for_all_accepted_bloom_windows() {
        let registration = crate::query::tests::registration();
        let first = registration.track_blooms();
        let second = registration.track_blooms();
        let (_sender, receiver) = mpsc::channel(1);
        let mut cursor = QueryCursor::new(receiver, registration);
        cursor.cancel();

        let mut terminal = Box::pin(cursor.next());
        assert!(poll!(&mut terminal).is_pending());
        drop(second);
        assert!(poll!(&mut terminal).is_pending());
        drop(first);
        assert!(matches!(terminal.await, Err(EngineError::Cancelled)));
    }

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
            let mut producer = Box::pin(forward(stream::repeat(Ok(batch)), &sender, &registration));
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
