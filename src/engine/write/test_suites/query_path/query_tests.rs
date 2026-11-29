//! Query entry through the public `Reader` interface: runtime ownership,
//! registration, drain at Close, cancellation, admission, real-time capture
//! and metrics. Ordering uses test hooks, not sleeps.
use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use arrow_array::Int64Array;
use tokio::sync::oneshot;

use super::WriteTable;
use super::analytics_checkpoint_tests::database::Database;
use super::maintenance_tests::create;
use super::publication_tests::{Memory, configured};
use super::tests::{batch, until};
use crate::api::{QueryRequest, QueryState, Reader, RecordCursor, Visibility, Writer};
use crate::domain::error::EngineError;
use crate::query::tests::Hold;

pub(super) fn indexed(sql: &str) -> QueryRequest {
    QueryRequest {
        visibility: Visibility::Indexed,
        ..QueryRequest::new(sql)
    }
}

pub(super) async fn database(dir: &tempfile::TempDir) -> Database<Memory> {
    Database::initialize(Arc::new(Memory::default()), configured(dir), "query".into())
        .await
        .unwrap()
}

pub(super) fn readers(table: &WriteTable) -> usize {
    table.inner.readers.load(Ordering::Acquire)
}

/// Hold the next query after admission. Returns (entered, release).
fn hold(table: &WriteTable) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (entered, entry) = oneshot::channel();
    let (release, released) = oneshot::channel();
    *table.inner.service.queries.hooks.hold.lock().unwrap() = Some(Hold {
        entered,
        release: released,
    });
    (entry, release)
}

/// Plan a query that needs no table data, read its single row, then end.
pub(super) async fn select_one(table: &WriteTable, request: QueryRequest) {
    let mut cursor = table.query(request).await.unwrap();
    assert_eq!(cursor.next().await.unwrap().unwrap().num_rows(), 1);
    assert!(cursor.next().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn query_runs_on_the_read_runtime_and_returns_its_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "runtime").await;
    select_one(&table, indexed("SELECT 1")).await;
    let name = table.inner.service.queries.probe.names.lock().unwrap()["query"].clone();
    assert_eq!(name, "kivodb-read");
    until(|| readers(&table) == 0).await;
    assert!(db.queries().unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn close_waits_for_a_registered_query_and_rejects_new_ones() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "drain").await;
    let (entered, release) = hold(&table);
    let running = tokio::spawn({
        let table = table.clone();
        async move { table.query(indexed("SELECT 1")).await }
    });
    entered.await.unwrap();
    let listed = db.queries().unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].state, QueryState::Running);
    assert_eq!(&listed[0].table, table.identity());
    assert!(listed[0].memory_bytes > 0, "the grant is reserved");
    assert_eq!(readers(&table), 1, "the running query holds its snapshot");

    let closing = tokio::spawn({
        let db = db.clone();
        async move { db.close().await }
    });
    // Close seals new queries before it waits for registered ones.
    loop {
        match table.query(indexed("SELECT 1")).await {
            Err(EngineError::Closed) => break,
            // Admitted before the seal: finish it so that Close can finish.
            Ok(mut cursor) => while cursor.next().await.unwrap().is_some() {},
            other => panic!("unexpected query result during Close: {other:?}"),
        }
    }
    let drained = || {
        table
            .inner
            .service
            .queries
            .probe
            .names
            .lock()
            .unwrap()
            .contains_key("query drained")
    };
    // The registration is alive, so the drain cannot have completed.
    assert!(!drained(), "Close must wait for the held query");
    assert!(!closing.is_finished());

    db.cancel_query(listed[0].id).unwrap();
    release.send(()).unwrap();
    assert!(matches!(
        running.await.unwrap(),
        Err(EngineError::Cancelled)
    ));
    closing.await.unwrap().unwrap();
    assert!(drained(), "Close completes only after the query drain");
    assert!(db.queries().unwrap().is_empty());
    assert!(matches!(
        db.cancel_query(listed[0].id),
        Err(EngineError::NotFound)
    ));
    let sample = table.read_sample();
    assert_eq!(sample.query_errors.cancelled, 1);
    assert_eq!(sample.query_duration.count, sample.queries_total);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_query_task_panic_is_an_error_and_writes_continue() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "panic").await;
    table
        .inner
        .service
        .queries
        .hooks
        .panic
        .store(true, Ordering::Release);
    let error = table.query(indexed("SELECT 1")).await.unwrap_err();
    assert!(
        matches!(error, EngineError::ComponentFailed { component, .. } if component == "query task"),
        "{error:?}"
    );
    table.put(batch(vec![1, 2])).await.unwrap();
    until(|| readers(&table) == 0).await;
    assert!(db.queries().unwrap().is_empty());
    let sample = table.read_sample();
    assert_eq!(sample.queries_total, 1);
    assert_eq!(sample.query_errors.other, 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requests_cannot_raise_bounds_and_grants_are_admitted_before_planning() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.query.memory_bytes = 64 << 20;
    config.query.max_query_memory_bytes = 64 << 20;
    config.query.operator_min_bytes = 40 << 20;
    let read_workers = config.threads.groups().unwrap().read;
    let db = Database::initialize(Arc::new(Memory::default()), config, "limits".into())
        .await
        .unwrap();
    let table = create(&db, "limits").await;

    // Raising a bound is invalid input and registers nothing.
    for request in [
        QueryRequest {
            threads: NonZeroUsize::new(read_workers + 1),
            ..indexed("SELECT 1")
        },
        QueryRequest {
            memory_bytes: Some((64 << 20) + 1),
            ..indexed("SELECT 1")
        },
    ] {
        assert!(matches!(
            table.query(request).await,
            Err(EngineError::InvalidInput { .. })
        ));
    }
    assert_eq!(table.read_sample().queries_total, 0);

    // A grant above this query's own bound can never be met.
    let error = table
        .query(QueryRequest {
            memory_bytes: Some(32 << 20),
            ..indexed("SELECT 1")
        })
        .await
        .unwrap_err();
    assert!(
        matches!(error, EngineError::ResourceExhausted { resource } if resource == "query memory grant"),
        "{error:?}"
    );

    // A held query owns 40 MiB of the 64 MiB pool; a second grant does not fit.
    let (entered, release) = hold(&table);
    let running = tokio::spawn({
        let table = table.clone();
        async move { table.query(indexed("SELECT 1")).await }
    });
    entered.await.unwrap();
    let (entered, entry) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    table.inner.service.queries.memory().hold(Hold {
        entered,
        release: resumed,
    });
    let mut waiting = tokio::spawn({
        let table = table.clone();
        async move { table.query(indexed("SELECT 1")).await }
    });
    let queued = tokio::select! {
        entered = entry => entered.is_ok(),
        _ = &mut waiting => false,
    };
    assert!(
        queued
            && db
                .queries()
                .unwrap()
                .iter()
                .any(|query| query.state == QueryState::Queued),
        "second query must be Queued"
    );
    admission_query_tests::released_readers(&table, 1).await;
    assert_eq!(readers(&table), 1, "only the first query holds a snapshot");
    resume.send(()).unwrap();
    release.send(()).unwrap();
    // The held query plans after release and succeeds.
    let mut cursor = running.await.unwrap().unwrap();
    while cursor.next().await.unwrap().is_some() {}
    drop(cursor);
    let mut cursor = waiting.await.unwrap().unwrap();
    while cursor.next().await.unwrap().is_some() {}
    drop(cursor);
    until(|| table.read_sample().queries_total == 3).await;
    let sample = table.read_sample();
    assert_eq!(sample.query_errors.resource_exhausted, 1);
    assert_eq!(sample.query_errors.other, 0);
    // After the grants return, the full pool is available again.
    select_one(&table, indexed("SELECT 1")).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn real_time_capture_pins_the_unindexed_delta_and_releases_it() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "realtime").await;
    // With no unindexed data, real-time visibility plans like indexed.
    select_one(&table, QueryRequest::new("SELECT 1")).await;
    table.inner.publication.lock().unwrap().index.pause = Some("query test".into());
    let ids = vec![1, 2, 3];
    let expected: BTreeSet<_> = ids.iter().copied().collect();
    table.put(batch(ids)).await.unwrap();
    {
        let publication = table.inner.publication.lock().unwrap();
        assert!(publication.index.view.queryable < publication.runs.ingested_revision());
    }
    let before = readers(&table);
    let mut cursor = table
        .query(QueryRequest::new("SELECT id FROM realtime"))
        .await
        .unwrap();
    let mut actual = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        actual.extend(ids.values().iter().copied());
    }
    drop(cursor);
    actual.sort_unstable();
    assert_eq!(actual, expected.into_iter().collect::<Vec<_>>());
    // Indexed visibility ignores (Q, I] and plans.
    select_one(&table, indexed("SELECT 1")).await;
    until(|| readers(&table) == before).await;
    table.inner.publication.lock().unwrap().index.pause = None;
    db.close().await.unwrap();
}

#[path = "realtime_query_tests.rs"]
mod realtime_query_tests;

#[path = "admission_query_tests.rs"]
mod admission_query_tests;
#[path = "spill_query_tests.rs"]
mod spill_query_tests;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_value_errors_preserve_cursor_and_service_contracts() {
    use arrow_array::Array;

    use crate::api::QueryableTracker;

    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "events").await;
    let write = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(write.revision()).await.unwrap();

    let error = table
        .query(indexed("SELECT CAST('bad' AS BIGINT)"))
        .await
        .unwrap_err();
    assert!(
        matches!(&error, EngineError::InvalidInput { reason } if reason.contains("bad")),
        "{error:?}"
    );
    let mut cursor = table
        .query(indexed("SELECT 100 / (id-1) FROM events"))
        .await
        .unwrap();
    for _ in 0..2 {
        let error = cursor.next().await.unwrap_err();
        assert!(
            matches!(&error, EngineError::InvalidInput { reason } if reason.to_lowercase().contains("zero")),
            "{error:?}"
        );
    }
    until(|| {
        db.queries().unwrap().is_empty()
            && readers(&table) == 0
            && table.inner.service.queries.memory().reserved() == 0
    })
    .await;

    let write = table.put(batch(vec![2])).await.unwrap();
    table.await_queryable(write.revision()).await.unwrap();
    let mut cursor = table
        .query(indexed(
            "SELECT TRY_CAST('bad' AS BIGINT), 100 / id FROM events WHERE id=2",
        ))
        .await
        .unwrap();
    let result = cursor.next().await.unwrap().unwrap();
    assert_eq!(result.num_rows(), 1);
    assert!(result.column(0).is_null(0));
    assert_eq!(
        result
            .column(1)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        50
    );
    assert!(cursor.next().await.unwrap().is_none());
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correctness_sql_timestamp_parse_errors() {
    use crate::api::QueryableTracker;
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "events").await;
    let write = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(write.revision()).await.unwrap();
    let error = match table
        .query(indexed("SELECT to_timestamp('not-a-date')"))
        .await
    {
        Err(error) => error,
        Ok(mut cursor) => cursor.next().await.unwrap_err(),
    };
    assert!(
        matches!(&error, EngineError::InvalidInput { reason } if reason.contains("not-a-date")),
        "{error:?}"
    );
    let mut cursor = table
        .query(indexed(
            "SELECT to_timestamp(concat('bad-date',CAST(id AS VARCHAR))) FROM events",
        ))
        .await
        .unwrap();
    for _ in 0..2 {
        let error = cursor.next().await.unwrap_err();
        assert!(
            matches!(&error, EngineError::InvalidInput { reason } if reason.contains("bad-date1")),
            "{error:?}"
        );
    }
    until(|| {
        db.queries().unwrap().is_empty()
            && readers(&table) == 0
            && table.inner.service.queries.memory().reserved() == 0
    })
    .await;
    let mut cursor = table
        .query(indexed("SELECT to_timestamp('2024-01-01') FROM events"))
        .await
        .unwrap();
    let batch = cursor.next().await.unwrap().unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<arrow_array::TimestampNanosecondArray>()
            .unwrap()
            .value(0),
        1_704_067_200_000_000_000
    );
    assert!(cursor.next().await.unwrap().is_none());
    db.close().await.unwrap();
}

#[tokio::test]
async fn operation_logs_cover_admission_stream_and_commit() {
    // The logger belongs to the process. Isolate this check from parallel tests.
    const CHILD: &str = "KIVODB_TEST_OPERATION_LOGS";
    if std::env::var_os(CHILD).is_none() {
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", std::thread::current().name().unwrap()])
            .env(CHILD, "1")
            .status()
            .unwrap();
        assert!(status.success());
        return;
    }

    struct Capture(std::sync::Mutex<Vec<String>>);
    impl log::Log for Capture {
        fn enabled(&self, metadata: &log::Metadata<'_>) -> bool {
            matches!(metadata.target(), "kivodb::write" | "kivodb::query")
        }

        fn log(&self, record: &log::Record<'_>) {
            if self.enabled(record.metadata()) {
                self.0.lock().unwrap().push(record.args().to_string());
            }
        }

        fn flush(&self) {}
    }
    static EVENTS: Capture = Capture(std::sync::Mutex::new(Vec::new()));
    log::set_logger(&EVENTS).unwrap();
    log::set_max_level(log::LevelFilter::Debug);
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "diagnostics").await;
    use crate::api::QueryableTracker;

    let commit = table.put(batch(vec![1])).await.unwrap();
    table.await_queryable(commit.revision()).await.unwrap();
    select_one(&table, indexed("SELECT 1")).await;
    assert!(table.put(batch(vec![])).await.is_err());
    assert!(
        table
            .query(indexed("SELECT unknown_column FROM diagnostics"))
            .await
            .is_err()
    );
    let mut cursor = table
        .query(indexed("SELECT 100 / (id-1) FROM diagnostics"))
        .await
        .unwrap();
    assert!(cursor.next().await.is_err());
    assert!(cursor.next().await.is_err());
    db.close().await.unwrap();
    let events = EVENTS.0.lock().unwrap();
    for message in [
        "published durable write group",
        "query stream finished",
        "submit_put -> submit failed",
        "query -> plan_request failed",
        "query -> forward failed",
    ] {
        assert_eq!(
            events
                .iter()
                .filter(|event| event.starts_with(message))
                .count(),
            1,
            "{events:?}"
        );
    }
}
