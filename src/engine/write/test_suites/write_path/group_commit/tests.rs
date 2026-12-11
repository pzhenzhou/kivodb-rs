//! Ready-order tests use a dequeue barrier, not scheduler timing.
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::*;
use crate::api::{CommitResult, WriteTicket};
use crate::write::table_core::{MutationTiming, PutCommitSample, WriteSample, WriteTotalsCounters};

#[derive(Clone, Copy)]
enum Request {
    Put(i64, i64),
    Update(i64, i64),
    Delete(i64),
}

fn submit(writer: &WriteTable, request: Request) -> WriteTicket {
    match request {
        Request::Put(id, rank) => writer.try_submit_put(Put {
            records: cols(&[id], Some(&[rank]), Some(&[Some("value")])),
            timeout: None,
        }),
        Request::Update(id, rank) => writer.try_submit_update(Update {
            records: cols(&[id], Some(&[rank]), None),
            timeout: None,
        }),
        Request::Delete(id) => writer.try_submit_delete(Delete {
            keys: cols(&[id], None, None),
            timeout: None,
        }),
    }
    .unwrap()
}

async fn enqueue(writer: &WriteTable, requests: &[Request]) -> Vec<WriteTicket> {
    writer.inner.hooks.group.hold();
    let mut tickets = Vec::new();
    for (index, request) in requests.iter().enumerate() {
        tickets.push(submit(writer, *request));
        writer.inner.hooks.group.ready(index + 1).await;
    }
    tickets
}

async fn complete(tickets: Vec<WriteTicket>) -> Vec<CommitResult> {
    let mut results = Vec::new();
    for ticket in tickets {
        results.push(ticket.wait().await.unwrap());
    }
    results
}

#[tokio::test]
async fn ready_mixed_group_has_one_sync_and_put_only_totals() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        configured(&directory),
        "db".into(),
    )
    .await
    .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
    submit(&writer, Request::Put(3, 3)).wait().await.unwrap();
    let before = writer.write_totals();
    let tickets = enqueue(
        &writer,
        &[
            Request::Put(1, 1),
            Request::Update(2, 20),
            Request::Delete(3),
            Request::Put(4, 4),
        ],
    )
    .await;
    writer.inner.hooks.group.release();
    let results = complete(tickets).await;
    let after = writer.write_totals();
    assert_eq!(after.wal_sync_calls - before.wal_sync_calls, 1);
    assert_eq!(after.put_groups - before.put_groups, 1);
    assert_eq!(after.put_requests - before.put_requests, 2);
    assert_eq!(after.mutation_requests - before.mutation_requests, 2);
    assert_eq!(writer.inner.hooks.group.mixed.load(Ordering::Relaxed), 1);
    assert_eq!(
        writer.inner.publication.lock().unwrap().last_write.requests,
        4
    );
    assert!(
        results
            .windows(2)
            .all(|pair| pair[1].original.revision == pair[0].original.revision + 1)
    );
    assert_eq!(
        rows(&writer, "")
            .await
            .iter()
            .map(|row| (row.0, row.1))
            .collect::<Vec<_>>(),
        [(1, 1), (2, 20), (4, 4)]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn staged_conflicts_split_but_later_put_overwrites_in_one_group() {
    for requests in [
        [Request::Put(8, 1), Request::Update(8, 2)],
        [Request::Update(8, 2), Request::Delete(8)],
        [Request::Update(8, 2), Request::Put(8, 3)],
    ] {
        let directory = tempfile::tempdir().unwrap();
        let objects = Arc::new(Memory::default());
        let config = configured(&directory);
        let db = Database::initialize(objects.clone(), config.clone(), "db".into())
            .await
            .unwrap();
        let identity = events(&db).await;
        let writer = db.writer(&identity).unwrap();
        if !matches!(requests[0], Request::Put(..)) {
            submit(&writer, Request::Put(8, 1)).wait().await.unwrap();
        }
        let before = writer.write_totals();
        let tickets = enqueue(&writer, &requests).await;
        writer.inner.hooks.group.release();
        let results = complete(tickets).await;
        let after = writer.write_totals();
        let later_put = matches!(requests[1], Request::Put(..));
        assert_eq!(
            results[1].original.revision,
            results[0].original.revision + 1
        );
        assert_eq!(results[1].original.affected_rows, 1);
        let actual = rows(&writer, "").await;
        match requests[1] {
            Request::Delete(_) => assert!(actual.is_empty()),
            Request::Update(_, rank) | Request::Put(_, rank) => assert_eq!(actual[0].1, rank),
        }
        assert_eq!(
            after.wal_sync_calls - before.wal_sync_calls,
            if later_put { 1 } else { 2 }
        );
        assert_eq!(
            after.mutation_relookups - before.mutation_relookups,
            u64::from(!later_put)
        );
        db.close().await.unwrap();
        let db = Database::open(objects, config, "db".into()).await.unwrap();
        let writer = db.writer(&identity).unwrap();
        assert_eq!(rows(&writer, "").await, actual);
        for result in results {
            let resolved = writer
                .resolve_operation(result.operation.clone())
                .await
                .unwrap();
            assert!(
                matches!(resolved.state, OperationState::Committed(found) if found.result == result)
            );
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn saturated_cpu_releases_ready_prefix_before_deferred_mutation() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        configured(&directory),
        "db".into(),
    )
    .await
    .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
    let mut tickets = enqueue(&writer, &[Request::Put(1, 1), Request::Update(2, 3)]).await;
    let cpu = writer.inner.service.cpu.clone();
    let permits = cpu
        .acquire_many_owned(writer.inner.service.config.write.prepare_workers as u32)
        .await
        .unwrap();
    writer.inner.hooks.group.release();
    let prefix = tickets.remove(0);
    // Timeout detects deadlock only; completion must precede releasing the permits.
    let result = tokio::time::timeout(Duration::from_secs(10), prefix.wait()).await;
    drop(permits);
    result
        .expect("ready prefix waited for mutation CPU permit")
        .unwrap();
    complete(tickets).await;
    assert_eq!(rows(&writer, "WHERE id = 2").await[0].1, 3);
    db.close().await.unwrap();
}

#[test]
fn deferred_checks_and_mixed_commit_counters_are_not_double_counted() {
    let ready = Instant::now();
    let mut timing = MutationTiming::new(ready);
    timing.record_checks(Duration::from_micros(7));
    timing.record_checks(Duration::from_micros(11));
    assert_eq!(
        timing.queue_wait(ready + Duration::from_micros(100)),
        Duration::from_micros(82)
    );
    assert_eq!(
        timing.residence(Duration::from_micros(20)),
        Duration::from_micros(38)
    );
    let totals = WriteTotalsCounters::default();
    let sample = WriteSample {
        requests: 4,
        preparation_queue: Duration::from_micros(100),
        ..Default::default()
    };
    totals.record_commit(
        &PutCommitSample {
            requests: 2,
            preparation_queue: Duration::from_micros(10),
            preparation: Duration::from_micros(20),
            group_wait: Duration::from_micros(30),
        },
        &sample,
        Duration::from_micros(40),
    );
    totals.record_commit(
        &PutCommitSample::default(),
        &sample,
        Duration::from_micros(50),
    );
    let result = totals.snapshot();
    assert_eq!((result.put_groups, result.put_requests), (1, 2));
    assert_eq!(
        (
            result.put_prepare_queue_us,
            result.put_prepare_cpu_us,
            result.put_commit_queue_us
        ),
        (10, 20, 30)
    );
    assert_eq!(result.wal_append_us, 90);
}

#[tokio::test]
async fn mutation_only_empty_effects_and_count_caps_preserve_revisions() {
    for limit in [1, 16] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = configured(&directory);
        config.write.max_group_records = limit;
        let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
            .await
            .unwrap();
        let identity = events(&db).await;
        let writer = db.writer(&identity).unwrap();
        let before = writer.write_totals();
        let tickets = enqueue(&writer, &[Request::Update(90, 2), Request::Delete(91)]).await;
        writer.inner.hooks.group.release();
        let results = complete(tickets).await;
        let after = writer.write_totals();
        assert_eq!(after.put_requests - before.put_requests, 0);
        assert_eq!(after.put_groups - before.put_groups, 0);
        assert_eq!(after.mutation_requests - before.mutation_requests, 2);
        assert_eq!(after.mutation_relookups - before.mutation_relookups, 0);
        assert_eq!(
            after.wal_sync_calls - before.wal_sync_calls,
            if limit == 1 { 2 } else { 1 }
        );
        assert!(
            results
                .iter()
                .all(|result| result.original.affected_rows == 0)
        );
        assert_eq!(
            results[1].original.revision,
            results[0].original.revision + 1
        );
        assert_eq!(
            writer.last_write_sample().requests,
            if limit == 1 { 1 } else { 2 }
        );
        db.close().await.unwrap();
        assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
        assert_eq!(writer.inner.service.resources.used("accepted requests"), 0);
        assert_eq!(writer.inner.gate.lock().unwrap().pending_bytes, 0);
    }
}

#[tokio::test]
async fn duplicate_update_order_and_delete_dedup_survive_grouping() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        configured(&directory),
        "db".into(),
    )
    .await
    .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
    submit(&writer, Request::Put(3, 3)).wait().await.unwrap();
    let before = writer.write_totals();
    writer.inner.hooks.group.hold();
    let update = writer
        .try_submit_update(Update {
            records: cols(&[2, 99, 2], Some(&[20, 90, 21]), None),
            timeout: None,
        })
        .unwrap();
    writer.inner.hooks.group.ready(1).await;
    let delete = writer
        .try_submit_delete(Delete {
            keys: cols(&[3, 98, 3], None, None),
            timeout: None,
        })
        .unwrap();
    writer.inner.hooks.group.ready(2).await;
    writer.inner.hooks.group.release();
    assert_eq!(update.wait().await.unwrap().original.affected_rows, 2);
    assert_eq!(delete.wait().await.unwrap().original.affected_rows, 1);
    assert_eq!(
        writer.write_totals().wal_sync_calls - before.wal_sync_calls,
        1
    );
    assert_eq!(rows(&writer, "").await[0].1, 21);
    db.close().await.unwrap();
}

#[tokio::test]
async fn exact_byte_suffix_survives_known_prefix_rejection() {
    for reject in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let mut config = configured(&directory);
        // Both records fit separately; their framed sum does not.
        config.write.max_group_encoded_bytes = 3500;
        let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
            .await
            .unwrap();
        let identity = events(&db).await;
        let writer = db.writer(&identity).unwrap();
        submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
        let before = writer.write_totals();
        let tickets = enqueue(&writer, &[Request::Put(1, 1), Request::Update(2, 20)]).await;
        writer
            .inner
            .hooks
            .group
            .reject_next
            .store(reject, Ordering::Release);
        writer.inner.hooks.group.release();
        let mut tickets = tickets.into_iter();
        let prefix = tickets.next().unwrap().wait().await;
        assert_eq!(prefix.is_err(), reject);
        let suffix = tickets.next().unwrap().wait().await.unwrap();
        assert_eq!(suffix.original.affected_rows, 1);
        let after = writer.write_totals();
        assert_eq!(after.mutation_relookups - before.mutation_relookups, 0);
        assert_eq!(writer.inner.hooks.group.suffix.load(Ordering::Relaxed), 1);
        assert_eq!(
            after.wal_sync_calls - before.wal_sync_calls,
            if reject { 1 } else { 2 }
        );
        assert_eq!(rows(&writer, "WHERE id = 2").await[0].1, 20);
        db.close().await.unwrap();
        assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
        assert_eq!(writer.inner.gate.lock().unwrap().pending_bytes, 0);
    }
}

#[tokio::test]
async fn unknown_mixed_group_stops_suffix_and_close_releases_admission() {
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.write.max_group_records = 2;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
    let ingested = writer.progress().unwrap().ingested().revision;
    let tickets = enqueue(
        &writer,
        &[
            Request::Put(1, 1),
            Request::Update(2, 20),
            Request::Put(3, 3),
        ],
    )
    .await;
    let fault = writer.inner.service.store.sync_fault(&identity);
    fault.arm(true);
    writer.inner.hooks.group.release();
    let waiting = fault.clone();
    tokio::task::spawn_blocking(move || waiting.wait())
        .await
        .unwrap();
    fault.release();
    for (index, ticket) in tickets.into_iter().enumerate() {
        let error = ticket.wait().await.unwrap_err();
        if index < 2 {
            assert!(matches!(
                error,
                crate::api::EngineError::OutcomeUnknown { .. }
            ));
        } else {
            assert!(matches!(
                error,
                crate::api::EngineError::ComponentFailed { .. }
            ));
        }
    }
    assert_eq!(
        writer
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .ingested_revision(),
        ingested
    );
    let _ = db.close().await;
    assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
    assert_eq!(writer.inner.service.resources.used("accepted requests"), 0);
    assert_eq!(writer.inner.gate.lock().unwrap().pending_bytes, 0);
}

#[tokio::test]
async fn materialization_rejection_keeps_staged_puts_and_no_revision_gap() {
    let directory = tempfile::tempdir().unwrap();
    let db = Database::initialize(
        Arc::new(Memory::default()),
        configured(&directory),
        "db".into(),
    )
    .await
    .unwrap();
    let specification: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"overflow", "columns":{"id":{"type":"int64"},"extra":{"type":"utf8"}},
        "keys":{"pk":["id"],"extra_key":["extra"]},"primary_key":"pk"
    }))
    .unwrap();
    let identity = db
        .catalog()
        .create_table(
            specification,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let writer = db.writer(&identity).unwrap();
    let full = |id: i64| {
        RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![id])) as ArrayRef),
            (
                "extra",
                Arc::new(StringArray::from(vec!["small"])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    writer.put(Put::new(full(2))).await.unwrap();
    let before = writer.write_totals();
    let revision = writer.progress().unwrap().ingested().revision;
    writer.inner.hooks.group.hold();
    let first = writer.try_submit_put(Put::new(full(1))).unwrap();
    writer.inner.hooks.group.ready(1).await;
    let patch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![2])) as ArrayRef),
        (
            "extra",
            Arc::new(StringArray::from(vec![
                "x".repeat(writer.inner.definition.limits().max_key_bytes),
            ])) as ArrayRef,
        ),
    ])
    .unwrap();
    let invalid = writer.try_submit_update(Update::new(patch)).unwrap();
    writer.inner.hooks.group.ready(2).await;
    let last = writer.try_submit_put(Put::new(full(3))).unwrap();
    writer.inner.hooks.group.ready(3).await;
    writer.inner.hooks.group.release();
    assert_eq!(first.wait().await.unwrap().original.revision, revision + 1);
    assert!(matches!(
        invalid.wait().await,
        Err(crate::api::EngineError::ResourceExhausted { .. })
    ));
    assert_eq!(last.wait().await.unwrap().original.revision, revision + 2);
    let after = writer.write_totals();
    assert_eq!(after.wal_sync_calls - before.wal_sync_calls, 1);
    assert_eq!(after.put_requests - before.put_requests, 2);
    assert_eq!(after.mutation_requests - before.mutation_requests, 0);
    db.close().await.unwrap();
    assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
    assert_eq!(writer.inner.gate.lock().unwrap().pending_bytes, 0);
}

#[tokio::test]
async fn close_drains_mixed_count_split_with_bounded_backlog() {
    use std::future::{Future, poll_fn};
    use std::task::Poll;

    use crate::api::ServiceLifecycle;

    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.write.max_group_records = 1;
    config.backlog.enabled = true;
    config.backlog.pending_bytes = 1 << 20;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    submit(&writer, Request::Put(2, 2)).wait().await.unwrap();
    let before = writer.write_totals();
    let tickets = enqueue(&writer, &[Request::Put(1, 1), Request::Update(2, 20)]).await;
    assert!(writer.backlog_sample().pending_bytes <= config.backlog.pending_bytes);
    let close = writer.close();
    tokio::pin!(close);
    poll_fn(|context| {
        assert!(close.as_mut().poll(context).is_pending());
        Poll::Ready(())
    })
    .await;
    writer.inner.hooks.group.release();
    let results = complete(tickets).await;
    close.await.unwrap();
    let after = writer.write_totals();
    assert_eq!(after.wal_sync_calls - before.wal_sync_calls, 2);
    assert_eq!(after.mutation_relookups - before.mutation_relookups, 0);
    assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
    assert_eq!(writer.inner.gate.lock().unwrap().pending_bytes, 0);
    db.close().await.unwrap();
    let db = Database::open(objects, config, "db".into()).await.unwrap();
    let writer = db.writer(&identity).unwrap();
    for result in results {
        let resolved = writer
            .resolve_operation(result.operation.clone())
            .await
            .unwrap();
        assert!(
            matches!(resolved.state, OperationState::Committed(found) if found.result == result)
        );
    }
    assert_eq!(rows(&writer, "WHERE id = 2").await[0].1, 20);
    db.close().await.unwrap();
}
