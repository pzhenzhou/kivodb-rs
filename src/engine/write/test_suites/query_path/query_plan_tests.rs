//! The planning chain through the public `Reader` interface: the scan
//! operator and its runtime, failures as errors, the SQL scope, statistics,
//! the Dynamic plan check, cursor cancellation and the PK operator.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, StringArray};
use datafusion::execution::TaskContext;
use datafusion::physical_plan::execution_plan::reset_plan_states;
use futures_util::StreamExt;

use super::WriteTable;
use super::maintenance_tests::create;
use super::query_tests::{database, indexed, readers};
use super::tests::{batch, until};
use crate::api::{IndexTracker, QueryRequest, Reader, RecordCursor, Visibility, Writer};
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::query::QueryCursor;

/// All batches, or the first error.
async fn drain(cursor: &mut QueryCursor) -> Result<Vec<arrow_array::RecordBatch>, EngineError> {
    let mut batches = Vec::new();
    while let Some(batch) = cursor.next().await? {
        batches.push(batch);
    }
    Ok(batches)
}

/// Run `sql` to its end and release the cursor. Close waits for an
/// unreleased cursor.
async fn rows(table: &WriteTable, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, EngineError> {
    let mut cursor = table.query(indexed(sql)).await?;
    drain(&mut cursor).await
}

/// Put rows and wait until Q covers them.
async fn indexed_rows(table: &WriteTable, ids: Vec<i64>) {
    let result = table.put(batch(ids)).await.unwrap();
    table.await_indexed(result.commit_point()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scans_run_on_the_read_runtime_and_reset_returns_the_same_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "scan").await;
    let input = vec![1, 2, 1];
    let model: BTreeMap<_, _> = input
        .iter()
        .enumerate()
        .map(|(order, &key)| (key, order))
        .collect();
    let expected: Vec<_> = model.keys().copied().collect();
    indexed_rows(&table, input).await;
    // Q == I, so real-time visibility plans like indexed.
    for request in [
        indexed("SELECT * FROM scan"),
        QueryRequest::new("SELECT id FROM scan"),
    ] {
        let mut cursor = table.query(request).await.unwrap();
        let batches = drain(&mut cursor).await.unwrap();
        let mut actual: Vec<_> = batches
            .iter()
            .flat_map(|batch| {
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                    .to_vec()
            })
            .collect();
        actual.sort_unstable();
        assert_eq!(actual, expected);
    }
    let name = table.inner.service.queries.probe.names.lock().unwrap()["scan"].clone();
    assert_eq!(name, "kivodb-read");
    // A recursive query resets and executes the scan again. The second
    // execution returns the same rows; it does not find an empty queue.
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    let mut plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    for _ in 0..2 {
        let mut batches = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut rows = 0;
        while let Some(batch) = batches.next().await {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, model.len());
        plan = reset_plan_states(plan).unwrap();
    }
    drop(plan);
    until(|| readers(&table) == 0 && db.queries().unwrap().is_empty()).await;
    assert_eq!(table.read_sample().query_errors.other, 0);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sql_is_select_or_explain_over_the_one_table() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "scope").await;
    let file = dir.path().join("copy.csv");
    let file = file.display();
    for sql in [
        format!("COPY scope TO '{file}'"),
        format!("CREATE EXTERNAL TABLE other STORED AS CSV LOCATION '{file}'"),
        "SET datafusion.execution.batch_size = 1".into(),
        "INSERT INTO scope VALUES (1, NULL)".into(),
        "SELECT * FROM other".into(),
        format!("SELECT * FROM read_csv('{file}')"),
    ] {
        let error = table.query(indexed(&sql)).await.unwrap_err();
        assert!(
            matches!(
                error,
                EngineError::InvalidInput { .. } | EngineError::Unsupported { .. }
            ),
            "{sql}: {error:?}"
        );
    }
    assert!(!dir.path().join("copy.csv").exists());

    // An empty table is an empty relation, through DataFusion.
    assert!(
        rows(&table, "SELECT * FROM scope")
            .await
            .unwrap()
            .is_empty()
    );
    let batches = rows(&table, "SELECT count(*) FROM scope").await.unwrap();
    let counts = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!((batches.len(), counts.value(0)), (1, 0));

    // Exact visible counts let DataFusion answer without a scan.
    let plans: Vec<String> = rows(&table, "EXPLAIN SELECT count(*) FROM scope")
        .await
        .unwrap()
        .iter()
        .flat_map(|batch| {
            let column = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            (0..column.len())
                .map(|row| column.value(row).to_owned())
                .collect::<Vec<_>>()
        })
        .collect();
    assert!(
        plans.iter().all(|plan| !plan.contains("ScanExec")),
        "{plans:?}"
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_values_are_not_grouped_sorted_or_accessed_as_structs() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "dynamic").await;
    for sql in [
        "SELECT count(*) FROM dynamic GROUP BY value",
        "SELECT id FROM dynamic ORDER BY value",
        "SELECT DISTINCT value FROM dynamic",
        "SELECT min(value) FROM dynamic",
        "SELECT value['metadata'] FROM dynamic",
        "SELECT variant_get(value, '$.a', 'BIGINT') FROM dynamic ORDER BY variant_get(value, '$.b')",
        "SELECT count(DISTINCT value) FROM dynamic",
        "SELECT array_agg(id ORDER BY value) FROM dynamic",
        "SELECT count(value) OVER () FROM dynamic",
        "SELECT id FROM dynamic WHERE value = value",
        "SELECT id FROM dynamic WHERE value IN (value)",
        "SELECT a.id FROM dynamic a JOIN dynamic b ON a.value = b.value",
        "SELECT value FROM dynamic INTERSECT SELECT value FROM dynamic",
        "SELECT a.id FROM dynamic a JOIN dynamic b USING (value)",
        "SELECT id FROM dynamic WHERE value BETWEEN value AND value",
        "SELECT CASE value WHEN value THEN 1 END FROM dynamic",
    ] {
        let error = table.query(indexed(sql)).await.unwrap_err();
        assert!(
            matches!(error, EngineError::Unsupported { .. }),
            "{sql}: {error:?}"
        );
    }
    for sql in [
        "SELECT variant_get(value, '$.a[*]') FROM dynamic",
        "SELECT variant_get(value, 'a') FROM dynamic",
        "SELECT variant_get(id, '$.a') FROM dynamic",
    ] {
        let error = table.query(indexed(sql)).await.unwrap_err();
        assert!(
            matches!(error, EngineError::InvalidInput { .. }),
            "{sql}: {error:?}"
        );
    }
    // Exercise supported uses with data, so the UDF must execute.
    indexed_rows(&table, vec![2, 3]).await;
    // Typed extraction, `count` and a returned value are supported uses.
    for sql in [
        "SELECT variant_get(value, '$.a', 'BIGINT') AS a FROM dynamic ORDER BY a",
        "SELECT count(value), sum(try_variant_get(value, '$.x', 'DOUBLE')) FROM dynamic",
        "SELECT id, value, variant_to_json(value) FROM dynamic WHERE id > 1",
        "SELECT id FROM dynamic WHERE value IS NOT NULL",
    ] {
        let batches = rows(&table, sql)
            .await
            .expect("supported Dynamic query must execute with rows");
        let expected = if sql.contains("count(value)") { 1 } else { 2 };
        assert_eq!(
            batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
            expected
        );
        if sql.contains("count(value)") {
            assert_eq!(
                batches[0]
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .value(0),
                2
            );
            assert!(batches[0].column(1).is_null(0));
        } else if sql.contains("AS a") {
            assert!(
                batches
                    .iter()
                    .all(|batch| batch.column(0).null_count() == batch.num_rows())
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancel_ends_the_stream_with_cancelled_and_releases_the_query() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "cancel").await;
    // A long stream: the bounded result queue holds the query task.
    let mut cursor = table
        .query(indexed("SELECT * FROM generate_series(1, 1000000000)"))
        .await
        .unwrap();
    assert_eq!(db.queries().unwrap().len(), 1);
    let (entered, paused) = tokio::sync::oneshot::channel();
    let (resume, release) = std::sync::mpsc::channel();
    *table.inner.query_metrics.before_finish.lock().unwrap() =
        Some(crate::runtime::probe::Hold { entered, release });
    let driver = tokio::spawn(async move {
        cursor.cancel();
        let mut batches = 0;
        let error = loop {
            match cursor.next().await {
                Ok(Some(_)) => batches += 1,
                Ok(None) => panic!("a cancelled stream must not end successfully"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error, EngineError::Cancelled), "{error:?}");
        // Only batches already in the queue or in the blocked send arrive.
        assert!(batches <= crate::query::RESULT_QUEUE + 1, "{batches}");
        drop(cursor);
    });
    paused.await.unwrap();
    let visible = db.queries().unwrap().len();
    let before = table.read_sample().query_errors.cancelled;
    resume.send(()).unwrap();
    driver.await.unwrap();
    assert_eq!((visible, before), (1, 0));
    until(|| db.queries().unwrap().is_empty() && readers(&table) == 0).await;
    assert_eq!(table.read_sample().query_errors.cancelled, 1);
    assert_eq!(table.read_sample().queries_total, 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_pk_operator_reads_the_tail_primary_index_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let db = database(&dir).await;
    let table = create(&db, "pk").await;
    indexed_rows(&table, vec![7]).await;
    let queries = &table.inner.service.queries;
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    let key = snapshot
        .view()
        .roots
        .winners()
        .map(|(key, _)| key)
        .next()
        .unwrap()
        .clone();
    // (d) A Put version in the Tail reaches the row fetch.
    let batches = queries.lookup(snapshot, vec![key.clone()]).await.unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        1
    );
    // (b) No Tail version and no base file: the key is absent.
    let mut absent = key.as_bytes().to_vec();
    absent.push(0);
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    let batches = queries
        .lookup(snapshot, vec![EncodedKey::from_record(&absent).unwrap()])
        .await
        .unwrap();
    assert_eq!(
        batches.iter().map(|batch| batch.num_rows()).sum::<usize>(),
        0
    );
    until(|| readers(&table) == 0).await;
    db.close().await.unwrap();
}

#[path = "pk_query_tests.rs"]
mod pk_query_tests;

#[path = "count_query_tests.rs"]
mod count_query_tests;

#[path = "dynamic_query_tests.rs"]
pub(super) mod dynamic_query_tests;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unnest_checks_only_the_expanded_dynamic_column() {
    use super::analytics_checkpoint_tests::database::Database;
    use super::publication_tests::{Memory, configured};

    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), configured(&dir), "unnest".into())
        .await
        .unwrap();
    let table = create(&db, "events").await;
    indexed_rows(&table, vec![1]).await;
    super::maintenance_tests::checkpoint(&table).await;
    let before = objects.ranges.lock().unwrap().requests.len();
    for sql in [
        "SELECT UNNEST(value) FROM events",
        "SELECT UNNEST(v) FROM (SELECT value AS v FROM events) t",
        "SELECT UNNEST(variant_get(value,'$')) FROM events",
    ] {
        let error = table.query(indexed(sql)).await.unwrap_err();
        assert!(
            matches!(error, EngineError::Unsupported { .. }),
            "{sql}: {error:?}"
        );
    }
    assert_eq!(objects.ranges.lock().unwrap().requests.len(), before);

    let expanded = rows(
        &table,
        "SELECT UNNEST(named_struct('metadata', id, 'value', id + 1)) FROM events",
    )
    .await
    .unwrap();
    let batch = &expanded[0];
    assert_eq!(batch.num_columns(), 2);
    for (i, (name, expected)) in [("metadata", 1), ("value", 2)].into_iter().enumerate() {
        assert_eq!(
            batch.schema().field(i).name().rsplit('.').next(),
            Some(name)
        );
        assert_eq!(
            batch
                .column(i)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .as_ref(),
            &[expected]
        );
    }
    let expanded = rows(
        &table,
        "SELECT UNNEST(xs), value FROM events CROSS JOIN
        (SELECT array_agg(n ORDER BY n) AS xs FROM (VALUES (1), (2)) AS v(n)) t",
    )
    .await
    .unwrap();
    let ids: Vec<_> = expanded
        .iter()
        .flat_map(|b| {
            b.column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect();
    assert_eq!(ids, [1, 2]);
    db.close().await.unwrap();
}

#[path = "view_tests.rs"]
mod view_tests;

mod plan_cache {
    //! Compare the public query path with a fresh SQL bind and the original budget input.
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use arrow_array::{ArrayRef, Int32Array, Int64Array, StringArray};
    use arrow_schema::SchemaRef;
    use datafusion::common::ScalarValue;

    use crate::api::{IndexTracker, QueryRequest, Reader, RecordCursor, Visibility, Writer};
    use crate::domain::error::EngineError;
    use crate::query::path_probe::Trace;
    use crate::query::tests::Registering;
    use crate::write::WriteTable;
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::maintenance_tests::create;
    use crate::write::publication_tests::{Memory, configured};
    use crate::write::tests::{batch, until};

    async fn collect(
        table: &WriteTable,
        req: QueryRequest,
    ) -> Result<Vec<(SchemaRef, Vec<ScalarValue>)>, EngineError> {
        let mut cursor = table.query(req).await?;
        let mut rows = Vec::new();
        while let Some(batch) = cursor.next().await? {
            for row in 0..batch.num_rows() {
                rows.push((
                    batch.schema(),
                    batch
                        .columns()
                        .iter()
                        .map(|a| ScalarValue::try_from_array(a, row).unwrap())
                        .collect(),
                ));
            }
        }
        Ok(rows)
    }

    fn request(sql: &str, param: ArrayRef, parts: usize) -> QueryRequest {
        let mut req = QueryRequest::new(sql);
        req.params = vec![param];
        req.threads = NonZeroUsize::new(parts);
        req.visibility = Visibility::Indexed;
        req
    }

    fn number(n: Option<i64>) -> ArrayRef {
        Arc::new(Int64Array::from(vec![n]))
    }

    async fn compare(table: &WriteTable, req: QueryRequest) -> ([usize; 4], usize) {
        let work = &table.inner.service.queries.hooks.work;
        work.trace_tree.store(true, Ordering::Relaxed);
        work.legacy.store(true, Ordering::Relaxed);
        let reference = collect(table, req.clone()).await;
        let tree = work.tree.lock().unwrap().clone();
        let grant = work.grant.load(Ordering::Relaxed);
        work.legacy.store(false, Ordering::Relaxed);
        let before = work.counts();
        let candidate = collect(table, req.clone()).await;
        let result = |value: Result<_, EngineError>| {
            value.map_err(|e| (std::mem::discriminant(&e), e.to_string()))
        };
        assert_eq!(result(candidate), result(reference), "{}", req.sql);
        assert_eq!(*work.tree.lock().unwrap(), tree, "{}", req.sql);
        assert_eq!(work.grant.load(Ordering::Relaxed), grant, "{}", req.sql);
        let after = work.counts();
        (std::array::from_fn(|i| after[i] - before[i]), grant)
    }

    #[tokio::test]
    async fn m9_planning_defaults_and_catalogs() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = configured(&dir);
        cfg.threads.total = 10;
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "planning".into())
            .await
            .unwrap();
        let table = create(&db, "events").await;
        let token = table.put(batch(vec![1, 2, 3])).await.unwrap();
        table.await_indexed(token.commit_point()).await.unwrap();
        let work = &table.inner.service.queries.hooks.work;
        let sql = "SELECT id FROM events WHERE id >= $1";
        let before = work.counts()[0];
        for parts in [1, 2, 4] {
            let rows = collect(&table, request(sql, number(Some(2)), parts))
                .await
                .unwrap();
            assert_eq!(rows.len(), 2);
        }
        assert_eq!(work.counts()[0] - before, 1, "one miss and two hits");
        let registrations = work.table_registrations.load(Ordering::Relaxed);
        let rows = collect(&table, QueryRequest::new("SELECT id FROM events"))
            .await
            .unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(work.counts()[0] - before, 2, "bypass parses");
        assert_eq!(
            work.table_registrations.load(Ordering::Relaxed),
            registrations + 1
        );
        assert_eq!(
            work.state_builds.load(Ordering::Relaxed),
            1,
            "one build per service"
        );
        assert_eq!(registrations, 1, "hits require no catalog");
        db.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn m9_query_planning_work_grants_and_fallbacks() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = configured(&dir);
        cfg.threads.total = 10;
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "plan-test".into())
            .await
            .unwrap();
        let table = create(&db, "events").await;
        let token = table.put(batch(vec![1, 2, 3])).await.unwrap();
        table.await_indexed(token.commit_point()).await.unwrap();
        let sql = "SELECT id,count(*) FROM events WHERE id >= $1 GROUP BY id ORDER BY id";
        let work = &table.inner.service.queries.hooks.work;
        let trace = Trace::new(table.identity());
        let mut first = true;
        for parts in [1, 2, 4] {
            for reference in [false, true] {
                trace.reference(reference);
                let mut req = request(sql, number(Some(2)), parts);
                if reference {
                    req.memory_bytes =
                        Some(table.inner.service.config.query.max_query_memory_bytes - 1);
                }
                let (counts, _) = compare(&table, req).await;
                assert_eq!(counts, [usize::from(first), 1, 1, 1], "{parts} partitions");
                let routes = trace.view_routes();
                assert_eq!(routes.len(), 2);
                assert_eq!(routes[0], routes[1]);
                first = false;
            }
        }
        trace.reference(false);
        let before = work.counts();
        work.legacy.store(true, Ordering::Relaxed);
        collect(&table, request(sql, number(Some(2)), 2))
            .await
            .unwrap();
        work.legacy.store(false, Ordering::Relaxed);
        let after = work.counts();
        assert_eq!(
            std::array::from_fn::<_, 4, _>(|i| after[i] - before[i]),
            [1, 2, 2, 1],
            "legacy control must fail the warm structural budget"
        );
        for (sql, builds, selects) in [
            ("SELECT id FROM events WHERE id=$1", 1, 0),
            (
                "SELECT id,count(*) FROM events WHERE id IN ($1,2) GROUP BY id ORDER BY id",
                2,
                0,
            ),
            (
                "SELECT count(*) FROM events a JOIN events b ON a.id=b.id WHERE a.id>=$1",
                2,
                2,
            ),
            (
                "SELECT count(*) FROM (SELECT id FROM events WHERE id >= $1) a",
                2,
                1,
            ),
        ] {
            let (counts, _) = compare(&table, request(sql, number(Some(1)), 2)).await;
            assert_eq!(&counts[1..], &[1, builds, selects], "{sql}");
        }
        for (sql, builds) in [
            ("SELECT count(*) FROM events", 2),
            ("EXPLAIN SELECT count(*) FROM events", 1),
        ] {
            let (counts, _) = compare(&table, QueryRequest::new(sql)).await;
            assert_eq!(counts[..3], [1, 1, builds], "{sql}");
        }
        let fold =
            "SELECT id,count(*) FROM events WHERE CAST($1 AS BIGINT)=0 GROUP BY id ORDER BY id";
        for (v, expected) in [(Some(0), 7), (Some(1), 1), (None, 1)] {
            let (_, grant) = compare(&table, request(fold, number(v), 2)).await;
            assert_eq!(grant, expected);
        }
        for param in [
            Arc::new(Int32Array::from(vec![2])) as ArrayRef,
            number(None),
            Arc::new(StringArray::from(vec!["bad"])),
        ] {
            let (counts, _) = compare(&table, request(sql, param, 2)).await;
            assert_eq!(counts[0], 0);
        }
        for (sql, grant) in [
            (
                "SELECT id FROM events WHERE id>=$1 ORDER BY id DESC LIMIT 2",
                1,
            ),
            (
                "SELECT id,count(*) AS c FROM events WHERE id>=$1 GROUP BY id ORDER BY c DESC,id LIMIT 2",
                5,
            ),
        ] {
            let (_, actual) = compare(&table, request(sql, number(Some(1)), 2)).await;
            assert_eq!(actual, grant);
        }
        let path_sql = "SELECT try_variant_get(value,$1,$2) AS v FROM events ORDER BY id";
        for (path, kind) in [
            ("$", "VARCHAR"),
            ("$.missing", "BIGINT"),
            ("invalid", "VARCHAR"),
        ] {
            let mut req = request(path_sql, Arc::new(StringArray::from(vec![path])), 2);
            req.params.push(Arc::new(StringArray::from(vec![kind])));
            assert!(matches!(
                table.query(req.clone()).await,
                Err(EngineError::InvalidInput { .. })
            ));
            let (counts, _) = compare(&table, req).await;
            // Variant return-field inference needs literal paths and types
            // before DataFusion can produce a permission-checked template.
            assert_eq!(counts, [1, 0, 0, 0]);
        }
        let dynamic = "SELECT try_variant_get(value,'$.missing','VARCHAR') FROM events WHERE id>=$1 ORDER BY id";
        for (first, value) in [(true, 1), (false, 2)] {
            let (counts, _) = compare(&table, request(dynamic, number(Some(value)), 2)).await;
            assert_eq!(counts[0], usize::from(first));
        }
        let duplicates = request(
            "SELECT id AS a, id AS a FROM events WHERE id=$1",
            number(Some(1)),
            2,
        );
        assert!(matches!(
            table.query(duplicates.clone()).await,
            Err(EngineError::InvalidInput { .. })
        ));
        compare(&table, duplicates).await;
        let mut rejected = request(sql, number(Some(1)), 2);
        rejected.memory_bytes = Some(table.inner.service.config.query.operator_min_bytes);
        let before = work.counts();
        assert!(matches!(
            table.query(rejected).await,
            Err(EngineError::ResourceExhausted { .. })
        ));
        assert_eq!(
            before[3],
            work.counts()[3],
            "memory rejection reached range selection"
        );
        db.close().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn m9_resident_plan_allows_full_pool_admission_and_overlapping_visibility() {
        let dir = tempfile::tempdir().unwrap();
        let db = crate::write::query_tests::database(&dir).await;
        let table = create(&db, "events").await;
        table.inner.publication.lock().unwrap().index.pause = Some("visibility".into());
        table.put(batch(vec![1, 2, 3])).await.unwrap();
        let sql = "SELECT count(*) FROM events WHERE id >= $1";
        let req = request(sql, number(Some(1)), 1);
        let service = &table.inner.service.queries;
        collect(&table, req.clone()).await.unwrap();
        let before = service.hooks.work.counts();
        let mut live = req.clone();
        live.visibility = Visibility::RealTime;
        let (indexed, realtime) = tokio::join!(table.query(req), table.query(live));
        let (mut indexed, mut realtime) = (indexed.unwrap(), realtime.unwrap());
        for (cursor, count) in [(&mut indexed, 0), (&mut realtime, 3)] {
            let batch = cursor.next().await.unwrap().unwrap();
            assert_eq!(
                ScalarValue::try_from_array(batch.column(0), 0).unwrap(),
                ScalarValue::Int64(Some(count))
            );
            assert!(cursor.next().await.unwrap().is_none());
        }
        drop((indexed, realtime));
        assert_eq!(service.hooks.work.counts()[0], before[0]);
        until(|| service.memory().reserved() == 0 && service.list().unwrap().is_empty()).await;
        let size = table.inner.service.config.query.memory_bytes;
        let pool = service.memory().view("full pool".into(), size);
        let owner = service
            .registry()
            .register(
                service.registry().next_id(),
                Registering {
                    table: table.identity().clone(),
                    visibility: Visibility::Indexed,
                    memory: pool.clone(),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        let minimum = table.inner.service.config.query.operator_min_bytes;
        let (_, grant) = service
            .memory()
            .reserve_snapshot(&pool, &owner, 1, || Ok(((), size - minimum)))
            .await
            .unwrap();
        assert_eq!(pool.reserved(), size as usize);
        drop(grant);
        assert_eq!(pool.reserved(), 0);
        assert_eq!(service.memory().reserved(), 0);
        drop(owner);
        table.inner.publication.lock().unwrap().index.pause = None;
        table.inner.service.index_lane.request(&table.inner);
        db.close().await.unwrap();
    }
}
