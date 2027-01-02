//! SQL scan isolation, recursive reset, pushdown reads and LIMIT admission.
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch, UInt64Array};
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use futures_util::TryStreamExt;

use super::Fixture;
use crate::query::exec::scan::description::ScanDescription;
use crate::query::exec::{KivoTable, ScanContext, ScanExec, session};

async fn sql(context: Arc<ScanContext>, text: &str) -> Vec<RecordBatch> {
    session::plan(context, text)
        .await
        .unwrap()
        .try_collect()
        .await
        .unwrap()
}

fn ids(batches: &[RecordBatch]) -> Vec<u64> {
    let mut rows: Vec<_> = batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .to_vec()
        })
        .collect();
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn scan_state_is_isolated_between_references_in_one_sql() {
    let mut fixture = Fixture::new(16_384).await;
    fixture.append(8, true).await;
    for filtered in [true, false] {
        let context = fixture.context(1).await;
        let query = if filtered {
            "SELECT a.id, b.id FROM (SELECT id FROM scan_model WHERE v = 0 LIMIT 1) a CROSS JOIN (SELECT id FROM scan_model WHERE v = 1 LIMIT 2) b"
        } else {
            "SELECT a.id, b.id FROM (SELECT id FROM scan_model LIMIT 1) a CROSS JOIN (SELECT id FROM scan_model LIMIT 2) b"
        };
        let batches = sql(context.clone(), query).await;
        let expected = (0..fixture.rows)
            .filter(|id| !filtered || id % 2 == 0)
            .take(1)
            .flat_map(|left| {
                (0..fixture.rows)
                    .filter(move |id| !filtered || id % 2 == 1)
                    .take(2)
                    .map(move |right| (left, right))
            })
            .collect::<Vec<_>>();
        let mut actual = Vec::new();
        for batch in batches {
            let left = batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            let right = batch
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            actual.extend((0..batch.num_rows()).map(|row| (left.value(row), right.value(row))));
        }
        actual.sort_unstable();
        assert_eq!(
            actual, expected,
            "independent scan results, filtered={filtered}"
        );
        let registration = &context.base.reads.registration;
        assert_eq!(registration.opened_count(), 1);
        assert_eq!(registration.metrics_sample().scan_files, 1);
        assert!(registration.memory().reserved() > 0);
        context.base.cache.close().await;
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn recursive_scan_resets_emitted_for_each_execution() {
    let mut fixture = Fixture::new(16_384).await;
    fixture.append(8, true).await;
    let context = fixture.context(1).await;
    let batches = sql(context.clone(), "WITH RECURSIVE r(n) AS (SELECT 0 UNION ALL SELECT r.n + 1 FROM r CROSS JOIN (SELECT id FROM scan_model LIMIT 1) s WHERE r.n < 3) SELECT n FROM r ORDER BY n").await;
    let actual: Vec<_> = batches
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
    assert_eq!(
        actual,
        (0..=3).collect::<Vec<_>>(),
        "every recursive execution returns its row"
    );
    context.base.cache.close().await;
    drop(context);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn t7_pushdown_reads_fewer_payload_segments() {
    let mut fixture = Fixture::new(16_384).await;
    fixture.append(16_384, true).await;
    let mut measured = Vec::new();
    for enabled in [false, true] {
        let context = fixture.context(1).await;
        let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
            Arc::new(Column::new("id", 0)),
            Operator::Lt,
            Arc::new(Literal::new(ScalarValue::UInt64(Some(128)))),
        ));
        let predicate = enabled.then_some(predicate);
        let files = context
            .snapshot
            .view()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert_eq!(files.len(), 1, "one file spans more than one row block");
        let description = ScanDescription::new(
            context.schema.clone(),
            (0..context.schema.fields().len()).collect(),
            predicate,
            context.schema.fields().len(),
            None,
            None,
            None,
        );
        let plan = Arc::new(ScanExec::new(context.clone(), description, None).unwrap());
        let batches = collect(plan, SessionContext::new().task_ctx())
            .await
            .unwrap();
        // The residual predicate keeps both arms semantically identical even
        // if the production pushdown call is removed in the reverse check.
        let actual: Vec<_> = ids(&batches).into_iter().filter(|id| *id < 128).collect();
        assert_eq!(
            actual,
            (0..fixture.rows).filter(|id| *id < 128).collect::<Vec<_>>()
        );
        measured.push(fixture.reads(&context));
        context.base.cache.close().await;
    }
    eprintln!("T7 (files, scan_bytes, requests, origin_bytes): {measured:?}");
    assert!(
        measured[1].1 < measured[0].1,
        "pushdown reduces scan_bytes: {measured:?}"
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn t8_limit_stops_base_admission_after_visible_tail() {
    let file_rows = 8;
    let mut fixture = Fixture::new(file_rows as usize).await;
    fixture.append(file_rows * 8, true).await;
    let tail_rows = 4;
    fixture.append(tail_rows, false).await;
    let mut requests_per_file = 0;
    for partitions in [1, 2] {
        for limit in [2, 10] {
            let context = fixture.context(partitions).await;
            let batches = sql(
                context.clone(),
                &format!("SELECT * FROM scan_model LIMIT {limit}"),
            )
            .await;
            let actual = ids(&batches);
            assert_eq!(actual.len(), limit);
            assert_eq!(
                actual
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                limit
            );
            if partitions == 1 || limit as u64 <= tail_rows {
                let mut expected: Vec<_> = (fixture.rows - tail_rows..fixture.rows)
                    .chain(0..fixture.rows - tail_rows)
                    .take(limit)
                    .collect();
                expected.sort_unstable();
                assert_eq!(actual, expected, "Tail-first LIMIT model");
            }
            assert!(actual.iter().all(|id| (0..fixture.rows).contains(id)));
            let reads = fixture.reads(&context);
            eprintln!("T8 SQL partitions={partitions} limit={limit} reads={reads:?}");
            if limit as u64 <= tail_rows {
                assert_eq!(reads, (0, 0, 0, 0), "Tail supplies LIMIT without base I/O");
            } else {
                let needed = (limit as u64 - tail_rows).div_ceil(file_rows);
                assert!(reads.0 <= needed + partitions as u64);
                if partitions == 1 {
                    assert_eq!(reads.0, needed);
                    requests_per_file = reads.2;
                }
            }
            context.base.cache.close().await;
        }
    }
    // Drive the provider without an outer LimitExec. Only emitted can stop
    // further tasks; consuming every batch makes the reverse check decisive.
    let context = fixture.context(1).await;
    let session = SessionContext::new();
    let plan = KivoTable::new(context.clone())
        .scan(&session.state(), None, &[], Some(10))
        .await
        .unwrap();
    let batches = collect(plan, session.task_ctx()).await.unwrap();
    assert!(
        ids(&batches)
            .iter()
            .all(|id| (0..fixture.rows).contains(id))
    );
    let reads = fixture.reads(&context);
    let needed = (10_u64 - tail_rows).div_ceil(file_rows);
    let touched = fixture
        .objects
        .ranges
        .lock()
        .unwrap()
        .requests
        .iter()
        .map(|read| read.key.clone())
        .collect::<std::collections::HashSet<_>>()
        .len();
    eprintln!("T8 direct reads={reads:?} touched={touched} needed={needed}");
    assert!(
        reads.2 as u64 <= (needed + 1) * requests_per_file as u64,
        "object reads stop after LIMIT: {reads:?}"
    );
    context.base.cache.close().await;
    drop(context);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn repeated_eligible_scan_reuses_physical_columns_after_an_indexed_delete() {
    use arrow_schema::{Field, Schema};

    use crate::api::{Delete, IndexTracker, Writer};
    let mut fixture = Fixture::new(8192).await;
    fixture.append(1024, true).await;
    let request = "SELECT id, v FROM scan_model WHERE v = 1";
    let capacity = fixture.config.query.cache.memory_bytes;
    fixture.config.query.cache.memory_bytes = 512;
    let ordinary = fixture.context(1).await;
    for _ in 0..3 {
        let before = fixture.reads(&ordinary).1;
        sql(ordinary.clone(), request).await;
        assert!(fixture.reads(&ordinary).1 > before);
    }
    fixture.config.query.cache.memory_bytes = capacity;
    let first = fixture.context(1).await;
    let expected: Vec<_> = (1..1024).step_by(2).collect();
    for _ in 0..3 {
        assert_eq!(ids(&sql(first.clone(), request).await), expected);
    }
    let before = first
        .base
        .reads
        .registration
        .metrics_sample()
        .scan_segment_requests;
    assert_eq!(ids(&sql(first.clone(), request).await), expected);
    assert_eq!(
        first
            .base
            .reads
            .registration
            .metrics_sample()
            .scan_segment_requests,
        before
    );
    let keys = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "id",
            arrow_schema::DataType::UInt64,
            false,
        )])),
        vec![Arc::new(UInt64Array::from(vec![1, 511]))],
    )
    .unwrap();
    let deleted = fixture.table.delete(Delete::new(keys)).await.unwrap();
    fixture
        .table
        .await_indexed(deleted.commit_point())
        .await
        .unwrap();
    let mut changed = fixture.context(1).await;
    Arc::get_mut(&mut changed).unwrap().base.cache = first.base.cache.clone();
    let expected: Vec<_> = expected
        .into_iter()
        .filter(|&id| id != 1 && id != 511)
        .collect();
    assert_eq!(ids(&sql(changed.clone(), request).await), expected);
    assert_eq!(
        changed
            .base
            .reads
            .registration
            .metrics_sample()
            .scan_segment_requests,
        0
    );
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn selective_like_and_in_list_use_resident_projection() {
    let mut fixture = Fixture::new(8192).await;
    fixture.append(1024, true).await;
    let context = fixture.context(1).await;
    for _ in 0..4 {
        sql(context.clone(), "SELECT id, v FROM scan_model").await;
    }
    for request in [
        "SELECT id,v FROM scan_model WHERE CAST(v AS VARCHAR) LIKE '%1%'",
        "SELECT id,v FROM scan_model WHERE v IN (0,2,4,6,8,10,12,14,16)",
    ] {
        let before = fixture.reads(&context).1;
        let rows = ids(&sql(context.clone(), request).await);
        assert_eq!(rows.len(), 512);
        assert_eq!(fixture.reads(&context).1, before, "{request}");
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn escaped_column_slice_keeps_its_charge_after_cursor_and_cache_close() {
    use crate::api::RecordCursor;
    use crate::query::exec::{Message, QueryCursor};

    let mut fixture = Fixture::new(8192).await;
    fixture.append(1024, true).await;
    let context = fixture.context(1).await;
    let request = "SELECT id FROM scan_model";
    for _ in 0..3 {
        sql(context.clone(), request).await;
    }
    let before = fixture.reads(&context).1;
    let mut batches = sql(context.clone(), request).await;
    assert_eq!(fixture.reads(&context).1, before);
    let registration = context.base.reads.registration.clone();
    let pool = registration.memory().clone();
    let (tx, rx) = tokio::sync::mpsc::channel(2);
    tx.send(Message::Batch(batches.remove(0))).await.unwrap();
    tx.send(Message::Finished).await.unwrap();
    let mut cursor = QueryCursor::new(rx, registration);
    let first_row = cursor.next().await.unwrap().unwrap().column(0).slice(0, 1);
    assert!(cursor.next().await.unwrap().is_none());
    drop((cursor, batches));
    context.base.cache.close().await;
    drop(context);
    assert!(pool.reserved() >= 1024 * size_of::<u64>());
    assert_eq!(
        first_row
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .value(0),
        0
    );
    drop(first_row);
    assert_eq!(pool.reserved(), 0);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_first_touch_cold_footer() {
    let mut fixture = Fixture::new(8192).await;
    fixture.append(1024, true).await;
    let context = fixture.context(1).await;
    let request = "SELECT id FROM scan_model";
    let expected = ids(&sql(context.clone(), request).await);
    let before = fixture.reads(&context);
    assert_eq!(expected.len(), 1024);
    assert_eq!(ids(&sql(context.clone(), request).await), expected);
    assert_eq!(fixture.reads(&context).1, before.1);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_incremental_fetch() {
    let mut fixture = Fixture::new(16384).await;
    fixture.append(16384, true).await;
    let context = fixture.context(1).await;
    assert_eq!(
        ids(&sql(context.clone(), "SELECT id FROM scan_model LIMIT 1").await),
        [0]
    );
    assert_eq!(context.base.cache.sample().work.fill_rows[2], 8192);
    assert_eq!(context.base.cache.sample().work.packed_scans, 0);
    for (limit, filled) in [(0, 8192), (8192, 8192), (8193, 16384)] {
        let result = ids(&sql(
            context.clone(),
            &format!("SELECT id FROM scan_model LIMIT {limit}"),
        )
        .await);
        assert_eq!(result, (0..limit).collect::<Vec<_>>());
        assert_eq!(context.base.cache.sample().work.fill_rows[2], filled);
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_empty_mask_cold_predicate() {
    let mut fixture = Fixture::new(16384).await;
    fixture.append(16384, true).await;
    let context = fixture.context(1).await;
    assert!(
        sql(
            context.clone(),
            "SELECT v FROM scan_model WHERE id > 5 AND id < 6"
        )
        .await
        .is_empty()
    );
    let work = context.base.cache.sample().work;
    assert_eq!(work.fill_rows[2], 0);
    assert_eq!(work.fill_rows[1], 8192);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_refused_second_block_preserves_emitted_prefix() {
    let mut fixture = Fixture::new(16384).await;
    fixture.append(8704, true).await;
    let context = fixture.context(1).await;
    let trace = crate::query::path_probe::Trace::new(fixture.table.identity());
    let mut stream = session::plan(context.clone(), "SELECT id FROM scan_model")
        .await
        .unwrap();
    let mut actual = Vec::new();
    // The second block is still cold at the first batch boundary.
    while let Some(batch) = stream.try_next().await.unwrap() {
        let values = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        actual.extend(values.values().iter().copied());
        if actual.len() == 8192 {
            assert_eq!(context.base.cache.sample().work.fill_rows[2], 8192);
            trace.refuse_column_sizes(1);
        }
    }
    assert_eq!(actual, (0..8704).collect::<Vec<_>>());
    assert_eq!(context.base.cache.sample().work.fill_rows[2], 8192);
    assert_eq!(
        ids(&sql(context.clone(), "SELECT id FROM scan_model").await),
        actual
    );
    assert_eq!(context.base.cache.sample().work.fill_rows[2], 8704);
    let before = fixture.reads(&context);
    assert_eq!(
        ids(&sql(context.clone(), "SELECT id FROM scan_model").await),
        actual
    );
    assert_eq!(fixture.reads(&context).1, before.1);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_hot_cold_hot_skips_rejected_output_and_reuses_aliases() {
    let mut fixture = Fixture::new(24576).await;
    fixture.append(16896, true).await;
    let context = fixture.context(1).await;
    let selected = sql(
        context.clone(),
        "SELECT v AS x,v AS y FROM scan_model WHERE id < 1 OR id >= 16895",
    )
    .await;
    assert_eq!(selected.iter().map(|b| b.num_rows()).sum::<usize>(), 2);
    for batch in selected {
        assert_eq!(batch.schema().field(0).name(), "x");
        assert_eq!(batch.column(0).as_ref(), batch.column(1).as_ref());
    }
    let first = context.base.cache.sample().work;
    assert_eq!(first.skipped_blocks, 1);
    assert_eq!(first.fill_rows[1], 8192 + 512);
    assert_eq!(first.fill_rows[2], 8192 + 512);
    let all = sql(context.clone(), "SELECT id,v FROM scan_model").await;
    assert_eq!(ids(&all), (0..16896).collect::<Vec<_>>());
    let second = context.base.cache.sample().work;
    assert_eq!(second.fill_rows[2] - first.fill_rows[2], 2 * 8192);
    let before = fixture.reads(&context);
    assert_eq!(
        ids(&sql(context.clone(), "SELECT id,v FROM scan_model").await),
        ids(&all)
    );
    assert_eq!(fixture.reads(&context).1, before.1);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_fetch_across_files_stops_at_last_required_block() {
    let mut fixture = Fixture::new(8192).await;
    fixture.append(16384, true).await;
    let context = fixture.context(1).await;
    let rows = sql(context.clone(), "SELECT id FROM scan_model LIMIT 8193").await;
    assert_eq!(ids(&rows).len(), 8193);
    let work = context.base.cache.sample().work;
    assert_eq!(work.packed_scans, 0);
    assert_eq!(work.fill_rows[2], 16384);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_plan_and_unpolled_stream_do_not_visit_base() {
    let mut fixture = Fixture::new(8).await;
    fixture.append(64, true).await;
    let context = fixture.context(4).await;
    let directory = &context
        .snapshot
        .view()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .directory;
    let before = directory.materialized_count();
    let session = SessionContext::new();
    let plan = KivoTable::new(context.clone())
        .scan(&session.state(), None, &[], None)
        .await
        .unwrap();
    let _display = format!("{plan:?}");
    assert_eq!(
        context
            .base
            .reads
            .registration
            .metrics_sample()
            .scan_selected_files,
        0
    );
    let stream = plan.execute(0, session.task_ctx()).unwrap();
    assert_eq!(
        context
            .base
            .reads
            .registration
            .metrics_sample()
            .scan_selected_files,
        0
    );
    assert_eq!(
        directory.materialized_count() - before,
        0,
        "planning and execute before poll"
    );
    assert_eq!(fixture.reads(&context), (0, 0, 0, 0));
    drop(stream);
    drop(plan);
    context.base.cache.close().await;
    drop(context);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_filtered_limit_reports_partial_selection_and_unique_scan() {
    let mut fixture = Fixture::new(8).await;
    fixture.append(64, true).await;
    let context = fixture.context(1).await;
    let reg = &context.base.reads.registration;
    let selected = sql(
        context.clone(),
        "SELECT id FROM scan_model WHERE v = 1 LIMIT 1",
    )
    .await;
    assert_eq!(ids(&selected).len(), 1);
    let sample = reg.metrics_sample();
    assert_eq!(sample.scan_selection_incomplete, 1);
    assert_eq!(sample.scan_files, 1);
    assert_eq!(reg.opened_count(), 0);
    assert!(sample.scan_selected_files > 0);
    let all = sql(context.clone(), "SELECT id FROM scan_model WHERE v = 1").await;
    assert_eq!(ids(&all), (1..64).step_by(2).collect::<Vec<_>>());
    assert_eq!(reg.metrics_sample().scan_selection_incomplete, 1);
    assert_eq!(
        reg.metrics_sample().scan_selected_files - sample.scan_selected_files,
        8
    );
    context.base.cache.close().await;
    drop(context);
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_one_owner_aligned_ranges_and_resume() {
    let mut fixture = Fixture::new(65537).await;
    fixture.append(65537, true).await;
    let context = fixture.context(2).await;
    crate::query::exec::scan::check_split_claims(context.clone()).await;
    context.base.cache.close().await;
    drop(context);
    // The last range is one row. Its zone must still be checked against
    // the original file layout, just like the preceding seven cold blocks.
    let context = fixture.context(1).await;
    let selected = sql(context.clone(), "SELECT id FROM scan_model WHERE id < 1").await;
    assert_eq!(ids(&selected), [0]);
    assert_eq!(context.base.cache.sample().work.skipped_blocks, 8);
    assert_eq!(
        context.base.reads.registration.metrics_sample().scan_tasks,
        2
    );
    context.base.cache.close().await;
    drop(context);
    for p in [1, 2, 4] {
        let context = fixture.context(p).await;
        let expected = (0..65537).collect::<Vec<_>>();
        let rows = sql(context.clone(), "SELECT id FROM scan_model").await;
        assert_eq!(ids(&rows), expected);
        let sample = context.base.reads.registration.metrics_sample();
        assert_eq!(sample.scan_executed_files, 1);
        assert!(sample.scan_tasks >= 2);
        assert_eq!(sample.scan_base_opens, 1);
        assert_eq!(sample.scan_footer_inits, 1);
        assert_eq!(context.base.reads.registration.opened_count(), 0);
        context.base.cache.close().await;
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_detached_refill_resumes_at_committed_position() {
    use futures_util::future::BoxFuture;
    use tokio::sync::Semaphore;

    use crate::storage::analytics::read::{RangeSource, ReadBytes, ReadError, ReadRequest};
    struct Paused {
        source: Arc<dyn RangeSource>,
        gate: Semaphore,
    }
    impl RangeSource for Paused {
        fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
            Box::pin(async move {
                let _permit = self.gate.acquire().await.unwrap();
                self.source.read(request).await
            })
        }
    }
    let mut fixture = Fixture::with_shards(8, 2).await;
    fixture.append(64, true).await;
    for (sibling, cancel) in [(false, false), (true, false), (true, true)] {
        let mut context = fixture.context(2).await;
        let pause = Arc::new(Paused {
            source: context.base.reads.source.clone(),
            gate: Semaphore::new(0),
        });
        Arc::get_mut(&mut context).unwrap().base.reads.source = pause.clone();
        let session = SessionContext::new();
        let plan = KivoTable::new(context.clone())
            .scan(&session.state(), None, &[], None)
            .await
            .unwrap();
        let pool = context.base.reads.registration.memory();
        let initial = pool.reserved();
        let mut first = plan.execute(0, session.task_ctx()).unwrap();
        let mut second = sibling.then(|| plan.execute(1, session.task_ctx()).unwrap());
        assert!(futures_util::poll!(first.try_next()).is_pending());
        if let Some(other) = &mut second {
            assert!(futures_util::poll!(other.try_next()).is_pending());
        }
        drop(first);
        if !sibling {
            assert_eq!(pool.reserved(), initial, "abandoned page reservation")
        }
        let second = second.unwrap_or_else(|| plan.execute(1, session.task_ctx()).unwrap());
        if cancel {
            context.base.reads.registration.cancel();
            assert!(second.try_collect::<Vec<_>>().await.is_err());
            assert!(matches!(
                context.base.reads.registration.stop_reason(),
                crate::domain::error::EngineError::Cancelled
            ));
            drop(plan);
            assert_eq!(pool.reserved(), 0);
            context.base.cache.close().await;
            continue;
        }
        pause.gate.add_permits(1);
        let batches = second.try_collect::<Vec<_>>().await.unwrap();
        assert_eq!(ids(&batches), (0..64).collect::<Vec<_>>());
        assert_eq!(
            context
                .base
                .reads
                .registration
                .metrics_sample()
                .scan_executed_files,
            8
        );
        drop((batches, plan));
        context.base.cache.close().await;
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_scan_window_is_independent_of_file_count() {
    use crate::query::snapshot::QuerySnapshot;
    let mut fixture = Fixture::new(8).await;
    fixture.append(8, true).await;
    let mut prior = None;
    for (count, shard_rows) in [(16384, 1024), (32768, 1024), (16384, 16)] {
        let mut objects = Default::default();
        let (files, level) =
            crate::format::zonemap::scan_fixture(count, shard_rows, &mut objects).await;
        fixture.objects.objects.lock().unwrap().extend(objects);
        let mut context = fixture.context(4).await;
        let mut view = context.snapshot.view().as_ref().clone();
        let mut dirs = view.directories().unwrap().as_ref().clone();
        dirs.files = Some(files.clone());
        view.directories = Some(Arc::new(dirs));
        Arc::get_mut(&mut context).unwrap().snapshot =
            Arc::new(QuerySnapshot::new(Arc::new(view), None));
        let summary = crate::query::exec::scan::scan_window(context.clone(), count).await;
        let reads = {
            let calls = fixture.objects.ranges.lock().unwrap();
            let mut last = None;
            let mut runs = 0;
            let mut footers = 0;
            for call in &calls.requests {
                if last != Some(&call.key) {
                    runs += 1;
                    last = Some(&call.key);
                }
                let objects = fixture.objects.objects.lock().unwrap();
                if call.range.end + 10 == objects[&call.key].identity.length {
                    footers += 1;
                }
            }
            assert_eq!(footers, runs);
            if level > 0 {
                assert!(calls.requests.len() > 2 * runs);
            }
            calls.requests.len()
        };
        eprintln!("WINDOW files={count} depth={level} slots={summary:?} directory_gets={reads}");
        assert!(reads >= 2);
        assert_eq!(files.directory.materialized_count(), count as usize);
        if shard_rows == 1024 {
            assert_eq!(*prior.get_or_insert((level, summary)), (level, summary));
        } else {
            assert!(level > prior.unwrap().0);
        }
        context.base.cache.close().await;
    }
    fixture.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_small_file_uses_one_range_and_no_warm_opens() {
    for size in [8192, 16384] {
        let mut fixture = Fixture::new(size).await;
        fixture.append(size as u64, true).await;
        let context = fixture.context(4).await;
        let reg = &context.base.reads.registration;
        let query = "SELECT id FROM scan_model";
        let expected = ids(&sql(context.clone(), query).await);
        assert_eq!(expected, (0..size as u64).collect::<Vec<_>>());
        let cold = reg.metrics_sample();
        assert_eq!(
            (
                cold.scan_tasks,
                cold.scan_base_opens,
                cold.scan_footer_inits
            ),
            (1, 1, 1)
        );
        let origin = fixture.reads(&context);
        let fills = context.base.cache.sample().work.fill_rows;
        assert_eq!(ids(&sql(context.clone(), query).await), expected);
        let warm = reg.metrics_sample();
        assert_eq!(
            (
                warm.scan_tasks,
                warm.scan_base_opens,
                warm.scan_footer_inits
            ),
            (2, 1, 1)
        );
        assert_eq!(context.base.cache.sample().work.fill_rows, fills);
        assert_eq!(fixture.reads(&context), origin);
        context.base.cache.close().await;
        drop(context);
        fixture.db.close().await.unwrap();
    }
}

#[tokio::test]
async fn capacity_repro_dynamic_ranges() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit};

    use crate::format::PATCH_ROWS;
    use crate::query::access::FileProjection;
    use crate::query::dynamic::probe::Trace;
    use crate::query::dynamic::{self, extract};
    use crate::query::source::filter::ScanFilter;
    use crate::query::source::{FileScan, Pushdown, RangeWidth, ScanOptions, conform};

    let mut tasks = Vec::new();
    for rows in [65_536, 65_537] {
        let mut fixture = Fixture::with_value(
            rows as usize,
            4096,
            serde_json::json!({"mode":"dynamic","nullable":true}),
        )
        .await;
        fixture.append(rows, true).await;
        let context = fixture.context(1).await;
        let view = context.snapshot.view();
        let trace = Trace::new(view.identity());
        let mut files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert_eq!(files.len(), 1);
        let file = FileScan::new(context.snapshot.visible_rows().file(files.pop().unwrap()));
        let projection = FileProjection::from_indices(None, None);
        assert_eq!(
            file.range_width(&projection, &Default::default(), 1),
            RangeWidth::Ordinary(PATCH_ROWS)
        );
        let registration = &context.base.reads.registration;
        let expected = (0..rows).collect::<Vec<_>>();
        for expr in ["value", "variant_to_json(value)"] {
            let before = registration.metrics_sample();
            let batches = sql(
                context.clone(),
                &format!("SELECT id, {expr} FROM scan_model"),
            )
            .await;
            assert_eq!(ids(&batches), expected);
            assert!(trace.fallback_ranges().is_empty());
            tasks.push(registration.metrics_sample().scan_tasks - before.scan_tasks);
        }
        trace.force_residual(true);
        let batches = sql(context.clone(), "SELECT id, value FROM scan_model").await;
        assert_eq!(ids(&batches), expected);
        let ranges = (0..rows)
            .step_by(PATCH_ROWS as usize)
            .map(|start| start..(start + PATCH_ROWS).min(rows))
            .collect::<Vec<_>>();
        assert_eq!(trace.fallback_ranges(), ranges);
        assert_eq!(trace.wide_declines(), 1);
        trace.force_residual(false);
        // The column entry limit is one eighth of the memory tier.
        fixture.config.query.cache.memory_bytes = 7;
        fixture.config.query.cache.disk_bytes = 0;
        let disabled = fixture.context(1).await;
        assert!(disabled.base.cache.decoded_for(&disabled.schema).is_none());

        let session = SessionContext::new();
        for udf in dynamic::functions() {
            session.register_udf(udf);
        }
        session
            .register_table("scan_model", Arc::new(KivoTable::new(context.clone())))
            .unwrap();
        let pool = registration.memory();
        let MemoryLimit::Finite(limit) = pool.memory_limit() else {
            panic!("expected a bounded query pool");
        };
        let stored = conform::file_schema(view.schema(), &context.schema);
        let filter = Arc::<ScanFilter>::default();
        let pushdown = Pushdown::default();
        for expr in ["value", "variant_to_json(value)"] {
            let query = format!("SELECT id, {expr} FROM scan_model");
            let before = trace.wide_declines();
            assert_eq!(ids(&sql(disabled.clone(), &query).await), expected);
            assert_eq!(trace.wide_declines() - before, 1);
            let claims = trace.fallback_ranges();
            assert_eq!(claims, ranges);

            let logical = session.state().create_logical_plan(&query).await.unwrap();
            let (_, plan) = extract::rewrite_plan(
                logical,
                &context.schema,
                pool,
                &|_, _, _| false,
                view.identity(),
            )
            .unwrap();
            assert_eq!(plan.is_some(), expr != "value");
            let schema = plan.as_ref().map_or_else(
                || context.schema.clone(),
                |p| p.augmented_schema(&context.schema),
            );
            let indices = vec![0, schema.fields().len() - 1];
            let output = Arc::new(schema.project(&indices).unwrap());
            let projection = FileProjection::from_indices(Some(&indices), plan.as_deref());
            let RangeWidth::DecodedOnly(width) = file.range_width(&projection, &filter, limit / 2)
            else {
                panic!("expected a wide decoded candidate");
            };
            let open = |rows, candidate| {
                context.base.range(
                    &file,
                    rows,
                    candidate,
                    ScanOptions {
                        projection: &projection,
                        stored: &stored,
                        output: &output,
                        pushdown: &pushdown,
                        fetch: None,
                    },
                    &filter,
                    session.task_ctx(),
                )
            };

            // Warm visibility and the Vortex input before competing for the plan
            // budget. The identical unpolled control must accept the wide range.
            context
                .base
                .block_input(&file, &file.footers.base_input, false)
                .await
                .unwrap();
            assert!(context.base.cache.decoded_for(&output).is_some());
            let control = open(0..PATCH_ROWS, Some(width)).await.unwrap();
            assert_eq!(control.end, width);
            drop(control);

            // Replay the partition's claims. Holding the reservation during SQL
            // planning would narrow the target before decoded admission.
            let before = trace.wide_declines();
            let fills = context.base.cache.sample().work.fill_rows;
            let mut batches = Vec::new();
            for claim in claims {
                let hold = MemoryConsumer::new("competing scan").register(pool);
                // Two nonempty keys cost more than the two 512-byte plan headers.
                hold.try_grow(limit - pool.reserved() - 1024).unwrap();
                let candidate = (claim.start == 0).then_some(width);
                let opened = open(claim.clone(), candidate).await.unwrap();
                drop(hold);
                assert_eq!(opened.end, claim.end);
                batches.extend(opened.stream.try_collect::<Vec<_>>().await.unwrap());
            }
            assert_eq!(ids(&batches), expected);
            assert_eq!(trace.wide_declines() - before, 1);
            assert_eq!(trace.fallback_ranges(), ranges);
            assert_eq!(context.base.cache.sample().work.fill_rows, fills);
        }
        disabled.base.cache.close().await;
        context.base.cache.close().await;
        drop((session, disabled, context, file));
        fixture.db.close().await.unwrap();
    }
    assert_eq!(tasks, [1, 1, 2, 2]);
}
