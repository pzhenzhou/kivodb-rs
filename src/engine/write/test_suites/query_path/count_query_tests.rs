//! Visible-count models and the boundary between metadata and row execution.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};

use arrow_array::{Int64Array, NullArray, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ColumnStatistics;
use datafusion::common::stats::Precision;
use datafusion::execution::TaskContext;
use datafusion::physical_plan::execution_plan;
use datafusion::physical_plan::statistics::StatisticsArgs;
use futures_util::StreamExt;
use futures_util::future::BoxFuture;

use crate::api::{Put, QueryRequest, QueryableTracker, Reader, Visibility, Writer};
use crate::checkpoint::compaction::Readers;
use crate::common::identity::RevisionToken;
use crate::domain::error::EngineError;
use crate::domain::record::{
    DecidedRecord, Mutation, MutationKind, OperationResult, OperationStatus, RecordBody,
};
use crate::index::KeyCodec;
use crate::index::base::{DescriptorRequest, DescriptorSource, DescriptorStream};
use crate::query::{QuerySnapshot, cache_tests};
use crate::wal::AppendGroup;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::analytics_checkpoint_tests::{FilesStreamFixture, Reader as CompactionReader};
use crate::write::publication_tests::{self, Memory};
use crate::write::{WriteTable, maintenance_tests, query_tests, tests};

async fn released(db: &Database<Memory>, table: &WriteTable) {
    while !db.queries().unwrap().is_empty()
        || query_tests::readers(table) != 0
        || table.inner.service.queries.memory().reserved() != 0
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
    assert_eq!(query_tests::readers(table), 0);
}

async fn checkpoint(table: &WriteTable) {
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
}

async fn put(table: &WriteTable, model: &mut BTreeSet<i64>, keys: Vec<i64>) {
    model.extend(keys.iter().copied());
    super::indexed_rows(table, keys).await;
}

// Delete has no public write API. Replay a decided WAL record with Q paused.
async fn delete(table: &WriteTable, model: &mut BTreeSet<i64>, keys: Vec<i64>) {
    table.inner.publication.lock().unwrap().index.pause = Some("count delete fixture".into());
    let revision = table.progress().unwrap().ingested().revision + 1;
    let payload = tests::batch(keys.clone()).records;
    let codec = KeyCodec::new(table.inner.definition.limits());
    let bound = codec.bind(&table.inner.definition, &payload).unwrap();
    let record = DecidedRecord {
        revision,
        schema_version: table.inner.definition.schema_version(),
        body: RecordBody::Data {
            effect_digest: None,
            operation_id: format!("delete-{revision}"),
            request_digest: [0; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision,
                observed_checkpoint: table.progress().unwrap().checkpoint().revision,
                affected_rows: keys.len() as u64,
            },
            mutations: (0..keys.len())
                .map(|row| Mutation {
                    primary_key: bound.primary_at(row).unwrap().as_bytes().to_vec(),
                    kind: MutationKind::Delete,
                    payload_row: None,
                })
                .collect(),
            payload: None,
        },
    };
    table
        .inner
        .service
        .wal
        .submit(AppendGroup {
            identity: table.identity().clone(),
            records: vec![record.clone()],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    table.replay(record).unwrap();
    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    table
        .await_queryable(RevisionToken {
            identity: table.identity().clone(),
            revision,
        })
        .await
        .unwrap();
    for key in keys {
        model.remove(&key);
    }
}

async fn check(table: &WriteTable, model: &BTreeSet<i64>, label: &str) {
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    let count = snapshot.visible_rows().count().unwrap();
    assert!(count.exact, "{label}");
    assert_eq!(
        count.rows,
        model.len() as u64,
        "{label}: memory count vs model"
    );
    let mut plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    for _ in 0..2 {
        let stats = plan
            .statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap();
        assert_eq!(
            stats.num_rows,
            Precision::Exact(model.len()),
            "{label}: overall statistics"
        );
        assert_eq!(stats.total_byte_size, Precision::Absent);
        assert!(
            stats
                .column_statistics
                .iter()
                .all(|column| column == &ColumnStatistics::new_unknown())
        );
        let partition = plan
            .statistics_from_inputs(&[], &StatisticsArgs::new().with_partition(Some(0)))
            .unwrap();
        assert_eq!(
            partition.num_rows,
            Precision::Absent,
            "shared queue has no per-partition count"
        );
        let mut stream = plan.execute(0, Arc::new(TaskContext::default())).unwrap();
        let mut actual = Vec::new();
        while let Some(batch) = stream.next().await {
            let batch = batch.unwrap();
            actual.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        actual.sort_unstable();
        assert_eq!(
            actual,
            model.iter().copied().collect::<Vec<_>>(),
            "{label}: rows vs model"
        );
        assert_eq!(
            count.rows,
            actual.len() as u64,
            "{label}: memory count vs scan"
        );
        plan = execution_plan::reset_plan_states(plan).unwrap();
    }
    eprintln!(
        "T16 {label}: memory={} scan={} model={}",
        count.rows,
        model.len(),
        model.len()
    );
}

struct Files;
impl DescriptorSource for Files {
    fn open(
        &self,
        request: DescriptorRequest,
    ) -> BoxFuture<'_, Result<Box<dyn DescriptorStream>, EngineError>> {
        Box::pin(async move {
            let files = request.snapshot.files.as_ref().unwrap().files().unwrap();
            Ok(Box::new(FilesStreamFixture {
                snapshot: request.snapshot,
                files: files.into_iter(),
                max: request.max_files,
                lease: request.lease,
            }) as Box<dyn DescriptorStream>)
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t16_visible_counts_follow_model_through_storage_transitions() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let db = Database::initialize(objects.clone(), config, "count-transitions".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "counts").await;
    table.set_compaction_enabled(false).unwrap();
    let mut model = BTreeSet::new();
    check(&table, &model, "empty").await;
    put(&table, &mut model, (0..12).collect()).await;
    assert!(
        table
            .read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .is_none_or(|files| files.files().unwrap().is_empty())
    );
    check(&table, &model, "Tail only").await;
    checkpoint(&table).await;
    assert!(table.read_view().unwrap().roots().live().is_empty());
    check(&table, &model, "base only").await;
    delete(&table, &mut model, vec![2, 7]).await;
    check(&table, &model, "deletes").await;
    put(&table, &mut model, vec![1, 3, 15]).await;
    assert!(!table.read_view().unwrap().roots().base_overlay().is_empty());
    check(&table, &model, "FileOverlay updates").await;
    checkpoint(&table).await;
    let view = table.read_view().unwrap();
    assert!(view.roots().base_overlay().is_empty());
    assert!(
        view.directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
            .iter()
            .any(|f| f.deleted().cardinality() > 0)
    );
    drop(view);
    check(&table, &model, "checkpoint merged overlay").await;
    let reader = Arc::new(CompactionReader {
        objects,
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(Files),
            rows: reader,
        })
        .await
        .unwrap();
    table.set_compaction_enabled(true).unwrap();
    assert!(
        table
            .request_compaction()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .publication
            .is_some()
    );
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.set_compaction_enabled(false).unwrap();
    table.discard_local_checkpoint().await.unwrap();
    check(&table, &model, "compaction").await;
    released(&db, &table).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t16_one_tail_revision_crosses_page_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    // One revision must cross the 65,536-row page boundary. These are logical
    // ledger bounds for index_revision_cost, not allocations or new defaults.
    // Admit all rows in one WAL revision, beyond the default mutation cap.
    config.wal.max_mutations = 65_537;
    config.dynamic.max_input_bytes = 64 << 20;
    config.dynamic.max_output_bytes = 64 << 20;
    config.write.index_workspace_bytes = 4 << 30;
    config.write.maintenance_bytes = 9 << 30;
    config.write.index_retained_bytes = 64 << 30;
    config.write.index_retained_global_bytes = 128 << 30;
    config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
    config.write.index_handoff_pool_bytes = 256 << 30;
    let db = Database::initialize(Arc::new(Memory::default()), config, "count-pages".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "pages").await;
    let model: BTreeSet<_> = (0..65_537).collect();
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Null, true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(model.iter().copied())),
            Arc::new(NullArray::new(model.len())),
        ],
    )
    .unwrap();
    let token = table
        .put(Put {
            records,
            timeout: None,
        })
        .await
        .unwrap();
    table.await_queryable(token.revision()).await.unwrap();
    assert_eq!(token.revision().revision, 1);
    let view = table.read_view().unwrap();
    assert!(view.roots().live().len() > 1);
    assert!(
        view.roots()
            .live()
            .keys()
            .all(|id| id.revision == token.revision().revision)
    );
    drop(view);
    check(&table, &model, "one revision, 65,537 rows").await;
    released(&db, &table).await;
    db.close().await.unwrap();
}

fn scalar(batches: &[RecordBatch]) -> i64 {
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t17_cold_count_uses_no_object_reads_or_scan_files() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(
        objects.clone(),
        publication_tests::configured(&dir),
        "count-cold".into(),
    )
    .await
    .unwrap();
    let table = maintenance_tests::create(&db, "cold").await;
    let mut model = BTreeSet::new();
    put(&table, &mut model, (0..12).collect()).await;
    checkpoint(&table).await;
    delete(&table, &mut model, vec![3]).await;
    checkpoint(&table).await;
    put(&table, &mut model, vec![4, 20]).await;
    for visibility in [Visibility::Indexed, Visibility::RealTime] {
        released(&db, &table).await;
        cache_tests::ready(&table.inner.service.queries).await;
        cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        objects.reads.lock().unwrap().clear();
        let before = table.read_sample().scan_files;
        let mut cursor = table
            .query(QueryRequest {
                visibility,
                ..QueryRequest::new("SELECT count(*) FROM cold")
            })
            .await
            .unwrap();
        let actual = scalar(&super::drain(&mut cursor).await.unwrap());
        drop(cursor);
        released(&db, &table).await;
        let reads =
            objects.ranges.lock().unwrap().requests.len() + objects.reads.lock().unwrap().len();
        let files = table.read_sample().scan_files - before;
        eprintln!(
            "T17 {visibility:?}: count={actual} objects={reads} scan_files={files} readers={} memory={}",
            query_tests::readers(&table),
            table.inner.service.queries.memory().reserved()
        );
        assert_eq!(actual, model.len() as i64);
        assert_eq!(reads, 0, "T17 cold COUNT must not read objects");
        assert_eq!(files, 0, "T17 cold COUNT must not scan files");
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t18_increment_filters_limit_and_nullable_count_use_rows() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "bounds").await;
    let mut model = BTreeSet::new();
    put(&table, &mut model, (0..12).collect()).await;
    checkpoint(&table).await;
    table.inner.publication.lock().unwrap().index.pause = Some("count increment fixture".into());
    table.put(tests::batch(vec![2, 3])).await.unwrap();
    model.extend([2, 3]);
    let snapshot = table
        .capture(Visibility::RealTime)
        .unwrap()
        .resolve(
            &tokio::runtime::Handle::current(),
            &table.inner.service.config.write,
            || false,
        )
        .await
        .unwrap();
    let upper = snapshot.visible_rows().count().unwrap();
    assert!(
        upper.rows > model.len() as u64,
        "resolved increment count is an upper bound"
    );
    // Result first: the reverse check must fail here when Inexact becomes Exact.
    let mut cursor = table
        .query(QueryRequest::new("SELECT count(*) FROM bounds"))
        .await
        .unwrap();
    assert_eq!(
        scalar(&super::drain(&mut cursor).await.unwrap()),
        model.len() as i64,
        "T18 increment COUNT must use rows, not its upper bound"
    );
    drop(cursor);
    assert!(!upper.exact);
    let plan = table
        .inner
        .service
        .queries
        .scan_plan(snapshot)
        .await
        .unwrap();
    assert_eq!(
        plan.statistics_from_inputs(&[], &StatisticsArgs::new())
            .unwrap()
            .num_rows,
        Precision::Inexact(upper.rows as usize)
    );
    drop(plan);
    table.inner.publication.lock().unwrap().index.pause = None;
    table.inner.service.index_lane.request(&table.inner);
    table
        .await_queryable(table.progress().unwrap().ingested())
        .await
        .unwrap();
    let expected = model.iter().filter(|&&id| id > 5).count();
    assert_eq!(
        scalar(
            &super::rows(&table, "SELECT count(*) FROM bounds WHERE id > 5")
                .await
                .unwrap()
        ),
        expected as i64
    );
    let limited: Vec<_> = model.iter().take(3).collect();
    assert_eq!(
        scalar(
            &super::rows(
                &table,
                "SELECT count(*) FROM (SELECT id FROM bounds LIMIT 3)"
            )
            .await
            .unwrap()
        ),
        limited.len() as i64
    );
    let input = tests::batch(vec![2]).records;
    let null = RecordBatch::try_new(
        input.schema(),
        vec![
            input.column(0).clone(),
            arrow_array::new_null_array(input.schema().field(1).data_type(), 1),
        ],
    )
    .unwrap();
    let token = table
        .put(Put {
            records: null,
            timeout: None,
        })
        .await
        .unwrap();
    table.await_queryable(token.revision()).await.unwrap();
    let non_null: Vec<_> = model.iter().filter(|&&id| id != 2).collect();
    assert_eq!(
        scalar(
            &super::rows(&table, "SELECT count(value) FROM bounds")
                .await
                .unwrap()
        ),
        non_null.len() as i64
    );
    for sql in [
        "SELECT count(*) FROM bounds WHERE id > 5",
        "SELECT count(*) FROM (SELECT id FROM bounds LIMIT 3)",
        "SELECT count(value) FROM bounds",
    ] {
        let plans = super::rows(&table, &format!("EXPLAIN {sql}"))
            .await
            .unwrap();
        assert!(
            plans.iter().any(|batch| batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap()
                .iter()
                .flatten()
                .any(|text| text.contains("ScanExec"))),
            "{sql}: rows must remain in the plan"
        );
    }
    eprintln!(
        "T18 model={} upper={} WHERE={} LIMIT={} count(value)={}",
        model.len(),
        upper.rows,
        expected,
        limited.len(),
        non_null.len()
    );
    released(&db, &table).await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t16_count_pins_its_snapshot_and_rejects_overlay_underflow() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "pinned_count").await;
    let mut model = BTreeSet::new();
    put(&table, &mut model, vec![1, 2, 3]).await;
    checkpoint(&table).await;
    let snapshot = table.capture(Visibility::Indexed).unwrap();
    let old_count = model.len() as u64;
    put(&table, &mut model, vec![1, 4]).await;
    assert_eq!(snapshot.visible_rows().count().unwrap().rows, old_count);
    drop(snapshot);
    check(&table, &model, "new snapshot after pinned count").await;

    // Only this private copy is corrupt. Two full overlay pages subtract more
    // than the physical file contains; the published index remains unchanged.
    let mut view = (*table.read_view().unwrap()).clone();
    let roots = Arc::make_mut(&mut view.roots);
    let key = roots.overlay.keys().next().unwrap().clone();
    let overlay = roots.overlay.get_mut(&key).unwrap();
    for i in 0..3 {
        overlay.insert(i).unwrap();
    }
    overlay.duplicate_page_for_corruption_test();
    let invalid = QuerySnapshot::new(Arc::new(view), None);
    assert!(matches!(
        invalid.visible_rows().count(),
        Err(EngineError::Corruption { .. })
    ));
    drop(invalid);
    released(&db, &table).await;
    assert!(db.queries().unwrap().is_empty());
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn historical_cut_projects_only_cluster_and_primary() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.checkpoint.memory_bytes = 162_179_754;
    cfg.checkpoint.temp_bytes = 1_374_389_535;
    cfg.checkpoint.max_rows = 131072;
    cfg.checkpoint.rows_per_file = 65536;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.checkpoint.retry_round_timeout = std::time::Duration::from_secs(60);
    cfg.write.index_workspace_bytes = 128 << 20;
    cfg.write.index_retained_bytes = 480 << 20;
    cfg.write.index_retained_global_bytes = 480 << 20;
    cfg.write.index_handoff_bytes = (480 << 20) + 65536;
    cfg.write.index_handoff_pool_bytes = 1_008_795_648;
    cfg.write.maintenance_bytes = 1 << 30;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "cut".into())
        .await
        .unwrap();
    let mut spec = serde_json::json!({"name":"cuts","columns":{"id":{"type":"int64"}},"keys":{},"primary_key":"k00","value":{"nullable":true}});
    for k in 0..40 {
        spec["keys"][format!("k{k:02}")] = serde_json::json!(["id"]);
    }
    let receipt = db
        .catalog()
        .create_table(
            serde_json::from_value(spec).unwrap(),
            crate::catalog::CreateOptions {
                operation_id: "create-cuts".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    let mut model = BTreeSet::new();
    for i in 0..33 {
        let ids: Vec<_> = (i * 4096..(i + 1) * 4096).collect();
        model.extend(ids.iter().copied());
        let rev = table.put(tests::batch(ids)).await.unwrap().revision();
        table.await_queryable(rev).await.unwrap();
    }
    assert_eq!(table.read_view().unwrap().queryable(), 33);
    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target.revision, 32);
    assert_eq!(ready.utilization.winners, 131072);
    assert_eq!(
        table
            .publish_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap()
            .revision,
        32
    );
    table.discard_local_checkpoint().await.unwrap();
    check(&table, &model, "historical cut and indexed suffix").await;
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scattered_storage_masks_retain_the_pinned_generation() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.checkpoint.rows_per_file = 64;
    cfg.checkpoint.max_files = 128;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.checkpoint.retry_round_timeout = std::time::Duration::from_secs(60);
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "scatter".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "scatter").await;
    let mut model = BTreeSet::new();
    put(&table, &mut model, (0..6400).collect()).await;
    checkpoint(&table).await;
    for group in [
        (0..100).map(|i| i * 64).collect::<Vec<_>>(),
        vec![1],
        (2..63).collect(),
        vec![63],
    ] {
        let pinned = table.read_view().unwrap();
        let count = pinned
            .roots()
            .base_overlay()
            .values()
            .map(|file| file.cardinality())
            .sum::<u64>();
        let keys = tests::batch(group.clone()).records.project(&[0]).unwrap();
        let receipt = table
            .delete(crate::api::Delete {
                keys,
                timeout: None,
            })
            .await
            .unwrap();
        table.await_queryable(receipt.revision()).await.unwrap();
        for key in group {
            assert!(model.remove(&key));
        }
        assert_eq!(
            pinned
                .roots()
                .base_overlay()
                .values()
                .map(|file| file.cardinality())
                .sum::<u64>(),
            count
        );
        let view = table.read_view().unwrap();
        assert_eq!(view.roots().base_overlay().len(), 100);
        assert!(view.roots().generations().iter().all(|owner| {
            owner
                .get()
                .is_some_and(|lease| lease.amount("Q retained") > 0)
        }));
        check(&table, &model, "scattered masks").await;
    }
    let old = table.read_view().unwrap();
    let held = Arc::downgrade(old.roots().generations().front().unwrap());
    checkpoint(&table).await;
    assert!(held.upgrade().is_some());
    check(&table, &model, "frozen masks").await;
    drop(old);
    tests::until(|| held.upgrade().is_none()).await;
    db.close().await.unwrap();
}
