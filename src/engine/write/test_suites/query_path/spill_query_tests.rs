//! Real SQL operators over generated data test shared spill and cleanup.
use std::fs;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, mpsc};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, SpillMetrics};
use datafusion::physical_plan::spill::SpillManager;
use futures_util::poll;
use tokio::runtime::Builder;
use tokio::task;

use super::admission_query_tests;
use crate::api::{QueryRequest, Reader, RecordCursor, Visibility};
use crate::catalog::CatalogError;
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::query::tests::Registering;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::{self, Memory};
use crate::write::{WriteTable, maintenance_tests, query_tests};

const ROWS: i64 = 524_288;

fn input() -> String {
    format!(
        "SELECT id, concat(lpad(CAST(id AS VARCHAR), 12, '0'), repeat('x', 128)) AS key FROM generate_series(1, {ROWS}) AS s(id)"
    )
}

fn sort_sql() -> String {
    format!("SELECT id, key FROM ({}) ORDER BY key", input())
}

fn request(sql: &str, memory: u64) -> QueryRequest {
    QueryRequest {
        memory_bytes: Some(memory),
        threads: Some(NonZeroUsize::MIN),
        ..query_tests::indexed(sql)
    }
}

async fn rows(table: &WriteTable, sql: &str, memory: u64) -> Result<Vec<i64>, EngineError> {
    let mut cursor = table.query(request(sql, memory)).await?;
    let mut result = Vec::new();
    while let Some(batch) = cursor.next().await? {
        result.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values(),
        );
    }
    Ok(result)
}

async fn wait_for_registry(db: &Database<Memory>) {
    while !db.queries().unwrap().is_empty() {
        task::yield_now().await;
    }
}

async fn empty(db: &Database<Memory>, table: &WriteTable) {
    wait_for_registry(db).await;
    admission_query_tests::released_readers(table, 0).await;
    assert!(db.queries().unwrap().is_empty());
    assert_eq!(query_tests::readers(table), 0);
    assert_eq!(table.inner.service.queries.memory().reserved(), 0);
    let progress = table.inner.service.queries.spill_progress();
    assert_eq!(
        progress.active_files_count, 0,
        "registry empty must imply zero spill files"
    );
    assert_eq!(progress.current_bytes, 0);
}

async fn open(config: KivoConfig) -> (Database<Memory>, WriteTable) {
    let db = Database::initialize(Arc::new(Memory::default()), config, "spill".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "spill").await;
    (db, table)
}

#[tokio::test]
async fn t13_sort_and_aggregate_spill_and_match_model() {
    let dir = tempfile::tempdir().unwrap();
    let (db, table) = open(publication_tests::configured(&dir)).await;
    let expected: Vec<_> = (1..=ROWS).collect();
    for (sql, ordered) in [
        (sort_sql(), true),
        (
            format!("SELECT SUM(id) AS id, key FROM ({}) GROUP BY key", input()),
            false,
        ),
    ] {
        table
            .inner
            .service
            .queries
            .hooks
            .spill_files
            .store(0, Ordering::Relaxed);
        let result = rows(&table, &sql, 48 << 20).await;
        assert!(
            result.is_ok(),
            "spill query must return complete model: {result:?}"
        );
        let mut actual = result.unwrap();
        if !ordered {
            actual.sort_unstable();
        }
        assert_eq!(actual, expected);
        let files = table
            .inner
            .service
            .queries
            .hooks
            .spill_files
            .load(Ordering::Relaxed);
        eprintln!(
            "T13 ordered={ordered} rows={} spill_files_peak={files}",
            actual.len()
        );
        assert!(files > 0, "operator must spill before the stream ends");
        empty(&db, &table).await;
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn t14_spill_limit_and_hash_join_errors_are_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.query.spill.max_bytes = 1024;
    let (db, table) = open(config).await;
    let result = rows(&table, &sort_sql(), 48 << 20).await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "query spill"
            })
        ),
        "spill limit classification: {result:?}"
    );
    empty(&db, &table).await;
    query_tests::select_one(&table, query_tests::indexed("SELECT 1")).await;
    let sql = format!(
        "WITH source AS ({}) SELECT COUNT(*) FROM source a JOIN source b ON a.key = b.key",
        input()
    );
    let mut explained = table
        .query(request(&format!("EXPLAIN {sql}"), 32 << 20))
        .await
        .unwrap();
    let mut plan = String::new();
    while let Some(batch) = explained.next().await.unwrap() {
        let lines = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        for line in lines.iter().flatten() {
            plan.push_str(line);
        }
    }
    drop(explained);
    assert!(
        plan.contains("HashJoinExec"),
        "the memory failure must come from a hash join: {plan}"
    );
    let result = rows(&table, &sql, 32 << 20).await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "query memory"
            })
        ),
        "hash join memory classification: {result:?}"
    );
    empty(&db, &table).await;
    query_tests::select_one(&table, query_tests::indexed("SELECT 1")).await;
    empty(&db, &table).await;
    db.close().await.unwrap();
}

fn file_count(path: &Path) -> usize {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() { file_count(&path) } else { 1 }
        })
        .sum()
}

// Multi-thread execution lets aborted DataFusion readers finish on other workers.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t15_cancel_releases_spill_and_open_cleans_only_owned_child() {
    let dir = tempfile::tempdir().unwrap();
    let config = publication_tests::configured(&dir);
    let objects = Arc::new(Memory::default());
    let initial = Database::initialize(objects.clone(), config.clone(), "spill".into())
        .await
        .unwrap();
    let initial_table = maintenance_tests::create(&initial, "spill").await;
    let identity = initial_table.identity().clone();
    initial.close().await.unwrap();
    drop((initial_table, initial));
    let parent = Path::new(&config.wal.dir).join(&config.query.spill.dir);
    let owned = parent.join("kivodb-spill");
    fs::create_dir_all(&owned).unwrap();
    let stale = owned.join("stale");
    fs::write(&stale, b"leftover").unwrap();
    let other = parent.join("other");
    fs::write(&other, b"keep").unwrap();
    let db = Database::open(objects, config, "spill".into())
        .await
        .unwrap();
    let table = db.writer(&identity).unwrap();
    assert!(!stale.exists(), "startup removes the owned spill leftover");
    assert_eq!(fs::read(&other).unwrap(), b"keep");
    let mut cursor = table.query(request(&sort_sql(), 48 << 20)).await.unwrap();
    assert!(cursor.next().await.unwrap().is_some());
    let progress = table.inner.service.queries.spill_progress();
    assert!(progress.active_files_count > 0);
    let live = db.queries().unwrap();
    assert_eq!(live.len(), 1);
    assert!(live[0].spill_bytes > 0);

    eprintln!(
        "T15 cancellation active_files={} bytes={}",
        progress.active_files_count, progress.current_bytes
    );
    cursor.cancel();
    loop {
        match cursor.next().await {
            Ok(Some(_)) => {}
            Err(EngineError::Cancelled) => break,
            other => panic!("cancellation must fail the stream: {other:?}"),
        }
    }
    drop(cursor);
    empty(&db, &table).await;
    assert_eq!(
        file_count(&owned),
        0,
        "drained cancellation leaves no spill files"
    );
    assert_eq!(fs::read(&other).unwrap(), b"keep");
    db.close().await.unwrap();
    let progress = table.inner.service.queries.spill_progress();
    assert_eq!(progress.active_files_count, 0);
    assert_eq!(progress.current_bytes, 0);
    assert_eq!(file_count(&owned), 0);
}

#[test]
fn t15_buffered_read_retains_registration_until_file_deletion() {
    // Both runtimes are multi-threaded. Holding the reader's only worker forces
    // the interval between aborting its task and dropping its spill file.
    let runtime = Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let reader = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let config = publication_tests::configured(&dir);
        let owned = Path::new(&config.wal.dir)
            .join(&config.query.spill.dir)
            .join("kivodb-spill");
        let (db, table) = open(config).await;
        let queries = &table.inner.service.queries;
        let registry = queries.registry();
        let registration = registry
            .register(
                registry.next_id(),
                Registering {
                    table: table.identity().clone(),
                    visibility: Visibility::Indexed,
                    memory: queries.memory().view("spill lifetime".into(), 1 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        let mut env = RuntimeEnvBuilder::new();
        env.disk_manager = Some(queries.spill_for_query(registration).unwrap());
        let batch = RecordBatch::try_from_iter([(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let spill = SpillManager::new(
            Arc::new(env.build().unwrap()),
            SpillMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
            batch.schema(),
        );
        let file = spill
            .spill_record_batch_and_finish(&[batch], "spill lifetime")
            .unwrap()
            .unwrap();
        let path = file.path().unwrap().to_owned();
        let (entered, entry) = mpsc::channel();
        let (release, released) = mpsc::channel::<()>();
        let blocker = reader.spawn(async move {
            // This test barrier owns no query or spill resources. Dropping the
            // sender also releases it during panic unwind.
            entered.send(()).unwrap();
            let _ = released.recv();
        });
        entry.recv().unwrap();
        let output = {
            let _entered = reader.enter();
            spill.read_spill_as_stream(file, None).unwrap()
        };
        drop((output, spill));
        eprintln!(
            "T15 blocked registrations={} files={} bytes={}",
            db.queries().unwrap().len(),
            queries.spill_progress().active_files_count,
            queries.spill_progress().current_bytes
        );
        let live = db.queries().unwrap();
        assert_eq!(live.len(), 1);
        assert!(live[0].spill_bytes > 0);
        assert_eq!(live[0].spill_bytes, fs::metadata(&path).unwrap().len());
        assert_eq!(live[0].spill_bytes, queries.spill_progress().current_bytes);
        {
            use std::io::Write;
            let id = registry.next_id();
            let second = registry
                .register(
                    id,
                    Registering {
                        table: table.identity().clone(),
                        visibility: Visibility::Indexed,
                        memory: queries.memory().view("second spill".into(), 1 << 20),
                        metrics: Arc::default(),
                    },
                )
                .unwrap();
            let disk = queries.spill_for_query(second).unwrap();
            let other = disk.create_tmp_file("independent file").unwrap();
            let mut writer = other.open_writer().unwrap();
            writer.write_all(b"second").unwrap();
            writer.finish().unwrap();
            let both = db.queries().unwrap();
            assert_eq!(both.len(), 2);
            assert_eq!(both[0].spill_bytes, live[0].spill_bytes);
            assert_eq!(both[1].id, id);
            assert_eq!(both[1].spill_bytes, 6);
            assert_eq!(
                queries.spill_progress().current_bytes,
                live[0].spill_bytes + 6
            );
        }
        assert_eq!(db.queries().unwrap().len(), 1);
        let completed = async {
            empty(&db, &table).await;
            assert!(!path.exists());
            assert_eq!(file_count(&owned), 0);
        };
        tokio::pin!(completed);
        // Without the file's registration, this poll reaches the zero-files
        // assertion while the aborted reader is still held at the barrier.
        let first = poll!(completed.as_mut());
        drop(release);
        if first.is_pending() {
            completed.await;
        }
        blocker.await.unwrap();
        db.close().await.unwrap();
        assert_eq!(queries.spill_progress().active_files_count, 0);
        assert_eq!(queries.spill_progress().current_bytes, 0);
        assert_eq!(file_count(&owned), 0);
    });
}

#[tokio::test]
async fn spill_directory_creation_failure_rejects_open() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    let objects = Arc::new(Memory::default());
    let initial = Database::initialize(objects.clone(), config.clone(), "bad-spill".into())
        .await
        .unwrap();
    initial.close().await.unwrap();
    drop(initial);
    config.query.spill.dir = "blocked".into();
    let parent = Path::new(&config.wal.dir).join(&config.query.spill.dir);
    fs::write(&parent, b"not a directory").unwrap();
    let result = Database::open(objects, config, "bad-spill".into()).await;
    assert!(
        matches!(result, Err(CatalogError::LocalStorage(ref source))
        if matches!(source.downcast_ref::<EngineError>(), Some(EngineError::LocalIo(_)))),
        "open must return local I/O failure when spill cannot be created"
    );
    assert_eq!(fs::read(&parent).unwrap(), b"not a directory");
}
