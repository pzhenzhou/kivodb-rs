//! Golden workload tests for slow streaming readers pinned across checkpoints,
//! compaction, and physical object garbage collection.
use std::collections::HashSet;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use tokio::time::Instant;

use super::super::model::{Kind, Model, Op};
use super::super::{Result as GoldenResult, Table, checkpoint, config, create, oracle, stages};
use crate::api::{
    CheckpointPhase, CommitPoint, EngineError, IndexTracker, QueryErrorCounts, QueryRequest,
    Reader, RecordCursor, Visibility,
};
use crate::catalog::MetadataObjects;
use crate::database::Database;
use crate::gc::{GraphRequest, GraphSource};
use crate::object_store::{
    ListedObject, MaintenanceObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey,
    ObjectPage, Presence, ReadTarget, VerifiedBytes, WriteCondition,
};
use crate::storage::analytics::file_write::DataObjects;
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

/// In-memory object store supporting pinned ranges, analytics uploads, and
/// physical GC maintenance (`LIST` / `PROBE` / `DELETE`) without local sockets.
#[derive(Default)]
struct GcMemory {
    inner: Memory,
    deleted: Mutex<Vec<ObjectKey>>,
}

impl GcMemory {
    fn contains(&self, key: &ObjectKey) -> bool {
        self.inner.objects.lock().unwrap().contains_key(key)
    }

    fn range_read_keys(&self) -> HashSet<ObjectKey> {
        self.inner
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|request| request.key.clone())
            .collect()
    }

    fn deleted_keys(&self) -> HashSet<ObjectKey> {
        self.deleted.lock().unwrap().iter().cloned().collect()
    }
}

impl MetadataObjects for GcMemory {
    fn supports_pinned_range(&self) -> bool {
        self.inner.supports_pinned_range()
    }

    async fn read_range(
        &self,
        pin: &ObjectIdentity,
        start: u64,
        end: u64,
        limit: usize,
    ) -> Result<Bytes, ObjectError> {
        self.inner.read_range(pin, start, end, limit).await
    }

    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        self.inner.read(target, limit).await
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        condition: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.inner.put(key, bytes, condition).await
    }

    async fn close(&self) {
        self.inner.close().await;
    }
}

impl DataObjects for GcMemory {
    fn maintenance(self: Arc<Self>) -> Option<Arc<dyn MaintenanceObjects>> {
        Some(self)
    }

    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.inner.put_data(key, bytes).await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        digest: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        self.inner.verify_data(key, length, digest).await
    }

    fn version_bytes(&self) -> usize {
        self.inner.version_bytes()
    }
}

impl MaintenanceObjects for GcMemory {
    fn check_delete_capability(&self) -> BoxFuture<'_, Result<(), ObjectError>> {
        Box::pin(async { Ok(()) })
    }

    fn probe(
        &self,
        object: ListedObject,
        _: Instant,
    ) -> BoxFuture<'_, Result<Presence, ObjectError>> {
        Box::pin(async move {
            let objects = self.inner.objects.lock().unwrap();
            match objects.get(&object.key) {
                None => Ok(Presence::Absent),
                Some(stored)
                    if stored.identity.version == object.version
                        && stored.identity.length == object.length =>
                {
                    Ok(Presence::Present)
                }
                _ => Err(ObjectError::Conflict("GC probe identity mismatch".into())),
            }
        })
    }

    fn list(
        &self,
        prefix: ObjectKey,
        after: Option<ObjectKey>,
        limit: usize,
    ) -> BoxFuture<'_, Result<ObjectPage, ObjectError>> {
        Box::pin(async move {
            let prefix_with_slash = format!("{}/", prefix.as_str());
            let mut objects: Vec<ListedObject> = self
                .inner
                .objects
                .lock()
                .unwrap()
                .values()
                .filter(|stored| {
                    let key = stored.identity.key.as_str();
                    key.starts_with(&prefix_with_slash)
                        && after.as_ref().is_none_or(|cursor| cursor.as_str() < key)
                })
                .map(|stored| ListedObject {
                    key: stored.identity.key.clone(),
                    version: stored.identity.version.clone(),
                    length: stored.identity.length,
                })
                .collect();
            objects.sort_by(|left, right| left.key.as_str().cmp(right.key.as_str()));
            objects.truncate(limit);
            let next_after = (objects.len() == limit).then(|| objects.last().unwrap().key.clone());
            Ok(ObjectPage {
                objects,
                after: next_after,
            })
        })
    }

    fn delete(
        self: Arc<Self>,
        object: ListedObject,
        deadline: Instant,
    ) -> BoxFuture<'static, Result<(), ObjectError>> {
        Box::pin(async move {
            if self.probe(object.clone(), deadline).await? == Presence::Present {
                self.inner.objects.lock().unwrap().remove(&object.key);
                self.deleted.lock().unwrap().push(object.key);
            }
            Ok(())
        })
    }
}

/// Persisted-graph marker for `WriteTable::collect_garbage`. The database-owned
/// GC driver maintains the persisted graph directly.
struct CachedGraph;

impl GraphSource for CachedGraph {
    fn children(&self, _: GraphRequest) -> BoxFuture<'_, Result<Vec<ObjectIdentity>, EngineError>> {
        Box::pin(async { panic!("database GC owner must use its persisted graph") })
    }
}

fn telemetry_batch(rows: Vec<(String, String, i64, String, Option<Value>)>) -> Op {
    let borrowed: Vec<(&str, &str, i64, &str, Option<Value>)> = rows
        .iter()
        .map(|(tenant, device, ts, site, value)| {
            (
                tenant.as_str(),
                device.as_str(),
                *ts,
                site.as_str(),
                value.clone(),
            )
        })
        .collect();
    stages::telemetry(&borrowed)
}

async fn apply_write(table: &WriteTable, op: &Op, model: &mut Model) -> GoldenResult<u64> {
    let receipt = op.submit(table)?.wait().await?;
    let expected_affected = model.apply(Table::Telemetry, receipt.original.csn, op);
    assert_eq!(receipt.original.affected_rows, expected_affected);
    Ok(receipt.original.csn)
}

async fn await_coverage_and_idle(table: &WriteTable) -> GoldenResult<()> {
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let view = table.read_view()?;
            let covered = view
                .directories()
                .and_then(|dirs| dirs.files.as_ref())
                .map(|files| !files.has_uncovered_files().unwrap_or(true))
                .unwrap_or(true);
            drop(view);
            if covered && table.checkpoint_sample().phase == CheckpointPhase::Idle {
                return Ok::<_, EngineError>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| "timed out waiting for compaction coverage and idle checkpoint phase")??;
    Ok(())
}

async fn run_compaction_round(table: &WriteTable) -> GoldenResult<bool> {
    table.set_compaction_enabled(true)?;
    let result = table.request_compaction()?.wait().await;
    let compacted = match result {
        Ok(ready) => {
            if ready.publication.is_some() {
                table.publish_checkpoint()?.wait().await?;
            }
            ready.compaction.is_some()
        }
        Err(EngineError::CompactionNoBenefit) => false,
        Err(error) => {
            let _ = table.set_compaction_enabled(false);
            return Err(error.into());
        }
    };
    table.set_compaction_enabled(false)?;
    table.discard_local_checkpoint().await?;
    await_coverage_and_idle(table).await?;
    Ok(compacted)
}

async fn drain_gc(
    store: &Arc<GcMemory>,
    table: &WriteTable,
    max_turns: usize,
) -> GoldenResult<usize> {
    let mut total_deleted = 0;
    let mut quiet_turns = 0;
    for _ in 0..max_turns {
        let report = table
            .collect_garbage(store.clone(), Arc::new(CachedGraph))
            .await?;
        total_deleted += report.deleted;
        if report.deleted == 0 {
            quiet_turns += 1;
            if quiet_turns >= 2 {
                break;
            }
        } else {
            quiet_turns = 0;
        }
    }
    Ok(total_deleted)
}

async fn await_readers_drained(db: &Database<GcMemory>, table: &WriteTable) -> GoldenResult<()> {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let queries_empty = db.queries()?.is_empty();
            let retained_view = table.maintenance_sample().retained_view_bytes;
            let retained_q = table.golden_retained_bytes();
            if queries_empty && retained_view == 0 && retained_q == 0 {
                return Ok::<_, EngineError>(());
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .map_err(|_| "timed out waiting for slow reader leases and retained bytes to drain")??;
    Ok(())
}

// Multi-thread runtime is needed to overlap the read runtime's streaming query
// task with write, checkpoint, compaction, and database-owned GC tasks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn slow_streaming_query_preserves_snapshot_across_checkpoints_compaction_and_gc()
-> GoldenResult<()> {
    for profile in ["base", "shredded"] {
        let dir = tempfile::tempdir()?;
        let mut cfg = config(&dir, profile);
        cfg.checkpoint.rows_per_file = 8;
        cfg.checkpoint.interval = Duration::ZERO;
        cfg.compaction.enabled = false;
        cfg.compaction.deleted_percent = 1;
        cfg.compaction.merge_base = 2;
        cfg.compaction.fan_in = 2;
        cfg.compaction.quiet_fan_in = 2;
        cfg.compaction.interval = Duration::from_secs(3600);
        cfg.gc.enabled = true;
        cfg.gc.interval = Duration::from_secs(3600);
        cfg.gc.sweep_interval = Duration::from_millis(1);
        cfg.gc.list_page = 128;
        cfg.gc.delete_concurrency = 32;
        cfg.write.maintenance_bytes += cfg.gc.scan_bytes * 2 + cfg.compaction.memory_bytes;

        let store = Arc::new(GcMemory::default());
        let db = Database::initialize(store.clone(), cfg, "golden-slow-gc".into()).await?;
        let table = create(&db, Table::Telemetry).await?;
        let mut model = Model::default();

        // Populate 5 separate checkpointed base files (40 rows) so a 1-thread
        // streaming scan (RESULT_QUEUE = 2) leaves later base files unread
        // while the cursor pauses after batch 1.
        for file_idx in 0..5_i64 {
            let rows = (0..8_i64)
                .map(|offset| {
                    let ts = file_idx * 10 + offset;
                    (
                        format!("t{}", file_idx % 2),
                        format!("d{file_idx}"),
                        ts,
                        format!("site-init-{file_idx}"),
                        Some(json!({
                            "status": "init",
                            "file": file_idx,
                            "temp": ts,
                        })),
                    )
                })
                .collect();
            apply_write(&table, &telemetry_batch(rows), &mut model).await?;
            checkpoint(&table).await?;
        }
        assert!(
            table.maintenance_sample().base_files >= 5,
            "profile={profile} expected >= 5 base files before slow query"
        );

        // Add one indexed tail batch without checkpointing so the slow query
        // pins both remote base objects and live in-memory tail/Q leases.
        let tail_rows = (0..8_i64)
            .map(|offset| {
                let ts = 1_000 + offset;
                (
                    "t0".to_owned(),
                    "d-tail".to_owned(),
                    ts,
                    "site-tail".to_owned(),
                    Some(json!({"status": "tail", "temp": ts})),
                )
            })
            .collect();
        let tail_rev = apply_write(&table, &telemetry_batch(tail_rows), &mut model).await?;
        table
            .await_indexed(CommitPoint {
                history: table.identity().clone(),
                csn: tail_rev,
            })
            .await?;

        let pinned_rev = table.watermarks()?.indexed().csn;
        assert_eq!(pinned_rev, tail_rev);
        let schema = oracle::schema(&table, Table::Telemetry).await?;

        // Capture the exact remote object keys pinned by the old snapshot, then
        // drop the probe view before starting the slow cursor.
        let (old_manifest_key, old_data_keys) = {
            let probe = table.read_view()?;
            let manifest_key = probe
                .base_manifest()
                .expect("pinned base manifest")
                .key
                .clone();
            let files = probe
                .directories()
                .expect("pinned directories")
                .files
                .as_ref()
                .expect("pinned file snapshot")
                .files()?;
            let mut data_keys = HashSet::new();
            for file in files {
                data_keys.insert(ObjectKey::new(file.data().data().key())?);
            }
            assert!(
                data_keys.len() >= 5,
                "profile={profile} expected >= 5 pinned base data files, got {}",
                data_keys.len()
            );
            (manifest_key, data_keys)
        };

        // Start a stateless single-partition streaming scan so batches emit file
        // by file through RESULT_QUEUE without buffering all rows in SortExec.
        let stream_sql =
            "SELECT tenant, device, ts, site, variant_to_json(value) AS v FROM telemetry";
        let mut slow_req = QueryRequest::new(stream_sql);
        slow_req.visibility = Visibility::Indexed;
        slow_req.threads = Some(NonZeroUsize::new(1).unwrap());
        // Checkpoint uploads warm the cache. Start cold so the cursor must
        // fetch the pinned objects even when retirement skips dead files.
        crate::write::publication_tests::clear_read_cache(&table).await;
        let mut cursor = table.query(slow_req.clone()).await?;

        let first_batch = cursor
            .next()
            .await?
            .expect("slow streaming query must yield a first batch");
        assert!(
            first_batch.num_rows() > 0 && first_batch.num_rows() < 48,
            "profile={profile} expected partial first batch, got {} rows",
            first_batch.num_rows()
        );
        let mut slow_output = oracle::Output::default();
        slow_output.append(&first_batch);
        let mut batches_read = 1usize;

        assert_eq!(db.queries()?.len(), 1);
        let read_before_maintenance = store.range_read_keys();
        let unread_before_maintenance: HashSet<ObjectKey> = old_data_keys
            .difference(&read_before_maintenance)
            .cloned()
            .collect();
        assert!(
            !unread_before_maintenance.is_empty(),
            "profile={profile} slow query must leave later old base files unread before compaction/GC"
        );

        // Drive 3 rounds of continuous writes (Put, Update, Delete touching all
        // 5 old base files plus new keys), checkpoint, compaction, and GC while
        // the slow query holds its snapshot pin.
        let mut checkpoint_advances = 0usize;
        let mut compaction_rounds = 0usize;
        let mut deleted_during_slow_query = 0usize;
        let round_targets: [&[i64]; 3] = [&[0, 1], &[2, 3], &[4]];

        for (round_idx, &targets) in round_targets.iter().enumerate() {
            let round = round_idx as i64;
            let before_cp = table.watermarks()?.checkpointed().csn;

            // Overwrite keys in the first target file of this round and insert
            // fresh keys so every round retires old base files and creates new ones.
            let primary_target = targets[0];
            let overwrite_rows = (0..8_i64)
                .map(|offset| {
                    let ts = primary_target * 10 + offset;
                    (
                        format!("t{}", primary_target % 2),
                        format!("d{primary_target}"),
                        ts,
                        format!("site-overwrite-r{round}"),
                        Some(json!({"status": "overwritten", "round": round, "temp": ts + 500})),
                    )
                })
                .chain((0..8_i64).map(|offset| {
                    let ts = 10_000 + round * 100 + offset;
                    (
                        format!("t{}", offset % 2),
                        format!("d-new-r{round}"),
                        ts,
                        format!("site-new-r{round}"),
                        Some(json!({"status": "new", "round": round, "temp": ts})),
                    )
                }))
                .collect();
            apply_write(&table, &telemetry_batch(overwrite_rows), &mut model).await?;

            // Partially update and delete keys across the remaining target files
            // of this round so every initial base file accumulates deletions.
            let mut update_rows = Vec::new();
            let mut delete_rows = Vec::new();
            for &file_idx in &targets[1..] {
                for offset in 0..4_i64 {
                    let ts = file_idx * 10 + offset;
                    update_rows.push((
                        format!("t{}", file_idx % 2),
                        format!("d{file_idx}"),
                        ts,
                        format!("site-updated-r{round}"),
                        None,
                    ));
                }
                for offset in 4..8_i64 {
                    let ts = file_idx * 10 + offset;
                    delete_rows.push((
                        format!("t{}", file_idx % 2),
                        format!("d{file_idx}"),
                        ts,
                        String::new(),
                        None,
                    ));
                }
            }
            delete_rows.push((
                "t0".to_owned(),
                "d-tail".to_owned(),
                1_000 + round,
                String::new(),
                None,
            ));
            if !update_rows.is_empty() {
                let update_op = telemetry_batch(update_rows)
                    .project(Kind::Update, &["tenant", "device", "ts", "site"]);
                apply_write(&table, &update_op, &mut model).await?;
            }
            let delete_op =
                telemetry_batch(delete_rows).project(Kind::Delete, Table::Telemetry.keys());
            apply_write(&table, &delete_op, &mut model).await?;

            checkpoint(&table).await?;
            let after_cp = table.watermarks()?.checkpointed().csn;
            assert!(
                after_cp > before_cp,
                "profile={profile} round={round} checkpoint must advance"
            );
            checkpoint_advances += 1;

            // Each purge retires one file. Allow one job per file at this
            // cut, stopping on empty completion. Count productive rounds once.
            let mut compacted = false;
            for _ in 0..table.maintenance_sample().base_files {
                if !run_compaction_round(&table).await? {
                    break;
                }
                compacted = true;
            }
            compaction_rounds += usize::from(compacted);

            deleted_during_slow_query += drain_gc(&store, &table, 4).await?;

            // Every object belonging to the slow query's pinned snapshot must
            // remain present in object storage while the cursor is active.
            assert!(
                store.contains(&old_manifest_key),
                "profile={profile} round={round} pinned manifest deleted while slow query active"
            );
            for key in &old_data_keys {
                assert!(
                    store.contains(key),
                    "profile={profile} round={round} pinned base data {key:?} deleted while slow query active"
                );
            }
            assert!(
                table.maintenance_sample().retained_view_bytes > 0,
                "profile={profile} round={round} slow query must retain pre-checkpoint view bytes"
            );
        }

        // Confirm all 5 initial base files have been retired from the live head.
        let live_data_keys: HashSet<ObjectKey> = {
            let current = table.read_view()?;
            current
                .directories()
                .expect("live directories")
                .files
                .as_ref()
                .expect("live file snapshot")
                .files()?
                .into_iter()
                .map(|file| ObjectKey::new(file.data().data().key()))
                .collect::<Result<_, _>>()?
        };
        assert!(
            live_data_keys.is_disjoint(&old_data_keys),
            "profile={profile} expected all 5 old base files to be retired from the live head"
        );

        assert_eq!(checkpoint_advances, 3);
        assert!(
            compaction_rounds >= 2,
            "profile={profile} expected >= 2 compaction rounds during slow query, got {compaction_rounds}"
        );
        assert!(
            deleted_during_slow_query > 0,
            "profile={profile} GC must physically delete unpinned retired objects while slow query runs"
        );

        // Verify a concurrent fresh reader sees the latest mutated state while
        // the slow reader is still pinned to the old snapshot.
        let latest_rev = table.watermarks()?.committed().csn;
        let ordered_sql = "SELECT tenant, device, ts, site, variant_to_json(value) AS v FROM telemetry ORDER BY tenant, device, ts";
        let (latest_actual, latest_error) =
            oracle::actual(&table, QueryRequest::new(ordered_sql)).await;
        assert!(
            latest_error.is_none(),
            "profile={profile} fresh query failed: {latest_error:?}"
        );
        let latest_ctx = oracle::context(Table::Telemetry, schema.clone(), &model.at(latest_rev))?;
        assert_eq!(
            latest_actual,
            oracle::expected(&latest_ctx, &QueryRequest::new(ordered_sql)).await?
        );

        // Resume the slow streaming query batch by batch and verify it finishes
        // with zero missing-object errors and matches the exact pinned snapshot.
        while let Some(batch) = cursor.next().await? {
            if batch.num_rows() > 0 {
                slow_output.append(&batch);
                batches_read += 1;
            }
        }
        assert!(
            batches_read >= 3,
            "profile={profile} expected multi-batch stream, got {batches_read} batches"
        );

        let read_after_finish = store.range_read_keys();
        for key in &unread_before_maintenance {
            assert!(
                read_after_finish.contains(key),
                "profile={profile} previously unread old base file {key:?} should be read after compaction/GC"
            );
        }

        // Compare the slow query's collected rows (sorted deterministically)
        // against the oracle snapshot at `pinned_rev`.
        slow_output.rows.sort();
        let pinned_ctx = oracle::context(Table::Telemetry, schema, &model.at(pinned_rev))?;
        let mut pinned_expected =
            oracle::expected(&pinned_ctx, &QueryRequest::new(stream_sql)).await?;
        pinned_expected.rows.sort();
        assert_eq!(
            slow_output, pinned_expected,
            "profile={profile} slow query snapshot diverged from pinned_rev={pinned_rev}"
        );
        assert_eq!(
            table.read_sample().query_errors,
            QueryErrorCounts::default()
        );

        // Release the finished cursor and confirm all reader leases, retained
        // memory, and retired old snapshot objects are reclaimed. Dropping the
        // cursor notifies the database-owned GC driver, so reclamation may run
        // either on that notification or on the explicit drain turns below.
        let deleted_before_release = store.deleted_keys().len();
        drop(cursor);
        await_readers_drained(&db, &table).await?;

        for _ in 0..12 {
            let _ = table
                .collect_garbage(store.clone(), Arc::new(CachedGraph))
                .await?;
            if !store.contains(&old_manifest_key)
                && old_data_keys.iter().all(|key| !store.contains(key))
            {
                break;
            }
        }
        let deleted_set = store.deleted_keys();
        assert!(
            deleted_set.len() > deleted_before_release,
            "profile={profile} GC must reclaim pinned snapshot objects after slow query ends"
        );
        assert!(
            !store.contains(&old_manifest_key) && deleted_set.contains(&old_manifest_key),
            "profile={profile} old pinned manifest was not reclaimed after slow query ended"
        );
        for key in &old_data_keys {
            assert!(
                !store.contains(key) && deleted_set.contains(key),
                "profile={profile} old pinned base data {key:?} was not reclaimed after slow query ended"
            );
        }

        assert!(db.close().await?.unresolved_operation.is_none());
    }
    Ok(())
}
