//! Local write/visibility/drain controls. Not a system capacity benchmark.
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, Field};

use crate::api::{
    Delete, Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Update, Visibility, Writer,
};
use crate::catalog::{CreateOptions, TableSpec};
use crate::database::Database;
use crate::write::publication_tests::{Memory, configured};

fn batch(start: i64, kind: usize, width: usize, interleaved: bool, long: bool) -> RecordBatch {
    // An odd multiplier permutes i64 keys without collisions across batches.
    let ids: Vec<_> = (start..start + 100)
        .map(|key| {
            if interleaved {
                key.wrapping_mul(6_364_136_223_846_793_005)
            } else {
                key
            }
        })
        .collect();
    let primary: ArrayRef = if long {
        Arc::new(StringArray::from(
            ids.iter()
                .map(|id| format!("{id:020}{}", "k".repeat(512)))
                .collect::<Vec<_>>(),
        ))
    } else {
        Arc::new(Int64Array::from(ids))
    };
    let mut columns: Vec<(&str, ArrayRef)> = vec![("id", primary)];
    if kind != 3 {
        columns.push(("rank", Arc::new(Int64Array::from(vec![start; 100]))));
        if kind != 1 {
            columns.push((
                "value",
                Arc::new(StructArray::new(
                    vec![Arc::new(Field::new("text", DataType::Utf8, false))].into(),
                    vec![Arc::new(StringArray::from(vec!["x".repeat(width); 100]))],
                    None,
                )),
            ));
        }
    }
    RecordBatch::try_from_iter(columns).unwrap()
}
fn percentile(v: &[u64], p: usize) -> u64 {
    v[(v.len() * p).div_ceil(100).saturating_sub(1)]
}

async fn checkpoint(writer: &crate::write::WriteTable) -> bool {
    writer
        .await_queryable(writer.progress().unwrap().ingested())
        .await
        .unwrap();
    let ready = writer.request_checkpoint().unwrap().wait().await.unwrap();
    if ready.publication.is_none() {
        return false;
    }
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    writer.discard_local_checkpoint().await.unwrap();
    true
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "local release preparation comparison"]
async fn profile_preparation() {
    if cfg!(debug_assertions) {
        panic!("run this profile with --release");
    }
    let case = std::env::var("M0_CASE").unwrap_or_else(|_| "single-put".into());
    let operations: usize = std::env::var("M0_OPS")
        .ok()
        .map(|s| s.parse().unwrap())
        .unwrap_or(400);
    let long = case.contains("long-key");
    let pressure = case.contains("pressure");
    let dynamic = case.contains("dynamic");
    let hot = case.contains("hot");
    let interleaved = case.contains("interleaved");
    let mixed = case.contains("reads");
    let steady = case.contains("steady") || mixed;
    let concurrent = !case.starts_with("single");
    let width = if case.contains("wide") { 1024 } else { 64 };
    let dir = tempfile::Builder::new()
        .prefix("m0-")
        .tempdir_in("tmp/write-path-convergence")
        .unwrap();
    let mut config = configured(&dir);
    config.threads.total = 7;
    config.threads.read_ratio = 0.5;
    config.write.prepare_workers = 2;
    config.write.commit_workers = 1;
    config.wal.sync_concurrency = 2;
    config.write.wait_for_batch_on_idle = false;
    config.dynamic.max_input_bytes = 8 << 20;
    config.dynamic.max_output_bytes = 8 << 20;
    if pressure {
        // Force the existing coarse-Q-bound fallback without changing its formula.
        config.write.index_workspace_bytes = 3 << 19;
    }
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects, config, "db".into())
        .await
        .unwrap();
    let mut spec = serde_json::json!({"name":"events","columns":{"id":{"type":"int64"},"rank":{"type":"int64"}},"keys":{"pk":["id"],"ordering":["rank"]},"primary_key":"pk","sort_key":"ordering","value":{"mode":"dynamic","nullable":true}});
    if long {
        spec["columns"]["id"]["type"] = serde_json::json!("utf8");
    }
    if !dynamic {
        spec["value"] =
            serde_json::json!({"mode":"nested","fields":{"text":{"type":"utf8"}},"nullable":true});
    }
    let spec: TableSpec = serde_json::from_value(spec).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let writer = db.writer(&id).unwrap();
    for i in 0..32 {
        writer
            .put(Put::new(batch(i * 100, 0, width, interleaved, long)))
            .await
            .unwrap();
    }
    checkpoint(&writer).await;
    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    if mixed {
        for visibility in [Visibility::RealTime, Visibility::Indexed] {
            let w = writer.clone();
            let stop = stop.clone();
            readers.push(tokio::spawn(async move {
                let mut times = Vec::new();
                while !stop.load(Ordering::Relaxed) {
                    let started = Instant::now();
                    let mut request = QueryRequest::new("SELECT count(*), sum(rank) FROM events");
                    request.visibility = visibility;
                    let mut cursor = w.query(request).await.unwrap();
                    while cursor.next().await.unwrap().is_some() {}
                    times.push(started.elapsed().as_micros() as u64);
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
                times
            }));
        }
    }
    let c_stop = stop.clone();
    let c_writer = writer.clone();
    let checkpoints = tokio::spawn(async move {
        let mut count = 0;
        if mixed {
            while !c_stop.load(Ordering::Relaxed) {
                count += u64::from(checkpoint(&c_writer).await);
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
        count
    });
    let before_groups = (
        writer.inner.hooks.group.mixed.load(Ordering::Relaxed),
        writer.inner.hooks.group.puts.load(Ordering::Relaxed),
        writer.inner.hooks.group.mutations.load(Ordering::Relaxed),
    );
    let before = writer.write_totals();
    let before_progress = writer.progress().unwrap();
    super::start();
    let started = Instant::now();
    let origin = tokio::time::Instant::now();
    let mut jobs = tokio::task::JoinSet::new();
    let slots = Arc::new(tokio::sync::Semaphore::new(if concurrent { 16 } else { 1 }));
    for i in 0..operations {
        if steady {
            tokio::time::sleep_until(origin + Duration::from_secs_f64(i as f64 / 120.0)).await;
        }
        let permit = slots.clone().acquire_owned().await.unwrap();
        let w = writer.clone();
        let kind = if case.starts_with("single-put") {
            0
        } else if case.starts_with("single-update") {
            1
        } else if case.starts_with("single-delete") {
            3
        } else {
            match (i * 37) % 100 {
                0..=84 => 0,
                85..=94 => 1,
                95..=97 => 2,
                _ => 3,
            }
        };
        // Keep mutation targets in preload; separate concurrent writers use distinct ranges.
        let key = if hot {
            0
        } else if kind == 0 {
            100_000 + i as i64 * 100
        } else {
            (i % 32) as i64 * 100
        };
        let records = batch(key, kind, width, interleaved, long);
        jobs.spawn(async move {
            let _permit = permit;
            let at = Instant::now();
            let result = match kind {
                1 => w.update(Update::new(records)).await,
                3 => w.delete(Delete::new(records)).await,
                _ => w.put(Put::new(records)).await,
            };
            let result = result.unwrap();
            (
                kind,
                at.elapsed().as_micros() as u64,
                result.original.affected_rows,
            )
        });
    }
    let mut latencies = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
    let mut affected = 0;
    while let Some(result) = jobs.join_next().await {
        let (k, t, n) = result.unwrap();
        latencies[k].push(t);
        affected += n;
    }
    let load_seconds = started.elapsed().as_secs_f64();
    let (put_cpu_ns, mutation_cpu_ns) = super::finish();
    let admission_fallbacks = super::FALLBACK.load(Ordering::Relaxed);
    if pressure && std::env::var("M2_CPU").as_deref() != Ok("0") {
        assert!(admission_fallbacks > 0);
    }
    stop.store(true, Ordering::Relaxed);
    let after = writer.write_totals();
    let progress = writer.progress().unwrap();
    for (k, times) in latencies.iter_mut().enumerate() {
        if times.is_empty() {
            continue;
        }
        times.sort_unstable();
        eprintln!(
            "M0_LAT {}",
            serde_json::json!({"case":case,"kind":k,"count":times.len(),"p50_us":percentile(times,50),"p99_us":percentile(times,99)})
        );
    }
    let mut reads = Vec::new();
    for reader in readers {
        reads.extend(reader.await.unwrap());
    }
    reads.sort_unstable();
    let checkpoints = checkpoints.await.unwrap();
    let drain = Instant::now();
    checkpoint(&writer).await;
    let drain_ms = drain.elapsed().as_secs_f64() * 1000.0;
    let final_progress = writer.progress().unwrap();
    assert_eq!(
        progress.ingested().revision - before_progress.ingested().revision,
        operations as u64
    );
    assert_eq!(final_progress.ingested(), final_progress.checkpoint());
    eprintln!(
        "M0_RUN {}",
        serde_json::json!({"mixed_groups":writer.inner.hooks.group.mixed.load(Ordering::Relaxed)-before_groups.0,"put_only_groups":writer.inner.hooks.group.puts.load(Ordering::Relaxed)-before_groups.1,"mutation_only_groups":writer.inner.hooks.group.mutations.load(Ordering::Relaxed)-before_groups.2,"admission_fallbacks":admission_fallbacks,"put_cpu_ns":put_cpu_ns,"mutation_cpu_ns":mutation_cpu_ns,"case":case,"operations":operations,"affected":affected,"seconds":load_seconds,"drain_ms":drain_ms,"reads":reads.len(),"read_p99_us":if reads.is_empty(){0}else{percentile(&reads,99)},"checkpoints":checkpoints,"i_q":progress.ingested().revision-progress.queryable().revision,"q_c":progress.queryable().revision-progress.checkpoint().revision,"put_requests":after.put_requests-before.put_requests,"put_groups":after.put_groups-before.put_groups,"mutation_requests":after.mutation_requests-before.mutation_requests,"mutation_lookup_us":after.mutation_lookup_us-before.mutation_lookup_us,"mutation_queue_us":after.mutation_queue_us-before.mutation_queue_us,"put_prepare_queue_us":after.put_prepare_queue_us-before.put_prepare_queue_us,"put_commit_queue_us":after.put_commit_queue_us-before.put_commit_queue_us,"mutation_base_files":after.mutation_base_files-before.mutation_base_files,"mutation_base_rows":after.mutation_base_rows-before.mutation_base_rows,"relookups":after.mutation_relookups-before.mutation_relookups,"mutation_us":after.mutation_prepare_us-before.mutation_prepare_us,"merge_us":after.mutation_merge_us-before.mutation_merge_us,"prepare_us":after.put_prepare_cpu_us-before.put_prepare_cpu_us,"commit_us":after.commit_decide_us-before.commit_decide_us,"wal_us":after.wal_append_us-before.wal_append_us,"sync_us":after.wal_sync_us-before.wal_sync_us,"sync_calls":after.wal_sync_calls-before.wal_sync_calls})
    );
    db.close().await.unwrap();
    assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
    assert_eq!(writer.backlog_sample().pending_bytes, 0);
}
