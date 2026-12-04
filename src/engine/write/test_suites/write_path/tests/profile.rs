use std::sync::atomic::AtomicBool;

use arrow_array::StructArray;

use super::*;
use crate::api::{Put, QueryableTracker};
use crate::wal::{OperationResult, OperationStatus, PutPayload};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release Put-to-I performance profile"]
async fn profile_put_to_i() {
    if cfg!(debug_assertions) {
        panic!("run with --release");
    }
    fn workload(rows: usize, duplicates: bool, wide: bool) -> Put {
        let ids = (0..rows)
            .map(|i| if duplicates { 1 } else { i as i64 })
            .collect();
        let mut b = batch(ids).records;
        if wide {
            let children = (0..8)
                .map(|i| Field::new(format!("f{i}"), DataType::Utf8, false))
                .collect::<Vec<_>>();
            let arrays = (0..8)
                .map(|i| {
                    Arc::new(StringArray::from(vec![
                        format!("{i}-{}", "x".repeat(62));
                        rows
                    ])) as arrow_array::ArrayRef
                })
                .collect();
            let values = StructArray::new(children.clone().into(), arrays, None);
            b = RecordBatch::try_new(
                Arc::new(Schema::new(vec![
                    Field::new("id", DataType::Int64, false),
                    Field::new("value", DataType::Struct(children.into()), false),
                ])),
                vec![b.column(0).clone(), Arc::new(values)],
            )
            .unwrap();
        }
        Put {
            records: b,
            timeout: None,
        }
    }
    fn report(name: &str, times: &[(Duration, WriteSample)], seconds: f64) {
        let values: Vec<(&str, Vec<f64>)> = vec![
            (
                "total",
                times.iter().map(|(t, _)| t.as_secs_f64() * 1e6).collect(),
            ),
            (
                "preparation_queue",
                times
                    .iter()
                    .map(|(_, s)| s.preparation_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "validation_conversion_digest",
                times
                    .iter()
                    .map(|(_, s)| s.validation_digest.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "ipc_and_size",
                times
                    .iter()
                    .map(|(_, s)| s.ipc.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "finalize_queue",
                times
                    .iter()
                    .map(|(_, s)| s.finalize_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "finalize_and_staging",
                times
                    .iter()
                    .map(|(_, s)| s.finalization.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "intentional_collection",
                times
                    .iter()
                    .map(|(_, s)| s.batch_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "prepared_wait",
                times
                    .iter()
                    .map(|(_, s)| s.group_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "dispatch",
                times
                    .iter()
                    .map(|(_, s)| s.wal.dispatch_queue.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "lease",
                times
                    .iter()
                    .map(|(_, s)| s.wal.lease_wait.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "framing",
                times
                    .iter()
                    .map(|(_, s)| s.wal.framing.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "sync",
                times
                    .iter()
                    .map(|(_, s)| s.wal.sync.as_secs_f64() * 1e6)
                    .collect(),
            ),
            (
                "ingestion_lock",
                times
                    .iter()
                    .map(|(_, s)| s.ingestion.as_secs_f64() * 1e6)
                    .collect(),
            ),
        ];
        for (phase, mut values) in values {
            values.sort_by(f64::total_cmp);
            let n = values.len();
            eprintln!(
                "put_sample,{name},{phase},{n},{:.3},{:.3},{:.3}",
                values[n / 2],
                values[(n as f64 * 0.95).ceil() as usize - 1],
                values[(n as f64 * 0.99).ceil() as usize - 1]
            );
        }
        let rows: u64 = times.iter().map(|(_, s)| s.rows).sum();
        let bytes: u64 = times.iter().map(|(_, s)| s.encoded_bytes).sum();
        let syncs: u64 = times.iter().map(|(_, s)| s.wal.sync_calls).sum();
        let written: u64 = times.iter().map(|(_, s)| s.wal.written_bytes).sum();
        eprintln!(
            "put_window,{name},requests={},rows={rows},encoded={bytes},written={written},syncs={syncs},seconds={seconds:.6},requests_per_second={:.1}",
            times.len(),
            times.len() as f64 / seconds
        );
    }
    eprintln!(
        "put_profile,release=true,warmup=8,samples=64,cpu_prepare=2,cpu_finalize=2,physical=1,rows_small=8,rows_large=2048,wide_fields=8,value_bytes=64"
    );
    for (name, rows, duplicate, wide) in [
        ("tiny", 8, false, false),
        ("wide_unique", 2048, false, true),
        ("wide_repeated", 2048, true, true),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let mut c = config(&dir);
        c.dynamic.max_input_bytes = 8 << 20;
        c.dynamic.max_output_bytes = 8 << 20;
        let (_store, service, tables) = fixture(&c, &["one"]).await;
        let t = &tables[0];
        let raw = workload(rows, duplicate, wide).records;
        let input_bytes = raw.get_array_memory_size();
        allocation::start();
        let (converted, mutations, digest) =
            input::prepare(&t.inner.definition, raw, &c.dynamic).unwrap();
        let prep = allocation::stop();
        allocation::start();
        let payload = PutPayload::new(
            t.identity().clone(),
            1,
            "00000000000000000000000000000000".into(),
            digest,
            mutations,
            converted,
            &c.wal,
        )
        .unwrap();
        let ipc = allocation::stop();
        allocation::start();
        let encoded = payload
            .finalize(OperationResult {
                status: OperationStatus::Succeeded,
                revision: 1,
                affected_rows: rows as u64,
                observed_checkpoint: 0,
            })
            .unwrap();
        let finalization = allocation::stop();
        eprintln!(
            "put_allocations,{name},input_bytes={input_bytes},envelope_bytes={},prepare={prep:?},ipc={ipc:?},finalize={finalization:?}",
            encoded.len()
        );
        for _ in 0..8 {
            t.put(workload(rows, duplicate, wide)).await.unwrap();
        }
        let start = Instant::now();
        let mut times = Vec::new();
        for _ in 0..64 {
            let p = workload(rows, duplicate, wide);
            let now = Instant::now();
            t.put(p).await.unwrap();
            times.push((now.elapsed(), t.last_write_sample()));
        }
        report(name, &times, start.elapsed().as_secs_f64());
        assert_eq!(t.progress().unwrap().ingested().revision, 72);
        assert!(
            t.progress().unwrap().queryable().revision <= t.progress().unwrap().ingested().revision
        );
        close(&service, &tables).await;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.dynamic.max_input_bytes = 8 << 20;
    c.dynamic.max_output_bytes = 8 << 20;
    let (_store, service, tables) = fixture(&c, &["small", "large"]).await;
    let large = tables[1].clone();
    let done = Arc::new(AtomicBool::new(false));
    let finished = done.clone();
    let task = tokio::spawn(async move {
        let now = Instant::now();
        let mut times = Vec::new();
        for _ in 0..64 {
            let p = workload(2048, true, true);
            let start = Instant::now();
            large.put(p).await.unwrap();
            times.push((start.elapsed(), large.last_write_sample()));
        }
        finished.store(true, Ordering::Release);
        report("mixed_large", &times, now.elapsed().as_secs_f64());
    });
    let now = Instant::now();
    let mut times = Vec::new();
    while !done.load(Ordering::Acquire) || times.len() < 64 {
        let p = workload(8, false, false);
        let start = Instant::now();
        tables[0].put(p).await.unwrap();
        times.push((start.elapsed(), tables[0].last_write_sample()));
    }
    task.await.unwrap();
    report("mixed_small", &times, now.elapsed().as_secs_f64());
    close(&service, &tables).await;
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.wait_for_batch_on_idle = true;
    c.write.group_delay = Duration::from_millis(2);
    let (_store, service, tables) = fixture(&c, &["batch"]).await;
    let t = &tables[0];
    let tickets = (0..16)
        .map(|_| t.try_submit_put(workload(8, true, false)).unwrap())
        .collect::<Vec<_>>();
    for ticket in tickets {
        ticket.wait().await.unwrap();
    }
    let sample = t.last_write_sample();
    eprintln!(
        "put_group,last_requests={},rows={},bytes={},syncs={},prepared_wait_us={:.3},collection_us={:.3}",
        sample.requests,
        sample.rows,
        sample.encoded_bytes,
        sample.wal.sync_calls,
        sample.group_wait.as_secs_f64() * 1e6,
        sample.batch_wait.as_secs_f64() * 1e6
    );
    close(&service, &tables).await;
}
