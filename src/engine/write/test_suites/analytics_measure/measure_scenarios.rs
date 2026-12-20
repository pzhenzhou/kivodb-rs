//! Measurement scenarios of the real-path harness: the workload matrix,
//! foreground timing, a pinned reader and Unknown resolution.
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;

use super::super::super::analytics_tests;
use super::super::super::publication_tests::Memory;
use super::super::{batch, proxy, s3_store};
use super::{
    Counting, FLUSHES, Harness, ID_SPACE, JOBS_PER_FLUSH, Jobs, LiveFiles, Phase, Queries,
    ROWS_PER_FILE, S3_FLUSHES, TIMING_SAMPLES, UNKNOWN_SAMPLES, measurement_config, print,
    selected, workload,
};
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::checkpoint::compaction::{Readers, sim};
use crate::domain::error::EngineError;
use crate::object_store::S3Store;
use crate::storage::analytics::file_write::DataObjects;

async fn controlled_harness(
    enabled: bool,
    latency: Duration,
) -> (tempfile::TempDir, Harness<Memory>, usize) {
    let directory = tempfile::tempdir().unwrap();
    let config = measurement_config(&directory, enabled);
    let (_service, table, _) = analytics_tests::fixture(&config).await;
    let objects = Counting::new(Arc::new(Memory::default()), latency);
    let target_rows = config.compaction.target_rows;
    let harness = Harness::bind(table, objects, &config).await;
    (directory, harness, target_rows)
}

async fn s3_harness(endpoint: &str, enabled: bool) -> (tempfile::TempDir, Harness<S3Store>, usize) {
    let directory = tempfile::tempdir().unwrap();
    let mut config = measurement_config(&directory, enabled);
    config.s3.bucket = "kivodb-rs-tests".into();
    config.s3.endpoint = endpoint.into();
    config.s3.prefix = format!("cp-d-measure/{}/", uuid::Uuid::new_v4());
    config.s3.force_path_style = true;
    config.s3.region = "us-east-1".into();
    let (_service, table, _) = analytics_tests::fixture(&config).await;
    let objects = Counting::new(s3_store(&config), Duration::ZERO);
    let target_rows = config.compaction.target_rows;
    let harness = Harness::bind(table, objects, &config).await;
    (directory, harness, target_rows)
}

async fn bind_compaction<S: DataObjects + 'static>(harness: &Harness<S>) {
    harness.objects.set_phase(Phase::Setup);
    harness
        .table
        .bind_analytics_compaction(Readers {
            files: Arc::new(LiveFiles {
                reader: harness.reader.clone(),
            }),
            rows: harness.reader.clone(),
        })
        .await
        .unwrap();
}

fn milliseconds(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1e3
}

/// Prints every sample, then the median, minimum and maximum.
fn print_samples(case: &str, arm: &str, metric: &str, samples: &mut [f64]) {
    for (index, value) in samples.iter().enumerate() {
        print(
            case,
            arm,
            "upsert",
            &format!("sample{index}"),
            metric,
            *value,
        );
    }
    samples.sort_unstable_by(f64::total_cmp);
    print(
        case,
        arm,
        "upsert",
        "timing",
        &format!("{metric}_median"),
        samples[samples.len() / 2],
    );
    print(
        case,
        arm,
        "upsert",
        "timing",
        &format!("{metric}_min"),
        samples[0],
    );
    print(
        case,
        arm,
        "upsert",
        "timing",
        &format!("{metric}_max"),
        samples[samples.len() - 1],
    );
}

/// Foreground effect of a compaction publication. Each policy sample flushes
/// upsert batches until a check builds a job (at most `MAX_SETUP_FLUSHES`),
/// then starts its publication and immediately submits a Put and a flush. The
/// off arm flushes two batches per sample and runs the same Put and flush
/// without a publication.
async fn foreground<S: DataObjects + 'static>(case: &str, harness: &Harness<S>, arm: &str) {
    const MAX_SETUP_FLUSHES: usize = 8;
    let enabled = arm == "policy";
    let batches = sim::put_workloads(MAX_SETUP_FLUSHES * TIMING_SAMPLES, ROWS_PER_FILE, ID_SPACE)
        .into_iter()
        .find(|(name, _)| *name == "upsert")
        .expect("upsert workload")
        .1;
    let mut batches = batches.into_iter();
    let mut indexed_csn = Vec::new();
    let mut flush_wait = Vec::new();
    let mut publication = Vec::new();
    let mut commit_window = Vec::new();
    let mut setup_flushes = 0;
    for sample in 0..TIMING_SAMPLES {
        let mut started = None;
        for attempt in 0..MAX_SETUP_FLUSHES {
            harness.flush(&batches.next().unwrap()).await;
            setup_flushes += 1;
            if !enabled {
                if attempt == 1 {
                    break;
                }
                continue;
            }
            if sample == 0 && attempt == 0 {
                bind_compaction(harness).await;
            }
            harness.objects.set_phase(Phase::Compaction);
            // Enabled until this sample's publication completes.
            harness.table.set_compaction_enabled(true).unwrap();
            match harness.table.request_compaction().unwrap().wait().await {
                Ok(ready) if ready.compaction.is_some() => {
                    started = Some((Instant::now(), harness.table.publish_checkpoint().unwrap()));
                    break;
                }
                Ok(_) => harness.table.set_compaction_enabled(false).unwrap(),
                Err(error) => panic!("{case}: sample {sample}: compaction failed: {error}"),
            }
        }
        assert!(
            !enabled || started.is_some(),
            "{case}: sample {sample} built no job in {MAX_SETUP_FLUSHES} flushes"
        );
        let values = (0..64).map(|row| (ID_SPACE + row) as i64 * 8 + 1).collect();
        let put = Instant::now();
        let result = harness.table.put(batch(values)).await.unwrap();
        harness
            .table
            .await_indexed(result.commit_point())
            .await
            .unwrap();
        indexed_csn.push(milliseconds(put.elapsed()));
        let flush = Instant::now();
        harness
            .table
            .request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        flush_wait.push(milliseconds(flush.elapsed()));
        if let Some((start, observer)) = started {
            observer.wait().await.unwrap();
            harness.table.set_compaction_enabled(false).unwrap();
            publication.push(milliseconds(start.elapsed()));
            let sample = harness.table.maintenance_sample().compaction;
            commit_window.push(milliseconds(sample.commit_window));
        }
        harness
            .table
            .publish_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        harness.table.discard_local_checkpoint().await.unwrap();
    }
    print(
        case,
        arm,
        "upsert",
        "timing",
        "setup_flushes",
        f64::from(setup_flushes),
    );
    print_samples(case, arm, "put_to_queryable_ms", &mut indexed_csn);
    print_samples(case, arm, "flush_build_ms", &mut flush_wait);
    if enabled {
        print_samples(case, arm, "publication_ms", &mut publication);
        print_samples(case, arm, "commit_window_ms", &mut commit_window);
    }
}

/// A reader that holds one ReadView from the fifth flush to the end, against
/// the same workload without it.
async fn pinned_reader(batches: &[Vec<u64>]) {
    for arm in ["unpinned", "pinned"] {
        let (_directory, harness, target_rows) = controlled_harness(true, Duration::ZERO).await;
        let queries = Queries::new(batches);
        let mut jobs = Jobs::default();
        let mut pin = None;
        let mut flush_time = Duration::ZERO;
        for (step, keys) in batches.iter().enumerate() {
            flush_time += harness.flush(keys).await;
            if step == 0 {
                bind_compaction(&harness).await;
            }
            if step == 4 && arm == "pinned" {
                pin = Some(harness.table.read_view().unwrap());
            }
            for _ in 0..JOBS_PER_FLUSH {
                if !harness.compact(&queries, &mut jobs).await {
                    break;
                }
            }
        }
        let (layout, _) = harness.layout(target_rows).await;
        for (metric, value) in layout.fields() {
            print("pinned", arm, "upsert", "final", metric, value);
        }
        print(
            "pinned",
            arm,
            "upsert",
            "write",
            "published_jobs",
            jobs.published as f64,
        );
        print(
            "pinned",
            arm,
            "upsert",
            "write",
            "rewritten_rows",
            jobs.rewritten_rows as f64,
        );
        print(
            "pinned",
            arm,
            "upsert",
            "write",
            "flush_seconds",
            flush_time.as_secs_f64(),
        );
        let view = harness.table.read_view().unwrap();
        print(
            "pinned",
            arm,
            "upsert",
            "write",
            "checkpoint_revision",
            view.checkpoint_csn() as f64,
        );
        if let Some(pin) = &pin {
            print(
                "pinned",
                arm,
                "upsert",
                "write",
                "pinned_checkpoint",
                pin.checkpoint_csn() as f64,
            );
        }
        drop(pin);
        harness.table.close().await.unwrap();
    }
}

/// The full workload matrix, foreground timing and a pinned reader, on the
/// controlled in-memory store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement; run with scripts/cp-d-measure.sh real"]
async fn compaction_measure_controlled() {
    let workloads = sim::put_workloads(FLUSHES, ROWS_PER_FILE, ID_SPACE);
    for (name, batches) in &workloads {
        if !selected("CP_MEASURE_SCENARIOS", "matrix") || !selected("CP_MEASURE_WORKLOADS", name) {
            continue;
        }
        for (arm, enabled) in [("off", false), ("policy", true)] {
            let (_directory, harness, target_rows) =
                controlled_harness(enabled, Duration::ZERO).await;
            workload(
                "controlled",
                arm,
                name,
                batches,
                &harness,
                target_rows,
                true,
            )
            .await;
            harness.table.close().await.unwrap();
        }
    }
    // A fixed 2 ms per request stands in for object-store latency.
    for arm in ["off", "policy"] {
        if !selected("CP_MEASURE_SCENARIOS", "timing") {
            break;
        }
        let (_directory, harness, _) =
            controlled_harness(arm == "policy", Duration::from_millis(2)).await;
        foreground("timing-controlled", &harness, arm).await;
        harness.table.close().await.unwrap();
    }
    let upsert = &workloads
        .iter()
        .find(|(name, _)| *name == "upsert")
        .unwrap()
        .1;
    if selected("CP_MEASURE_SCENARIOS", "pinned") {
        pinned_reader(upsert).await;
    }
}

/// The workload matrix, foreground timing and Unknown resolution on
/// SeaweedFS through the fault proxy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real S3 fixture"]
async fn compaction_measure_s3() {
    let upstream = std::env::var("KIVODB_E2E_S3_ADDR").unwrap();
    for (name, batches) in sim::put_workloads(S3_FLUSHES, ROWS_PER_FILE, ID_SPACE) {
        if !selected("CP_MEASURE_SCENARIOS", "matrix") || !selected("CP_MEASURE_WORKLOADS", name) {
            continue;
        }
        for (arm, enabled) in [("off", false), ("policy", true)] {
            let proxy = proxy::Proxy::start(upstream.clone());
            let (_directory, harness, target_rows) = s3_harness(&proxy.endpoint, enabled).await;
            workload("s3", arm, name, &batches, &harness, target_rows, false).await;
            print(
                "s3",
                arm,
                name,
                "http",
                "forwarded_requests",
                proxy.counts().2 as f64,
            );
            harness.table.close().await.unwrap();
        }
    }
    for arm in ["off", "policy"] {
        if !selected("CP_MEASURE_SCENARIOS", "timing") {
            break;
        }
        let proxy = proxy::Proxy::start(upstream.clone());
        let (_directory, harness, _) = s3_harness(&proxy.endpoint, arm == "policy").await;
        foreground("timing-s3", &harness, arm).await;
        harness.table.close().await.unwrap();
    }
    if selected("CP_MEASURE_SCENARIOS", "unknown") {
        unknown_resolution(&upstream).await;
    }
}

/// A compaction CURRENT write that commits but whose response is hidden.
/// The publication stays Unknown until the original identity is resolved.
async fn unknown_resolution(upstream: &str) {
    let batches = sim::put_workloads(4, ROWS_PER_FILE, ID_SPACE)
        .into_iter()
        .find(|(name, _)| *name == "upsert")
        .unwrap()
        .1;
    let mut waits = Vec::new();
    let mut resolutions = Vec::new();
    for _ in 0..UNKNOWN_SAMPLES {
        let proxy = proxy::Proxy::start(upstream.into());
        let (_directory, harness, _) = s3_harness(&proxy.endpoint, true).await;
        for (step, keys) in batches.iter().enumerate() {
            harness.flush(keys).await;
            if step == 0 {
                bind_compaction(&harness).await;
            }
        }
        harness.objects.set_phase(Phase::Compaction);
        harness.table.set_compaction_enabled(true).unwrap();
        let ready = harness
            .table
            .request_compaction()
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(ready.compaction.is_some(), "the overlap must build a job");
        proxy.arm_table(proxy::Fault::HideCommittedPut);
        let publication_id = match harness.table.publish_checkpoint().unwrap().wait().await {
            Err(EngineError::PublicationUnknown { publication_id, .. }) => publication_id,
            result => panic!("compaction publication must remain Unknown: {result:?}"),
        };
        proxy.arm_table(proxy::Fault::None);
        let resolve = Instant::now();
        harness
            .table
            .resume_publication(&publication_id)
            .unwrap()
            .wait()
            .await
            .unwrap();
        resolutions.push(milliseconds(resolve.elapsed()));
        harness.table.set_compaction_enabled(false).unwrap();
        let sample = harness.table.maintenance_sample().compaction;
        waits.push(milliseconds(sample.unknown_wait));
        harness.table.discard_local_checkpoint().await.unwrap();
        harness.table.close().await.unwrap();
    }
    print_samples("unknown-s3", "policy", "unknown_wait_ms", &mut waits);
    print_samples("unknown-s3", "policy", "resume_ms", &mut resolutions);
}
