//! Component measurements, not an Engine throughput or capacity acceptance test.

use std::error::Error;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use arrow_array::{BinaryArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
pub use kivodb::common;
use kivodb::wal::*;

// This benchmark invokes only PreparedData::new. The private trusted-path
// carrier is uninhabited here; it cannot be used to skip input validation.
mod storage {
    pub(crate) enum ValidatedBatch {}

    impl ValidatedBatch {
        pub(crate) fn into_batch(self) -> arrow_array::RecordBatch {
            match self {}
        }
    }

    #[cfg(test)]
    pub(crate) mod batch_validation_probe {
        pub(crate) fn array() {}
    }
}
use sha2::{Digest, Sha256};

// Compile the production codec unchanged to measure its private phase boundary.
// Other codec entry points are unused by this standalone measurement binary.
#[allow(dead_code)]
#[path = "../../src/engine/wal/codec.rs"]
mod codec;

mod allocation;
#[global_allocator]
static ALLOCATOR: allocation::CountingAllocator = allocation::CountingAllocator;
#[allow(
    renamed_and_removed_lints,
    unused_parens,
    mismatched_lifetime_syntaxes,
    clippy::all
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/mod.rs"));
}
struct Entries;
impl raft_engine::MessageExt for Entries {
    type Entry = generated::entry::KivoWalEntry;

    fn index(entry: &Self::Entry) -> u64 {
        entry.index
    }
}
fn allocations(workload: Workload, phase: &str, c: allocation::Counts) {
    println!(
        "allocations,{},{phase},{},{},{},{}",
        workload.name, c.calls, c.bytes, c.reallocations, c.moved_bytes
    );
}

const WARMUP: usize = 8;
const SAMPLES: usize = 64;

type BenchError = Box<dyn Error + Send + Sync>;

#[derive(Clone, Copy)]
struct Workload {
    name: &'static str,
    rows: usize,
    key_bytes: usize,
}

const SMALL: Workload = Workload {
    name: "small",
    rows: 8,
    key_bytes: 8,
};
const LARGE: Workload = Workload {
    name: "large",
    rows: 4096,
    key_bytes: 128,
};

fn identity(workload: Workload) -> LogIdentity {
    LogIdentity {
        table_id: workload.name.into(),
        history_epoch: "profile-history".into(),
    }
}

fn record(workload: Workload) -> Result<DecidedRecord, BenchError> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::UInt64, false),
        Field::new("value", DataType::Binary, false),
    ]));
    let value = [b'x'; 64];
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(UInt64Array::from_iter_values(0..workload.rows as u64)),
            Arc::new(BinaryArray::from_iter_values(
                (0..workload.rows).map(|_| value),
            )),
        ],
    )?;
    let mutations = (0..workload.rows)
        .map(|row| {
            let mut key = vec![b'k'; workload.key_bytes];
            key[..8].copy_from_slice(&(row as u64).to_be_bytes());
            Mutation {
                primary_key: key,
                kind: MutationKind::Put,
                payload_row: Some(row as u64),
            }
        })
        .collect();
    Ok(DecidedRecord {
        revision: 1,
        schema_version: 1,
        body: RecordBody::Data {
            operation_id: "profile-1".into(),
            effect_digest: None,
            request_digest: [1; 32],
            result: OperationResult {
                status: OperationStatus::Succeeded,
                revision: 1,
                observed_checkpoint: 0,
                affected_rows: workload.rows as u64,
            },
            mutations,
            payload: Some(batch),
        },
    })
}

fn split(
    record: DecidedRecord,
    identity: LogIdentity,
) -> Result<(codec::DataInput, OperationResult), BenchError> {
    let RecordBody::Data {
        operation_id,
        request_digest,
        effect_digest,
        result,
        mutations,
        payload,
    } = record.body
    else {
        return Err("profile fixture must be Data".into());
    };
    Ok((
        codec::DataInput {
            identity,
            schema_version: record.schema_version,
            operation_id,
            effect_digest,
            request_digest,
            mutations,
            payload,
        },
        result,
    ))
}

fn report(workload: Workload, phase: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let micros = |index: usize| samples[index].as_secs_f64() * 1_000_000.0;
    let mean = samples.iter().map(Duration::as_secs_f64).sum::<f64>() / samples.len() as f64 * 1e6;
    println!(
        "sample,{},{phase},{},{mean:.3},{:.3},{:.3},{:.3}",
        workload.name,
        samples.len(),
        micros(samples.len() / 2),
        micros(samples.len() * 95 / 100),
        micros(samples.len() * 99 / 100)
    );
}

fn profile_codec(workload: Workload) -> Result<(), BenchError> {
    let config = common::config::WalConfig::default();
    let fixture = record(workload)?;
    let mut prepare = Vec::with_capacity(SAMPLES);
    let mut finalize = Vec::with_capacity(SAMPLES);
    for sample in 0..WARMUP + SAMPLES {
        // Fixture allocation and cloning are outside the phase measurements.
        let (input, decision) = split(fixture.clone(), identity(workload))?;
        allocation::start();
        let start = Instant::now();
        let prepared = codec::PreparedData::new(input, &config)?;
        let prepare_alloc = allocation::stop();
        allocation::start();
        let prepared_at = Instant::now();
        let encoded = prepared.finalize(decision)?;
        let done = Instant::now();
        let finalize_alloc = allocation::stop();
        if sample >= WARMUP {
            prepare.push(prepared_at - start);
            finalize.push(done - prepared_at);
        }
        if sample == WARMUP {
            let metadata = u32::from_le_bytes(encoded[16..20].try_into()?);
            let ipc = u32::from_le_bytes(encoded[20..24].try_into()?);
            println!(
                "bytes,{},{},{},64,{metadata},{ipc},{}",
                workload.name,
                workload.rows,
                workload.key_bytes,
                encoded.len()
            );
            println!("sha256,{},{:x}", workload.name, Sha256::digest(&encoded));
            allocations(workload, "prepare", prepare_alloc);
            allocations(workload, "finalize", finalize_alloc);
            let mut entry = generated::entry::KivoWalEntry::new();
            entry.index = 1;
            entry.record = encoded.clone();
            allocation::start();
            let start = Instant::now();
            let mut batch = raft_engine::LogBatch::default();
            batch.add_entries::<Entries>(1, &[entry])?;
            let elapsed = start.elapsed();
            let framing_alloc = allocation::stop();
            allocations(workload, "entry_framing", framing_alloc);
            println!(
                "framing,{},{:.3},{}",
                workload.name,
                elapsed.as_secs_f64() * 1e6,
                batch.approximate_size()
            );
            println!(
                "copies,{},{},{},{}",
                workload.name,
                ipc as u64,
                encoded.len(),
                ipc as u64 + encoded.len() as u64
            );
        }
        std::hint::black_box(encoded);
    }
    report(workload, "validate_ipc_prepare", &mut prepare);
    report(workload, "decision_json_envelope", &mut finalize);
    Ok(())
}

fn append_samples(
    store: &WalStore,
    workload: Workload,
    start_revision: u64,
    count: usize,
) -> Result<Vec<Duration>, BenchError> {
    let fixture = record(workload)?;
    let mut samples = Vec::with_capacity(count);
    for revision in start_revision..start_revision + count as u64 {
        let mut record = fixture.clone();
        record.revision = revision;
        if let RecordBody::Data {
            operation_id,
            result,
            ..
        } = &mut record.body
        {
            *operation_id = format!("profile-{revision}");
            result.revision = revision;
        }
        let group = AppendGroup {
            identity: identity(workload),
            records: vec![record],
        };
        let start = Instant::now();
        store.append_group(group)?;
        samples.push(start.elapsed());
    }
    Ok(samples)
}

fn profile_store() -> Result<(), BenchError> {
    let directory = tempfile::tempdir()?;
    println!("storage_path,{}", directory.path().display());
    let config = common::config::WalConfig {
        dir: directory.path().join("wal").to_string_lossy().into_owned(),
        ..common::config::WalConfig::default()
    };
    let store = Arc::new(WalStore::initialize(config, "profile-database".into())?);
    for workload in [SMALL, LARGE] {
        store.create_history(
            identity(workload),
            SchemaDefinition {
                format_version: 1,
                definition: serde_json::json!({"profile": workload.name}),
            },
        )?;
        append_samples(&store, workload, 1, WARMUP)?;
        let mut samples = append_samples(&store, workload, WARMUP as u64 + 1, SAMPLES)?;
        report(workload, "serial_append_including_sync", &mut samples);
    }

    // Two independent histories use separate backend leases.
    // There is no Engine dispatcher, group fill policy, or injected fsync delay.
    let barrier = Arc::new(Barrier::new(3));
    let mut threads = Vec::new();
    for workload in [SMALL, LARGE] {
        let store = store.clone();
        let barrier = barrier.clone();
        threads.push(std::thread::spawn(move || {
            barrier.wait();
            let samples = append_samples(&store, workload, (WARMUP + SAMPLES) as u64 + 1, SAMPLES)?;
            Ok::<_, BenchError>((workload, samples))
        }));
    }
    barrier.wait();
    for thread in threads {
        let (workload, mut samples) = thread
            .join()
            .map_err(|_| "profile append thread panicked")??;
        report(
            workload,
            "mixed_append_including_wait_and_sync",
            &mut samples,
        );
    }
    store.close()?;
    Ok(())
}

fn main() -> Result<(), BenchError> {
    if std::env::var_os("KIVO_WAL_MATRIX").is_some() {
        return profile_matrix();
    }
    println!("wal_prepare_profile,version=1,warmup={WARMUP},samples={SAMPLES},concurrency=1_or_2");
    println!(
        "profile,release={},os={},arch={}",
        !cfg!(debug_assertions),
        std::env::consts::OS,
        std::env::consts::ARCH
    );
    println!("kind,workload,phase,count,mean_us,p50_us,p95_us,p99_us");
    println!(
        "bytes_header,workload,rows,pk_bytes,value_bytes_per_row,json_bytes,ipc_bytes,envelope_bytes"
    );
    profile_codec(SMALL)?;
    profile_codec(LARGE)?;
    profile_store()?;
    profile_executor()
}

fn profile_executor() -> Result<(), BenchError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let directory = tempfile::tempdir()?;
        let config = common::config::WalConfig {
            dir: directory.path().join("wal").to_string_lossy().into_owned(),
            max_buffer_bytes: 256 << 20,
            ..Default::default()
        };
        let store = Arc::new(WalStore::initialize(config, "executor-profile".into())?);
        for workload in [SMALL, LARGE] {
            store.create_history(
                identity(workload),
                SchemaDefinition {
                    format_version: 1,
                    definition: serde_json::json!({"profile":workload.name}),
                },
            )?;
        }
        let executor = WalExecutor::new(store, &common::config::WriteConfig::default())?;
        for workload in [SMALL, LARGE] {
            executor_samples(executor.clone(), workload, 1, WARMUP, "warmup", None).await?;
            executor_samples(
                executor.clone(),
                workload,
                WARMUP as u64 + 1,
                SAMPLES,
                "serial",
                None,
            )
            .await?;
        }
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let small_executor = executor.clone();
        let small_stop = stop.clone();
        let small_barrier = barrier.clone();
        let small = tokio::spawn(async move {
            small_barrier.wait().await;
            executor_samples(
                small_executor,
                SMALL,
                (WARMUP + SAMPLES) as u64 + 1,
                SAMPLES,
                "mixed",
                Some(small_stop),
            )
            .await
        });
        let large = tokio::spawn(async move {
            barrier.wait().await;
            let result = executor_samples(
                executor.clone(),
                LARGE,
                (WARMUP + SAMPLES) as u64 + 1,
                SAMPLES,
                "mixed",
                None,
            )
            .await;
            stop.store(true, std::sync::atomic::Ordering::Release);
            (executor, result)
        });
        small.await??;
        let (executor, result) = large.await?;
        result?;
        executor
            .close()
            .await
            .map_err(|e| -> BenchError { Box::new(std::io::Error::other(e.to_string())) })?;
        Ok(())
    })
}
async fn executor_samples(
    executor: WalExecutor,
    workload: Workload,
    first: u64,
    count: usize,
    mode: &'static str,
    stop: Option<Arc<std::sync::atomic::AtomicBool>>,
) -> Result<(), BenchError> {
    let mut reports = Vec::with_capacity(count);
    let mut end_to_end = Vec::with_capacity(count);
    let fixture = record(workload)?;
    let window = Instant::now();
    let mut revision = first;
    while end_to_end.len() < count
        || stop
            .as_ref()
            .is_some_and(|s| !s.load(std::sync::atomic::Ordering::Acquire))
    {
        if end_to_end.len() >= 65536 || window.elapsed() > Duration::from_secs(10) {
            return Err("mixed measurement exceeded its bounded window".into());
        }
        let mut record = fixture.clone();
        record.revision = revision;
        if let RecordBody::Data {
            operation_id,
            result,
            ..
        } = &mut record.body
        {
            *operation_id = format!("profile-{revision}");
            result.revision = revision;
        }
        let start = Instant::now();
        let result = executor
            .submit(AppendGroup {
                identity: identity(workload),
                records: vec![record],
            })?
            .wait()
            .await?;
        end_to_end.push(start.elapsed());
        reports.push(result);
        revision += 1;
    }
    let count = reports.len();
    let elapsed = window.elapsed().as_secs_f64();
    if mode == "warmup" {
        return Ok(());
    }
    println!(
        "window,{},{mode},requests={count},seconds={elapsed:.6},requests_per_second={:.1}",
        workload.name,
        count as f64 / elapsed
    );
    report(workload, &format!("executor_{mode}_total"), &mut end_to_end);
    type Phase = (&'static str, fn(&AppendTimings) -> Duration);
    let phases: [Phase; 10] = [
        ("prepare_queue", |t| t.prepare_queue),
        ("prepare", |t| t.prepare),
        ("finalize_queue", |t| t.finalize_queue),
        ("finalize", |t| t.finalize),
        ("dispatch_queue", |t| t.dispatch_queue),
        ("lease", |t| t.lease_wait),
        ("framing", |t| t.framing),
        ("backend", |t| t.backend),
        ("file_write", |t| t.file_write),
        ("sync", |t| t.sync),
    ];
    for (name, phase) in phases {
        let mut samples = reports
            .iter()
            .map(|r| phase(&r.timings))
            .collect::<Vec<_>>();
        report(workload, &format!("executor_{mode}_{name}"), &mut samples);
    }
    let written: u64 = reports.iter().map(|r| r.timings.written_bytes).sum();
    let logical: u64 = reports.iter().map(|r| r.receipt.encoded_bytes).sum();
    let copies: u64 = reports.iter().map(|r| r.timings.entry_copy_bytes).sum();
    let syncs: u64 = reports.iter().map(|r| r.timings.sync_calls).sum();
    println!(
        "executor_bytes,{},{mode},groups={count},records_per_group=1,logical={logical},entry_copies={copies},written={written},syncs={syncs}",
        workload.name
    );
    Ok(())
}

/// Same layout at each concurrency level; one slot is the serial dispatch control.
fn profile_matrix() -> Result<(), BenchError> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        for tables in [1, 4, 16] {
            for slots in [1, 2, 4] {
                for mixed in [false, true] {
                    let directory = tempfile::tempdir()?;
                    let config = common::config::WalConfig {
                        dir: directory.path().join("wal").to_string_lossy().into_owned(),
                        sync_concurrency: slots + 1,
                        max_buffer_bytes: 2 << 30,
                        ..Default::default()
                    };
                    let store = Arc::new(WalStore::initialize(config, "matrix".into())?);
                    let identities: Vec<_> = (0..tables).map(|i| LogIdentity { table_id: format!("table-{i}"), history_epoch: "matrix".into() }).collect();
                    for id in &identities { store.create_history(id.clone(), SchemaDefinition { format_version: 1, definition: serde_json::json!({"profile":true}) })?; }
                    let executor = WalExecutor::new(store.clone(), &common::config::WriteConfig { wal_workers: slots, ..Default::default() })?;
                    let barrier = Arc::new(tokio::sync::Barrier::new(tables + 1));
                    let mut tasks = tokio::task::JoinSet::new();
                    for (index, id) in identities.iter().cloned().enumerate() {
                        let executor = executor.clone();
                        let barrier = barrier.clone();
                        tasks.spawn(async move {
                            let workload = if mixed && index % 4 == 0 { Workload { name: "medium", rows: 512, key_bytes: 128 } } else { SMALL };
                            let fixture = record(workload)?;
                            let mut timings = Vec::new();
                            for revision in 1..=36 {
                                if revision == 5 { barrier.wait().await; }
                                let mut record = fixture.clone(); record.revision = revision;
                                if let RecordBody::Data { operation_id, result, .. } = &mut record.body { *operation_id = format!("op-{revision}"); result.revision = revision; }
                                let start = Instant::now();
                                let receipt = executor.submit(AppendGroup { identity: id.clone(), records: vec![record] })?.wait().await?;
                                if revision > 4 { timings.push((start.elapsed(), receipt)); }
                            }
                            Ok::<_, BenchError>(timings)
                        });
                    }
                    barrier.wait().await;
                    let start = Instant::now();
                    let mut samples = Vec::new();
                    while let Some(result) = tasks.join_next().await { samples.extend(result??); }
                    let elapsed = start.elapsed().as_secs_f64();
                    samples.sort_unstable_by_key(|s| s.0);
                    let count = samples.len();
                    let p95 = samples[count * 95 / 100].0.as_secs_f64() * 1e6;
                    let dispatch = samples.iter().map(|s| s.1.timings.dispatch_queue.as_secs_f64()).sum::<f64>() * 1e6 / count as f64;
                    let sync = samples.iter().map(|s| s.1.timings.sync.as_secs_f64()).sum::<f64>() * 1e6 / count as f64;
                    let written: u64 = samples.iter().map(|s| s.1.timings.written_bytes).sum();
                    let logical: u64 = samples.iter().map(|s| s.1.receipt.encoded_bytes).sum();
                    let syncs: u64 = samples.iter().map(|s| s.1.timings.sync_calls).sum();
                    let observed: u64 = identities.iter().map(|id| store.observed_bytes(id).unwrap()).sum();
                    println!("matrix,tables={tables},slots={slots},mixed={mixed},groups={count},groups_s={:.1},p95_us={p95:.1},dispatch_mean_us={dispatch:.1},sync_mean_us={sync:.1},logical={logical},written={written},syncs={syncs},observed={observed}", count as f64 / elapsed);
                    executor.close().await.map_err(|e| std::io::Error::other(e.to_string()))?;
                }
            }
        }
        Ok(())
    })
}
