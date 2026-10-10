//! Component measurements, not an Engine throughput or capacity acceptance test.

use std::error::Error;
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use arrow_array::{BinaryArray, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
pub use kivodb::common;
use kivodb::wal::*;
use sha2::{Digest, Sha256};

// Compile the production codec unchanged to measure its private phase boundary.
// Other codec entry points are unused by this standalone measurement binary.
#[allow(dead_code)]
#[path = "../../src/engine/wal/codec.rs"]
mod codec;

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
        let start = Instant::now();
        let prepared = codec::PreparedData::new(input, &config)?;
        let prepared_at = Instant::now();
        let encoded = prepared.finalize(decision)?;
        let done = Instant::now();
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

    // Two independent histories contend for the production store's one lease.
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
    profile_store()
}
