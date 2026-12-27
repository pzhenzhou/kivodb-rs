//! Compare actual aggregate cells and transport deltas on one installed Base.
use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use arrow_array::{
    Array, BinaryArray, RecordBatch, StringArray, StructArray, TimestampMicrosecondArray,
};
use datafusion::common::ScalarValue;
use kivodb::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Visibility, Writer};
use kivodb::catalog::CreateOptions;
use kivodb::database::Database;
use kivodb::ddl::parse_create_table;
use kivodb::write::WriteTable;
use serde_json::Value;
use uuid::Uuid;

use crate::operation::Mutation;
use crate::settings::Settings;
use crate::workload::{EPOCH_US, Generator, HOUR_US, SchemaPhase};
use crate::{Result, engine, round};

#[derive(Default)]
struct Group {
    events: usize,
    populated: usize,
    numeric: usize,
    matching: usize,
    document_bytes: usize,
}

type Groups = BTreeMap<String, Group>;
type Rows = Vec<Vec<String>>;

// Read the generated payload before it enters KivoDB. No SQL, shredding,
// visibility or cache machinery participates in these reference counts.
fn observe(batch: &RecordBatch, windows: &mut [Groups; 2]) -> Result<usize> {
    let names = batch
        .column_by_name("event_name")
        .unwrap()
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    let times = batch
        .column_by_name("timestamp")
        .unwrap()
        .as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .unwrap();
    let value = batch.column_by_name("value").unwrap();
    let docs = parquet_variant_compute::variant_to_json(value)?;
    for row in 0..batch.num_rows() {
        let elapsed = times.value(row) - EPOCH_US;
        if elapsed < 0 {
            continue;
        }
        let group = windows[(elapsed / HOUR_US) as usize]
            .entry(names.value(row).to_owned())
            .or_default();
        let doc: Value = serde_json::from_str(docs.value(row))?;
        group.events += 1;
        group.populated += usize::from(doc.get("attr_000").is_some());
        group.numeric += usize::from(doc["mixed_val"].is_i64());
        group.matching += usize::from(matches!(
            doc["category"].as_str(),
            Some("checkout" | "transfer" | "purchase" | "register")
        ));
        group.document_bytes += docs.value(row).len();
    }
    let variant = value.as_any().downcast_ref::<StructArray>().unwrap();
    Ok(variant
        .columns()
        .iter()
        .map(|column| {
            let binary = column.as_any().downcast_ref::<BinaryArray>().unwrap();
            binary.value_data().len()
        })
        .sum())
}

fn expected(groups: &Groups, query: &str) -> Rows {
    assert_eq!(groups.len(), 4);
    groups
        .iter()
        .map(|(name, g)| {
            assert!(g.populated > 0 && g.matching > 0 && g.numeric > 0 && g.numeric < g.events);
            let events = g.events;
            let values = match query {
                "dense" => vec![events, events * 16],
                "sparse" => vec![events, g.populated],
                "missing" => vec![events, events],
                "mixed" => vec![events, g.numeric, events - g.numeric],
                "multi" => vec![events, events * 16, g.numeric, g.populated],
                "dynamic-in" => vec![g.matching],
                "whole" => vec![events, g.document_bytes],
                _ => panic!("unexpected query {query}"),
            };
            let mut row = vec![name.clone()];
            row.extend(values.iter().map(usize::to_string));
            row
        })
        .collect()
}

async fn read(table: &WriteTable, request: QueryRequest) -> Result<Rows> {
    let mut cursor = table.query(request).await?;
    let mut result = Vec::new();
    while let Some(batch) = cursor.next().await? {
        for i in 0..batch.num_rows() {
            let mut row = Vec::new();
            for column in batch.columns() {
                row.push(ScalarValue::try_from_array(column, i)?.to_string());
            }
            result.push(row);
        }
    }
    Ok(result)
}

fn files(table: &WriteTable) -> Result<Vec<(String, [u8; 32])>> {
    let view = table.read_view()?;
    let directory = view.directories().unwrap().files.as_ref().unwrap();
    Ok(directory
        .files()?
        .iter()
        .map(|file| {
            let object = file.data().data();
            (object.key().to_owned(), *object.digest())
        })
        .collect())
}

async fn calibrate(rows: usize) -> Result<(f64, f64)> {
    let settings = Settings::default();
    let generator = Generator::load(
        Path::new("test/bench/workloads/dynamic-focus.sql"),
        Path::new("test/bench/workloads/dynamic-focus.toml"),
        47,
        (rows / 2) as u64,
        16,
        &[],
    )?;
    let local = tempfile::tempdir()?;
    let id = Uuid::new_v4().to_string();
    let (mut config, store) = engine::build(&settings, local.path(), &id)?;
    let db = Database::initialize(store, config.clone(), id.clone()).await?;
    let plan = parse_create_table(&generator.ddl)?;
    let receipt = db
        .catalog()
        .create_table(
            plan.spec,
            CreateOptions {
                operation_id: "bench-create".into(),
                if_not_exists: false,
            },
        )
        .await?;
    let table = db.writer(&receipt.identity)?;
    let mut windows = [Groups::new(), Groups::new()];
    let mut raw = 0;
    for start in (0..rows).step_by(8192) {
        let ids = (start as i64..(start + 8192) as i64).collect::<Vec<_>>();
        let batch = generator.batch(&ids, Mutation::Insert, SchemaPhase::Initial)?;
        raw += observe(&batch, &mut windows)?;
        table.put(Put::new(batch)).await?;
    }
    round::drain(&table, Duration::from_secs(settings.drain_seconds)).await?;
    let installed = table.watermarks()?.checkpointed();
    let manifest = table.read_view()?.base_manifest().cloned().unwrap();
    let objects = files(&table)?;
    assert!(!objects.is_empty());
    let base = engine::base_vortex_bytes(&table)?;
    let denominator = (rows * 16) as f64;
    let ratio = base as f64 / denominator;
    println!(
        "BASE rows={rows} raw={raw} raw_ratio={} base={base} base_ratio={ratio} files={} id={id}",
        raw as f64 / denominator,
        objects.len()
    );
    assert!((10.0..=30.0).contains(&(raw as f64 / denominator)));
    assert!(db.close().await?.unresolved_operation.is_none());
    drop(table);
    drop(db);
    let mut remote = BTreeMap::new();
    let mut cohort = None;
    for query in &generator.workload.queries {
        config.query.cache.disk_dir = format!("read-cache-{}", query.id);
        assert!(
            !Path::new(&config.wal.dir)
                .join(&config.query.cache.disk_dir)
                .try_exists()?
        );
        let store = engine::store(&settings, &config)?;
        let db = Database::open(store, config.clone(), id.clone()).await?;
        let table = db.writer(&receipt.identity)?;
        assert_eq!(table.identity(), &receipt.identity);
        assert_eq!(table.read_view()?.base_manifest(), Some(&manifest));
        assert_eq!(files(&table)?, objects);
        let watermarks = table.watermarks()?;
        assert_eq!(watermarks.committed(), installed);
        assert_eq!(watermarks.indexed(), installed);
        assert_eq!(watermarks.checkpointed(), installed);
        let request = |end| {
            let (mut request, _) =
                generator.request(query, 1 << 40, end, rows as i64, 100, settings.active_rows);
            request.visibility = Visibility::Indexed;
            for (param, time) in request.params.iter().zip([end - HOUR_US, end]) {
                assert_eq!(
                    param
                        .as_any()
                        .downcast_ref::<TimestampMicrosecondArray>()
                        .unwrap()
                        .value(0),
                    time
                );
            }
            request
        };
        let latest = request(generator.clock(rows as u64));
        let before = db.object_clients().read.transport_sample();
        let scan = table.read_sample();
        let cold = read(&table, latest.clone()).await?;
        let after = db.object_clients().read.transport_sample();
        let done = table.read_sample();
        let warm = read(&table, latest).await?;
        let repeated = db.object_clients().read.transport_sample();
        let bytes = after.get_body_bytes - before.get_body_bytes;
        let counts = (
            done.scan_selected_files - scan.scan_selected_files,
            done.scan_executed_files - scan.scan_executed_files,
        );
        println!(
            "PAIR rows={rows} query={} cold={bytes} warm={} selected={} executed={}",
            query.id,
            repeated.get_body_bytes - after.get_body_bytes,
            counts.0,
            counts.1
        );
        assert_eq!(
            cold,
            expected(&windows[1], &query.id),
            "latest {}",
            query.id
        );
        assert_eq!(cold, warm);
        assert!(bytes > 0 && after.get > before.get);
        assert_eq!(repeated.get, after.get);
        assert_eq!(repeated.get_body_bytes, after.get_body_bytes);
        assert!(counts.0 > 0 && counts.1 > 0);
        assert_eq!(*cohort.get_or_insert(counts), counts);
        remote.insert(query.id.as_str(), bytes);
        let historical = read(&table, request(EPOCH_US + HOUR_US)).await?;
        assert_eq!(
            historical,
            expected(&windows[0], &query.id),
            "historical {}",
            query.id
        );
        assert_eq!(table.read_view()?.base_manifest(), Some(&manifest));
        assert!(db.close().await?.unresolved_operation.is_none());
    }
    let amplification = remote["whole"] as f64 / remote["dense"] as f64;
    println!("GET rows={rows} whole/dense={amplification}");
    Ok((ratio, amplification))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires make e2e-up and the loopback S3 fixture"]
async fn same_manifest_dynamic_calibration() -> Result<()> {
    // Complete both sizes before evaluating the two calibration targets.
    let small = calibrate(16384).await?;
    let large = calibrate(65536).await?;
    assert!(
        (10.0..=30.0).contains(&small.0) && (10.0..=30.0).contains(&large.0),
        "Base ratios at 16384 {} and 65536 {}",
        small.0,
        large.0
    );
    // The 16K window reads one small file. Require the 65K window to
    // amortize fixed Vortex footer overhead with a higher GET ratio.
    assert!(
        small.1 >= 9.0 && large.1 >= 10.0 && large.1 > small.1,
        "GET ratios at 16384 {} and 65536 {}",
        small.1,
        large.1
    );
    Ok(())
}
