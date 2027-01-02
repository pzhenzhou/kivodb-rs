//! Structural and differential verification for zero-serialization `DYNAMIC` extraction.
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::common::ScalarValue;
use serde_json::{Value, json};

use super::{cells, checkpoint, encoded_json, put, run};
use crate::api::IndexTracker;
use crate::domain::error::EngineError;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::maintenance_tests;
use crate::write::publication_tests::Memory;

fn rows_matrix(batches: &[RecordBatch]) -> Vec<Vec<ScalarValue>> {
    let mut rows = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            let values = (0..batch.num_columns())
                .map(|col| ScalarValue::try_from_array(batch.column(col), row).unwrap())
                .collect();
            rows.push(values);
        }
    }
    rows
}

fn column_names(batches: &[RecordBatch]) -> Vec<String> {
    batches
        .first()
        .map(|batch| {
            batch
                .schema()
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn complete_shredded_try_variant_get_skips_unshredding_and_preserves_pushdown() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 4_096;
    config.checkpoint.max_rows = 32_768;
    config.checkpoint.memory_bytes = 64 << 20;
    config.write.maintenance_bytes += 64 << 20;
    config.analytics_write.shred_max_fields = 8;
    config.query.cache.disk_bytes = 0;

    let db = Database::initialize(objects.clone(), config, "zero_ser".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;

    for start in (0..2_048i64).step_by(256) {
        let ids: Vec<i64> = (start..start + 256).collect();
        let values: Vec<Option<Value>> = ids
            .iter()
            .map(|id| {
                let os_ver = if id % 2 == 0 { "iOS 17" } else { "Android 14" };
                let ab_group = if id % 4 == 0 { "treatment" } else { "control" };
                let payload =
                    format!("{:016x}", (*id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)).repeat(16);
                Some(json!({
                    "os_ver": os_ver,
                    "ab_group": ab_group,
                    "battery": id % 100,
                    "lat_ms": ((50 + (*id % 1950)) as f64) / 10.0,
                    "payload": payload,
                }))
            })
            .collect();
        let rev = put(&table, ids, encoded_json(&values)).await;
        table.await_indexed(rev).await.unwrap();
    }
    checkpoint(&table).await;

    let trace = crate::query::path_probe::Trace::new(table.identity());
    let queries = [
        "SELECT try_variant_get(value, '$.os_ver', 'VARCHAR') FROM telemetry LIMIT 1",
        "SELECT try_variant_get(value, '$.ab_group', 'VARCHAR') FROM telemetry LIMIT 1",
        "SELECT try_variant_get(value, '$.battery', 'BIGINT') FROM telemetry LIMIT 1",
        "SELECT try_variant_get(value, '$.lat_ms', 'DOUBLE') FROM telemetry LIMIT 1",
        "SELECT try_variant_get(value, '$.os_ver', 'VARCHAR') AS os_ver, \
                try_variant_get(value, '$.ab_group', 'VARCHAR') AS ab_group, \
                COUNT(*) AS cnt, \
                AVG(try_variant_get(value, '$.battery', 'BIGINT')) AS avg_bat, \
                MAX(try_variant_get(value, '$.lat_ms', 'DOUBLE')) AS max_lat \
         FROM telemetry \
         GROUP BY 1, 2 \
         ORDER BY 1, 2",
        "SELECT id, try_variant_get(value, '$.os_ver', 'VARCHAR'), try_variant_get(value, '$.battery', 'BIGINT') \
         FROM telemetry \
         WHERE id >= 1000 AND try_variant_get(value, '$.ab_group', 'VARCHAR') = 'treatment' \
         ORDER BY id",
        "SELECT id, try_variant_get(value, '$.os_ver', 'VARCHAR'), try_variant_get(value, '$.lat_ms', 'DOUBLE') \
         FROM telemetry \
         WHERE id IN (10, 500, 1500) \
         ORDER BY id",
        "SELECT id, try_variant_get(value, '$.lat_ms', 'DOUBLE') AS lat \
         FROM telemetry \
         ORDER BY lat DESC, id DESC \
         LIMIT 5",
    ];

    for sql in queries {
        trace.reference(true);
        let expected = run(&table, sql).await.unwrap();
        let ref_unshred = trace.unshred_calls();
        trace.scans();
        assert!(
            ref_unshred > 0,
            "reference path must exercise unshred_variant for {sql}"
        );

        trace.reference(false);
        let actual = run(&table, sql).await.unwrap();
        let zero_ser_unshred = trace.unshred_calls();
        let scans = trace.scans();

        assert_eq!(
            zero_ser_unshred, 0,
            "complete-shredded query must not call unshred_variant: {sql}\nscans={scans:?}"
        );
        assert_eq!(column_names(&actual), column_names(&expected), "{sql}");
        assert_eq!(rows_matrix(&actual), rows_matrix(&expected), "{sql}");
        if sql.contains("ab_group") && sql.contains("WHERE") {
            assert!(
                scans.iter().any(|scan| scan.2),
                "mixed static + dynamic predicate must keep Vortex path_filter pushdown: {scans:?}"
            );
        }
    }

    // Verify human-readable virtual column naming appears in EXPLAIN.
    trace.reference(false);
    let explain = run(
        &table,
        "EXPLAIN SELECT try_variant_get(value, '$.os_ver', 'VARCHAR') FROM telemetry",
    )
    .await
    .unwrap();
    let explain_text = cells(&explain, 1)
        .into_iter()
        .map(|value| value.to_string())
        .collect::<Vec<_>>()
        .join("\n");
    assert!(
        explain_text.contains("__kivo_dyn_0_os_ver"),
        "expected readable virtual column name in EXPLAIN:\n{explain_text}"
    );

    // Verify column pruning skips the large unprojected `payload` shredded column.
    let mut read_bytes = Vec::new();
    for reference in [true, false] {
        trace.reference(reference);
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        let batches = run(
            &table,
            "SELECT id, try_variant_get(value, '$.battery', 'BIGINT') FROM telemetry ORDER BY id",
        )
        .await
        .unwrap();
        assert_eq!(rows_matrix(&batches).len(), 2_048);
        let bytes: u64 = objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|r| r.range.end - r.range.start)
            .sum();
        read_bytes.push(bytes);
    }
    assert!(
        read_bytes[1] * 4 < read_bytes[0],
        "virtual projection should skip large unused payload column: ref={} opt={}",
        read_bytes[0],
        read_bytes[1]
    );

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn virtual_dynamic_differential_matrix_preserves_all_semantics() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.analytics_write.shred_max_fields = 4;
    let db = Database::initialize(objects, config, "dyn_diff".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "events").await;

    // File 1: complete shredded (`score: i64`, `os_ver: str`, `nested.a: i64`).
    let rev = put(
        &table,
        vec![1, 2, 3, 4],
        encoded_json(&[
            Some(json!({"score": 10, "os_ver": "iOS", "nested": {"a": 100}})),
            Some(json!({"score": 20, "os_ver": "Android", "nested": {"a": 200}})),
            Some(json!({"score": 30, "os_ver": "iOS", "nested": {"a": 300}})),
            Some(json!({"score": 40, "os_ver": "Linux", "nested": {"a": 400}})),
        ]),
    )
    .await;
    table.await_indexed(rev).await.unwrap();
    checkpoint(&table).await;

    // File 2: partial shredded (`score` mixes i64, string, null, missing; SQL NULL root).
    let rev = put(
        &table,
        vec![5, 6, 7, 8, 9],
        encoded_json(&[
            Some(json!({"score": 50, "os_ver": "iOS", "nested": {"a": 500}})),
            Some(json!({"score": "bad", "os_ver": "Android", "nested": {"a": "oops"}})),
            Some(json!({"score": null, "nested": {}})),
            Some(json!({"other": 1})),
            None,
        ]),
    )
    .await;
    table.await_indexed(rev).await.unwrap();
    checkpoint(&table).await;

    // File 3: unshredded sparse field (`rare_tag`).
    let rev = put(
        &table,
        vec![10, 11, 12],
        encoded_json(&[
            Some(json!({"score": 60, "rare_tag": "gold", "nested": {"a": 600}})),
            Some(json!({"score": 70, "nested": {"a": 700}})),
            Some(json!({"score": 80, "nested": {"a": 800}})),
        ]),
    )
    .await;
    table.await_indexed(rev).await.unwrap();
    checkpoint(&table).await;

    // Live Tail rows (unshredded in-memory Variant).
    let rev = put(
        &table,
        vec![13, 14],
        encoded_json(&[
            Some(json!({"score": 90, "os_ver": "iOS", "rare_tag": "tail", "nested": {"a": 900}})),
            Some(json!({"score": "tail_str", "os_ver": "Web"})),
        ]),
    )
    .await;
    table.await_indexed(rev).await.unwrap();

    let trace = crate::query::path_probe::Trace::new(table.identity());

    // SELECT * must never leak internal `__kivo_dyn_*` columns.
    trace.reference(false);
    let star = run(
        &table,
        "SELECT * FROM events WHERE try_variant_get(value, '$.os_ver', 'VARCHAR') = 'iOS' ORDER BY id",
    )
    .await
    .unwrap();
    assert_eq!(column_names(&star), vec!["id", "value"]);
    assert_eq!(
        cells(&star, 0),
        vec![
            ScalarValue::Int64(Some(1)),
            ScalarValue::Int64(Some(3)),
            ScalarValue::Int64(Some(5)),
            ScalarValue::Int64(Some(13)),
        ]
    );

    let matrix = [
        // Same path extracted with two different types in one query.
        "SELECT id, try_variant_get(value, '$.score', 'BIGINT'), try_variant_get(value, '$.score', 'VARCHAR') \
         FROM events ORDER BY id",
        // Nested path + sparse unshredded path across complete, partial, unshredded, and Tail.
        "SELECT id, try_variant_get(value, '$.nested.a', 'BIGINT'), try_variant_get(value, '$.rare_tag', 'VARCHAR') \
         FROM events ORDER BY id",
        // CASE WHEN and OR over virtual columns.
        "SELECT id, CASE WHEN try_variant_get(value, '$.score', 'BIGINT') >= 50 \
                         OR try_variant_get(value, '$.os_ver', 'VARCHAR') = 'iOS' \
                         THEN 'hit' ELSE 'miss' END AS flag \
         FROM events ORDER BY id",
        // CTE + aggregate + ordering.
        "WITH cte AS ( \
            SELECT id, try_variant_get(value, '$.os_ver', 'VARCHAR') AS os, \
                   try_variant_get(value, '$.score', 'BIGINT') AS score \
            FROM events \
         ) \
         SELECT os, COUNT(*) AS cnt, SUM(score) AS total \
         FROM cte GROUP BY os ORDER BY os",
        // Self-join on both aliased tables.
        "SELECT a.id, try_variant_get(a.value, '$.score', 'BIGINT') AS sa, \
                      try_variant_get(b.value, '$.os_ver', 'VARCHAR') AS ob \
         FROM events a JOIN events b ON a.id = b.id \
         WHERE try_variant_get(a.value, '$.score', 'BIGINT') IS NOT NULL \
         ORDER BY a.id",
        // Left join checking NULL propagation on unmatched right rows.
        "SELECT a.id, try_variant_get(b.value, '$.score', 'BIGINT') AS sb \
         FROM events a LEFT JOIN events b ON a.id = b.id + 10 \
         ORDER BY a.id",
        // Derived table shadowing the `value` column name with a nested Variant.
        "SELECT id, try_variant_get(value, '$.a', 'BIGINT') \
         FROM (SELECT id, variant_get(value, '$.nested') AS value FROM events) sub \
         ORDER BY id",
        // Three-valued-logic IS NULL over a compound predicate.
        "SELECT id FROM events \
         WHERE (id > 0 AND try_variant_get(value, '$.score', 'BIGINT') = 10) IS NULL \
         ORDER BY id",
    ];

    for sql in matrix {
        trace.reference(true);
        let expected = run(&table, sql).await.unwrap();
        trace.reference(false);
        let actual = run(&table, sql).await.unwrap();
        assert_eq!(column_names(&actual), column_names(&expected), "{sql}");
        assert_eq!(rows_matrix(&actual), rows_matrix(&expected), "{sql}");
    }

    // Strict `variant_get` error semantics must remain intact even alongside `try_variant_get`.
    let strict_sql = "SELECT id, try_variant_get(value, '$.os_ver', 'VARCHAR'), \
                             variant_get(value, '$.score', 'BIGINT') \
                      FROM events ORDER BY id";
    trace.reference(true);
    let expected_err = run(&table, strict_sql).await.unwrap_err();
    trace.reference(false);
    let actual_err = run(&table, strict_sql).await.unwrap_err();
    assert!(
        matches!(expected_err, EngineError::InvalidInput { .. })
            && matches!(actual_err, EngineError::InvalidInput { .. }),
        "strict variant_get must still fail: ref={expected_err:?} opt={actual_err:?}"
    );

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shredding_budget_skip_is_counted_and_results_match() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 8_192;
    config.checkpoint.max_rows = 32_768;
    config.checkpoint.memory_bytes = 64 << 20;
    config.write.maintenance_bytes += 64 << 20;
    config.analytics_write.shred_max_fields = 128;
    config.analytics_write.scratch_bytes = 48 << 20;
    config.query.cache.disk_bytes = 0;

    let db = Database::initialize(objects.clone(), config, "shred_skip".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;

    // 4,096 rows * 128 fields * 128 B = 64 MiB alone, exceeding scratch_bytes = 48 MiB
    // while leaving enough scratch for binary metadata artifact encoding (40 MiB).
    for start in (0..4_096i64).step_by(512) {
        let ids: Vec<i64> = (start..start + 512).collect();
        let values: Vec<Option<Value>> = ids
            .iter()
            .map(|id| {
                Some(json!({
                    "os_ver": if id % 2 == 0 { "iOS 17" } else { "Android 14" },
                    "battery": id % 100,
                    "lat_ms": ((50 + (*id % 500)) as f64) / 10.0,
                }))
            })
            .collect();
        let rev = put(&table, ids, encoded_json(&values)).await;
        table.await_indexed(rev).await.unwrap();
    }
    checkpoint(&table).await;

    let sample = table.checkpoint_sample();
    assert_eq!(sample.data_files, 1, "expected one data file: {sample:?}");
    assert_eq!(
        sample.shredded_data_files, 0,
        "expected shredding skip: {sample:?}"
    );
    assert_eq!(
        sample.shred_workspace_skips, 1,
        "expected workspace skip counter: {sample:?}"
    );

    let trace = crate::query::path_probe::Trace::new(table.identity());
    let queries = [
        "SELECT try_variant_get(value, '$.os_ver', 'VARCHAR') AS os, \
                COUNT(*) AS cnt, \
                SUM(try_variant_get(value, '$.battery', 'BIGINT')) AS total_bat \
         FROM telemetry GROUP BY 1 ORDER BY 1",
        "SELECT id, variant_get(value, '$.lat_ms', 'DOUBLE') AS lat \
         FROM telemetry WHERE id IN (0, 1000, 4095) ORDER BY id",
    ];
    for sql in queries {
        trace.reference(true);
        let expected = run(&table, sql).await.unwrap();
        trace.reference(false);
        let actual = run(&table, sql).await.unwrap();
        assert_eq!(column_names(&actual), column_names(&expected), "{sql}");
        assert_eq!(rows_matrix(&actual), rows_matrix(&expected), "{sql}");
    }

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrow_physical_paths_read_typed_values_only() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 4_096;
    config.checkpoint.max_rows = 32_768;
    config.checkpoint.memory_bytes = 64 << 20;
    config.write.maintenance_bytes += 64 << 20;
    config.analytics_write.shred_max_fields = 8;
    config.query.cache.disk_bytes = 0;

    let db = Database::initialize(objects.clone(), config, "narrow_typed".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;

    for start in (0..2_048i64).step_by(256) {
        let ids: Vec<i64> = (start..start + 256).collect();
        let values: Vec<Option<Value>> = ids
            .iter()
            .map(|id| {
                // Include an unshredded unique key per row so `value.metadata` is large,
                // proving that reading `typed_value` alone skips `metadata` bytes.
                let unique_key = format!("tag_{id:05}_padding_key_name");
                let payload =
                    format!("{:016x}", (*id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)).repeat(8);
                let mut map = serde_json::Map::new();
                if *id % 17 != 0 {
                    map.insert("battery".into(), json!(id % 100)); // Int8
                }
                if *id % 23 == 0 {
                    map.insert("http_code".into(), Value::Null); // JSON null
                } else {
                    map.insert("http_code".into(), json!(200 + (id % 300))); // Int16
                }
                map.insert("lat_ms".into(), json!(((50 + (*id % 1950)) as f64) / 10.0)); // Decimal(9, 1)
                map.insert("payload".into(), json!(payload));
                map.insert(unique_key, json!("sparse"));
                Some(Value::Object(map))
            })
            .collect();
        let rev = put(&table, ids, encoded_json(&values)).await;
        table.await_indexed(rev).await.unwrap();
    }
    checkpoint(&table).await;

    let trace = crate::query::path_probe::Trace::new(table.identity());

    // 1. `try_variant_get` over narrow physical types must read ONLY `typed_value`,
    //    never projecting `metadata` or leaf `value`, and with 0 unshred calls.
    let try_queries = [
        "SELECT id, try_variant_get(value, '$.battery', 'BIGINT') AS bat, \
                    try_variant_get(value, '$.http_code', 'BIGINT') AS code, \
                    try_variant_get(value, '$.lat_ms', 'DOUBLE') AS lat \
         FROM telemetry ORDER BY id",
        "SELECT COUNT(*) AS cnt, \
                SUM(try_variant_get(value, '$.battery', 'BIGINT')) AS sum_bat, \
                AVG(try_variant_get(value, '$.http_code', 'BIGINT')) AS avg_code, \
                MAX(try_variant_get(value, '$.lat_ms', 'DOUBLE')) AS max_lat \
         FROM telemetry \
         WHERE try_variant_get(value, '$.battery', 'BIGINT') > 50 \
           AND try_variant_get(value, '$.lat_ms', 'DOUBLE') >= 100.0",
    ];
    for sql in try_queries {
        trace.reference(true);
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        let expected = run(&table, sql).await.unwrap();
        let ref_bytes: u64 = objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|r| r.range.end - r.range.start)
            .sum();
        trace.unshred_calls();
        trace.scans();

        trace.reference(false);
        crate::query::cache_tests::clear(&table.inner.service.queries).await;
        objects.ranges.lock().unwrap().requests.clear();
        let actual = run(&table, sql).await.unwrap();
        let opt_bytes: u64 = objects
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .map(|r| r.range.end - r.range.start)
            .sum();
        let opt_unshred = trace.unshred_calls();
        let scans = trace.scans();

        assert_eq!(opt_unshred, 0, "must not unshred for {sql}: {scans:?}");
        assert!(!scans.is_empty(), "expected scans for {sql}");
        for (_, projection, _) in &scans {
            let proj = projection.as_deref().unwrap_or("");
            assert!(
                !proj.contains("metadata"),
                "CompleteShredded narrow path must not project metadata: {proj}"
            );
            assert!(
                !proj.contains("__kivo_dyn_leaf_"),
                "CompleteShredded narrow path must not project leaf struct: {proj}"
            );
        }
        assert!(
            opt_bytes * 3 <= ref_bytes,
            "narrow CompleteShredded must read <= 1/3 of reference bytes: ref={ref_bytes} opt={opt_bytes} sql={sql}"
        );
        assert_eq!(column_names(&actual), column_names(&expected), "{sql}");
        assert_eq!(rows_matrix(&actual), rows_matrix(&expected), "{sql}");
    }

    // 2. Typed `variant_get` over narrow physical types must use `pure` path projection
    //    (replacing `value.metadata` with a literal dictionary and `value` with null).
    let strict_sql = "SELECT id, variant_get(value, '$.battery', 'BIGINT') AS bat, \
                                 variant_get(value, '$.http_code', 'BIGINT') AS code, \
                                 variant_get(value, '$.lat_ms', 'DOUBLE') AS lat \
                      FROM telemetry ORDER BY id";
    trace.reference(true);
    let expected = run(&table, strict_sql).await.unwrap();
    trace.scans();

    trace.reference(false);
    let actual = run(&table, strict_sql).await.unwrap();
    let scans = trace.scans();
    assert!(!scans.is_empty());
    for (_, projection, _) in &scans {
        let proj = projection.as_deref().unwrap_or("");
        assert!(
            !proj.contains(".metadata"),
            "pure variant_get projection must replace value.metadata with literal: {proj}"
        );
    }
    assert_eq!(column_names(&actual), column_names(&expected));
    assert_eq!(rows_matrix(&actual), rows_matrix(&expected));

    // 3. Untyped `variant_get` must NOT use `pure` (must keep reading metadata/residual
    //    to distinguish JSON null from missing path).
    let untyped_sql = "SELECT id, variant_get(value, '$.http_code') AS raw_code \
                       FROM telemetry WHERE id IN (0, 23, 24) ORDER BY id";
    trace.reference(true);
    let expected = run(&table, untyped_sql).await.unwrap();
    trace.scans();
    trace.reference(false);
    let actual = run(&table, untyped_sql).await.unwrap();
    let scans = trace.scans();
    assert!(
        scans
            .iter()
            .any(|(_, p, _)| p.as_deref().is_some_and(|s| s.contains(".metadata"))),
        "untyped variant_get must keep metadata/residual: {scans:?}"
    );
    assert_eq!(rows_matrix(&actual), rows_matrix(&expected));

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn narrow_paths_with_residual_stay_partial() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 4_096;
    config.checkpoint.max_rows = 32_768;
    config.checkpoint.memory_bytes = 64 << 20;
    config.write.maintenance_bytes += 64 << 20;
    config.analytics_write.shred_max_fields = 8;
    config.query.cache.disk_bytes = 0;

    let db = Database::initialize(objects.clone(), config, "narrow_partial".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;

    let ids: Vec<i64> = (0..256).collect();
    let values: Vec<Option<Value>> = ids
        .iter()
        .map(|id| {
            // Most rows are Int8 / Int16 / Decimal(9,1), but a few rows carry residuals:
            // string residual on battery, Int32 residual on http_code, scale-2 Decimal on lat_ms.
            let battery = if *id == 10 {
                json!("invalid_battery")
            } else {
                json!(id % 100)
            };
            let http_code = if *id == 20 {
                json!(100_000) // Int32 residual when majority is Int16
            } else {
                json!(200 + (id % 300))
            };
            let lat_ms = if *id == 30 {
                json!(12.34) // scale 2 residual when majority is scale 1
            } else {
                json!(((50 + (*id % 100)) as f64) / 10.0)
            };
            Some(json!({
                "battery": battery,
                "http_code": http_code,
                "lat_ms": lat_ms,
            }))
        })
        .collect();
    let rev = put(&table, ids, encoded_json(&values)).await;
    table.await_indexed(rev).await.unwrap();
    checkpoint(&table).await;

    let trace = crate::query::path_probe::Trace::new(table.identity());
    let sql = "SELECT id, try_variant_get(value, '$.battery', 'BIGINT') AS bat, \
                          try_variant_get(value, '$.http_code', 'BIGINT') AS code, \
                          try_variant_get(value, '$.lat_ms', 'DOUBLE') AS lat \
               FROM telemetry ORDER BY id";
    trace.reference(true);
    let expected = run(&table, sql).await.unwrap();
    trace.scans();

    trace.reference(false);
    let actual = run(&table, sql).await.unwrap();
    let scans = trace.scans();
    assert!(!scans.is_empty());
    for (_, projection, _) in &scans {
        let proj = projection.as_deref().unwrap_or("");
        assert!(
            proj.contains("metadata: $.f_2.metadata") && proj.contains("leaf: $.f_2.typed_value."),
            "narrow paths with residuals must stay PartialShredded: {proj}"
        );
    }
    assert_eq!(column_names(&actual), column_names(&expected));
    assert_eq!(rows_matrix(&actual), rows_matrix(&expected));

    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resident_variant_paths_and_point_reads_skip_storage() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.query.cache.disk_bytes = 0;
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "resident_paths".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;
    let ids: Vec<i64> = (0..2048).collect();
    let values = ids
        .iter()
        .map(|id| {
            let mut value = json!({"tag":format!("tag{}",id%5),"mixed":17});
            if id % 7 == 0 {
                value["mixed"] = json!("no integer");
            }
            if id % 257 == 0 {
                value["rare"] = json!("rare");
            }
            Some(value)
        })
        .collect::<Vec<_>>();
    let csn = put(&table, ids, encoded_json(&values)).await;
    table.await_indexed(csn).await.unwrap();
    checkpoint(&table).await;
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let point = "SELECT id,value FROM telemetry WHERE id IN (3,19) ORDER BY id";
    for cold in [true, false] {
        let before = table.read_sample();
        assert_eq!(rows_matrix(&run(&table, point).await.unwrap()).len(), 2);
        assert_eq!(
            table.read_sample().scan_segment_requests > before.scan_segment_requests,
            cold
        );
    }
    let sqls = [
        "SELECT id FROM telemetry WHERE try_variant_get(value,'$.tag','VARCHAR') LIKE 'tag%' AND try_variant_get(value,'$.tag','VARCHAR') IN ('tag1','tag2') ORDER BY id",
        "SELECT id,value FROM telemetry ORDER BY id",
        "SELECT try_variant_get(value,'$.tag','VARCHAR') FROM telemetry ORDER BY id",
        "SELECT try_variant_get(value,'$.mixed','INT') FROM telemetry ORDER BY id",
        "SELECT try_variant_get(value,'$.rare','VARCHAR') FROM telemetry ORDER BY id",
        "SELECT id FROM telemetry WHERE try_variant_get(value,'$.tag','VARCHAR') LIKE 'tag%' AND try_variant_get(value,'$.tag','VARCHAR') IN ('tag1','tag2') ORDER BY id",
        point,
    ];
    for sql in sqls {
        trace.reference(true);
        let expected = rows_matrix(&run(&table, sql).await.unwrap());
        trace.reference(false);
        for _ in 0..2 {
            run(&table, sql).await.unwrap();
        }
        trace.unshred_calls();
        let before = table.read_sample();
        let work = db.cache_sample().work;
        let actual = rows_matrix(&run(&table, sql).await.unwrap());
        let after = table.read_sample();
        assert_eq!(actual, expected, "{sql}");
        assert_eq!(
            before.scan_segment_requests, after.scan_segment_requests,
            "{sql}"
        );
        assert_eq!(before.scan_opens, after.scan_opens, "{sql}");
        assert_eq!(trace.unshred_calls(), 0, "{sql}");
        if sql.contains("try_variant_get") {
            assert_eq!(
                db.cache_sample().work.conversion_rows,
                work.conversion_rows,
                "typed paths must not unshred a whole root: {sql}"
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn predicate_publication_precedes_output_and_empty_masks_skip_output() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.query.cache.disk_bytes = 0;
    config.analytics_write.shred_max_fields = 16;
    config.analytics_write.shred_min_percent = 5;
    config.checkpoint.memory_bytes = 64 << 20;
    config.write.maintenance_bytes += 64 << 20;
    let db = Database::initialize(
        Arc::new(Memory::default()),
        config,
        "phase_publication".into(),
    )
    .await
    .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;
    let ids: Vec<i64> = (0..2048).collect();
    let values = ids
        .iter()
        .map(|id| Some(json!({"n":id,"payload":"long-payload-for-materialization"})))
        .collect::<Vec<_>>();
    let csn = put(&table, ids, encoded_json(&values)).await;
    table.await_indexed(csn).await.unwrap();
    checkpoint(&table).await;
    assert_eq!(table.checkpoint_sample().shredded_data_files, 1);
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let sql = "SELECT id,value FROM telemetry WHERE id >= 0 ORDER BY id";
    let expected = rows_matrix(&run(&table, sql).await.unwrap());
    run(&table, sql).await.unwrap();
    crate::query::cache_tests::clear_columns(&table.inner.service.queries).await;
    let before = db.cache_sample().work;
    let gate = trace.hold_output();
    let leader_table = table.clone();
    let leader = tokio::spawn(async move { run(&leader_table, sql).await.unwrap() });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    let during = db.cache_sample().work;
    assert!(during.fill_rows[1] > before.fill_rows[1]);
    assert_eq!(during.fill_rows[2], before.fill_rows[2]);
    assert_eq!(during.conversion_rows, before.conversion_rows);
    let follower = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        run(&table, "SELECT id FROM telemetry WHERE id >= 0 ORDER BY id"),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(rows_matrix(&follower).len(), 2048);
    assert!(!leader.is_finished());
    gate.release.add_permits(1);
    assert_eq!(rows_matrix(&leader.await.unwrap()), expected);
    let after = db.cache_sample().work;
    assert_eq!(after.conversion_rows[0], 0);
    assert_eq!(after.conversion_rows[2] - before.conversion_rows[2], 2048);
    crate::query::cache_tests::clear_columns(&table.inner.service.queries).await;
    let before = db.cache_sample().work;
    assert!(
        rows_matrix(
            &run(
                &table,
                "SELECT value FROM telemetry WHERE id > 10 AND id < 11"
            )
            .await
            .unwrap()
        )
        .is_empty()
    );
    let after = db.cache_sample().work;
    assert_eq!(after.fill_rows[2], before.fill_rows[2]);
    assert_eq!(after.conversion_rows, before.conversion_rows);
    let before = db.cache_sample().work;
    assert_eq!(
        rows_matrix(
            &run(
                &table,
                "SELECT value FROM telemetry WHERE id >= 100 AND id < 101"
            )
            .await
            .unwrap()
        )
        .len(),
        1
    );
    let after = db.cache_sample().work;
    assert_eq!(after.conversion_rows[2] - before.conversion_rows[2], 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exact_rows_decode_only_missing_physical_fields() {
    for (warm, missing, resident) in [("id", "value", "id"), ("value", "id", "value")] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = crate::write::publication_tests::configured(&dir);
        config.query.cache.disk_bytes = 0;
        config.compaction.enabled = false;
        config.checkpoint.interval = std::time::Duration::ZERO;
        config.checkpoint.rows_per_file = 16384;
        let db = Database::initialize(Arc::new(Memory::default()), config, "exact".into())
            .await
            .unwrap();
        let table = maintenance_tests::create(&db, "samples").await;
        for start in (0..8704i64).step_by(512) {
            let ids: Vec<_> = (start..start + 512).collect();
            let values = ids
                .iter()
                .map(|id| Some(json!({"reading": id})))
                .collect::<Vec<_>>();
            let csn = put(&table, ids, encoded_json(&values)).await;
            table.await_indexed(csn).await.unwrap();
        }
        checkpoint(&table).await;
        assert_eq!(table.checkpoint_sample().data_files, 1);
        let sql = "SELECT id,value FROM samples WHERE id IN (0,51,8191,8192,8209,8703) ORDER BY id";
        let trace = crate::query::path_probe::Trace::new(table.identity());
        trace.reference(true);
        let expected = rows_matrix(&run(&table, sql).await.unwrap());
        trace.reference(false);
        assert_eq!(expected.len(), 6);
        for _ in 0..3 {
            run(&table, &format!("SELECT {warm} FROM samples"))
                .await
                .unwrap();
        }
        trace.physical_projections();
        let before = table.read_sample();
        let cache = db.cache_sample().work;
        let actual = run(&table, sql).await.unwrap();
        let projections = trace.physical_projections();
        assert_eq!(rows_matrix(&actual), expected);
        assert_eq!(table.read_sample().scan_opens - before.scan_opens, 1);
        let after = db.cache_sample().work;
        assert_eq!(after.fill_rows[2] - cache.fill_rows[2], 8704);
        assert_eq!(after.packed_scans, cache.packed_scans);
        assert!(!projections.is_empty());
        let physical = |name: &str| {
            let field = table
                .inner
                .definition
                .fields()
                .iter()
                .find(|field| field.name == name)
                .unwrap();
            format!("$.f_{}", field.id)
        };
        assert!(
            projections
                .iter()
                .all(|p| p.contains(&physical(missing)) && !p.contains(&physical(resident))),
            "resident {resident}, missing {missing}, Vortex actually received {projections:?}"
        );
        assert_eq!(db.cache_sample().work.query_retained_bytes, Some(0));
        drop(actual);
        assert_eq!(table.inner.service.queries.memory().reserved(), 0);
        crate::query::cache_tests::clear_columns(&table.inner.service.queries).await;
        run(&table, &format!("SELECT {warm} FROM samples"))
            .await
            .unwrap();
        trace.refuse_column_sizes(1);
        let before = table.read_sample();
        let retried = run(&table, sql).await.unwrap();
        assert_eq!(rows_matrix(&retried), expected);
        assert_eq!(table.read_sample().scan_opens - before.scan_opens, 1);
        drop(retried);
        assert_eq!(table.inner.service.queries.memory().reserved(), 0);
        if warm == "id" {
            crate::query::cache_tests::clear_columns(&table.inner.service.queries).await;
            // Populate id explicitly because pruning now skips the first block.
            run(&table, "SELECT id FROM samples").await.unwrap();
            // Only the second block has a surviving row for the output fill.
            for _ in 0..3 {
                run(&table, "SELECT value FROM samples WHERE id >= 8192")
                    .await
                    .unwrap();
            }
            trace.physical_projections();
            let before = table.read_sample();
            let actual = run(&table, sql).await.unwrap();
            assert_eq!(rows_matrix(&actual), expected);
            assert_eq!(table.read_sample().scan_opens - before.scan_opens, 1);
            let projections = trace.physical_projections();
            assert_eq!(projections.len(), 1);
            assert!(!projections[0].contains(&physical("id")));
            assert!(projections[0].contains(&physical("value")));
            let before = table.read_sample();
            let hot = run(
                &table,
                "SELECT id,value FROM samples WHERE id IN (8192,8209,8703) ORDER BY id",
            )
            .await
            .unwrap();
            assert_eq!(rows_matrix(&hot), expected[3..]);
            assert_eq!(before.scan_opens, table.read_sample().scan_opens);
            assert!(trace.physical_projections().is_empty());
            drop((actual, hot));
            assert_eq!(table.inner.service.queries.memory().reserved(), 0);
        }
        db.close().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_persisted_sparse_assigned_document_masks_complete_shredded_paths_in_warm_and_cold_scans()
 {
    use arrow_schema::{DataType, Field, Schema};

    use crate::api::{Update, Writer};
    let dir = tempfile::tempdir().unwrap();
    let mut config = crate::write::publication_tests::configured(&dir);
    config.analytics_write.shred_max_fields = 8;
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    let db = Database::initialize(Arc::new(Memory::default()), config, "assigned_paths".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;
    let values = vec![Some(json!({"score":7})); 2048];
    let csn = put(&table, (0..2048).collect(), encoded_json(&values)).await;
    table.await_indexed(csn).await.unwrap();
    checkpoint(&table).await;
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let sql = "SELECT id,try_variant_get(value,'$.score','BIGINT') FROM telemetry WHERE try_variant_get(value,'$.score','BIGINT')=91";
    for _ in 0..3 {
        assert!(rows_matrix(&run(&table, sql).await.unwrap()).is_empty());
    }
    let records = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2, 3, 4])),
            encoded_json(&[
                Some(json!({"score":91})),
                Some(json!({})),
                Some(json!({"score":null})),
                None,
            ]),
        ],
    )
    .unwrap();
    let result = table.update(Update::new(records)).await.unwrap();
    table.await_indexed(result.commit_point()).await.unwrap();
    for i in 0..4 {
        if i == 1 {
            crate::query::cache_tests::clear(&table.inner.service.queries).await;
        }
        assert_eq!(
            rows_matrix(&run(&table, sql).await.unwrap()),
            vec![vec![
                ScalarValue::Int64(Some(1)),
                ScalarValue::Int64(Some(91))
            ]]
        );
        assert_eq!(trace.unshred_calls(), 0);
    }
    let rows=rows_matrix(&run(&table,"SELECT try_variant_get(value,'$.score','BIGINT') FROM telemetry WHERE id IN (2,3,4,5) ORDER BY id").await.unwrap());
    assert_eq!(
        rows,
        vec![
            vec![ScalarValue::Int64(None)],
            vec![ScalarValue::Int64(None)],
            vec![ScalarValue::Int64(None)],
            vec![ScalarValue::Int64(Some(7))]
        ]
    );
    checkpoint(&table).await;
    crate::query::cache_tests::clear(&table.inner.service.queries).await;
    let before = db.cache_sample().work.fill_rows;
    let expected = rows_matrix(&run(&table, sql).await.unwrap());
    assert_eq!(expected.len(), 1);
    let filled = db.cache_sample().work.fill_rows;
    assert!(
        filled[1] > before[1],
        "persisted sparse must reuse physical block pipeline"
    );
    assert_eq!(rows_matrix(&run(&table, sql).await.unwrap()), expected);
    assert_eq!(db.cache_sample().work.fill_rows, filled);
    let points = "SELECT try_variant_get(value,'$.score','BIGINT') FROM telemetry WHERE id IN (2,3,4,5) ORDER BY id";
    assert_eq!(rows_matrix(&run(&table, points).await.unwrap()), rows);
    let update = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            crate::storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(arrow_array::Int64Array::from(vec![1, 2])),
            encoded_json(&[Some(json!({"score":22})), Some(json!({"score":91}))]),
        ],
    )
    .unwrap();
    let csn = table
        .update(Update::new(update))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(csn).await.unwrap();
    assert_eq!(
        rows_matrix(&run(&table, sql).await.unwrap()),
        vec![vec![
            ScalarValue::Int64(Some(2)),
            ScalarValue::Int64(Some(91))
        ]]
    );
    assert_eq!(
        rows_matrix(&run(&table, points).await.unwrap())[0][0],
        ScalarValue::Int64(Some(91))
    );
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn json_virtual_matches_reference_through_checkpoint() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::write::publication_tests::configured(&dir);
    cfg.compaction.enabled = false;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.analytics_write.shred_max_fields = 8;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "json_virtual".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;
    let values = (0..512)
        .map(|i| Some(json!({"z":i,"x":"\\\"","float":1.5,"items":[i,null,{}]})))
        .collect::<Vec<_>>();
    let rev = put(&table, (0..512).collect(), encoded_json(&values)).await;
    table.await_indexed(rev).await.unwrap();
    let trace = crate::query::path_probe::Trace::new(table.identity());
    for persisted in [false, true] {
        if persisted {
            checkpoint(&table).await;
        }
        for sql in [
            "SELECT id,variant_to_json(value) AS doc FROM telemetry ORDER BY id",
            "SELECT sum(octet_length(variant_to_json(value))) FROM telemetry",
        ] {
            trace.reference(true);
            let expected = run(&table, sql).await.unwrap();
            trace.unshred_calls();
            trace.reference(false);
            let actual = run(&table, sql).await.unwrap();
            assert_eq!(rows_matrix(&actual), rows_matrix(&expected));
            assert_eq!(trace.unshred_calls(), 0);
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_json_root_work() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::write::publication_tests::configured(&dir);
    cfg.compaction.enabled = false;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.analytics_write.shred_max_fields = 8;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "json_filtered".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;
    let values = (0..512)
        .map(|i| Some(json!({"k":i,"nested":{"f":1.5},"a":[i,null]})))
        .collect::<Vec<_>>();
    let rev = put(&table, (0..512).collect(), encoded_json(&values)).await;
    table.await_indexed(rev).await.unwrap();
    let trace = crate::query::path_probe::Trace::new(table.identity());
    for route in ["tail", "base", "stream"] {
        if route == "base" {
            checkpoint(&table).await;
        }
        for sql in [
            "SELECT id, count(*) AS events, sum(octet_length(variant_to_json(value))) AS bytes FROM telemetry WHERE id >= 17 AND id < 27 GROUP BY id ORDER BY id LIMIT 4",
            "SELECT id, variant_to_json(value) AS doc FROM telemetry WHERE id >= 17 AND id < 27 ORDER BY id LIMIT 5",
        ] {
            trace.reference(true);
            let expected = run(&table, sql).await.unwrap();
            trace.unshred_calls();
            trace.reference(false);
            trace.force_residual(route == "stream");
            let actual = run(&table, sql).await.unwrap();
            assert_eq!(
                rows_matrix(&actual),
                rows_matrix(&expected),
                "{route} {sql}"
            );
            assert_eq!(trace.unshred_calls(), 0, "{route} {sql}");
            let (rendered, residual) = trace.json_rows();
            assert_eq!(rendered, 10, "{route} {sql}");
            if route == "stream" {
                assert_eq!(residual, 10, "{sql}");
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_json_virtual_predicates() {
    use arrow_array::{ArrayRef, Int64Array, StringArray, TimestampMicrosecondArray};
    use arrow_schema::{DataType, Field, Schema};

    use crate::api::{PathEdit, Put, QueryRequest, Reader, UpdatePaths, Writer};
    use crate::catalog::{CreateOptions, TableSpec};

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = crate::write::publication_tests::configured(&dir);
    cfg.compaction.enabled = false;
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.rows_per_file = 16384;
    cfg.checkpoint.max_rows = 32768;
    cfg.checkpoint.memory_bytes = 64 << 20;
    cfg.write.maintenance_bytes += 64 << 20;
    cfg.analytics_write.shred_max_fields = 8;
    cfg.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "json_paths".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(json!({
        "name":"dynamic_events", "columns":{"event_id":{"type":"int64"},"timestamp":{"type":"timestamp_us_utc"},"event_name":{"type":"utf8"}},
        "keys":{"pk":["event_id"],"time":["timestamp"]},"primary_key":"pk","sort_key":"time","partition_key":"pk","value":{"mode":"dynamic","nullable":true}
    })).unwrap();
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "events".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&receipt.identity).unwrap();
    let times =
        |v: Vec<i64>| Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC")) as ArrayRef;
    for start in (0..8192).step_by(128) {
        let ids = start..start + 128;
        let values = ids
            .clone()
            .map(|i| {
                let category = if i % 64 < 2 { "checkout" } else { "other" };
                Some(json!({"category":category,"dense":"before","nested":[i,null,{}]}))
            })
            .collect::<Vec<_>>();
        let time = times(ids.clone().collect());
        let records = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("event_id", DataType::Int64, false),
                Field::new("timestamp", time.data_type().clone(), false),
                Field::new("event_name", DataType::Utf8, false),
                crate::storage::variant_field("value", true),
            ])),
            vec![
                Arc::new(Int64Array::from_iter_values(ids.clone())),
                time,
                Arc::new(StringArray::from_iter_values(
                    ids.map(|i| if i % 2 == 0 { "error" } else { "info" }),
                )),
                encoded_json(&values),
            ],
        )
        .unwrap();
        let token = table.put(Put::new(records)).await.unwrap();
        table.await_indexed(token.commit_point()).await.unwrap();
    }
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let sql = r#"SELECT event_id, "timestamp", variant_to_json(value) AS document FROM dynamic_events
        WHERE "timestamp" >= $1 AND "timestamp" < $2 AND event_name = 'error'
        AND try_variant_get(value,'$.category','VARCHAR') IN ('checkout','transfer','purchase','register')
        ORDER BY "timestamp" DESC LIMIT 100"#;
    let query = async |start, end| {
        let mut request = QueryRequest::new(sql);
        request.params = vec![times(vec![start]), times(vec![end])];
        let mut cursor = table.query(request).await.unwrap();
        rows_matrix(&super::drain(&mut cursor).await.unwrap())
    };
    for route in ["tail", "clean", "base", "runtime", "refusal", "stream"] {
        if route == "clean" {
            checkpoint(&table).await;
            assert_eq!(table.checkpoint_sample().shredded_data_files, 1);
        }
        let update = match route {
            "tail" => Some(128),
            "base" => Some(192),
            "runtime" => Some(256),
            _ => None,
        };
        if let Some(key) = update {
            let commit = table
                .update_paths(UpdatePaths {
                    keys: RecordBatch::try_from_iter([(
                        "event_id",
                        Arc::new(Int64Array::from(vec![key])) as ArrayRef,
                    )])
                    .unwrap(),
                    field: "value".into(),
                    edits: vec![PathEdit::SetPath {
                        path: vec!["dense".into()],
                        values: Arc::new(StringArray::from(vec![route])),
                    }],
                    timeout: None,
                })
                .await
                .unwrap();
            table.await_indexed(commit.commit_point()).await.unwrap();
            if route == "base" {
                checkpoint(&table).await;
                assert_eq!(table.checkpoint_sample().shredded_data_files, 1);
            }
        }
        trace.reference(true);
        let expected = query(64, 576).await;
        assert_eq!(expected.len(), 8, "{route}");
        let contains = |s: &str| expected.iter().any(|row| row[2].to_string().contains(s));
        assert!(contains("tail"), "{route}");
        if !matches!(route, "tail" | "clean") {
            assert!(contains("base"), "{route}");
        }
        if matches!(route, "runtime" | "refusal" | "stream") {
            assert!(contains("runtime"), "{route}");
        }
        trace.reference(false);
        trace.force_residual(route == "stream");
        trace.json_rows();
        trace.root_work();
        trace.sparse_work();
        if route == "refusal" {
            trace.refuse_patch_once();
        }
        for _ in 0..2 {
            assert_eq!(query(64, 576).await, expected, "{route}");
            let (rendered, residual) = trace.json_rows();
            assert_eq!(rendered, 8, "{route}");
            if route == "stream" {
                assert_eq!(residual, 8);
            }
            let (overlay, fills) = trace.root_work();
            assert!(fills.is_empty(), "{route}");
            if matches!(route, "base" | "runtime" | "refusal") {
                assert_eq!(overlay, 8, "{route}");
            }
        }
        // Each conjunct has matches in the window, but their intersection is empty.
        assert!(query(65, 128).await.is_empty(), "{route}");
        assert_eq!(trace.json_rows(), (0, 0), "{route}");
        assert_eq!(trace.root_work(), (0, vec![]), "{route}");
        if route == "refusal" {
            let work = trace.sparse_work();
            assert!(
                work.contains(&"patch-refusal") && work.contains(&"stream"),
                "{work:?}"
            );
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_shredded_range() {
    let dir = tempfile::tempdir().unwrap();
    let objects = Arc::new(Memory::default());
    let mut config = crate::write::publication_tests::configured(&dir);
    config.compaction.enabled = false;
    config.checkpoint.interval = std::time::Duration::ZERO;
    config.checkpoint.rows_per_file = 32_768;
    config.checkpoint.max_rows = 32_768;
    config.checkpoint.memory_bytes = 256 << 20;
    config.write.maintenance_bytes += 256 << 20;
    config.write.index_retained_bytes = 64 << 30;
    config.write.index_retained_global_bytes = 128 << 30;
    config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
    config.write.index_handoff_pool_bytes = 256 << 30;
    config.analytics_write.shred_max_fields = 8;
    config.query.cache.disk_bytes = 0;

    let db = Database::initialize(objects.clone(), config, "zero_ser".into())
        .await
        .unwrap();
    let table = maintenance_tests::create(&db, "telemetry").await;

    for start in (0..32_768i64).step_by(256) {
        let ids: Vec<i64> = (start..start + 256).collect();
        let values: Vec<Option<Value>> = ids
            .iter()
            .map(|id| {
                let os_ver = if id % 2 == 0 { "iOS 17" } else { "Android 14" };
                let ab_group = if id % 4 == 0 { "treatment" } else { "control" };
                let payload =
                    format!("{:016x}", (*id as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15)).repeat(2);
                Some(json!({
                    "os_ver": os_ver,
                    "ab_group": ab_group,
                    "battery": id % 100,
                    "lat_ms": ((50 + (*id % 1950)) as f64) / 10.0,
                    "payload": payload,
                }))
            })
            .collect();
        let rev = put(&table, ids, encoded_json(&values)).await;
        table.await_indexed(rev).await.unwrap();
    }
    checkpoint(&table).await;

    let sample = table.checkpoint_sample();
    assert_eq!(sample.shredded_data_files, 1);
    assert_eq!(sample.data_files, 1);
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let before = table.read_sample();
    let batches = run(
        &table,
        "SELECT try_variant_get(value,'$.battery','BIGINT') FROM telemetry",
    )
    .await
    .unwrap();
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        32768
    );
    assert_eq!(trace.unshred_calls(), 0);
    assert_eq!(table.read_sample().scan_tasks - before.scan_tasks, 1);
    db.close().await.unwrap();
}
