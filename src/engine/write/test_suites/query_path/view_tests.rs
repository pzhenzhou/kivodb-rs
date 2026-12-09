//! End-to-end string-view routes over canonical SQL, base files and live Tail.
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Int32Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use datafusion::common::ScalarValue;
use serde_json::json;

use super::dynamic_query_tests::{checkpoint, encoded_json};
use crate::api::{Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility};
use crate::catalog::CreateOptions;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::publication_tests::{self, Memory};

fn rows(batches: &[RecordBatch]) -> Vec<String> {
    let mut values = Vec::new();
    for batch in batches {
        for row in 0..batch.num_rows() {
            values.push(format!(
                "{:?}",
                (0..batch.num_columns())
                    .map(|c| ScalarValue::try_from_array(batch.column(c), row).unwrap())
                    .collect::<Vec<_>>()
            ));
        }
    }
    values.sort();
    values
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_routes_match_canonical_base_tail_and_parameter_binding() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.compaction.enabled = false;
    cfg.dynamic = crate::common::config::DynamicLimits::default();
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.query.cache.disk_bytes = 0;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "view_routes".into())
        .await
        .unwrap();
    let ddl = include_str!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/test/bench/workloads/device-rich.sql"
    ));
    let spec = crate::ddl::parse_create_table(ddl).unwrap().spec;
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "views".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let schema = crate::storage::relation::table_schema(&table.inner.definition);
    for start in [0i64, 4096, 8192] {
        let ids = (start..start + 4096).collect::<Vec<_>>();
        let data=ids.iter().map(|id|Some(json!({"os_ver":"system","app_ver":"1","battery":id%100,"lat_ms":(id%10) as f64,"ab_group":"experiment-a","err_kind":"dns"}))).collect::<Vec<_>>();
        let columns = schema
            .fields()
            .iter()
            .map(|field| -> ArrayRef {
                match field.name().as_str() {
                    "event_id" => Arc::new(Int64Array::from(ids.clone())),
                    "timestamp" => {
                        Arc::new(TimestampMicrosecondArray::from(ids.clone()).with_timezone("UTC"))
                    }
                    "device_id" => Arc::new(StringArray::from(
                        ids.iter()
                            .map(|id| format!("device-{:032}", id % 4))
                            .collect::<Vec<_>>(),
                    )),
                    "event_name" => Arc::new(StringArray::from(vec!["net_err"; 4096])),
                    "device_model" => Arc::new(StringArray::from(vec!["模型"; 4096])),
                    "site_id" => Arc::new(Int32Array::from(vec![1; 4096])),
                    "is_fault" => Arc::new(BooleanArray::from(vec![true; 4096])),
                    "fault_code" => Arc::new(StringArray::from(
                        ids.iter()
                            .map(|id| if id % 3 == 0 { None } else { Some("fault-1α") })
                            .collect::<Vec<_>>(),
                    )),
                    "value" => encoded_json(&data),
                    _ => panic!("unexpected field"),
                }
            })
            .collect();
        use crate::api::Writer;
        let result = table
            .put(Put::new(
                RecordBatch::try_new(schema.clone(), columns).unwrap(),
            ))
            .await
            .unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        if start == 4096 {
            checkpoint(&table).await;
        }
    }
    let trace = crate::query::path_probe::Trace::new(table.identity());
    let workload: serde_json::Value = config::Config::builder()
        .add_source(config::File::from_str(
            include_str!(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/test/bench/workloads/device-rich.toml"
            )),
            config::FileFormat::Toml,
        ))
        .build()
        .unwrap()
        .try_deserialize()
        .unwrap();
    let mut cases = Vec::new();
    for query in workload["queries"].as_array().unwrap() {
        let mut sql = query["sql"].as_str().unwrap().to_string();
        for (path, kind) in [
            ("lat_ms", "DOUBLE"),
            ("battery", "BIGINT"),
            ("os_ver", "VARCHAR"),
            ("app_ver", "VARCHAR"),
            ("ab_group", "VARCHAR"),
            ("err_kind", "VARCHAR"),
        ] {
            sql = sql.replace(
                &format!("{{{{{path}}}}}"),
                &format!("try_variant_get(value,'$.{path}','{kind}')"),
            );
        }
        sql = sql
            .replace("{{payload}}", "variant_to_json(value)")
            .replace("{{pk_list}}", "1,42,9000");
        let params = query["params"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|p| -> Option<ArrayRef> {
                match p.as_str().unwrap() {
                    "start" => Some(Arc::new(
                        TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC"),
                    )),
                    "end" => Some(Arc::new(
                        TimestampMicrosecondArray::from(vec![20000]).with_timezone("UTC"),
                    )),
                    "device" => Some(Arc::new(StringArray::from(vec![format!(
                        "device-{:032}",
                        1
                    )]))),
                    "experiment" => Some(Arc::new(StringArray::from(vec!["experiment-a"]))),
                    "primary_keys" => None,
                    _ => panic!("unexpected parameter"),
                }
            })
            .collect();
        // The whitelist keeps direct scan-to-sort flows canonical.
        let expected_route = query["id"].as_str() != Some("device-timeline");
        cases.push((sql, params, expected_route));
    }
    for sql in [
        "SELECT arrow_typeof(device_id) FROM device_events LIMIT 1",
        "EXPLAIN SELECT device_id FROM device_events",
        "SELECT device_id FROM device_events UNION ALL SELECT device_id FROM device_events",
        "SELECT upper(device_id) FROM device_events LIMIT 2",
        "SELECT device_id FROM device_events ORDER BY device_id LIMIT 2",
        "SELECT approx_distinct(device_id) FROM device_events",
        "SELECT CAST(device_id AS VARCHAR) FROM device_events LIMIT 2",
        "SELECT variant_get(value,'$.os_ver','VARCHAR') FROM device_events LIMIT 2",
        "SELECT arrow_cast(device_id,'Utf8View') FROM device_events LIMIT 2",
    ] {
        cases.push((sql.into(), vec![], false));
    }
    cases.push((
        "SELECT device_id AS alias FROM device_events WHERE event_id < 0".into(),
        vec![],
        true,
    ));
    cases.push((
        "SELECT device_id AS alias,fault_code FROM device_events".into(),
        vec![],
        true,
    ));
    cases.push(("SELECT count(*) FROM device_events".into(), vec![], true));
    for visibility in [Visibility::Indexed, Visibility::RealTime] {
        for (sql, params, expected_route) in &cases {
            let mut expected = None;
            for reference in [true, false, false, false] {
                trace.reference(reference);
                let mut request = QueryRequest::new(sql);
                request.params = params.clone();
                request.visibility = visibility;
                let mut cursor = table
                    .query(request)
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
                let batches = super::drain(&mut cursor)
                    .await
                    .unwrap_or_else(|e| panic!("{sql}: {e}"));
                assert_eq!(
                    trace.view_routes(),
                    vec![!reference && *expected_route],
                    "{sql}"
                );
                let actual = rows(&batches);
                let schema = batches.first().map(RecordBatch::schema);
                if reference {
                    expected = Some((schema, actual));
                } else {
                    let (prior_schema, prior) = expected.as_ref().unwrap();
                    assert_eq!(&schema, prior_schema, "{sql}");
                    if !sql.starts_with("EXPLAIN") {
                        assert_eq!(&actual, prior, "{sql}");
                    }
                }
            }
        }
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn view_group_sort_respects_bounded_query_memory() {
    use crate::api::Writer;
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.compaction.enabled = false;
    cfg.dynamic = crate::common::config::DynamicLimits::default();
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.query.cache.disk_bytes = 0;
    cfg.query.operator_min_bytes = 1 << 20;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "view_spill".into())
        .await
        .unwrap();
    let spec = crate::ddl::parse_create_table("CREATE TABLE view_spill (id BIGINT NOT NULL, a STRING NOT NULL, b STRING NOT NULL, PRIMARY KEY(id)) WITH (model = 'hybrid')").unwrap().spec;
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "view_spill".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let table = db.writer(&created.identity).unwrap();
    let schema = crate::storage::relation::table_schema(&table.inner.definition);
    let pad = "x".repeat(270);
    for start in (0..50000).step_by(600) {
        let ids = (start..(start + 600).min(50000)).collect::<Vec<i64>>();
        let columns: Vec<ArrayRef> = schema
            .fields()
            .iter()
            .map(|f| -> ArrayRef {
                match f.name().as_str() {
                    "id" => Arc::new(Int64Array::from(ids.clone())),
                    "a" => Arc::new(StringArray::from(
                        ids.iter()
                            .map(|i| format!("site-{i:05}"))
                            .collect::<Vec<_>>(),
                    )),
                    "b" => Arc::new(StringArray::from(
                        ids.iter()
                            .map(|i| format!("{i:05}-{pad}"))
                            .collect::<Vec<_>>(),
                    )),
                    "value" => encoded_json(
                        &ids.iter()
                            .map(|i| Some(json!({"status":format!("{i:05}-{pad}")})))
                            .collect::<Vec<_>>(),
                    ),
                    _ => panic!("unexpected field"),
                }
            })
            .collect();
        let result = table
            .put(Put::new(
                RecordBatch::try_new(schema.clone(), columns).unwrap(),
            ))
            .await
            .unwrap();
        table.await_queryable(result.revision()).await.unwrap();
        checkpoint(&table).await;
    }
    let trace = crate::query::path_probe::Trace::new(table.identity());
    for reference in [true, false] {
        trace.reference(reference);
        let mut request =
            QueryRequest::new("SELECT a,b,count(*) FROM view_spill GROUP BY a,b ORDER BY a,b");
        request.memory_bytes = Some(48 << 20);
        request.threads = std::num::NonZeroUsize::new(1);
        let mut cursor = table.query(request).await.unwrap();
        let batches = super::drain(&mut cursor).await.unwrap();
        assert_eq!(trace.view_routes(), vec![!reference]);
        let mut row = 0;
        for batch in batches {
            let a = batch
                .column(0)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let b = batch
                .column(1)
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap();
            let counts = batch
                .column(2)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap();
            for index in 0..batch.num_rows() {
                assert_eq!(a.value(index), format!("site-{row:05}"));
                assert_eq!(b.value(index), format!("{row:05}-{pad}"));
                assert_eq!(counts.value(index), 1);
                row += 1;
            }
        }
        assert_eq!(row, 50000);
    }
    trace.reference(false);
    for limit in [16 << 20, (16 << 20) - (256 << 10), 16 << 20] {
        let mut request = QueryRequest::new(
            "SELECT a,variant_to_json(value) AS payload FROM view_spill ORDER BY payload,a",
        );
        request.memory_bytes = Some(limit);
        request.threads = std::num::NonZeroUsize::new(1);
        let mut cursor = table.query(request).await.unwrap();
        let mut count = 0;
        while let Some(batch) = cursor.next().await.unwrap() {
            count += batch.num_rows();
        }
        assert_eq!(count, 50000);
        assert_eq!(trace.view_routes(), vec![false]);
    }
    db.close().await.unwrap();
}

mod output_retention {
    //! Downstream DataFusion slices cannot export a complete ColumnCache lease.
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use arrow_array::{
        Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StringViewArray,
    };

    use crate::api::{
        Delete, Put, QueryRequest, QueryableTracker, Reader, RecordCursor, Visibility, Writer,
    };
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::storage::relation;
    use crate::write::analytics_checkpoint_tests::database::Database;
    use crate::write::publication_tests::{self, Memory};
    use crate::write::query_plan_tests::dynamic_query_tests::checkpoint;

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn output_retention_after_filtered_limits_and_holey_views() {
        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        config.compaction.enabled = false;
        config.checkpoint.interval = std::time::Duration::ZERO;
        config.query.cache.disk_bytes = 0;
        let db = Database::initialize(Arc::new(Memory::default()), config, "retention".into())
            .await
            .unwrap();
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"retention", "columns":{"id":{"type":"int64"},"score":{"type":"float64"},"label":{"type":"utf8"}},
        "keys":{"pk":["id"]},"primary_key":"pk", "value":{"nullable":true}
    })).unwrap();
        let created = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "retention".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let schema = relation::table_schema(&table.inner.definition);
        for start in (0..16384i64).step_by(512) {
            let arrays = schema
                .fields()
                .iter()
                .map(|field| -> ArrayRef {
                    match field.name().as_str() {
                        "id" => Arc::new(Int64Array::from_iter_values(start..start + 512)),
                        "score" => Arc::new(Float64Array::from(vec![0.0; 512])),
                        "label" => Arc::new(StringArray::from_iter_values(
                            (start..start + 512)
                                .map(|row| format!("retained-string-payload-{row:032}")),
                        )),
                        _ => arrow_array::new_null_array(field.data_type(), 512),
                    }
                })
                .collect();
            let receipt = table
                .put(Put::new(
                    RecordBatch::try_new(schema.clone(), arrays).unwrap(),
                ))
                .await
                .unwrap();
            table.await_queryable(receipt.revision()).await.unwrap();
        }
        checkpoint(&table).await;
        let cases = [
            ("SELECT id FROM retention WHERE id >= 0 LIMIT 1", 1),
            ("SELECT id FROM retention WHERE id >= 0 LIMIT 16", 16),
            (
                "SELECT id FROM retention WHERE id >= 0 LIMIT 1 OFFSET 4096",
                1,
            ),
            ("SELECT id FROM retention WHERE score = 0.0 LIMIT 1", 1),
            (
                "SELECT arrow_cast(label, 'Utf8View') FROM retention WHERE id >= 0 LIMIT 1",
                1,
            ),
        ];
        let mut escaped = Vec::new();
        for (sql, expected) in cases {
            for warm in 0..2 {
                let mut request = QueryRequest::new(sql);
                request.visibility = Visibility::Indexed;
                request.threads = NonZeroUsize::new(2);
                let mut cursor = table.query(request).await.unwrap();
                let mut batches = Vec::new();
                while let Some(batch) = cursor.next().await.unwrap() {
                    batches.push(batch);
                }
                assert_eq!(
                    batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
                    expected
                );
                drop(cursor);
                if warm == 1 {
                    escaped.extend(batches);
                }
            }
        }
        // Scatter deletions through every cached block, then retain an explicit view
        // after native filtering has allocated new descriptors over the shared arena.
        let keys = RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "id",
                arrow_schema::DataType::Int64,
                false,
            )])),
            vec![Arc::new(Int64Array::from_iter_values(
                (0..16384i64).step_by(10),
            ))],
        )
        .unwrap();
        let deleted = table.delete(Delete::new(keys)).await.unwrap();
        table.await_queryable(deleted.revision()).await.unwrap();
        let mut request = QueryRequest::new(
            "SELECT arrow_cast(label, 'Utf8View') FROM retention WHERE id >= 0 LIMIT 1",
        );
        request.visibility = Visibility::Indexed;
        request.threads = NonZeroUsize::new(2);
        let mut cursor = table.query(request).await.unwrap();
        while let Some(batch) = cursor.next().await.unwrap() {
            escaped.push(batch);
        }
        drop(cursor);
        db.close().await.unwrap();
        let payload = escaped
            .iter()
            .flat_map(RecordBatch::columns)
            .map(|array| {
                if let Some(view) = array.as_any().downcast_ref::<StringViewArray>() {
                    view.len() * 16 + view.iter().flatten().map(str::len).sum::<usize>()
                } else {
                    array.len() * 8
                }
            })
            .sum::<usize>();
        assert!(table.inner.service.queries.memory().reserved() <= 2 * payload + 4096);
        drop(escaped);
        assert_eq!(table.inner.service.queries.memory().reserved(), 0);
    }
}
