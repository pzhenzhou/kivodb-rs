use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    StructArray,
};
use arrow_schema::{DataType, Field, Schema};

use super::parse_create_table;
use crate::api::{IndexTracker, Put, QueryRequest, Reader, RecordCursor, Writer};
use crate::catalog::{CatalogError, TableSpec};
use crate::common::config::SchemaLimits;
use crate::common::identity::TableHistory;
use crate::common::schema::{LogicalType, TableDef, ValueMode};
use crate::database::Database;
use crate::format::HistoryFormat;
use crate::write::publication_tests::{self, Memory};

fn compile_spec(spec: TableSpec) -> TableDef {
    spec.compile(
        TableHistory {
            table_id: "table".into(),
            history_id: "history".into(),
        },
        &SchemaLimits::default(),
    )
    .expect("spec should compile")
}

#[test]
fn kv_model_matches_telemetry_layout_and_bloom_keys() {
    let sql = r#"
        CREATE TABLE IF NOT EXISTS telemetry (
            tenant VARCHAR NOT NULL,
            device VARCHAR NOT NULL,
            ts BIGINT NOT NULL,
            site VARCHAR NOT NULL,
            value DYNAMIC NULL,
            PRIMARY KEY (tenant, device, ts),
            KEY by_site (site)
        )
        WITH (
            model = 'kv',
            bloom_keys = 'pk, by_site'
        )
        PARTITION BY (tenant)
        CLUSTER BY (tenant, ts, device)
    "#;

    let plan = parse_create_table(sql).expect("valid kv SQL");
    assert!(plan.if_not_exists);
    let definition = compile_spec(plan.spec);
    assert_eq!(definition.name(), "telemetry");
    assert_eq!(definition.value_mode(), ValueMode::Dynamic);
    assert_eq!(definition.fields().len(), 5);
    assert!(definition.fields().last().expect("value field").nullable);

    let pk = definition.key(definition.primary_key()).expect("pk");
    assert_eq!(pk.name, "pk");
    assert_eq!(pk.fields.len(), 3);

    let partition = definition
        .key(definition.partition_key().expect("partition key"))
        .expect("partition def");
    assert_eq!(partition.name, "partition");
    assert_eq!(partition.fields.len(), 1);

    let history_format = HistoryFormat::from_definition(&definition)
        .expect("valid history format")
        .expect("analytics format present");
    let layout = history_format.layout();
    assert_eq!(layout.bloom_keys().len(), 2);
    let pk_id = pk.id;
    let by_site_id = definition
        .keys()
        .iter()
        .find(|key| key.name == "by_site")
        .expect("by_site key")
        .id;
    assert_eq!(layout.bloom_keys(), &[pk_id, by_site_id]);

    let cluster_names: Vec<&str> = layout
        .cluster_fields()
        .iter()
        .map(|path| definition.resolve(path).expect("field").0.name.as_str())
        .collect();
    assert_eq!(cluster_names, vec!["tenant", "ts", "device"]);
}

#[test]
fn kv_model_synthesizes_dynamic_value_when_omitted() {
    let default_nullable = parse_create_table(
        "CREATE TABLE kv_default (id BIGINT NOT NULL PRIMARY KEY) WITH (model = 'kv')",
    )
    .expect("kv default value_nullable");
    assert!(!default_nullable.if_not_exists);
    assert_eq!(default_nullable.spec.value.mode, ValueMode::Dynamic);
    assert!(default_nullable.spec.value.nullable);

    let non_nullable = parse_create_table(
        "CREATE TABLE kv_strict (id BIGINT NOT NULL PRIMARY KEY) WITH (model = 'kv', value_nullable = false)",
    )
    .expect("kv non-nullable value");
    assert_eq!(non_nullable.spec.value.mode, ValueMode::Dynamic);
    assert!(!non_nullable.spec.value.nullable);
}

#[test]
fn hybrid_model_matches_static_cols_with_complex_types() {
    let sql = r#"
        CREATE TABLE static_cols (
            id BIGINT NOT NULL PRIMARY KEY,
            price DECIMAL(12, 2),
            score DOUBLE,
            note VARCHAR,
            loc STRUCT<lat DOUBLE, zone VARCHAR>,
            tags ARRAY<VARCHAR>,
            doc JSON,
            value DYNAMIC NULL
        )
        WITH (model = 'hybrid')
    "#;
    let plan = parse_create_table(sql).expect("valid hybrid SQL");
    let from_sql = compile_spec(plan.spec);

    let json_spec: TableSpec = serde_json::from_str(
        r#"{
            "name": "static_cols",
            "columns": {
                "id": {"type": "int64"},
                "price": {"type": "decimal", "precision": 12, "scale": 2, "nullable": true},
                "score": {"type": "float64", "nullable": true},
                "note": {"type": "utf8", "nullable": true},
                "loc": {"type": "struct", "nullable": true, "fields": {
                    "lat": {"type": "float64", "nullable": true},
                    "zone": {"type": "utf8", "nullable": true}
                }},
                "tags": {"type": "list", "nullable": true, "element": {"type": "utf8", "nullable": true}},
                "doc": {"type": "json", "nullable": true}
            },
            "keys": {"pk": ["id"]},
            "primary_key": "pk",
            "value": {"mode": "dynamic", "nullable": true}
        }"#,
    )
    .expect("valid json spec");
    let from_json = compile_spec(json_spec);

    assert_eq!(from_sql.fingerprint(), from_json.fingerprint());
    assert_eq!(from_sql.fields(), from_json.fields());
    assert_eq!(from_sql.keys(), from_json.keys());
}

#[test]
fn nested_model_matches_readings_schema_and_sort_key() {
    let sql = r#"
        CREATE TABLE readings (
            id BIGINT NOT NULL,
            b BOOLEAN NOT NULL,
            i32 INT NOT NULL,
            u64 BIGINT UNSIGNED NOT NULL,
            dec DECIMAL(18, 4) NOT NULL,
            at TIMESTAMP NOT NULL,
            raw BINARY NOT NULL,
            name VARCHAR NOT NULL,
            value STRUCT<
                f64 DOUBLE,
                i64 BIGINT,
                doc JSON,
                tags ARRAY<VARCHAR>,
                loc STRUCT<lat DOUBLE, zone VARCHAR>
            > NULL,
            PRIMARY KEY (id),
            KEY k_at (at),
            INDEX k_name (name)
        )
        WITH (
            model = 'nested',
            sort_key = 'k_at'
        )
    "#;

    let plan = parse_create_table(sql).expect("valid nested SQL");
    let definition = compile_spec(plan.spec);
    assert_eq!(definition.value_mode(), ValueMode::Nested);
    assert_eq!(
        definition
            .key(definition.sort_key())
            .expect("sort key")
            .name,
        "k_at"
    );
    let value_field = definition.fields().last().expect("value field");
    assert_eq!(value_field.name, "value");
    assert!(value_field.nullable);
    let LogicalType::Struct { fields } = &value_field.logical_type else {
        panic!("nested value must compile to LogicalType::Struct");
    };
    assert_eq!(fields.len(), 5);
}

#[test]
fn omitted_model_derives_from_explicit_value_column() {
    let dynamic_plan =
        parse_create_table("CREATE TABLE events (id BIGINT PRIMARY KEY, note TEXT, value DYNAMIC)")
            .expect("explicit value DYNAMIC without WITH model");
    assert_eq!(dynamic_plan.spec.value.mode, ValueMode::Dynamic);
    assert!(dynamic_plan.spec.value.nullable);
    // Omitted NOT NULL on a PRIMARY KEY column defaults to NOT NULL per SQL standard.
    assert!(!dynamic_plan.spec.columns["id"].nullable);
    // Omitted NOT NULL on a regular column defaults to nullable per SQL standard.
    assert!(dynamic_plan.spec.columns["note"].nullable);

    let nested_plan = parse_create_table(
        "CREATE TABLE metrics (id BIGINT NOT NULL, value STRUCT<cpu DOUBLE> NOT NULL, PRIMARY KEY (id))",
    )
    .expect("explicit value STRUCT without WITH model");
    assert_eq!(nested_plan.spec.value.mode, ValueMode::Nested);
    assert!(!nested_plan.spec.value.nullable);
}

#[test]
fn key_role_options_and_empty_cluster_by_work() {
    let sql = r#"
        CREATE TABLE ledger (
            account VARBINARY NOT NULL,
            at TIMESTAMP(6) WITH TIME ZONE NOT NULL,
            seq INTEGER NOT NULL,
            CONSTRAINT identity PRIMARY KEY (account, at, seq),
            KEY part (account),
            value DYNAMIC NOT NULL
        )
        WITH (
            model = 'kv',
            partition_key = 'part',
            sort_by = 'at, seq',
            cluster_by = ''
        )
    "#;
    let plan = parse_create_table(sql).expect("valid ledger SQL");
    assert_eq!(plan.spec.primary_key, "identity");
    assert_eq!(plan.spec.partition_key.as_deref(), Some("part"));
    assert_eq!(plan.spec.sort_key.as_deref(), Some("sort"));
    assert_eq!(
        plan.spec
            .analytics
            .as_ref()
            .expect("analytics")
            .layout
            .cluster_by,
        Some(Vec::new())
    );
    let definition = compile_spec(plan.spec);
    let format = HistoryFormat::from_definition(&definition)
        .expect("format")
        .expect("analytics format");
    let cluster_names: Vec<&str> = format
        .layout()
        .cluster_fields()
        .iter()
        .map(|path| definition.resolve(path).expect("field").0.name.as_str())
        .collect();
    // Explicit empty cluster_by keeps only PK tie-break order.
    assert_eq!(cluster_names, vec!["account", "at", "seq"]);
}

#[test]
fn sql_type_aliases_and_case_insensitivity_compile() {
    let sql = r#"
        CREATE TABLE TYPES_TEST (
            k_bool BOOL NOT NULL,
            k_i32 INT4 NOT NULL,
            k_i64 INT8 NOT NULL,
            k_u64 UINT64 NOT NULL,
            k_utf8 UTF8 NOT NULL,
            k_bin BYTEA NOT NULL,
            k_ts TIMESTAMPTZ NOT NULL,
            k_dec NUMERIC(10) NOT NULL,
            c_f64 DOUBLE PRECISION,
            c_txt STRING,
            c_blob BLOB,
            c_ts2 TIMESTAMP_US_UTC,
            c_arr VARCHAR[],
            VALUE DYNAMIC
        , PRIMARY KEY (k_bool, k_i32, k_i64, k_u64, k_utf8, k_bin, k_ts, k_dec)
        )
    "#;
    let plan = parse_create_table(sql).expect("valid type aliases");
    let definition = compile_spec(plan.spec);
    assert_eq!(definition.name(), "types_test");
    let field_type = |name: &str| {
        &definition
            .fields()
            .iter()
            .find(|field| field.name == name)
            .expect("field present")
            .logical_type
    };
    assert_eq!(field_type("k_bool"), &LogicalType::Bool);
    assert_eq!(field_type("k_i32"), &LogicalType::Int32);
    assert_eq!(field_type("k_i64"), &LogicalType::Int64);
    assert_eq!(field_type("k_u64"), &LogicalType::Uint64);
    assert_eq!(field_type("k_utf8"), &LogicalType::Utf8);
    assert_eq!(field_type("k_bin"), &LogicalType::Binary);
    assert_eq!(field_type("k_ts"), &LogicalType::Timestamp);
    assert_eq!(
        field_type("k_dec"),
        &LogicalType::Decimal {
            precision: 10,
            scale: 0,
        }
    );
    assert_eq!(field_type("c_f64"), &LogicalType::Float64);
    assert_eq!(field_type("c_txt"), &LogicalType::Utf8);
    assert_eq!(field_type("c_blob"), &LogicalType::Binary);
    assert_eq!(field_type("c_ts2"), &LogicalType::Timestamp);
    assert_eq!(
        field_type("c_arr"),
        &LogicalType::List {
            element: Box::new(LogicalType::Utf8),
            element_nullable: true,
        }
    );
}

#[test]
fn invalid_declarations_and_model_conflicts_return_invalid_input() {
    let invalid_cases = [
        // Empty SQL or syntax error
        ("", "empty"),
        ("   ", "empty"),
        ("CREATE TABLE (", "SQL parse error"),
        // Ambiguous model: neither WITH (model = ...) nor `value` column
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR)",
            "table model is ambiguous",
        ),
        // Model `kv` rejects non-key static columns
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR, value DYNAMIC) WITH (model = 'kv')",
            "model `kv` does not allow non-key column",
        ),
        // Model vs value column type mismatches
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value STRUCT<a INT>) WITH (model = 'kv')",
            "model `kv` requires `value` to be DYNAMIC",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value STRUCT<a INT>) WITH (model = 'hybrid')",
            "model `hybrid` requires `value` to be DYNAMIC",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY) WITH (model = 'nested')",
            "model `nested` requires an explicit `value STRUCT<...>`",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (model = 'nested')",
            "model `nested` requires `value` to be STRUCT",
        ),
        // Conflicting value_nullable option
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (model = 'kv', value_nullable = true)",
            "value_nullable",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value STRUCT<a INT>) WITH (model = 'nested', value_nullable = true)",
            "value_nullable",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (value_nullable = true)",
            "value_nullable",
        ),
        // DYNAMIC on non-value or nested column
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, extra DYNAMIC, value DYNAMIC)",
            "DYNAMIC type is reserved",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value STRUCT<extra DYNAMIC>)",
            "DYNAMIC type is reserved",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, items ARRAY<DYNAMIC>, value DYNAMIC)",
            "DYNAMIC type is reserved",
        ),
        // Invalid `value` type
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value BIGINT)",
            "must have type DYNAMIC or STRUCT",
        ),
        // Missing or duplicate PRIMARY KEY, or NULL PK column
        (
            "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC)",
            "requires a PRIMARY KEY",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC, PRIMARY KEY (id))",
            "more than one PRIMARY KEY",
        ),
        (
            "CREATE TABLE t (id BIGINT NULL PRIMARY KEY, value DYNAMIC)",
            "PRIMARY KEY column `id` cannot be NULL",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL, k BIGINT NULL, value DYNAMIC, PRIMARY KEY (id), KEY by_k (k))",
            "nonnullable",
        ),
        // Partition key not a subset of PK
        (
            "CREATE TABLE t (id BIGINT NOT NULL, tenant VARCHAR NOT NULL, value DYNAMIC, PRIMARY KEY (id)) PARTITION BY (tenant)",
            "partition key must be a primary-key subset",
        ),
        // Conflicting clauses & options
        (
            "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id)) WITH (partition_key = 'pk') PARTITION BY (id)",
            "both PARTITION BY clause and WITH (partition_key",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id)) WITH (sort_key = 'pk', sort_by = 'id')",
            "both WITH (sort_key",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id)) WITH (cluster_by = 'id') CLUSTER BY (id)",
            "both CLUSTER BY clause and WITH (cluster_by",
        ),
        // Unknown or duplicate WITH option or model
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (unknown_opt = 'x')",
            "unknown WITH option",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (model = 'kv', model = 'kv')",
            "duplicate WITH option",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (model = 'relational')",
            "unknown table model",
        ),
        // Qualified table name
        (
            "CREATE TABLE db.events (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC)",
            "qualified table name",
        ),
        // Unnamed KEY
        (
            "CREATE TABLE t (id BIGINT NOT NULL, k INT NOT NULL, value DYNAMIC, PRIMARY KEY (id), KEY (k))",
            "explicit key name",
        ),
        // Unknown or duplicate bloom key
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (bloom_keys = 'missing')",
            "unknown key name",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) WITH (bloom_keys = 'pk, pk')",
            "duplicate key name",
        ),
        // Decimal without precision or invalid scale
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, d DECIMAL, value DYNAMIC)",
            "explicit precision",
        ),
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, d DECIMAL(4, 5), value DYNAMIC)",
            "decimal requires precision",
        ),
        // Duplicate columns
        (
            "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, a INT, A BIGINT, value DYNAMIC)",
            "duplicate column",
        ),
    ];

    for (sql, expected_reason) in invalid_cases {
        let error =
            parse_create_table(sql).expect_err(&format!("expected InvalidInput for: {sql}"));
        match error {
            CatalogError::InvalidInput(message) => assert!(
                message.contains(expected_reason),
                "unexpected InvalidInput for `{sql}`: got `{message}`, expected substring `{expected_reason}`"
            ),
            other => panic!("expected CatalogError::InvalidInput for `{sql}`, got {other:?}"),
        }
    }

    let oversized = format!(
        "CREATE TABLE t (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC) /* {} */",
        "a".repeat(SchemaLimits::default().max_definition_bytes + 1)
    );
    assert!(matches!(
        parse_create_table(&oversized),
        Err(CatalogError::InvalidInput(_))
    ));
}

#[test]
fn unsupported_sql_features_return_unsupported() {
    let unsupported_cases = [
        "SELECT 1",
        "CREATE TABLE a (id BIGINT PRIMARY KEY, value DYNAMIC); CREATE TABLE b (id BIGINT PRIMARY KEY, value DYNAMIC)",
        "CREATE EXTERNAL TABLE ext (id BIGINT) STORED AS PARQUET LOCATION '/tmp/ext'",
        "CREATE OR REPLACE TABLE t (id BIGINT PRIMARY KEY, value DYNAMIC)",
        "CREATE TEMPORARY TABLE t (id BIGINT PRIMARY KEY, value DYNAMIC)",
        "CREATE TABLE t AS SELECT 1 AS id",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, note VARCHAR(32), value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, score FLOAT, value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, raw BINARY(16), value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, at TIMESTAMP(3), value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, at TIMESTAMP WITHOUT TIME ZONE, value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, note VARCHAR DEFAULT 'x', value DYNAMIC)",
        "CREATE TABLE t (id BIGINT PRIMARY KEY, note VARCHAR UNIQUE, value DYNAMIC)",
        "CREATE TABLE t (id BIGINT NOT NULL, other BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id), FOREIGN KEY (other) REFERENCES p(id))",
        "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id), CHECK (id > 0))",
        "CREATE TABLE t (id BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY (id DESC))",
    ];

    for sql in unsupported_cases {
        let error = parse_create_table(sql).expect_err(&format!("expected Unsupported for: {sql}"));
        assert!(
            matches!(error, CatalogError::Unsupported(_)),
            "expected CatalogError::Unsupported for `{sql}`, got {error:?}"
        );
    }
}

#[tokio::test]
async fn database_create_table_sql_round_trips_writes_queries_checkpoint_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut cfg = publication_tests::configured(&dir);
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    let objects = Arc::new(Memory::default());
    let db = Database::initialize(objects.clone(), cfg.clone(), "ddl-sql-db".into())
        .await
        .expect("initialize database");

    let hybrid_sql = r#"
        CREATE TABLE static_events (
            id BIGINT NOT NULL PRIMARY KEY,
            price DECIMAL(12, 2),
            note VARCHAR,
            value DYNAMIC NULL
        )
        WITH (model = 'hybrid', bloom_keys = 'pk')
    "#;

    let created = db
        .create_table_sql(hybrid_sql, "op-create-hybrid")
        .await
        .expect("create hybrid table via SQL");
    assert!(created.created);

    // Idempotent retry with the same operation_id and same SQL returns the original receipt.
    let retry = db
        .create_table_sql(hybrid_sql, "op-create-hybrid")
        .await
        .expect("idempotent retry");
    assert_eq!(retry, created);

    // Reusing the same operation_id for a different SQL request conflicts.
    let conflict_reuse = db
        .create_table_sql(
            "CREATE TABLE other_table (id BIGINT NOT NULL PRIMARY KEY, value DYNAMIC)",
            "op-create-hybrid",
        )
        .await;
    assert!(matches!(conflict_reuse, Err(CatalogError::Conflict(_))));

    // Duplicate table creation without IF NOT EXISTS conflicts.
    let duplicate = db
        .create_table_sql(hybrid_sql, "op-create-hybrid-dup")
        .await;
    assert!(matches!(duplicate, Err(CatalogError::Conflict(_))));

    // CREATE TABLE IF NOT EXISTS succeeds without creating a new history.
    let if_not_exists = db
        .create_table_sql(
            r#"
            CREATE TABLE IF NOT EXISTS static_events (
                id BIGINT NOT NULL PRIMARY KEY,
                price DECIMAL(12, 2),
                note VARCHAR,
                value DYNAMIC NULL
            )
            WITH (model = 'hybrid', bloom_keys = 'pk')
            "#,
            "op-create-hybrid-ine",
        )
        .await
        .expect("IF NOT EXISTS should succeed");
    assert!(!if_not_exists.created);
    assert_eq!(if_not_exists.identity, created.identity);

    // Create a nested-model table via SQL as well.
    let nested_sql = r#"
        CREATE TABLE nested_metrics (
            id BIGINT NOT NULL,
            at BIGINT NOT NULL,
            value STRUCT<metric DOUBLE, label VARCHAR> NULL,
            PRIMARY KEY (id),
            KEY by_time (at)
        )
        WITH (model = 'nested', sort_key = 'by_time')
    "#;
    let nested_receipt = db
        .create_table_sql(nested_sql, "op-create-nested")
        .await
        .expect("create nested table via SQL");
    assert!(nested_receipt.created);

    // Write and query the hybrid table.
    let hybrid_table = db.writer(&created.identity).expect("hybrid writer");
    let hybrid_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("price", DataType::Decimal128(12, 2), true),
            Field::new("note", DataType::Utf8, true),
            Field::new("value", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
            Arc::new(
                Decimal128Array::from(vec![Some(1250), None])
                    .with_precision_and_scale(12, 2)
                    .expect("decimal"),
            ) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("ok"), Some("warn")])) as ArrayRef,
            Arc::new(StringArray::from(vec![Some("alpha"), Some("beta")])) as ArrayRef,
        ],
    )
    .expect("hybrid batch");
    let commit = hybrid_table
        .put(Put {
            records: hybrid_batch,
            timeout: None,
        })
        .await
        .expect("put hybrid");
    hybrid_table
        .await_indexed(commit.commit_point())
        .await
        .expect("queryable hybrid");
    hybrid_table
        .request_checkpoint()
        .expect("request checkpoint")
        .wait()
        .await
        .expect("checkpoint");
    hybrid_table
        .publish_checkpoint()
        .expect("publish checkpoint")
        .wait()
        .await
        .expect("publish");

    // Write and query the nested table (struct fields follow canonical BTreeMap order).
    let nested_table = db.writer(&nested_receipt.identity).expect("nested writer");
    let struct_array = StructArray::from(vec![
        (
            Arc::new(Field::new("label", DataType::Utf8, true)),
            Arc::new(StringArray::from(vec![Some("cpu")])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("metric", DataType::Float64, true)),
            Arc::new(Float64Array::from(vec![Some(42.5)])) as ArrayRef,
        ),
    ]);
    let nested_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("at", DataType::Int64, false),
            Field::new("value", struct_array.data_type().clone(), true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![10])) as ArrayRef,
            Arc::new(Int64Array::from(vec![100])) as ArrayRef,
            Arc::new(struct_array) as ArrayRef,
        ],
    )
    .expect("nested batch");
    let nested_commit = nested_table
        .put(Put {
            records: nested_batch,
            timeout: None,
        })
        .await
        .expect("put nested");
    nested_table
        .await_indexed(nested_commit.commit_point())
        .await
        .expect("queryable nested");

    // Close and reopen the database, then verify both SQL-created tables survive recovery.
    db.close().await.expect("close database");
    let reopened = Database::open(objects, cfg, "ddl-sql-db".into())
        .await
        .expect("reopen database");

    let reopened_hybrid = reopened
        .writer(&created.identity)
        .expect("reopened hybrid writer");
    let mut cursor = reopened_hybrid
        .query(QueryRequest::new(
            "SELECT id, price, note, try_variant_get(value, '$', 'STRING') AS v FROM static_events ORDER BY id",
        ))
        .await
        .expect("query hybrid");
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next().await.expect("next batch") {
        for row in 0..batch.num_rows() {
            let values: Vec<Option<String>> = (0..batch.num_columns())
                .map(|col| {
                    let array = batch.column(col);
                    (!array.is_null(row)).then(|| {
                        arrow_cast::display::array_value_to_string(array, row).expect("format cell")
                    })
                })
                .collect();
            rows.push(values);
        }
    }
    assert_eq!(
        rows,
        vec![
            vec![
                Some("1".into()),
                Some("12.50".into()),
                Some("ok".into()),
                Some("alpha".into()),
            ],
            vec![
                Some("2".into()),
                None,
                Some("warn".into()),
                Some("beta".into()),
            ],
        ]
    );

    let reopened_nested = reopened
        .writer(&nested_receipt.identity)
        .expect("reopened nested writer");
    let mut nested_cursor = reopened_nested
        .query(QueryRequest::new(
            "SELECT id, value.metric, value.label FROM nested_metrics ORDER BY id",
        ))
        .await
        .expect("query nested");
    let mut nested_rows = Vec::new();
    while let Some(batch) = nested_cursor.next().await.expect("next nested batch") {
        for row in 0..batch.num_rows() {
            let values: Vec<Option<String>> = (0..batch.num_columns())
                .map(|col| {
                    let array = batch.column(col);
                    (!array.is_null(row)).then(|| {
                        arrow_cast::display::array_value_to_string(array, row).expect("format cell")
                    })
                })
                .collect();
            nested_rows.push(values);
        }
    }
    assert_eq!(
        nested_rows,
        vec![vec![
            Some("10".into()),
            Some("42.5".into()),
            Some("cpu".into()),
        ]]
    );

    reopened.close().await.expect("close reopened database");
}

#[test]
fn unsupported_create_table_modifiers_never_disappear() {
    let clauses = [
        ("UNLOGGED", ""),
        ("", "SORTKEY (tag)"),
        ("", "CLUSTERED BY (id) INTO 8 BUCKETS"),
        ("", "PARTITIONED BY (day INT)"),
        ("", "STORED AS PARQUET"),
        ("", "DISTSTYLE EVEN"),
        ("", "DISTKEY (id)"),
        ("UNLOGGED", "CLUSTERED BY (id) INTO 8 BUCKETS SORTKEY (tag)"),
    ];
    let mut unexpected = Vec::new();
    for (modifier, clause) in clauses {
        let sql = format!(
            "CREATE {modifier} TABLE logs (id BIGINT PRIMARY KEY, tag TEXT NOT NULL, value DYNAMIC) {clause}"
        );
        match parse_create_table(&sql) {
            Err(CatalogError::Unsupported(_)) => {}
            result => unexpected.push((modifier, clause, result.err())),
        }
    }
    assert!(unexpected.is_empty(), "{unexpected:?}");
}
