//! Declared PK types survive file projection and base-version replacement.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Int32Array, Int64Array, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};

use super::database::Database;
use super::exact;
use crate::api::{Put, QueryableTracker, ServiceLifecycle, Writer};
use crate::catalog::{CreateOptions, PhysicalLayoutSpec, TableSpec};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::LogIdentity;
use crate::common::schema::{
    Definition, Field as DeclaredField, FieldPath, KeyDef, LogicalType, TableDef, ValueMode,
};
use crate::domain::record::RecordBody;
use crate::index::{EncodedKey, KeyCodec};
use crate::object_store::ObjectKey;
use crate::storage::{pk_columns, relation};
use crate::wal::SchemaDefinition;
use crate::write::publication_tests::{self, Memory};
use crate::write::{WriteService, WriteTable, tests};

struct Fixture {
    owner: Owner,
    table: WriteTable,
    objects: Arc<Memory>,
    _directory: tempfile::TempDir,
}

enum Owner {
    Database(Database<Memory>),
    Writer(Arc<WriteService>),
}

impl Fixture {
    async fn new(column: serde_json::Value, primary: &str) -> Self {
        if primary == "id.leaf" {
            return Self::nested().await;
        }
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = false;
        let objects = Arc::new(Memory::default());
        let database = Database::initialize(objects.clone(), config, "pk-types".into())
            .await
            .unwrap();
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name": "pk_types", "columns": {"id": column},
            "keys": {"pk": [primary]}, "primary_key": "pk", "value": {"nullable": true}
        }))
        .unwrap();
        let created = database
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create-pk-types".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = database.writer(&created.identity).unwrap();
        Self {
            owner: Owner::Database(database),
            table,
            objects,
            _directory: directory,
        }
    }

    async fn nested() -> Self {
        // Catalog declarations expose top-level keys. The validated definition
        // and writer support nested paths, which this decoder test needs.
        let directory = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&directory);
        config.compaction.enabled = false;
        let definition = TableDef::new(
            Definition {
                format_version: 1,
                identity: LogIdentity {
                    table_id: "nested_pk".into(),
                    history_epoch: "history".into(),
                },
                name: "nested_pk".into(),
                definition_version: 1,
                schema_version: 1,
                fields: vec![
                    DeclaredField {
                        id: 1,
                        name: "id".into(),
                        nullable: false,
                        logical_type: LogicalType::Struct {
                            fields: vec![DeclaredField {
                                id: 2,
                                name: "leaf".into(),
                                nullable: false,
                                logical_type: LogicalType::Utf8,
                            }],
                        },
                    },
                    DeclaredField {
                        id: 3,
                        name: "value".into(),
                        nullable: true,
                        logical_type: LogicalType::Dynamic,
                    },
                ],
                keys: vec![KeyDef {
                    id: 1,
                    name: "pk".into(),
                    fields: vec![FieldPath(vec![1, 2])],
                }],
                primary_key: 1,
                partition_key: None,
                sort_key: 1,
                value_mode: ValueMode::Dynamic,
                fingerprint: [1; 32],
                history_format: None,
            },
            &crate::format::HistoryFormat::schema_limits(
                &AnalyticsFormatLimits::correctness_profile(),
            )
            .unwrap(),
        )
        .unwrap();
        let layout = PhysicalLayoutSpec::default().compile(&definition).unwrap();
        let definition = Arc::new(
            crate::format::HistoryFormat::bind_table(
                definition,
                layout,
                AnalyticsFormatLimits::correctness_profile(),
            )
            .unwrap(),
        );
        let (_, service, _) = tests::fixture(&config, &[]).await;
        service
            .wal
            .create_history(
                definition.identity().clone(),
                SchemaDefinition {
                    format_version: 1,
                    definition: serde_json::to_value(definition.as_ref()).unwrap(),
                },
            )
            .await
            .unwrap();
        let table = WriteTable::prepared(definition, service.clone());
        table.activate().unwrap();
        let objects = publication_tests::bind(&table, &config).await;
        Self {
            owner: Owner::Writer(service),
            table,
            objects,
            _directory: directory,
        }
    }

    async fn close(&self) -> Result<(), String> {
        match &self.owner {
            Owner::Database(database) => database
                .close()
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
            Owner::Writer(service) => {
                let table = self.table.close().await.map_err(|error| error.to_string());
                let wal = service.wal.close().await.map_err(|error| error.to_string());
                table.and(wal)
            }
        }
    }

    async fn checkpoint(&self) {
        self.table
            .request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        self.table
            .publish_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap();
        self.table.discard_local_checkpoint().await.unwrap();
    }
}

fn batch(values: ArrayRef) -> Put {
    let rows = values.len();
    Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", values.data_type().clone(), false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                values,
                Arc::new(StringArray::from(vec![None::<&str>; rows])),
            ],
        )
        .unwrap(),
        timeout: None,
    }
}

async fn update_base(column: serde_json::Value, values: ArrayRef) {
    let fixture = Fixture::new(column, "id").await;
    let first = fixture.table.put(batch(values.clone())).await.unwrap();
    fixture
        .table
        .await_queryable(first.revision())
        .await
        .unwrap();
    fixture.checkpoint().await;
    let view = fixture.table.read_view().unwrap();
    assert!(
        view.roots().primary().is_empty(),
        "the old PK must be in base"
    );
    let directory = view.directories().unwrap();
    directory.validate_pk_coverage().unwrap();
    let incomplete = exact::changed_files(directory, false, false);
    assert!(matches!(
        incomplete.validate_pk_coverage(),
        Err(crate::domain::error::EngineError::Corruption { .. })
    ));
    drop(view);

    let second = fixture.table.put(batch(values)).await.unwrap();
    fixture
        .table
        .await_queryable(second.revision())
        .await
        .unwrap();
    fixture.close().await.unwrap();
}

// Real checkpoint and Q executors run concurrently with the test runtime.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utf8_base_update_reaches_queryable() {
    update_base(
        serde_json::json!({"type": "utf8"}),
        Arc::new(StringArray::from(vec!["k"])),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_base_update_reaches_queryable() {
    update_base(
        serde_json::json!({"type": "binary"}),
        Arc::new(BinaryArray::from_vec(vec![b"k"])),
    )
    .await;
}

async fn check_types(column: serde_json::Value, values: ArrayRef, primary: &str) {
    let fixture = Fixture::new(column, primary).await;
    let definition = fixture.table.inner.definition.clone();
    let result = fixture.table.put(batch(values)).await.unwrap();
    let token = result.revision();
    let pin = fixture
        .table
        .pin_ingested(token.revision - 1, token.revision)
        .unwrap();
    let mut expected = BTreeMap::new();
    for raw in pin.records() {
        let RecordBody::Data { mutations, .. } = &raw.record.body else {
            panic!("Put must produce a Data record");
        };
        for (ordinal, mutation) in mutations.iter().enumerate() {
            expected.insert(
                (raw.record.revision, ordinal as u64),
                EncodedKey::from_record(&mutation.primary_key).unwrap(),
            );
        }
    }
    drop(pin);
    fixture.table.await_queryable(token).await.unwrap();
    fixture.checkpoint().await;
    let view = fixture.table.read_view().unwrap();
    let layout = view.history_format().unwrap().layout().clone();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    drop(view);
    let mut decoded = Vec::new();
    for file in files {
        let object = fixture.objects.objects.lock().unwrap()
            [&ObjectKey::new(file.data().data().key()).unwrap()]
            .clone();
        decoded.push(
            pk_columns::decode(
                object.bytes.as_slice().to_vec(),
                &definition,
                &layout,
                file.data().row_count(),
                1 << 20,
            )
            .await
            .unwrap(),
        );
    }
    fixture.close().await.unwrap();
    let codec = KeyCodec::new(definition.limits());
    for records in decoded {
        let primary_count = layout.primary_fields().len();
        assert_eq!(records.num_columns(), primary_count + 2);
        for (index, path) in layout.primary_fields().iter().enumerate() {
            let declared = &definition.resolve(path).unwrap().0.logical_type;
            let expected_type = relation::arrow_type(declared);
            let field = records.schema().field(index).clone();
            println!(
                "PK_COLUMN declared={declared:?} actual={:?} expected={expected_type:?} rows={}",
                field.data_type(),
                records.num_rows()
            );
            assert_eq!(
                field.data_type(),
                &expected_type,
                "PK leaf must use its declared Arrow type"
            );
            assert_eq!(field.name(), &format!("pk_{index}"));
            assert!(!field.is_nullable());
            assert_eq!(records.column(index).null_count(), 0);
        }
        for (index, name) in [pk_columns::REVISION, pk_columns::MUTATION]
            .into_iter()
            .enumerate()
        {
            let field = records.schema().field(primary_count + index).clone();
            assert_eq!(field.name(), name);
            assert_eq!(field.data_type(), &DataType::UInt64);
            assert!(!field.is_nullable());
        }
        let bound = codec
            .bind_projected_primary(
                &definition,
                &layout,
                &records.columns()[..primary_count],
                records.num_rows(),
            )
            .unwrap();
        let revisions = records
            .column(primary_count)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let ordinals = records
            .column(primary_count + 1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        for row in 0..records.num_rows() {
            let wanted = expected
                .remove(&(revisions.value(row), ordinals.value(row)))
                .expect("each physical row has one decided mutation");
            assert_eq!(
                bound.primary_at(row).unwrap(),
                wanted,
                "projected PK bytes must equal the decided mutation"
            );
        }
    }
    assert!(
        expected.is_empty(),
        "every decided mutation must be checked"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bool_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"bool"}),
        Arc::new(BooleanArray::from(vec![true, false])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int32_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"int32"}),
        Arc::new(Int32Array::from(vec![i32::MAX, 0, -1, i32::MIN])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn int64_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"int64"}),
        Arc::new(Int64Array::from(vec![i64::MAX, 0, -1, i64::MIN])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn uint64_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"uint64"}),
        Arc::new(UInt64Array::from(vec![u64::MAX, 0])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn utf8_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"utf8"}),
        Arc::new(StringArray::from(vec![
            "\u{10ffff}",
            "a\0b",
            "a\0",
            "a",
            "\0",
            "",
        ])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn binary_pk_columns_use_declared_type() {
    // Singleton and multi-value files can choose different Vortex encodings.
    check_types(
        serde_json::json!({"type":"binary"}),
        Arc::new(BinaryArray::from_vec(vec![b"k"])),
        "id",
    )
    .await;
    check_types(
        serde_json::json!({"type":"binary"}),
        Arc::new(BinaryArray::from_vec(vec![b"\xff", b"\0\xff", b"\0", b""])),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn timestamp_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"timestamp_us_utc"}),
        Arc::new(
            TimestampMicrosecondArray::from(vec![
                *LogicalType::TIMESTAMP_MICROS.end(),
                1,
                0,
                -1,
                *LogicalType::TIMESTAMP_MICROS.start(),
            ])
            .with_timezone("UTC"),
        ),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn decimal_pk_columns_use_declared_type() {
    check_types(
        serde_json::json!({"type":"decimal", "precision":38, "scale":2}),
        Arc::new(
            Decimal128Array::from(vec![10_i128.pow(38) - 1, 0, -1, -(10_i128.pow(38) - 1)])
                .with_precision_and_scale(38, 2)
                .unwrap(),
        ),
        "id",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn nested_pk_columns_use_declared_type() {
    let values = StructArray::new(
        vec![Field::new("leaf", DataType::Utf8, false)].into(),
        vec![Arc::new(StringArray::from(vec![
            "\u{10ffff}",
            "a\0b",
            "\0",
            "",
        ]))],
        None,
    );
    check_types(
        serde_json::json!({"type":"struct", "fields":{"leaf":{"type":"utf8"}}}),
        Arc::new(values),
        "id.leaf",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn correctness_nested_dictionary_key_is_persisted_as_declared() {
    use arrow_array::types::Int8Type;
    use arrow_array::{Array, DictionaryArray};
    let leaf: DictionaryArray<Int8Type> = ["z", "a", "z"].into_iter().collect();
    let keys = StructArray::new(
        vec![Field::new("leaf", leaf.data_type().clone(), false)].into(),
        vec![Arc::new(leaf)],
        None,
    );
    let fixture = Fixture::nested().await;
    let input = batch(Arc::new(keys));
    let plain = batch(Arc::new(StructArray::new(
        vec![Field::new("leaf", DataType::Utf8, false)].into(),
        vec![Arc::new(StringArray::from(vec!["z", "a", "z"]))],
        None,
    )));
    let definition = &fixture.table.inner.definition;
    let config = &fixture.table.inner.service.config.dynamic;
    let (_, _, digest) = crate::write::input::prepare(definition, plain.records, config).unwrap();
    let (normalized, _, actual) =
        crate::write::input::prepare(definition, input.records.clone(), config).unwrap();
    assert_eq!(actual, digest);
    let keys = normalized
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert_eq!(keys.column(0).data_type(), &DataType::Utf8);
    let r = fixture.table.put(input).await.unwrap();
    fixture.table.await_queryable(r.revision()).await.unwrap();
    fixture.checkpoint().await;
    assert_eq!(fixture.table.progress().unwrap().checkpoint(), r.revision());
    fixture.close().await.unwrap();
}
