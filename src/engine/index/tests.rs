use std::sync::Arc;

use arrow_array::types::Int8Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, DictionaryArray, Int32Array, Int64Array,
    NullArray, RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{Field, Schema};
use serde_json::json;

use super::*;
use crate::catalog::TableSpec;
use crate::common::config::SchemaLimits;
use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;

fn definition(column: serde_json::Value) -> TableDef {
    let spec = json!({"name":"events", "columns":{"key":column}, "keys":{"pk":["key"]}, "primary_key":"pk"});
    TableSpec::decode_json(
        &serde_json::to_vec(&spec).unwrap(),
        &SchemaLimits::default(),
    )
    .unwrap()
    .compile(
        TableHistory {
            table_id: "table".into(),
            history_id: "history".into(),
        },
        &SchemaLimits::default(),
    )
    .unwrap()
}

fn batch(keys: ArrayRef) -> RecordBatch {
    let rows = keys.len();
    // Column order differs from the catalog. The key codec does not convert value.
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("value", arrow_schema::DataType::Null, true),
            Field::new("key", keys.data_type().clone(), true),
        ])),
        vec![Arc::new(NullArray::new(rows)), keys],
    )
    .unwrap()
}

#[test]
fn typed_keys_follow_scalar_order_and_keep_all_mutations() {
    let fixtures: Vec<(serde_json::Value, ArrayRef)> = vec![
        (
            json!({"type":"bool"}),
            Arc::new(BooleanArray::from(vec![false, true])),
        ),
        (
            json!({"type":"int32"}),
            Arc::new(Int32Array::from(vec![i32::MIN, -1, 0, i32::MAX])),
        ),
        (
            json!({"type":"int64"}),
            Arc::new(Int64Array::from(vec![i64::MIN, -1, 0, i64::MAX])),
        ),
        (
            json!({"type":"uint64"}),
            Arc::new(UInt64Array::from(vec![0, u64::MAX])),
        ),
        (
            json!({"type":"utf8"}),
            Arc::new(StringArray::from(vec!["", "a", "a\0", "a\0b", "b"])),
        ),
        (
            json!({"type":"binary"}),
            Arc::new(BinaryArray::from_vec(vec![b"", b"\0", b"\0\xff", b"\xff"])),
        ),
        (
            json!({"type":"timestamp_us_utc"}),
            Arc::new(TimestampMicrosecondArray::from(vec![-1, 0, 1]).with_timezone("UTC")),
        ),
        (
            json!({"type":"decimal","precision":9,"scale":2}),
            Arc::new(
                Decimal128Array::from(vec![-999999999, -1, 0, 999999999])
                    .with_precision_and_scale(9, 2)
                    .unwrap(),
            ),
        ),
    ];
    let codec = KeyCodec::new(&SchemaLimits::default());
    for (spec, values) in fixtures {
        let definition = definition(spec);
        let batch = batch(values);
        let bound = codec.bind(&definition, &batch).unwrap();
        let keys = bound.encode_primary().unwrap();
        assert_eq!(
            codec.prepare(&definition, &batch, None).unwrap().primary(),
            keys
        );
        assert!(keys.windows(2).all(|pair| pair[0].key < pair[1].key));
        assert_eq!(bound.encode_row(0).unwrap().primary, keys[0].key);
    }
    let definition = definition(json!({"type":"int64"}));
    let batch = batch(Arc::new(Int64Array::from(vec![7, 9, 7])));
    let keys = codec
        .bind(&definition, &batch)
        .unwrap()
        .encode_primary()
        .unwrap();
    assert_eq!(
        keys.iter().map(|row| row.input_ordinal).collect::<Vec<_>>(),
        vec![0, 1, 2]
    );
    assert_eq!(keys[0].key, keys[2].key);
}

#[test]
fn dictionary_keys_use_logical_values_and_key_errors_remain_explicit() {
    let definition = definition(json!({"type":"utf8"}));
    let dictionary: DictionaryArray<Int8Type> =
        [Some("z"), Some("a"), Some("z")].into_iter().collect();
    let encoded = batch(Arc::new(dictionary));
    let plain = batch(Arc::new(StringArray::from(vec!["z", "a", "z"])));
    let codec = KeyCodec::new(&SchemaLimits::default());
    assert_eq!(
        codec
            .bind(&definition, &encoded)
            .unwrap()
            .encode_primary()
            .unwrap(),
        codec
            .bind(&definition, &plain)
            .unwrap()
            .encode_primary()
            .unwrap()
    );
    assert_eq!(
        codec
            .prepare(&definition, &encoded, None)
            .unwrap()
            .primary(),
        codec.prepare(&definition, &plain, None).unwrap().primary(),
    );
    let null = batch(Arc::new(StringArray::from(vec![None, Some("a")])));
    assert!(matches!(
        codec.bind(&definition, &null),
        Err(KeyError::InvalidInput(_))
    ));
    assert!(matches!(
        codec.bind_update_sizes(&definition, &null),
        Err(KeyError::InvalidInput(_))
    ));
    let bounded = KeyCodec::new(&SchemaLimits {
        max_key_bytes: 3,
        ..SchemaLimits::default()
    });
    assert!(matches!(
        bounded.bind(&definition, &plain).unwrap().encode_primary(),
        Err(KeyError::ResourceExhausted { .. })
    ));
}

#[test]
fn nested_locator_can_encode_but_cannot_measure_an_update() {
    use arrow_array::StructArray;

    use crate::common::schema::{Field as DeclaredField, LogicalType};
    let mut nested = definition(json!({"type":"int64"})).definition();
    let parent = &mut nested.fields[0];
    let child = DeclaredField {
        id: 99,
        name: "leaf".into(),
        logical_type: LogicalType::Int64,
        nullable: false,
    };
    parent.logical_type = LogicalType::Struct {
        fields: vec![child],
    };
    nested.keys[0].fields[0].0.push(99);
    nested.history_format = None;
    let definition = TableDef::new(nested, &SchemaLimits::default()).unwrap();
    let child: ArrayRef = Arc::new(Int64Array::from(vec![7]));
    let keys = StructArray::from(vec![(
        Arc::new(Field::new("leaf", child.data_type().clone(), false)),
        child,
    )]);
    let rows = batch(Arc::new(keys));
    let codec = KeyCodec::new(definition.limits());
    codec
        .bind(&definition, &rows)
        .unwrap()
        .encode_primary()
        .unwrap();
    assert_eq!(
        codec.prepare(&definition, &rows, None).unwrap().primary(),
        codec
            .bind(&definition, &rows)
            .unwrap()
            .encode_primary()
            .unwrap(),
    );
    assert!(matches!(
        codec.bind_update_sizes(&definition, &rows),
        Err(KeyError::InvalidInput("unknown stored nested key"))
    ));
}

#[test]
fn bounded_layout_encoding_stops_dictionary_expansion_before_allocating_all_keys() {
    let definition = definition(json!({"type":"utf8"}));
    let fields = definition
        .keys()
        .iter()
        .find(|key| key.id == definition.primary_key())
        .unwrap()
        .fields
        .clone();
    let layout = crate::common::schema::PhysicalLayout::restore(
        &definition,
        fields.clone(),
        fields,
        Vec::new(),
    )
    .unwrap();
    let value = "x".repeat(512);
    let dictionary: DictionaryArray<Int8Type> =
        std::iter::repeat_n(Some(value.as_str()), 4096).collect();
    let input = batch(Arc::new(dictionary));
    let codec = KeyCodec::new(&SchemaLimits::default());
    let mut visited = 0;
    let mut retained = 0;
    let result =
        codec.visit_layout_bounded(&definition, &input, &layout, 8192, 0, |primary, cluster| {
            visited += 1;
            retained += 2 * (primary.key.as_bytes().len() + cluster.key.as_bytes().len());
            assert!(retained <= 8192);
        });
    assert!(matches!(result, Err(KeyError::ResourceExhausted { .. })));
    assert_eq!(visited, 3);
    assert!(input.get_array_memory_size() < 8192);
}

#[test]
fn multi_key_put_reservation_bounds_snapshot_roots_without_secondary_maps() {
    use std::time::Instant;

    use arrow_array::Array;
    use arrow_schema::DataType;

    use crate::common::config::{self, WriteConfig};
    use crate::common::identity::RunId;
    use crate::common::schema::LogicalType;
    use crate::domain::key::KeyCodec;
    use crate::domain::record::{
        CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
    };
    use crate::storage::Retention;
    use crate::storage::runs::{RawRecord, RunPin};

    let compile = |spec: serde_json::Value| {
        TableSpec::decode_json(
            &serde_json::to_vec(&spec).unwrap(),
            &SchemaLimits::default(),
        )
        .unwrap()
        .compile(
            TableHistory {
                table_id: "table".into(),
                history_id: "history".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap()
    };
    let single_definition = compile(json!({
        "name": "single",
        "columns": {"id": {"type": "int64"}},
        "keys": {"pk": ["id"]},
        "primary_key": "pk"
    }));
    let eight_definition = compile(json!({
        "name": "eight",
        "columns": {
            "id": {"type": "int64"},
            "b": {"type": "bool"},
            "i32": {"type": "int32"},
            "u64": {"type": "uint64"},
            "dec": {"type": "decimal", "precision": 18, "scale": 4},
            "at": {"type": "timestamp_us_utc"},
            "raw": {"type": "binary"},
            "name": {"type": "utf8"}
        },
        "keys": {
            "pk": ["id"],
            "k_b": ["b"],
            "k_i32": ["i32"],
            "k_u64": ["u64"],
            "k_dec": ["dec"],
            "k_at": ["at"],
            "k_raw": ["raw"],
            "k_name": ["name"]
        },
        "primary_key": "pk"
    }));

    let single_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Null, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(NullArray::new(1)),
        ],
    )
    .unwrap();
    let decimal = Decimal128Array::from(vec![12345])
        .with_precision_and_scale(18, 4)
        .unwrap();
    let timestamp = TimestampMicrosecondArray::from(vec![*LogicalType::TIMESTAMP_MICROS.start()])
        .with_timezone("UTC");
    let eight_batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("b", DataType::Boolean, false),
            Field::new("i32", DataType::Int32, false),
            Field::new("u64", DataType::UInt64, false),
            Field::new("dec", decimal.data_type().clone(), false),
            Field::new("at", timestamp.data_type().clone(), false),
            Field::new("raw", DataType::Binary, false),
            Field::new("name", DataType::Utf8, false),
            Field::new("value", DataType::Null, true),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1])),
            Arc::new(BooleanArray::from(vec![true])),
            Arc::new(Int32Array::from(vec![7])),
            Arc::new(UInt64Array::from(vec![9])),
            Arc::new(decimal),
            Arc::new(timestamp),
            Arc::new(BinaryArray::from_vec(vec![b"ab"])),
            Arc::new(StringArray::from(vec!["alpha"])),
            Arc::new(NullArray::new(1)),
        ],
    )
    .unwrap();

    let key_bytes_for = |definition: &TableDef, batch: &RecordBatch| {
        let codec = KeyCodec::new(definition.limits());
        let bound = codec.bind(definition, batch).unwrap();
        let row = bound.encode_row(0).unwrap();
        row.primary.as_bytes().len() as u64
            + row.timeline.as_bytes().len() as u64
            + row
                .named
                .iter()
                .map(|(_, key)| key.as_bytes().len() as u64)
                .sum::<u64>()
            + row
                .fields
                .iter()
                .map(|(_, key)| key.as_bytes().len() as u64)
                .sum::<u64>()
    };
    let retained = 1_u64 << 30;
    let raw_retained = 512_u64 << 20;
    let single_key_bytes = key_bytes_for(&single_definition, &single_batch);
    let eight_key_bytes = key_bytes_for(&eight_definition, &eight_batch);
    let (single_state, single_scratch) =
        config::index_revision_cost(1, single_key_bytes, 1, 1, 1, retained, raw_retained);
    let (eight_state, eight_scratch) =
        config::index_revision_cost(1, eight_key_bytes, 8, 8, 1, retained, raw_retained);

    assert!(eight_state > single_state);
    assert!(eight_scratch > single_scratch);
    assert!(
        eight_state < (512 << 10),
        "eight-key snapshot uses primary/live/overlay maps, not per-field maps: eight_state={eight_state}"
    );

    let eight_codec = KeyCodec::new(eight_definition.limits());
    let primary = eight_codec
        .bind(&eight_definition, &eight_batch)
        .unwrap()
        .encode_primary()
        .unwrap()
        .pop()
        .unwrap()
        .key;
    let raw_bytes = 256_u64;
    let record = Arc::new(RawRecord {
        record: CommitRecord {
            csn: 1,
            schema_version: eight_definition.schema_version(),
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "eight-1".into(),
                effect_digest: None,
                request_digest: [0; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: 1,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations: vec![Mutation {
                    primary_key: primary.as_bytes().to_vec(),
                    kind: MutationKind::Put,
                    payload_row: Some(0),
                }],
                payload: Some(eight_batch),
            },
        },
        q_workspace: eight_scratch + raw_bytes,
        q_lease: None,
        run: RunId::fresh(),
        logical_bytes: raw_bytes,
        cumulative_bytes: raw_bytes,
        cumulative_remap: Default::default(),
        cumulative_mutations: 1,
        cumulative_results: 1,
        retention: Arc::new(Retention::new(None)),
        committed_at: Instant::now(),
        tail_bounds: std::sync::OnceLock::new(),
    });
    let pin = RunPin::from_records(eight_definition.identity().clone(), 0, [record]);
    let write_config = WriteConfig {
        index_workspace_bytes: eight_scratch + raw_bytes,
        ..Default::default()
    };
    let built = snapshot::build(
        &IndexSnapshot::empty(&eight_definition),
        &eight_definition,
        &pin,
        &write_config,
        || false,
    )
    .unwrap();
    assert_eq!(built.through, 1);
    assert!(
        built.roots.estimated_bytes() <= eight_state,
        "estimated_bytes {} exceeded eight_state {eight_state}",
        built.roots.estimated_bytes()
    );
}

#[test]
fn advancing_completion_uses_the_write_pool_past_12227_files() {
    let mut config = crate::common::config::KivoConfig::default();
    config.resources.memory_limit = Some(512 << 20);
    config.resources.local_disk_space = Some(8 << 30);
    config.resolve_resources().unwrap();
    let write = &config.write;
    for files in [12_226, 12_227, 1_000_000] {
        let (reserved, capacity) = IndexSnapshot::completion_bytes(write, files).unwrap();
        assert!(reserved <= write.index_handoff_bytes);
        assert_eq!(capacity, 12_226);
    }
}
