//! Conservative file pruning metadata. All entry payloads use Arrow IPC.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, StructArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};

use super::super::{bound, corrupt};
use crate::common::config::ArtifactCaps;
use crate::common::schema::{Field as DeclaredField, FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::format::zonemap::{self, Statistic};
use crate::storage::shredding::statistics as dynamic;

/// One row per file, with original Arrow scalar types. Field identities, not
/// display names, bind nested statistics across schema renames.
pub(crate) fn statistics(
    definition: &TableDef,
    rows: &RecordBatch,
    caps: ArtifactCaps,
    layout: Option<&DataType>,
    packed: Option<&[u8]>,
) -> Result<RecordBatch, EngineError> {
    let batch = collect(definition, rows, caps, layout, packed)?;
    let schema = statistics_schema(definition);
    if batch.schema_ref().fields() != schema.fields() {
        return Err(corrupt("statistics type binding"));
    }
    batch.with_schema(schema).map_err(corrupt)
}

/// Include prior endpoints in the same typed comparison as new values.
/// A missing endpoint stays unknown. Consumers mask null counts and nested
/// bounds while a block replacement is active.
pub(crate) fn widened(
    def: &TableDef,
    prior: &RecordBatch,
    rows: &RecordBatch,
    caps: ArtifactCaps,
) -> Result<RecordBatch, EngineError> {
    let field = def
        .fields()
        .iter()
        .find(|f| f.name == *rows.schema_ref().field(0).name())
        .ok_or_else(|| corrupt("patch statistics field"))?;
    let mut values = prior.columns().to_vec();
    let schema = prior.schema();
    let column = rows.column(0);
    if let Ok(i) = schema.index_of(&format!("max_bytes_{}", field.id)) {
        let old = values[i]
            .as_primitive::<arrow_array::types::UInt64Type>()
            .value(0);
        values[i] = Arc::new(UInt64Array::from(vec![
            old.max(crate::storage::analytics::ceiling::maximum(column)),
        ]));
    }
    if matches!(field.logical_type, LogicalType::Dynamic) {
        let i = schema.index_of(dynamic::COLUMN).map_err(corrupt)?;
        values[i] = arrow_array::new_null_array(values[i].data_type(), 1);
    } else if let Ok(i) = schema.index_of(&format!("min_{}", field.id))
        && values[i].is_valid(0)
    {
        let joined = arrow_select::concat::concat(&[
            values[i].as_ref(),
            values[i + 1].as_ref(),
            column.as_ref(),
        ])
        .map_err(corrupt)?;
        let sample = RecordBatch::try_new(rows.schema(), vec![joined]).map_err(corrupt)?;
        let changed = collect(def, &sample, caps, None, None)?;
        values[i] = changed.column(0).clone();
        values[i + 1] = changed.column(1).clone();
    }
    RecordBatch::try_new(schema, values).map_err(corrupt)
}

fn collect(
    definition: &TableDef,
    rows: &RecordBatch,
    caps: ArtifactCaps,
    layout: Option<&DataType>,
    packed: Option<&[u8]>,
) -> Result<RecordBatch, EngineError> {
    struct Extremum {
        key: Vec<u8>,
        row: u64,
    }
    struct Collector {
        fields: Vec<Field>,
        arrays: Vec<ArrayRef>,
        key_cap: usize,
    }
    impl Collector {
        fn field(
            &mut self,
            declared: &DeclaredField,
            array: &ArrayRef,
            path: &mut Vec<u64>,
            parents: &mut Vec<ArrayRef>,
        ) -> Result<(), EngineError> {
            path.push(declared.id);
            if let LogicalType::Struct { fields } = &declared.logical_type {
                let structure = array
                    .as_any()
                    .downcast_ref::<StructArray>()
                    .ok_or_else(|| corrupt("statistics struct type"))?;
                parents.push(array.clone());
                for field in fields {
                    let child = structure
                        .column_by_name(&field.name)
                        .ok_or_else(|| corrupt("statistics missing child"))?;
                    self.field(field, child, path, parents)?;
                }
                parents.pop();
            } else if declared.logical_type.is_key_type() {
                let mut nulls = 0;
                let mut minimum: Option<Extremum> = None;
                let mut maximum: Option<Extremum> = None;
                let mut comparable = true;
                let mut encoder: Option<crate::index::ScalarEncoder<'_>> = None;
                let mut scratch = Vec::new();
                for row in 0..array.len() {
                    if array.is_null(row) || parents.iter().any(|p| p.is_null(row)) {
                        nulls += 1;
                        continue;
                    }
                    if !comparable {
                        continue;
                    }
                    let bound = match encoder.as_ref() {
                        Some(bound) => bound,
                        None => match crate::index::ScalarEncoder::bind(
                            array.as_ref(),
                            &declared.logical_type,
                        ) {
                            Ok(bound) => encoder.insert(bound),
                            Err(
                                crate::index::KeyError::ResourceExhausted { .. }
                                | crate::index::KeyError::Unsupported(_),
                            ) => {
                                comparable = false;
                                minimum = None;
                                maximum = None;
                                continue;
                            }
                            Err(error) => return Err(super::super::key_error(error)),
                        },
                    };
                    match bound.encode_into(row, self.key_cap, &mut scratch) {
                        Ok(()) => {
                            if let Some(current) = minimum.as_mut() {
                                if scratch.as_slice() < current.key.as_slice() {
                                    current.key.clone_from(&scratch);
                                    current.row = row as u64;
                                }
                            } else {
                                minimum = Some(Extremum {
                                    key: scratch.clone(),
                                    row: row as u64,
                                });
                            }
                            if let Some(current) = maximum.as_mut() {
                                if scratch.as_slice() > current.key.as_slice() {
                                    current.key.clone_from(&scratch);
                                    current.row = row as u64;
                                }
                            } else {
                                maximum = Some(Extremum {
                                    key: scratch.clone(),
                                    row: row as u64,
                                });
                            }
                        }
                        Err(
                            crate::index::KeyError::ResourceExhausted { .. }
                            | crate::index::KeyError::Unsupported(_),
                        ) => {
                            comparable = false;
                            minimum = None;
                            maximum = None;
                        }
                        Err(error) => return Err(super::super::key_error(error)),
                    }
                }
                let field_path = FieldPath(path.clone());
                for (kind, value) in [(Statistic::Min, minimum), (Statistic::Max, maximum)] {
                    self.fields.push(Field::new(
                        zonemap::statistic_name(kind, &field_path),
                        array.data_type().clone(),
                        true,
                    ));
                    let indices = UInt64Array::from(vec![value.map(|value| value.row)]);
                    self.arrays.push(
                        arrow_select::take::take(array.as_ref(), &indices, None)
                            .map_err(corrupt)?,
                    );
                }
                self.fields.push(Field::new(
                    zonemap::statistic_name(Statistic::Nulls, &field_path),
                    DataType::UInt64,
                    false,
                ));
                self.arrays.push(Arc::new(UInt64Array::from(vec![nulls])));
            }
            path.pop();
            Ok(())
        }
    }
    let mut collector = Collector {
        fields: Vec::new(),
        arrays: Vec::new(),
        key_cap: definition
            .limits()
            .max_key_bytes
            .min((caps.decoded / 16) as usize),
    };
    for field in definition.fields() {
        let Some(array) = rows.column_by_name(&field.name) else {
            continue;
        };
        collector.field(field, array, &mut Vec::new(), &mut Vec::new())?;
    }
    for field in definition.fields() {
        let Some(array) = rows.column_by_name(&field.name) else {
            continue;
        };
        if crate::storage::analytics::ceiling::variable(&field.logical_type) {
            collector.fields.push(maximum_field(field.id));
            collector.arrays.push(Arc::new(UInt64Array::from(vec![
                crate::storage::analytics::ceiling::maximum(array),
            ])));
        }
    }
    if let Some((_, f)) = definition
        .fields()
        .iter()
        .enumerate()
        .find(|(_, f)| matches!(f.logical_type, LogicalType::Dynamic))
        && let Some(column) = rows.column_by_name(&f.name)
    {
        let fallback;
        let payload = match (packed, layout) {
            (None, Some(layout)) => {
                fallback =
                    dynamic::collect(layout, column, dynamic::capacity(caps)).map_err(corrupt)?;
                Some(fallback.as_slice())
            }
            _ => packed,
        };
        collector
            .fields
            .push(Field::new(dynamic::COLUMN, DataType::Binary, true));
        collector.arrays.push(Arc::new(BinaryArray::from(vec![
            payload.filter(|b| !b.is_empty()),
        ])));
    }
    let schema = Arc::new(Schema::new(collector.fields));
    // A projection containing only non-key fixed scalars has no statistic
    // columns. Its domain is still the one file being refreshed.
    let batch = RecordBatch::try_new_with_options(
        schema,
        collector.arrays,
        &arrow_array::RecordBatchOptions::new().with_row_count(Some(1)),
    )
    .map_err(corrupt)?;
    bound(
        "file statistics",
        batch.get_array_memory_size() as u64,
        caps.decoded,
    )?;
    Ok(batch)
}

/// Fixed logical file-boundary spacing; it does not describe Vortex blocks.
const ANALYTICS_SPARSE_ROWS: usize = 8192;

/// Last entry is the exclusive file end. Equal adjacent tuples deliberately
/// overlap; a future reader must include every interval with a matching bound.
pub(crate) fn sparse(rows: &[super::sort::Row]) -> Result<RecordBatch, EngineError> {
    let mut starts = Vec::new();
    let mut keys = Vec::new();
    for (ordinal, row) in rows.iter().enumerate().step_by(ANALYTICS_SPARSE_ROWS) {
        starts.push(ordinal as u64);
        keys.push(row.cluster.as_slice());
    }
    if let Some(last) = rows.last() {
        starts.push(rows.len() as u64);
        keys.push(&last.cluster);
    }
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("ordinal", DataType::UInt64, false),
                Field::new("cluster", DataType::Binary, false),
            ],
            std::collections::HashMap::from([(
                "kivodb.format".into(),
                "analytics-sparse/1".into(),
            )]),
        )),
        vec![
            Arc::new(UInt64Array::from(starts)),
            Arc::new(BinaryArray::from_iter_values(keys)),
        ],
    )
    .map_err(corrupt)
}

pub(crate) fn ipc(batch: &RecordBatch, caps: ArtifactCaps) -> Result<Vec<u8>, EngineError> {
    bound(
        "file metadata decoded bytes",
        batch.get_array_memory_size() as u64,
        caps.decoded,
    )?;
    struct Sink {
        bytes: Vec<u8>,
        cap: u64,
    }
    impl std::io::Write for Sink {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() as u64 > self.cap.saturating_sub(self.bytes.len() as u64) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::StorageFull,
                    "metadata cap",
                ));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink {
        bytes: Vec::new(),
        cap: caps.encoded,
    };
    let ipc_error = |error: arrow_schema::ArrowError| {
        if let arrow_schema::ArrowError::IoError(_, source) = &error
            && source.kind() == std::io::ErrorKind::StorageFull
        {
            return super::super::capacity(
                "metadata encoded bytes",
                caps.encoded.saturating_add(1),
                caps.encoded,
            );
        }
        corrupt(error)
    };
    let mut writer =
        arrow_ipc::writer::FileWriter::try_new(&mut sink, &batch.schema()).map_err(&ipc_error)?;
    writer.write(batch).map_err(&ipc_error)?;
    writer.finish().map_err(ipc_error)?;
    drop(writer);
    Ok(sink.bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn sparse_duplicate_boundaries_include_file_end_and_bloom_has_no_false_negatives() {
        let rows = (0..16385)
            .map(|i| super::super::sort::Row {
                cluster: vec![1],
                primary: vec![i as u8],
                csn: 1,
                mutation: i,
                payload_row: i,
            })
            .collect::<Vec<_>>();
        let batch = sparse(&rows).unwrap();
        let ordinals = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(ordinals.values().as_ref(), &[0, 8192, 16384, 16385]);
        let keys = (0u64..10000)
            .map(|n| n.to_be_bytes().to_vec())
            .collect::<Vec<_>>();
        let encoded =
            zonemap::bloom::encode(keys.len() as u64, keys.iter().cloned().map(Ok), 1 << 20)
                .unwrap();
        assert_eq!(&encoded[..8], b"KIVOBL01");
        let hashes = u32::from_le_bytes(encoded[8..12].try_into().unwrap());
        let count = u64::from_le_bytes(encoded[12..20].try_into().unwrap()) as usize;
        assert_eq!(encoded.len(), 20 + count * 8);
        let words = encoded[20..]
            .chunks_exact(8)
            .map(|b| u64::from_le_bytes(b.try_into().unwrap()))
            .collect();
        let filter = fastbloom::BloomFilter::from_vec(words)
            .seed(&0)
            .hashes(hashes);
        for key in keys {
            let digest = crate::object_store::digest(&key);
            assert!(filter.contains_hash(u64::from_le_bytes(digest[..8].try_into().unwrap())));
        }
        assert!(zonemap::bloom::encode(u64::MAX, std::iter::empty(), 1).is_err());
    }
}

#[cfg(test)]
mod statistics_tests {
    use super::*;
    #[test]
    fn scalar_extrema_use_typed_order_and_parent_nulls() {
        let spec:crate::catalog::TableSpec=serde_json::from_value(serde_json::json!({"name":"stats","columns":{"id":{"type":"uint64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"nested","nullable":true,"fields":{"s":{"type":"int64","nullable":true}}}})).unwrap();
        let definition = spec
            .compile(
                crate::api::TableHistory {
                    table_id: "t".into(),
                    history_id: "h".into(),
                },
                &Default::default(),
            )
            .unwrap();
        let fields = vec![Arc::new(Field::new("s", DataType::Int64, true))];
        let value = StructArray::new(
            fields.clone().into(),
            vec![Arc::new(arrow_array::Int64Array::from(vec![
                Some(i64::MAX),
                Some(i64::MIN),
                None,
            ]))],
            Some(arrow_buffer::NullBuffer::from(vec![true, false, true])),
        );
        let rows = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new("value", DataType::Struct(fields.into()), true),
            ])),
            vec![
                Arc::new(UInt64Array::from(vec![u64::MAX, 0, 1])),
                Arc::new(value),
            ],
        )
        .unwrap();
        let stats = statistics(
            &definition,
            &rows,
            crate::common::config::AnalyticsFormatLimits::correctness_profile().file_descriptor,
            None,
            None,
        )
        .unwrap();
        assert_eq!(stats.num_rows(), 1);
        let minimum = stats
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let maximum = stats
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(minimum.value(0), 0);
        assert_eq!(maximum.value(0), u64::MAX);
        let nulls = stats
            .column(5)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        assert_eq!(nulls.value(0), 2);
        let minimum = stats
            .column(3)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        let maximum = stats
            .column(4)
            .as_any()
            .downcast_ref::<arrow_array::Int64Array>()
            .unwrap();
        assert_eq!(minimum.value(0), i64::MAX);
        assert_eq!(maximum.value(0), i64::MAX);
        use crate::storage::analytics::{DataFileRef, ObjectKind, ObjectRef, zonemap};
        let reference = |kind| {
            Arc::new(
                ObjectRef::new(
                    "rust-analytics-1/checkpoint/test/fixture".into(),
                    "v1".into(),
                    64,
                    [1; 32],
                    kind,
                )
                .unwrap(),
            )
        };
        let layout =
            zonemap::Layout::new("t", "h", statistics_schema(&definition), vec![]).unwrap();
        let entry = zonemap::Entry {
            file: Arc::new(
                DataFileRef::new(
                    "file".into(),
                    reference(ObjectKind::Data),
                    rows.num_rows() as u64,
                    [2; 32],
                    1,
                    [3; 32],
                    vec![0],
                    vec![255],
                    reference(ObjectKind::FileMetadata),
                    64,
                )
                .unwrap(),
            ),
            sparse: reference(ObjectKind::Sparse),
            blooms: Default::default(),
            patches: Default::default(),
            pk_covered: true,
            statistics: stats.clone(),
        };
        let shard = zonemap::Shard::build(&layout, &[entry]).unwrap();
        let caps = crate::common::config::AnalyticsFormatLimits::correctness_profile().zonemap;
        let bytes = shard.encode(caps).unwrap();
        let object = ObjectRef::new(
            "rust-analytics-1/checkpoint/test/shard".into(),
            "v1".into(),
            bytes.len() as u64,
            crate::object_store::digest(&bytes),
            ObjectKind::FileMetadata,
        )
        .unwrap();
        let restored = zonemap::Shard::decode(bytes.into(), &object, &layout, caps, 4096).unwrap();
        let actual = restored.entry(&layout, 0, 64).unwrap().statistics;
        assert_eq!(actual, stats);
        assert_eq!(actual.column(0).data_type(), &DataType::UInt64);
        assert_eq!(actual.column(3).data_type(), &DataType::Int64);
    }

    #[test]
    fn named_key_bloom_matches_full_row_encode_byte_for_byte() {
        use crate::index::KeyCodec;

        let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
            "name": "bloom_equiv",
            "columns": {
                "id": {"type": "int64"},
                "tenant": {"type": "utf8"},
                "device": {"type": "utf8"}
            },
            "keys": {
                "pk": ["id"],
                "by_tenant": ["tenant"],
                "by_device": ["device"]
            },
            "primary_key": "pk",
            "value": {"mode": "nested", "nullable": true, "fields": {"dummy": {"type": "int32", "nullable": true}}}
        }))
        .unwrap();
        let definition = spec
            .compile(
                crate::api::TableHistory {
                    table_id: "t".into(),
                    history_id: "h".into(),
                },
                &Default::default(),
            )
            .unwrap();
        let tenant_key = definition
            .keys()
            .iter()
            .find(|k| k.name == "by_tenant")
            .unwrap()
            .id;
        let dummy_field = Arc::new(Field::new("dummy", DataType::Int32, true));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tenant", DataType::Utf8, false),
            Field::new("device", DataType::Utf8, false),
            Field::new(
                "value",
                DataType::Struct(vec![dummy_field.clone()].into()),
                true,
            ),
        ]));
        let value_col = StructArray::new(
            vec![dummy_field].into(),
            vec![Arc::new(arrow_array::Int32Array::from(vec![
                Some(1),
                Some(2),
                Some(3),
                Some(4),
            ]))],
            None,
        );
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::Int64Array::from(vec![10, 20, 30, 40])),
                Arc::new(arrow_array::StringArray::from(vec![
                    "alpha",
                    "beta\0zero",
                    "gamma",
                    "alpha",
                ])),
                Arc::new(arrow_array::StringArray::from(vec!["d1", "d2", "d3", "d4"])),
                Arc::new(value_col),
            ],
        )
        .unwrap();
        let codec = KeyCodec::new(definition.limits());
        let bound = codec.bind(&definition, &batch).unwrap();

        let reference_keys = (0..batch.num_rows()).map(|row| {
            let encoded = bound.encode_row(row as u64).unwrap();
            let (_, key) = encoded
                .named
                .into_iter()
                .find(|(id, _)| *id == tenant_key)
                .unwrap();
            Ok(key.as_bytes().to_vec())
        });
        let reference =
            zonemap::bloom::encode(batch.num_rows() as u64, reference_keys, 1 << 20).unwrap();

        let mut scratch = Vec::new();
        let fast = zonemap::bloom::encode_with(batch.num_rows() as u64, 1 << 20, |insert| {
            for row in 0..batch.num_rows() {
                bound
                    .encode_named_key_into(tenant_key, row, &mut scratch)
                    .unwrap();
                insert(&scratch);
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(fast, reference);
    }

    #[test]
    fn scalar_encoder_and_statistics_handle_decimal_cap_and_struct_parent_nulls() {
        use arrow_buffer::NullBuffer;

        use crate::common::config::SchemaLimits;
        use crate::index::{ScalarEncoder, scalar_value};

        // Verify Decimal128 ScalarEncoder matches scalar_value byte-for-byte.
        let dec = arrow_array::Decimal128Array::from(vec![Some(-500), Some(0), Some(12345)])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let dec_ty = LogicalType::Decimal {
            precision: 10,
            scale: 2,
        };
        let enc = ScalarEncoder::bind(&dec, &dec_ty).unwrap();
        let mut scratch = Vec::new();
        for row in 0..dec.len() {
            enc.encode_into(row, 1024, &mut scratch).unwrap();
            assert_eq!(scratch, scalar_value(&dec, &dec_ty, row, 1024).unwrap());
        }

        // Verify statistics with nested Struct parent NULLs and oversized string key_cap fallback.
        let limits = SchemaLimits {
            max_key_bytes: 16,
            ..SchemaLimits::default()
        };
        let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
            "name": "stats_equiv",
            "columns": {
                "id": {"type": "int64"},
                "big": {"type": "utf8", "nullable": true}
            },
            "keys": {"pk": ["id"]},
            "primary_key": "pk",
            "value": {
                "mode": "nested",
                "nullable": true,
                "fields": {"score": {"type": "int32", "nullable": false}}
            }
        }))
        .unwrap();
        let definition = spec
            .compile(
                crate::api::TableHistory {
                    table_id: "t".into(),
                    history_id: "h".into(),
                },
                &limits,
            )
            .unwrap();
        let child_field = Arc::new(Field::new("score", DataType::Int32, false));
        let struct_array = StructArray::try_new(
            vec![child_field.clone()].into(),
            vec![Arc::new(arrow_array::Int32Array::from(vec![100, 10, 50])) as ArrayRef],
            Some(NullBuffer::from(vec![false, true, true])),
        )
        .unwrap();
        let schema = Arc::new(Schema::new(vec![
            Field::new("big", DataType::Utf8, true),
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Struct(vec![child_field].into()), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(arrow_array::StringArray::from(vec![
                    Some("ok"),
                    Some("exceeds_sixteen_bytes_key_cap"),
                    None,
                ])),
                Arc::new(arrow_array::Int64Array::from(vec![3, 1, 2])),
                Arc::new(struct_array),
            ],
        )
        .unwrap();
        let caps = ArtifactCaps {
            encoded: 1 << 20,
            decoded: 1 << 20,
        };
        let stats = statistics(&definition, &batch, caps, None, None).unwrap();
        // big (field 0): oversized key makes min/max NULL while preserving null_count=1
        assert!(stats.column(0).is_null(0));
        assert!(stats.column(1).is_null(0));
        assert_eq!(
            stats
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            1
        );
        // id (field 1): min=1, max=3, nulls=0
        assert_eq!(
            stats
                .column(3)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0),
            1
        );
        assert_eq!(
            stats
                .column(4)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .value(0),
            3
        );
        assert_eq!(
            stats
                .column(5)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            0
        );
        // value.score: row 0 has parent NULL -> min=10, max=50, nulls=1 (100 excluded!)
        assert_eq!(
            stats
                .column(6)
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .value(0),
            10
        );
        assert_eq!(
            stats
                .column(7)
                .as_any()
                .downcast_ref::<arrow_array::Int32Array>()
                .unwrap()
                .value(0),
            50
        );
        assert_eq!(
            stats
                .column(8)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .value(0),
            1
        );
    }
}

/// Expected statistics schema is derived from the pinned table definition.
fn maximum_field(id: u64) -> Field {
    Field::new(format!("max_bytes_{id}"), DataType::UInt64, false)
}

pub(crate) fn statistics_schema(definition: &TableDef) -> Arc<Schema> {
    fn fields(declared: &[DeclaredField], path: &mut Vec<u64>, output: &mut Vec<Field>) {
        for field in declared {
            path.push(field.id);
            let data_type = match &field.logical_type {
                LogicalType::Struct { fields: children } => {
                    fields(children, path, output);
                    None
                }
                LogicalType::Bool => Some(DataType::Boolean),
                LogicalType::Int32 => Some(DataType::Int32),
                LogicalType::Int64 => Some(DataType::Int64),
                LogicalType::Uint64 => Some(DataType::UInt64),
                LogicalType::Utf8 => Some(DataType::Utf8),
                LogicalType::Binary => Some(DataType::Binary),
                LogicalType::Timestamp => Some(DataType::Timestamp(
                    arrow_schema::TimeUnit::Microsecond,
                    Some("UTC".into()),
                )),
                LogicalType::Decimal { precision, scale } => {
                    Some(DataType::Decimal128(*precision, *scale as i8))
                }
                _ => None,
            };
            if let Some(data_type) = data_type {
                let field_path = FieldPath(path.clone());
                output.push(Field::new(
                    zonemap::statistic_name(Statistic::Min, &field_path),
                    data_type.clone(),
                    true,
                ));
                output.push(Field::new(
                    zonemap::statistic_name(Statistic::Max, &field_path),
                    data_type,
                    true,
                ));
                output.push(Field::new(
                    zonemap::statistic_name(Statistic::Nulls, &field_path),
                    DataType::UInt64,
                    false,
                ));
            }
            path.pop();
        }
    }
    let mut output = Vec::new();
    fields(definition.fields(), &mut Vec::new(), &mut output);
    output.extend(
        definition
            .fields()
            .iter()
            .filter(|f| crate::storage::analytics::ceiling::variable(&f.logical_type))
            .map(|f| maximum_field(f.id)),
    );
    if definition
        .fields()
        .iter()
        .any(|f| matches!(f.logical_type, LogicalType::Dynamic))
    {
        output.push(Field::new(dynamic::COLUMN, DataType::Binary, true));
    }
    Arc::new(Schema::new_with_metadata(
        output,
        std::collections::HashMap::from([(
            "kivodb.format".into(),
            "analytics-statistics/3".into(),
        )]),
    ))
}
