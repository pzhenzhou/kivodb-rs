//! Conservative file pruning metadata. All entry payloads use Arrow IPC.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, StructArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};

use super::super::{bound, corrupt};
use crate::common::config::ArtifactCaps;
use crate::common::schema::{Field as DeclaredField, FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::format::zonemap::{self, Statistic};

/// One row per file, with original Arrow scalar types. Field identities, not
/// display names, bind nested statistics across schema renames.
pub(crate) fn statistics(
    definition: &TableDef,
    rows: &RecordBatch,
    caps: ArtifactCaps,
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
                for row in 0..array.len() {
                    if array.is_null(row) || parents.iter().any(|p| p.is_null(row)) {
                        nulls += 1;
                        continue;
                    }
                    if !comparable {
                        continue;
                    }
                    match crate::index::scalar_value(
                        array.as_ref(),
                        &declared.logical_type,
                        row,
                        self.key_cap,
                    ) {
                        Ok(key) => {
                            if minimum.as_ref().is_none_or(|value| key < value.key) {
                                minimum = Some(Extremum {
                                    key: key.clone(),
                                    row: row as u64,
                                });
                            }
                            if maximum.as_ref().is_none_or(|value| key > value.key) {
                                maximum = Some(Extremum {
                                    key,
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
    for (field, array) in definition.fields().iter().zip(rows.columns()) {
        collector.field(field, array, &mut Vec::new(), &mut Vec::new())?;
    }
    let schema = statistics_schema(definition);
    if schema.fields().len() != collector.fields.len()
        || schema
            .fields()
            .iter()
            .zip(&collector.fields)
            .any(|(expected, actual)| expected.as_ref() != actual)
    {
        return Err(corrupt("statistics type binding"));
    }
    let batch = RecordBatch::try_new(schema, collector.arrays).map_err(corrupt)?;
    bound(
        "file statistics",
        batch.get_array_memory_size() as u64,
        caps.decoded,
    )?;
    Ok(batch)
}

/// Last entry is the exclusive file end. Equal adjacent tuples deliberately
/// overlap; a future reader must include every interval with a matching bound.
pub(crate) fn sparse(rows: &[super::sort::Row]) -> Result<RecordBatch, EngineError> {
    let mut starts = Vec::new();
    let mut keys = Vec::new();
    for (ordinal, row) in rows
        .iter()
        .enumerate()
        .step_by(crate::common::config::ANALYTICS_SPARSE_ROWS)
    {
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

/// File-bound filters use a versioned library bit layout and stable typed-key
/// hashes. Rust's Hash trait and randomized default seeds never define the wire.
pub(crate) fn bloom(
    rows: u64,
    keys: impl IntoIterator<Item = Result<Vec<u8>, EngineError>>,
    cap: u64,
) -> Result<Vec<u8>, EngineError> {
    let bits = rows
        .checked_mul(crate::common::config::ANALYTICS_BLOOM_BITS_PER_ROW)
        .ok_or_else(|| corrupt("Bloom size overflow"))?
        .max(512);
    bound(
        "file Bloom bytes",
        bits.div_ceil(512).saturating_mul(64).saturating_add(24),
        cap,
    )?;
    let mut filter = fastbloom::BloomFilter::with_num_bits(bits as usize)
        .seed(&0)
        .hashes(crate::common::config::ANALYTICS_BLOOM_HASHES);
    for key in keys {
        let digest = crate::object_store::digest(&key?);
        filter.insert_hash(u64::from_le_bytes(digest[..8].try_into().map_err(corrupt)?));
    }
    let mut bytes = b"KIVOBL01".to_vec();
    bytes.extend_from_slice(&filter.num_hashes().to_le_bytes());
    bytes.extend_from_slice(&(filter.as_slice().len() as u64).to_le_bytes());
    for word in filter.as_slice() {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    bound("file Bloom bytes", bytes.len() as u64, cap)?;
    Ok(bytes)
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
                revision: 1,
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
        let encoded = bloom(keys.len() as u64, keys.iter().cloned().map(Ok), 1 << 20).unwrap();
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
        assert!(bloom(u64::MAX, std::iter::empty(), 1).is_err());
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
                crate::api::LogIdentity {
                    table_id: "t".into(),
                    history_epoch: "h".into(),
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
}

/// Expected statistics schema is derived from the pinned table definition.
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
    Arc::new(Schema::new_with_metadata(
        output,
        std::collections::HashMap::from([(
            "kivodb.format".into(),
            "analytics-statistics/2".into(),
        )]),
    ))
}
