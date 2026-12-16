//! Resident statistics retain shard order and reject incompatible optional data.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::Column as LogicalColumn;
use datafusion::common::pruning::PruningStatistics;

use super::{PruningColumns, ZonemapStatistics};
use crate::common::schema::FieldPath;
use crate::format::zonemap;
use crate::format::zonemap::{Directory, Entry, Layout, Shard, StoredShard};
use crate::resources::Retained;
use crate::storage::analytics::{DataFileRef, ObjectKind, ObjectRef, SelectionMode, SelectionRoot};

fn object(name: &str, kind: ObjectKind) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/{name}"),
            "v1".into(),
            64,
            [1; 32],
            kind,
        )
        .unwrap(),
    )
}

fn snapshot() -> zonemap::Snapshot {
    let statistics = Arc::new(Schema::new(vec![
        Field::new("min_1", DataType::UInt64, true),
        Field::new("max_1", DataType::UInt64, true),
        Field::new("nulls_1", DataType::UInt64, false),
    ]));
    let layout = Layout::new("t", "h", statistics.clone(), vec![]).unwrap();
    let mut roots = BTreeMap::new();
    let shards = (0..2)
        .map(|shard| {
            let entries: Vec<_> = (0..2)
                .map(|row| {
                    let index = shard * 2 + row;
                    let id = format!("file-{index}");
                    let count = index + 4;
                    roots.insert(
                        id.clone(),
                        Arc::new(
                            SelectionRoot::new(
                                "t".into(),
                                "h".into(),
                                id.clone(),
                                count,
                                0,
                                SelectionMode::None,
                            )
                            .unwrap(),
                        ),
                    );
                    Entry {
                        file: Arc::new(
                            DataFileRef::new(
                                id,
                                object(&format!("data-{index}"), ObjectKind::Data),
                                count,
                                [2; 32],
                                1,
                                [3; 32],
                                index.to_be_bytes().to_vec(),
                                index.to_be_bytes().to_vec(),
                                object("metadata", ObjectKind::FileMetadata),
                                64,
                            )
                            .unwrap(),
                        ),
                        sparse: object("sparse", ObjectKind::Sparse),
                        blooms: BTreeMap::new(),
                        overrides: Default::default(),
                        pk_covered: true,
                        statistics: RecordBatch::try_new(
                            statistics.clone(),
                            vec![
                                Arc::new(UInt64Array::from(vec![Some(index * 10)])),
                                Arc::new(UInt64Array::from(vec![Some(index * 10 + count - 1)])),
                                Arc::new(UInt64Array::from(vec![index])),
                            ],
                        )
                        .unwrap(),
                    }
                })
                .collect();
            StoredShard {
                object: object(&format!("shard-{shard}"), ObjectKind::FileMetadata),
                shard: Arc::new(Shard::build(&layout, &entries).unwrap()),
            }
        })
        .collect();
    zonemap::Snapshot {
        index: object("index", ObjectKind::FileMetadata),
        deletions: object("deletions", ObjectKind::FileMetadata),
        directory: Directory::new(shards).unwrap(),
        layout,
        roots,
        retention: Retained::new(()),
    }
}

fn integers(array: Option<ArrayRef>) -> Vec<u64> {
    array
        .unwrap()
        .as_any()
        .downcast_ref::<UInt64Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[test]
fn statistics_follow_files_across_shards_and_validate_types() {
    let snapshot = snapshot();
    let files = snapshot.rows().unwrap();
    let mut columns = PruningColumns {
        dynamic: HashMap::new(),
        strict: Vec::new(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)])),
        paths: HashMap::from([("id".into(), (FieldPath(vec![1]), DataType::UInt64))]),
    };
    let column = LogicalColumn::from_name("id");
    let stats = ZonemapStatistics {
        updates: &Default::default(),
        containers: &Default::default(),
        dynamic: None,
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
        selection: None,
        blooms: None,
    };
    let indices: Vec<u64> = files
        .iter()
        .map(|file| file.id.strip_prefix("file-").unwrap().parse().unwrap())
        .collect();
    assert_eq!(stats.num_containers(), indices.len());
    assert_eq!(
        integers(stats.min_values(&column)),
        indices.iter().map(|i| i * 10).collect::<Vec<_>>()
    );
    assert_eq!(
        integers(stats.max_values(&column)),
        indices
            .iter()
            .map(|i| i * 10 + (i + 4) - 1)
            .collect::<Vec<_>>()
    );
    assert_eq!(integers(stats.null_counts(&column)), indices);
    assert_eq!(
        integers(stats.row_counts()),
        files.iter().map(|file| file.rows).collect::<Vec<_>>()
    );
    assert!(
        stats
            .min_values(&LogicalColumn::from_name("missing"))
            .is_none()
    );
    assert!(stats.contained(&column, &HashSet::new()).is_none());
    columns
        .paths
        .insert("id".into(), (FieldPath(vec![1]), DataType::Int64));
    let stats = ZonemapStatistics {
        updates: &Default::default(),
        containers: &Default::default(),
        dynamic: None,
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
        selection: None,
        blooms: None,
    };
    assert!(stats.min_values(&column).is_none());
    assert!(stats.max_values(&column).is_none());
    assert_eq!(
        integers(stats.null_counts(&column)),
        indices,
        "null counts stay UInt64 for a different business type"
    );
    columns
        .paths
        .insert("id".into(), (FieldPath(vec![99]), DataType::UInt64));
    let stats = ZonemapStatistics {
        updates: &Default::default(),
        containers: &Default::default(),
        dynamic: None,
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
        selection: None,
        blooms: None,
    };
    assert!(stats.min_values(&column).is_none());
    assert!(stats.max_values(&column).is_none());
    assert!(stats.null_counts(&column).is_none());
}

#[test]
fn bloom_codec_checks_identity_layout_and_membership() {
    use crate::format::zonemap::bloom::{self, Bloom};
    use crate::object_store;
    // The format uses the first eight SHA-256 bytes in little-endian order.
    assert_eq!(Bloom::hash_key(b""), 0x141c_fc98_42c4_b0e3);
    let keys = [vec![], vec![0], vec![1, 0, 255], vec![255; 32]];
    let bytes = bloom::encode(keys.len() as u64, keys.iter().cloned().map(Ok), 4096).unwrap();
    let pin = |bytes: &[u8]| {
        ObjectRef::new(
            "rust-analytics-1/bloom-codec".into(),
            "v1".into(),
            bytes.len() as u64,
            object_store::digest(bytes),
            ObjectKind::Bloom,
        )
        .unwrap()
    };
    let object = pin(&bytes);
    let filter = Bloom::decode(&bytes, &object).unwrap();
    for key in &keys {
        assert_eq!(
            filter.may_contain_hash(Bloom::hash_key(key)),
            filter.may_contain(key)
        );
        assert!(filter.may_contain(key), "inserted key cannot be absent");
    }
    assert_eq!(filter.memory_bytes(), bytes.len() - 20);
    let mut changed = bytes.clone();
    changed[20] ^= 1;
    assert!(Bloom::decode(&changed, &object).is_err(), "digest mismatch");
    assert!(
        Bloom::decode(&bytes[..bytes.len() - 1], &object).is_err(),
        "length mismatch"
    );
    for offset in [0, 8, 12] {
        let mut changed = bytes.clone();
        changed[offset] ^= 1;
        assert!(
            Bloom::decode(&changed, &pin(&changed)).is_err(),
            "invalid framing at {offset}"
        );
    }
    let mut zero = bytes.clone();
    zero[12..20].fill(0);
    assert!(Bloom::decode(&zero, &pin(&zero)).is_err());
    let empty = bloom::encode(0, std::iter::empty(), 4096).unwrap();
    let filter = Bloom::decode(&empty, &pin(&empty)).unwrap();
    for key in &keys {
        assert_eq!(
            filter.may_contain_hash(Bloom::hash_key(key)),
            filter.may_contain(key)
        );
        assert!(!filter.may_contain(key));
    }
}

#[test]
fn bloom_contained_is_false_or_unknown_and_requires_exact_types() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
    use datafusion::scalar::ScalarValue;

    use super::LoadedBlooms;
    use crate::api::LogIdentity;
    use crate::catalog::TableSpec;
    use crate::domain::key::KeyCodec;
    use crate::format::zonemap::bloom::{self, Bloom};
    use crate::object_store;

    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"membership", "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]},"primary_key":"pk", "value":{"nullable":true}})).unwrap();
    let definition = Arc::new(
        spec.compile(
            LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            &Default::default(),
        )
        .unwrap(),
    );
    let path = definition.key(definition.primary_key()).unwrap().fields[0].clone();
    let logical = &definition.resolve(&path).unwrap().0.logical_type;
    let codec = KeyCodec::new(definition.limits());
    let filter = |values: Vec<i64>| {
        let array = arrow_array::Int64Array::from(values);
        let keys = (0..array.len()).map(|row| {
            Ok(codec
                .field_tuple(&array, logical, row)
                .unwrap()
                .as_bytes()
                .to_vec())
        });
        let bytes = bloom::encode(array.len() as u64, keys, 4096).unwrap();
        let object = ObjectRef::new(
            "rust-analytics-1/contained".into(),
            "v1".into(),
            bytes.len() as u64,
            object_store::digest(&bytes),
            ObjectKind::Bloom,
        )
        .unwrap();
        Arc::new(Bloom::decode(&bytes, &object).unwrap().into())
    };
    let snapshot = snapshot();
    let files = snapshot.rows().unwrap();
    let columns = PruningColumns {
        dynamic: HashMap::new(),
        strict: Vec::new(),
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        paths: HashMap::from([("id".into(), (path.clone(), DataType::Int64))]),
    };
    let registration = crate::query::tests::registration();
    let pool: Arc<dyn MemoryPool> = registration.memory().clone();
    let loaded = LoadedBlooms {
        by_column: HashMap::from([(
            "id".into(),
            vec![
                Some(filter(vec![1, 2])),
                Some(filter(vec![3, 4])),
                None,
                Some(filter(vec![])),
            ],
        )]),
        definition: definition.clone(),
        _metadata: MemoryConsumer::new("test Bloom metadata").register(&pool),
        charges: Vec::new(),
    };
    let stats = ZonemapStatistics {
        updates: &Default::default(),
        containers: &Default::default(),
        dynamic: None,
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
        selection: None,
        blooms: Some(&loaded),
    };
    let column = LogicalColumn::from_name("id");
    let values = HashSet::from([ScalarValue::Int64(Some(1))]);
    assert_eq!(
        stats
            .contained(&column, &values)
            .unwrap()
            .iter()
            .collect::<Vec<_>>(),
        vec![None, Some(false), None, Some(false)]
    );
    for value in [
        ScalarValue::Int32(Some(1)),
        ScalarValue::Int64(None),
        ScalarValue::TimestampMicrosecond(Some(1), None),
    ] {
        assert!(stats.contained(&column, &HashSet::from([value])).is_none());
    }
    assert!(
        stats
            .contained(&LogicalColumn::from_name("unknown"), &values)
            .is_none()
    );
}

#[tokio::test]
async fn bloom_reader_charges_live_buffers_and_releases_on_failure() {
    use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
    use tokio::runtime::Handle;

    use super::BloomReader;
    use crate::common::config::{KivoConfig, ReadRetryConfig};
    use crate::domain::error::EngineError;
    use crate::format::zonemap::bloom;
    use crate::object_store::{
        MetadataObjects, ObjectBytes, ObjectKey, RetryQuota, WriteCondition,
    };
    use crate::query::cache::ReadCache;
    use crate::query::objects::{QueryReads, ReadRetry};
    use crate::storage::analytics::read::ObjectRangeSource;
    use crate::write::publication_tests::Memory;

    let memory = Arc::new(Memory::default());
    let bytes = bloom::encode(1, [Ok(vec![1, 2])], 4096).unwrap();
    let length = bytes.len();
    let pin = memory
        .put(
            ObjectKey::new("rust-analytics-1/checkpoint/budget/bloom-0").unwrap(),
            ObjectBytes::new(bytes, 4096).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let object = Arc::new(
        ObjectRef::new(
            pin.key.as_str().into(),
            pin.version.0,
            pin.length,
            pin.sha256,
            ObjectKind::Bloom,
        )
        .unwrap(),
    );
    let mut config = KivoConfig::default();
    config.query.cache.disk_bytes = 0;
    let cache = Arc::new(ReadCache::new(&config, Handle::current()));
    cache.open().await.unwrap();
    cache.ready().await;
    let registration = crate::query::tests::registration();
    let pool: Arc<dyn MemoryPool> = registration.memory().clone();
    let reader = BloomReader {
        cache: cache.clone(),
        reads: QueryReads {
            source: Arc::new(ObjectRangeSource::new(memory.clone())),
            retry: Arc::new(ReadRetry::new(
                ReadRetryConfig::default(),
                Arc::new(RetryQuota::default()),
            )),
            registration,
            concurrency: 1,
        },
        partitions: 1,
    };
    let held = MemoryConsumer::new("fixture retained bytes").register(&pool);
    held.try_grow((1 << 20) - length + 1).unwrap();
    let error = match reader.read(&object).await {
        Ok(_) => panic!("budget must reject before read"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        EngineError::ResourceExhausted {
            resource: "query memory"
        }
    ));
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 0);
    assert_eq!(pool.reserved(), held.size());
    held.shrink(1);
    let error = match reader.read(&object).await {
        Ok(_) => panic!("decode allocation must be admitted"),
        Err(error) => error,
    };
    assert!(matches!(
        error,
        EngineError::ResourceExhausted {
            resource: "query memory"
        }
    ));
    assert_eq!(memory.ranges.lock().unwrap().requests.len(), 1);
    assert_eq!(pool.reserved(), held.size());
    held.free();
    let loaded = reader.read(&object).await.unwrap();
    let decoded_bytes = loaded.bloom.weight();
    assert_eq!(pool.reserved(), decoded_bytes);
    drop(loaded);
    assert_eq!(pool.reserved(), 0);
    let decodes = cache.bloom_decodes();
    assert_eq!(decodes, 1);
    let before = cache.sample();
    held.try_grow((1 << 20) - decoded_bytes + 1).unwrap();
    assert!(matches!(
        reader.read(&object).await,
        Err(EngineError::ResourceExhausted {
            resource: "query memory"
        })
    ));
    assert_eq!(pool.reserved(), held.size());
    held.shrink(1);
    let warm = reader.read(&object).await.unwrap();
    assert_eq!(pool.reserved(), held.size() + warm.bloom.weight());
    assert_eq!(
        cache.sample().hit_bytes[0] - before.hit_bytes[0],
        object.length()
    );
    assert_eq!(cache.sample().miss_bytes, before.miss_bytes);
    assert_eq!(
        cache.bloom_decodes(),
        decodes,
        "resident Bloom must skip decode"
    );
    assert!(warm.bloom.may_contain(&[1, 2]));
    drop(warm);
    assert_eq!(pool.reserved(), held.size());
    drop(held);
    assert_eq!(pool.reserved(), 0);
    cache.close().await;
}
