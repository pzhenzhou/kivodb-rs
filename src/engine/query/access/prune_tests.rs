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
                        patches: Default::default(),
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
        roots: roots.into_iter().collect(),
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
    for (index, files) in files.chunks(2).enumerate() {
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
            shard: &snapshot.directory.shards[index].shard,
            files,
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
            shard: &snapshot.directory.shards[index].shard,
            files,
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
            shard: &snapshot.directory.shards[index].shard,
            files,
            columns: &columns,
            selection: None,
            blooms: None,
        };
        assert!(stats.min_values(&column).is_none());
        assert!(stats.max_values(&column).is_none());
        assert!(stats.null_counts(&column).is_none());
    }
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
    use crate::api::TableHistory;
    use crate::catalog::TableSpec;
    use crate::domain::key::KeyCodec;
    use crate::format::zonemap::bloom::{self, Bloom};
    use crate::object_store;

    let spec: TableSpec = serde_json::from_value(serde_json::json!({"name":"membership", "columns":{"id":{"type":"int64"}}, "keys":{"pk":["id"]},"primary_key":"pk", "value":{"nullable":true}})).unwrap();
    let definition = Arc::new(
        spec.compile(
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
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
        shard: &snapshot.directory.shards[0].shard,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn strict_dynamic_mask_tracks_visible_patches() {
    use arrow_array::{Int64Array, StringArray};
    use datafusion::common::ScalarValue;
    use datafusion::physical_expr::ScalarFunctionExpr;
    use datafusion::physical_expr::expressions::{Column, Literal};

    use crate::api::{
        IndexTracker, PathEdit, Put, QueryRequest, Reader, RecordCursor, UpdatePaths, Visibility,
        Writer,
    };
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::write::publication_tests::{Memory, configured};
    fn variant_batch(ids: &[i64], ranks: &[i64], docs: &[&str]) -> RecordBatch {
        use arrow_array::{Array, BinaryArray, StructArray};
        use arrow_schema::{DataType, Field, Schema};
        let input: ArrayRef = Arc::new(StringArray::from(docs.to_vec()));
        let encoded = parquet_variant_compute::json_to_variant(&input).unwrap();
        let columns: Vec<ArrayRef> = [encoded.metadata_column(), encoded.value_column()]
            .into_iter()
            .map(|column| {
                let binary = arrow_cast::cast(column, &DataType::Binary).unwrap();
                let binary = binary.as_any().downcast_ref::<BinaryArray>().unwrap();
                Arc::new(BinaryArray::new(
                    binary.offsets().clone(),
                    binary.values().clone(),
                    None,
                )) as ArrayRef
            })
            .collect();
        let vfield = crate::storage::variant_field("value", true);
        let DataType::Struct(vfields) = vfield.data_type() else {
            unreachable!()
        };
        let val: ArrayRef = Arc::new(StructArray::new(
            vfields.clone(),
            columns,
            encoded.nulls().cloned(),
        ));
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("rank", DataType::Int64, false),
            vfield,
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(ids.to_vec())),
                Arc::new(Int64Array::from(ranks.to_vec())),
                val,
            ],
        )
        .unwrap()
    }
    fn masks(snapshot: &crate::query::QuerySnapshot, zero_file: &str) -> [usize; 4] {
        let view = snapshot.view();
        let schema = crate::storage::relation::table_schema(view.schema());
        let zonemap = view.directories().unwrap().files.as_ref().unwrap();
        let files = zonemap.rows().unwrap();
        assert_eq!(files.len(), 2);
        let [strict, tolerant, _] = crate::query::dynamic::functions();
        let mut counts = [0; 4];
        for (i, udf) in [strict, tolerant].into_iter().enumerate() {
            let lit = |s: &str| Arc::new(Literal::new(ScalarValue::Utf8(Some(s.into()))));
            let expr = ScalarFunctionExpr::try_new(
                Arc::new(udf),
                vec![
                    Arc::new(Column::new("value", schema.index_of("value").unwrap())),
                    lit("$.rank"),
                    lit("BIGINT"),
                ],
                &schema,
                Default::default(),
            )
            .unwrap();
            let (_, columns) =
                super::rewrite(Arc::new(expr), view.schema(), &schema, None).unwrap();
            let path = columns.dynamic.values().next().unwrap();
            assert!(
                files
                    .iter()
                    .all(|file| path.complete(zonemap.directory.dynamic(file.id).as_deref()))
            );
            let mut keep = [false; 2];
            let updates = view.roots().updates();
            let containers = updates.base_files().collect();
            let dynamic = view
                .schema()
                .fields()
                .iter()
                .find(|f| f.name == "value")
                .map(|f| f.id);
            let stats = ZonemapStatistics {
                updates: &updates,
                containers: &containers,
                dynamic,
                snapshot: zonemap,
                shard: &zonemap
                    .directory
                    .stored(files[0].position.shard)
                    .unwrap()
                    .shard,
                files: &files,
                columns: &columns,
                selection: None,
                blooms: None,
            };
            stats.preserve_errors(&mut keep);
            counts[i * 2] = keep.iter().filter(|&&b| b).count();
            for (index, file) in files.iter().enumerate() {
                let mut one = [false];
                let selected = UInt64Array::from(vec![index as u64]);
                ZonemapStatistics {
                    files: std::slice::from_ref(file),
                    selection: Some(&selected),
                    ..stats
                }
                .preserve_errors(&mut one);
                assert_eq!(keep[index], one[0]);
                if one[0] {
                    assert_eq!(file.id, zero_file);
                }
                counts[i * 2 + 1] += usize::from(one[0]);
            }
        }
        counts
    }
    async fn sql(w: &crate::write::WriteTable) -> Result<usize, crate::domain::error::EngineError> {
        let mut cursor = w
            .query(QueryRequest::new(
                "SELECT id FROM docs WHERE rank=999 AND variant_get(value,'$.rank','BIGINT')>0",
            ))
            .await?;
        let mut rows = 0;
        while let Some(b) = cursor.next().await? {
            rows += b.num_rows();
        }
        Ok(rows)
    }
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = configured(&dir);
    cfg.checkpoint.interval = std::time::Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;
    cfg.compaction.enabled = false;
    cfg.analytics_write.shred_max_fields = 4;
    cfg.analytics_write.shred_min_percent = 1;
    let objects = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(objects.clone(), cfg.clone(), "db".into())
        .await
        .unwrap();
    let spec:TableSpec=serde_json::from_value(serde_json::json!({"name":"docs","columns":{"id":{"type":"int64"},"rank":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"})).unwrap();
    let id = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "docs".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let w = db.writer(&id).unwrap();
    let publish = async || {
        w.await_indexed(w.watermarks().unwrap().committed())
            .await
            .unwrap();
        w.request_checkpoint().unwrap().wait().await.unwrap();
        w.publish_checkpoint().unwrap().wait().await.unwrap();
        w.discard_local_checkpoint().await.unwrap();
    };
    let capture = async |visibility| {
        w.capture(visibility)
            .unwrap()
            .resolve(&tokio::runtime::Handle::current(), &cfg.write, || false)
            .await
            .unwrap()
    };
    let mut zero_file = String::new();
    for start in [0, 64] {
        w.put(Put::new(variant_batch(
            &(start..start + 64).collect::<Vec<_>>(),
            &[1; 64],
            &[r#"{"rank":123456789012,"other":"ok"}"#; 64],
        )))
        .await
        .unwrap();
        publish().await;
        if start == 0 {
            let seed = capture(Visibility::Indexed).await;
            zero_file = seed
                .view()
                .directories()
                .unwrap()
                .files
                .as_ref()
                .unwrap()
                .rows()
                .unwrap()[0]
                .id
                .to_owned();
        }
    }
    let masks = |snapshot: &crate::query::QuerySnapshot| masks(snapshot, &zero_file);
    assert_eq!(masks(&capture(Visibility::Indexed).await), [0; 4]);
    let change = async |id: i64, name: &str| {
        w.update_paths(UpdatePaths {
            keys: RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int64Array::from(vec![id])) as ArrayRef,
            )])
            .unwrap(),
            field: "value".into(),
            edits: vec![PathEdit::SetPath {
                path: vec![name.into()],
                values: Arc::new(StringArray::from(vec!["bad"])),
            }],
            timeout: None,
        })
        .await
        .unwrap()
    };
    change(64, "other").await;
    publish().await;
    assert_eq!(masks(&capture(Visibility::Indexed).await), [0; 4]);
    w.hold_index_builds();
    objects.reads.lock().unwrap().clear();
    let point = change(0, "rank").await.commit_point();
    assert!(
        w.capture(Visibility::RealTime)
            .unwrap()
            .increment()
            .is_some()
    );
    let pending = capture(Visibility::RealTime).await;
    assert!(pending.view().indexed_csn() > pending.view().checkpoint_csn());
    let a = masks(&pending);
    assert!(
        objects.reads.lock().unwrap().is_empty(),
        "UpdatePaths, RealTime resolution and Dynamic bounds must use local metadata"
    );
    let x = sql(&w).await;
    objects.reads.lock().unwrap().clear();
    w.release_index_builds();
    w.await_indexed(point).await.unwrap();
    let b = masks(&capture(Visibility::Indexed).await);
    assert!(
        objects.reads.lock().unwrap().is_empty(),
        "indexing and Indexed Dynamic bounds must use local metadata"
    );
    let y = sql(&w).await;
    publish().await;
    let c = masks(&capture(Visibility::Indexed).await);
    let z = sql(&w).await;
    drop(pending);
    db.close().await.unwrap();
    assert_eq!([a, b, c], [[1, 1, 0, 0]; 3], "SQL {x:?} {y:?} {z:?}");
    assert_eq!([x.unwrap(), y.unwrap(), z.unwrap()], [0; 3]);
}
