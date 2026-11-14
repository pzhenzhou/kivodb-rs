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
    let files = snapshot.files().unwrap();
    let mut columns = PruningColumns {
        schema: Arc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)])),
        paths: HashMap::from([("id".into(), (FieldPath(vec![1]), DataType::UInt64))]),
    };
    let column = LogicalColumn::from_name("id");
    let stats = ZonemapStatistics {
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
    };
    let indices: Vec<u64> = files
        .iter()
        .map(|file| {
            file.data()
                .file_id()
                .strip_prefix("file-")
                .unwrap()
                .parse()
                .unwrap()
        })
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
        files
            .iter()
            .map(|file| file.data().row_count())
            .collect::<Vec<_>>()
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
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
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
        snapshot: &snapshot,
        files: &files,
        columns: &columns,
    };
    assert!(stats.min_values(&column).is_none());
    assert!(stats.max_values(&column).is_none());
    assert!(stats.null_counts(&column).is_none());
}
