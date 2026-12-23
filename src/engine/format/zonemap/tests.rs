use super::*;
use crate::object_store;
use crate::storage::analytics::zonemap::{LoadRequest, load, selection};
use crate::storage::analytics::{ObjectKind, SelectionMode};

fn caps() -> ArtifactCaps {
    ArtifactCaps {
        encoded: 4 << 20,
        decoded: 32 << 20,
    }
}
fn object(name: &str, kind: ObjectKind) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/checkpoint/test/{name}"),
            "v1".into(),
            64,
            [1; 32],
            kind,
        )
        .unwrap(),
    )
}
fn layout() -> Layout {
    Layout::new(
        "t",
        "h",
        Arc::new(Schema::new(vec![
            Field::new("min_1", DataType::UInt64, true),
            Field::new("max_1", DataType::UInt64, true),
            Field::new("nulls_1", DataType::UInt64, false),
        ])),
        vec![],
    )
    .unwrap()
}
fn entry(id: u64, lo: u64, hi: u64) -> Entry {
    Entry {
        file: Arc::new(
            DataFileRef::new(
                id.to_string(),
                object(&format!("data-{id}"), ObjectKind::Data),
                10,
                [2; 32],
                1,
                [3; 32],
                lo.to_be_bytes().to_vec(),
                hi.to_be_bytes().to_vec(),
                object("metadata-1", ObjectKind::FileMetadata),
                64,
            )
            .unwrap(),
        ),
        sparse: object("sparse-1", ObjectKind::Sparse),
        blooms: BTreeMap::new(),
        patches: Default::default(),
        pk_covered: true,
        statistics: RecordBatch::try_new(
            layout().statistics,
            vec![
                Arc::new(UInt64Array::from(vec![lo])),
                Arc::new(UInt64Array::from(vec![hi])),
                Arc::new(UInt64Array::from(vec![0])),
            ],
        )
        .unwrap(),
    }
}
fn stored(shard: Shard, id: usize) -> StoredShard {
    let bytes = shard.encode(caps()).unwrap();
    StoredShard {
        object: Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/shard-{id}"),
                "v1".into(),
                bytes.len() as u64,
                object_store::digest(&bytes),
                ObjectKind::FileMetadata,
            )
            .unwrap(),
        ),
        shard: Arc::new(shard),
    }
}
fn freeze(changes: Vec<Change>, sequence: usize) -> Directory {
    Directory::new(
        changes
            .into_iter()
            .enumerate()
            .map(|(index, change)| match change {
                Change::Reuse(shard) => shard,
                Change::Build(shard) => stored(shard, sequence + index),
            })
            .collect(),
    )
    .unwrap()
}
#[test]
fn round_trip_rejects_order_duplicates_schema_and_digest() {
    let layout = layout();
    let original = Shard::build(&layout, &[entry(1, 0, 100), entry(2, 10, 20)]).unwrap();
    let stored = stored(original, 0);
    let bytes = Bytes::from(stored.shard.encode(caps()).unwrap());
    let decoded = Shard::decode(bytes.clone(), &stored.object, &layout, caps(), 4096).unwrap();
    assert_eq!(decoded.batch, stored.shard.batch);
    assert_eq!(decoded.entry(&layout, 1, 64).unwrap().file.file_id(), "2");
    assert_eq!(decoded.batch.column(12).data_type(), &DataType::UInt64);
    assert!(Shard::build(&layout, &[entry(1, 10, 20), entry(2, 0, 100)]).is_err());
    assert!(Shard::build(&layout, &[entry(1, 0, 100), entry(1, 10, 20)]).is_err());
    let mut wrong = layout.clone();
    wrong.shard = Arc::new(Schema::new(layout.shard.fields().clone()));
    assert!(Shard::decode(bytes.clone(), &stored.object, &wrong, caps(), 4096).is_err());
    let mut corrupted = bytes.to_vec();
    corrupted[0] ^= 1;
    assert!(
        Shard::decode(
            Bytes::from(corrupted),
            &stored.object,
            &layout,
            caps(),
            4096
        )
        .is_err()
    );
    assert!(Shard::decode(bytes, &stored.object, &layout, caps(), 1).is_err());
}
#[test]
fn shard_reuse_splits_merges_and_ranges_match_ordered_model() {
    let layout = layout();
    let empty = Directory::new(vec![]).unwrap();
    let inputs = (0..100)
        .map(|id| entry(id, id * 10, id * 10 + if id % 7 == 0 { 500 } else { 5 }))
        .collect::<Vec<_>>();
    let directory = freeze(empty.update(&layout, inputs, &[], 16, 64).unwrap(), 0);
    assert_eq!(directory.len(), 100);
    let before = directory
        .shards
        .iter()
        .map(|shard| shard.object.clone())
        .collect::<Vec<_>>();
    let mut changed = entry(50, 500, 505);
    changed.pk_covered = false;
    let changes = directory
        .update(&layout, vec![changed], &[], 16, 64)
        .unwrap();
    assert_eq!(
        changes
            .iter()
            .filter(|change| matches!(change, Change::Build(_)))
            .count(),
        1
    );
    let next = freeze(changes, 1000);
    assert_eq!(
        next.shards
            .iter()
            .filter(|shard| before.contains(&shard.object))
            .count(),
        before.len() - 1
    );
    assert!(
        directory.shards[directory.position("50").unwrap().shard]
            .shard
            .entry(&layout, directory.position("50").unwrap().row, 64)
            .unwrap()
            .pk_covered
    );
    let removed = (30..60).map(|id| id.to_string()).collect::<Vec<_>>();
    let final_directory = freeze(
        next.update(&layout, vec![], &removed, 16, 64).unwrap(),
        2000,
    );
    let model = (0..100)
        .filter(|id| !(30..60).contains(id))
        .map(|id| {
            (
                id * 10,
                (id.to_string(), id * 10 + if id % 7 == 0 { 500 } else { 5 }),
            )
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(final_directory.len(), model.len());
    for start in (0..1200u64).step_by(13) {
        let end = start + 40;
        let mut expected = model
            .range(..=end)
            .filter(|(_, (_, maximum))| *maximum >= start)
            .map(|(_, (id, _))| id.clone())
            .collect::<Vec<_>>();
        let mut actual = final_directory
            .range(&start.to_be_bytes(), &end.to_be_bytes())
            .unwrap()
            .iter()
            .map(|position| {
                final_directory.shards[position.shard]
                    .shard
                    .ids()
                    .unwrap()
                    .value(position.row)
                    .to_owned()
            })
            .collect::<Vec<_>>();
        expected.sort();
        actual.sort();
        assert_eq!(actual, expected);
    }
    let index = final_directory.index(&layout, caps()).unwrap();
    let batch = codec::decode(
        Bytes::from(index.clone()),
        &object_store::digest(&index),
        layout.index.clone(),
        caps(),
        100,
    )
    .unwrap();
    assert_eq!(batch.num_rows(), final_directory.shards.len());
}
#[test]
fn deletion_table_is_separate_and_ordered() {
    let layout = layout();
    let root = |id: &str| {
        Arc::new(
            SelectionRoot::new(
                "t".into(),
                "h".into(),
                id.into(),
                10,
                0,
                SelectionMode::None,
            )
            .unwrap(),
        )
    };
    let bytes = deletions(&layout, &[root("a"), root("b")], caps()).unwrap();
    let batch = codec::decode(
        Bytes::from(bytes.clone()),
        &object_store::digest(&bytes),
        layout.deletions.clone(),
        caps(),
        100,
    )
    .unwrap();
    assert_eq!(batch.num_rows(), 2);
    assert!(deletions(&layout, &[root("b"), root("a")], caps()).is_err());
    assert!(deletions(&layout, &[root("a"), root("a")], caps()).is_err());
}

#[test]
fn typed_statistics_round_trip_includes_signed_boolean_decimal_and_timestamp() {
    use arrow_array::{Decimal128Array, Int32Array, Int64Array, TimestampMicrosecondArray};
    let arrays: Vec<Arc<dyn Array>> = vec![
        Arc::new(BooleanArray::from(vec![Some(false)])),
        Arc::new(Int32Array::from(vec![Some(i32::MIN)])),
        Arc::new(Int64Array::from(vec![Some(i64::MAX)])),
        Arc::new(StringArray::from(vec![Some("text")])),
        Arc::new(BinaryArray::from(vec![Some(&b"\0bytes"[..])])),
        Arc::new(
            Decimal128Array::from(vec![Some(-123)])
                .with_precision_and_scale(20, 3)
                .unwrap(),
        ),
        Arc::new(TimestampMicrosecondArray::from(vec![Some(-100)]).with_timezone("UTC")),
    ];
    let mut columns = Vec::new();
    let mut fields = Vec::new();
    for (index, array) in arrays.iter().enumerate() {
        for name in ["min", "max"] {
            fields.push(Field::new(
                format!("{name}_{index}"),
                array.data_type().clone(),
                true,
            ));
            columns.push(array.clone());
        }
        fields.push(Field::new(
            format!("nulls_{index}"),
            DataType::UInt64,
            false,
        ));
        columns.push(Arc::new(UInt64Array::from(vec![0])));
    }
    let statistics = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let layout = Layout::new("t", "h", statistics.schema(), vec![]).unwrap();
    let mut input = entry(1, 0, 10);
    input.statistics = statistics.clone();
    let shard = stored(Shard::build(&layout, &[input]).unwrap(), 1);
    let bytes = shard.shard.encode(caps()).unwrap();
    let decoded = Shard::decode(Bytes::from(bytes), &shard.object, &layout, caps(), 4096).unwrap();
    assert_eq!(
        decoded.entry(&layout, 0, 64).unwrap().statistics,
        statistics
    );
}

#[test]
fn shared_shards_retain_one_metadata_charge_until_last_view_releases() {
    use crate::resources::{Claim, Ledger};
    let ledger = Arc::new(Ledger::default());
    let shard = Shard::build(&layout(), &[entry(1, 0, 10)]).unwrap();
    let bytes = shard.memory_bytes() as u64;
    let reserve = || {
        ledger.reserve(
            &mut ledger.lock(),
            vec![Claim::global("file metadata", bytes, bytes)],
            "zonemap metadata",
        )
    };
    let charged = Arc::new(shard.retain(Retained::new(reserve().unwrap())));
    assert_eq!(ledger.used("file metadata"), bytes);
    assert!(reserve().is_err());
    let old_view = charged.clone();
    drop(charged);
    assert_eq!(ledger.used("file metadata"), bytes);
    drop(old_view);
    assert_eq!(ledger.used("file metadata"), 0);
}

#[path = "../../storage/analytics/zonemap/cold_tests.rs"]
mod cold;

#[test]
fn single_file_selection_round_trip_rejects_wrong_domain_and_preserves_shards() {
    use crate::format::row_selection::{
        Domain, DomainKind, Membership, RowSelection, SelectionPage,
    };
    let domain = Domain::new("t".into(), "h".into(), DomainKind::File("1".into()), 65536).unwrap();
    let mut state = 17_u64;
    let mut positions = Vec::new();
    for _ in 0..32768 {
        state = (state * 25173 + 13849) & 65535;
        positions.push(state);
    }
    positions.sort_unstable();
    let selection =
        RowSelection::new(domain.clone(), Membership::Positions(Arc::new(positions))).unwrap();
    let page_caps =
        crate::common::config::AnalyticsFormatLimits::correctness_profile().selection_page;
    let page = SelectionPage::from_selection(&selection, 0, page_caps)
        .unwrap()
        .unwrap();
    let pages = BTreeMap::from([(0, page)]);
    let bytes = selection::encode(&pages, page_caps, caps()).unwrap();
    let object = Arc::new(
        ObjectRef::new(
            "rust-analytics-1/checkpoint/test/selection-1".into(),
            "v1".into(),
            bytes.len() as u64,
            object_store::digest(&bytes),
            ObjectKind::Selection,
        )
        .unwrap(),
    );
    let restored =
        selection::decode(bytes.clone().into(), &object, &domain, page_caps, caps()).unwrap();
    assert_eq!(restored, pages);
    let wrong = Domain::new("t".into(), "h".into(), DomainKind::File("2".into()), 65536).unwrap();
    assert!(selection::decode(bytes.into(), &object, &wrong, page_caps, caps()).is_err());
    let layout = layout();
    let directory = freeze(
        vec![Change::Build(
            Shard::build(&layout, &[entry(1, 0, 10)]).unwrap(),
        )],
        0,
    );
    let changes = directory.update(&layout, vec![], &[], 4096, 64).unwrap();
    let shard_uploads = changes
        .iter()
        .filter(|change| matches!(change, Change::Build(_)))
        .count();
    assert_eq!(shard_uploads, 0);
    let next = freeze(changes, 10);
    assert_eq!(next.shards[0].object, directory.shards[0].object);
    let root = Arc::new(
        SelectionRoot::new(
            "t".into(),
            "h".into(),
            "1".into(),
            65536,
            32768,
            SelectionMode::Flat(object.clone()),
        )
        .unwrap(),
    );
    let bytes = deletions(&layout, std::slice::from_ref(&root), caps()).unwrap();
    let reference = ObjectRef::new(
        "rust-analytics-1/checkpoint/test/deletions".into(),
        "v1".into(),
        bytes.len() as u64,
        object_store::digest(&bytes),
        ObjectKind::FileMetadata,
    )
    .unwrap();
    assert_eq!(
        read_deletions(bytes.into(), &reference, &layout, caps(), 1).unwrap(),
        vec![root]
    );
    eprintln!(
        "S3 deletion-only mutations=32768 zonemap_shard_uploads={shard_uploads} zonemap_shard_bytes=0 deletions_bytes={} selection_bytes={}",
        reference.length(),
        object.length()
    );
}

#[test]
fn legacy_shard_marks_omitted_width_unknown() {
    let old = layout();
    let batch = Shard::build(&old, &[entry(1, 2, 10)]).unwrap().batch;
    let mut meta = batch.schema().metadata().clone();
    meta.insert("kivodb.format".into(), "analytics-zonemap-shard/1".into());
    let n = batch.num_columns() - 5;
    let schema = Arc::new(Schema::new_with_metadata(
        batch.schema().fields()[..n].to_vec(),
        meta,
    ));
    let saved = stored(
        Shard::checked(RecordBatch::try_new(schema, batch.columns()[..n].to_vec()).unwrap())
            .unwrap(),
        1,
    );
    let mut fields = old.statistics.fields().to_vec();
    fields.push(Arc::new(Field::new("max_bytes_2", DataType::UInt64, false)));
    let current = Layout::new("t", "h", Arc::new(Schema::new(fields)), vec![]).unwrap();
    let bytes = Bytes::from(saved.shard.encode(caps()).unwrap());
    let decoded = Shard::decode(bytes, &saved.object, &current, caps(), 1).unwrap();
    let directory = Directory::new(vec![stored(decoded, 2)]).unwrap();
    assert_eq!(directory.maximum(2, None), u64::MAX);
    assert_eq!(directory.maximum(2, Some("1")), u64::MAX);
}

#[test]
fn split_wide_shard_by_bytes_keeps_original_order() {
    let layout = layout();
    let entries = (0..16).map(|n| entry(n, n, n + 1)).collect::<Vec<_>>();
    let shard = Shard::build(&layout, &entries).unwrap();
    let [left, right] = shard.bisect(&layout, usize::MAX).unwrap();
    let mut budget = caps();
    let bound = |s: &Shard| {
        let schema = s.batch.schema_ref();
        let bytes = crate::format::page::encode_batch(&s.batch).unwrap();
        let shape = crate::format::preflight::observe_shape(&bytes, schema).unwrap();
        crate::format::IpcBounds::for_schema(schema, shape)
            .unwrap()
            .encoded
    };
    budget.encoded = bound(&left).max(bound(&right));
    assert!(matches!(
        shard.encode(budget),
        Err(FormatError::ResourceExhausted(_))
    ));
    let mut ids = Vec::new();
    for part in [left, right] {
        part.encode(budget).unwrap();
        for i in 0..part.len() {
            ids.push(part.ids().unwrap().value(i).to_owned());
        }
    }
    assert_eq!(
        ids,
        entries.iter().map(|e| e.file.file_id()).collect::<Vec<_>>()
    );
}

#[test]
fn m9_legacy_patch_bindings_upgrade_without_object_rewrites() {
    let layout = layout();
    for version in [1, 2, 3] {
        let mut file = entry(1, 1, 7);
        if version == 3 {
            file.patches = crate::format::FilePatches::new(
                Some(object("data-old-fixed", ObjectKind::Data)),
                vec![2].into(),
                Some(object("data-old-dynamic", ObjectKind::Data)),
            )
            .unwrap();
        }
        let batch = Shard::build(&layout, std::slice::from_ref(&file))
            .unwrap()
            .batch;
        let n = batch.num_columns() - if version == 3 { 2 } else { 5 };
        let mut meta = batch.schema().metadata().clone();
        meta.insert(
            "kivodb.format".into(),
            format!("analytics-zonemap-shard/{version}"),
        );
        let legacy = Arc::new(Schema::new_with_metadata(
            batch.schema().fields()[..n].to_vec(),
            meta,
        ));
        let old = stored(
            Shard::checked(RecordBatch::try_new(legacy, batch.columns()[..n].to_vec()).unwrap())
                .unwrap(),
            1,
        );
        let decoded = Shard::decode(
            old.shard.encode(caps()).unwrap().into(),
            &old.object,
            &layout,
            caps(),
            1,
        )
        .unwrap();
        let bytes =
            object_store::ObjectBytes::new(old.shard.encode(caps()).unwrap(), usize::MAX).unwrap();
        let children = graph::children(&object_store::VerifiedBytes::hash(bytes), caps()).unwrap();
        for binding in file.patches.objects() {
            assert_eq!(
                children
                    .iter()
                    .filter(|child| child.key.as_str() == binding.key())
                    .count(),
                1
            );
        }
        let carried = decoded.entry(&layout, 0, 1024).unwrap();
        assert_eq!(carried.patches, file.patches);
        let rewritten = Shard::build(&layout, &[carried]).unwrap();
        assert_eq!(
            rewritten.entry(&layout, 0, 1024).unwrap().patches,
            file.patches
        );
        assert_eq!(
            rewritten.batch.schema().metadata()["kivodb.format"],
            "analytics-zonemap-shard/4"
        );
    }
}

#[test]
fn m9_block_directory_checks_extent_overlap_fragmentation_and_cap() {
    use crate::format::{FilePatches, MAX_PATCH_OBJECTS, PatchPack};
    let pack = |id| {
        PatchPack::new(
            object(&format!("data-patch-{id}"), ObjectKind::Data),
            id,
            false,
            2,
            2,
            (2, 2),
            vec![(0, 0, 1), (1, 1, 1)],
        )
    };
    let packs = (1..=MAX_PATCH_OBJECTS as u64).map(pack).collect::<Vec<_>>();
    let bind = |p| FilePatches::default().bind(p, 8193);
    assert!(bind(packs.clone()).is_ok());
    let mut overflow = packs.clone();
    overflow.push(pack(99));
    assert!(bind(overflow).is_err());
    assert!(bind(vec![pack(1), pack(1)]).is_err());
    for spans in [
        vec![(1, 0, 2)],
        vec![(0, 0, 2), (1, 1, 1)],
        vec![(0, 0, 1)],
        vec![(0, 2, 2)],
        vec![(2, 0, 2)],
    ] {
        assert!(
            bind(vec![PatchPack::new(
                object("data-x", ObjectKind::Data),
                1,
                false,
                3,
                2,
                (3, 2),
                spans
            )])
            .is_err()
        );
    }
}

#[test]
fn m9_shared_patch_directory_checks_slots_and_independent_field_extents() {
    use crate::format::{FilePatches, PatchPack};
    let pack = |field, rows, extent| {
        PatchPack::new(
            object("data-shared", ObjectKind::Data),
            field,
            false,
            rows,
            1,
            extent,
            vec![(0, 0, rows as u16)],
        )
    };
    let bind = |p| FilePatches::default().bind(p, 10);
    let a = pack(1, 2, (3, 2));
    let b = pack(2, 3, (3, 2));
    assert!(bind(vec![b.clone(), a.clone()]).is_err());
    assert!(bind(vec![a.clone(), pack(2, 4, (3, 2))]).is_err());
    assert!(bind(vec![a.clone(), pack(2, 3, (4, 2))]).is_err());
    assert!(bind(vec![a.clone(), pack(2, 1, (3, 3))]).is_err());
    let mut file = entry(1, 10, 20);
    file.patches = bind(vec![a, b]).unwrap();
    let layout = layout();
    let shard = Shard::build(&layout, std::slice::from_ref(&file)).unwrap();
    let restored = shard.entry(&layout, 0, 1024).unwrap();
    assert_eq!(restored.patches, file.patches);
    assert_eq!(restored.patches.objects().count(), 1);
    let index = shard
        .batch
        .column_by_name("patch_index")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let mut bytes = index.value(0).to_vec();
    bytes[8] = 1; // Slot zero now has no binding.
    let mut arrays = shard.batch.columns().to_vec();
    *arrays.last_mut().unwrap() = Arc::new(BinaryArray::from_vec(vec![&bytes]));
    let broken = RecordBatch::try_new(shard.batch.schema(), arrays).unwrap();
    assert!(patches::decode(&broken, 0).is_err());
}

#[test]
fn m9_mixed_directory_order_extents_and_gc() {
    use crate::format::{FilePatches, PatchPack};
    let source = object("data-mixed", ObjectKind::Data);
    let pack = |dense, block, start, len, rows| {
        PatchPack::new(
            source.clone(),
            1,
            dense,
            rows,
            1,
            (8192, 2),
            vec![(block, start, len)],
        )
    };
    let sparse = pack(false, 1, 0, 1, 1);
    let dense = pack(true, 0, 0, 8192, 8192);
    let bind = |packs| FilePatches::default().bind(packs, 8193);
    let mixed = bind(vec![sparse.clone(), dense.clone()]).unwrap();
    assert_eq!(mixed.objects().count(), 1);
    assert!(matches!(
        bind(vec![dense.clone(), sparse.clone()]),
        Err(FormatError::Corruption("patch object directory"))
    ));
    assert!(matches!(
        bind(vec![pack(false, 0, 0, 1, 1), dense.clone()]),
        Err(FormatError::Corruption("duplicate patch block"))
    ));
    assert!(matches!(
        bind(vec![sparse.clone(), pack(true, 0, 1, 8192, 8192)]),
        Err(FormatError::Corruption("patch block binding"))
    ));
    assert!(matches!(
        bind(vec![sparse, pack(true, 0, 0, 8192, 8193)]),
        Err(FormatError::Corruption("patch block binding"))
    ));
    let mut file = entry(1, 10, 20);
    file.file = Arc::new(
        DataFileRef::new(
            "1".into(),
            object("data-1", ObjectKind::Data),
            8193,
            [2; 32],
            1,
            [3; 32],
            10u64.to_be_bytes().to_vec(),
            20u64.to_be_bytes().to_vec(),
            object("metadata-1", ObjectKind::FileMetadata),
            64,
        )
        .unwrap(),
    );
    file.patches = mixed;
    let layout = layout();
    let shard = Shard::build(&layout, &[file]).unwrap();
    let children = graph::children(
        &object_store::VerifiedBytes::hash(
            object_store::ObjectBytes::new(shard.encode(caps()).unwrap(), usize::MAX).unwrap(),
        ),
        caps(),
    )
    .unwrap();
    assert_eq!(
        children
            .iter()
            .filter(|c| c.key.as_str() == source.key())
            .count(),
        1
    );
    let index = shard
        .batch
        .column_by_name("patch_index")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    for offset in [9, 14, 54, 64] {
        let mut bytes = index.value(0).to_vec();
        bytes[offset] ^= 1;
        let mut arrays = shard.batch.columns().to_vec();
        *arrays.last_mut().unwrap() = Arc::new(BinaryArray::from_vec(vec![&bytes]));
        let broken = RecordBatch::try_new(shard.batch.schema(), arrays).unwrap();
        assert!(matches!(
            patches::decode(&broken, 0).and_then(bind),
            Err(FormatError::Corruption(_))
        ));
        let bytes =
            object_store::ObjectBytes::new(codec::encode(&broken, caps()).unwrap(), usize::MAX)
                .unwrap();
        assert!(matches!(
            graph::children(&object_store::VerifiedBytes::hash(bytes), caps()),
            Err(crate::domain::error::EngineError::Corruption { .. })
        ));
    }
}
