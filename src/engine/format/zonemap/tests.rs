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

impl Shard {
    pub(crate) fn large_test_shard() -> (Layout, Self) {
        let layout = layout();
        let entries = (0..3000).map(|n| entry(n, n, n + 1)).collect::<Vec<_>>();
        let shard = Self::build(&layout, &entries).unwrap();
        (layout, shard)
    }
}
fn freeze(previous: &Directory, changes: Vec<Change>, sequence: usize) -> Directory {
    Directory::new(
        changes
            .into_iter()
            .enumerate()
            .map(|(index, change)| match change {
                Change::Reuse(index) => previous.stored(index).unwrap(),
                Change::Build(shard) => stored(shard, sequence + index),
            })
            .collect(),
    )
    .unwrap()
}
#[test]
fn recovery_ordinals_are_disjoint_and_validate_file_domains() {
    use crate::format::page::FileKey;
    let directory = Directory::new(vec![stored(
        Shard::build(&layout(), &[entry(1, 0, 9), entry(2, 10, 19)]).unwrap(),
        1,
    )])
    .unwrap();
    let file = |n: u64, id: &str| FileKey::new(n.to_be_bytes().to_vec(), id.into()).unwrap();
    assert_eq!(directory.recovery_ordinal(&file(0, "1"), 9).unwrap(), 9);
    assert_eq!(directory.recovery_ordinal(&file(10, "2"), 0).unwrap(), 10);
    assert!(directory.recovery_ordinal(&file(0, "1"), 10).is_err());
    assert!(directory.recovery_ordinal(&file(0, "2"), 0).is_err());
    assert!(directory.recovery_ordinal(&file(0, "3"), 0).is_err());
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
    let directory = freeze(
        &empty,
        empty.update(&layout, inputs, &[], 16, 64).unwrap(),
        0,
    );
    assert_eq!(directory.len(), 100);
    let before = directory
        .shards
        .resident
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
    let next = freeze(&directory, changes, 1000);
    assert_eq!(
        next.shards
            .resident
            .iter()
            .filter(|shard| before.contains(&shard.object))
            .count(),
        before.len() - 1
    );
    assert!(
        directory.shards.resident[directory.position("50").unwrap().shard]
            .shard
            .entry(&layout, directory.position("50").unwrap().row, 64)
            .unwrap()
            .pk_covered
    );
    let removed = (30..60).map(|id| id.to_string()).collect::<Vec<_>>();
    let final_directory = freeze(
        &next,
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
                final_directory.shards.resident[position.shard]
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
pub(crate) use cold::scan_fixture;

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
        &Directory::default(),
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
    let next = freeze(&directory, changes, 10);
    assert_eq!(
        next.shards.resident[0].object,
        directory.shards.resident[0].object
    );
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
    bytes[44] = 1; // Slot zero now has no binding.
    let mut arrays = shard.batch.columns().to_vec();
    *arrays.last_mut().unwrap() = Arc::new(BinaryArray::from_vec(vec![&bytes]));
    let broken = RecordBatch::try_new(shard.batch.schema(), arrays).unwrap();
    assert!(
        Shard::checked(broken)
            .and_then(|s| s.patch_bindings(0, 10))
            .is_err()
    );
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
    for offset in [9, 14, 34, 94, 114] {
        let mut bytes = index.value(0).to_vec();
        bytes[offset] ^= 1;
        let mut arrays = shard.batch.columns().to_vec();
        *arrays.last_mut().unwrap() = Arc::new(BinaryArray::from_vec(vec![&bytes]));
        let broken = RecordBatch::try_new(shard.batch.schema(), arrays).unwrap();
        assert!(matches!(
            Shard::checked(broken.clone()).and_then(|s| s.patch_bindings(0, 8193)),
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

#[test]
fn m9_patch_v5_roundtrip() {
    use crate::domain::path::{CanonicalPath, Shape};
    use crate::format::{FieldShape, PatchPack, Selector, Stream};
    let path = CanonicalPath::new(vec!["a".into(), "β".into()], 64).unwrap();
    let mut file = entry(1, 10, 20);
    let mut proof = crate::format::PatchProof::default();
    proof.fields.insert(
        17,
        FieldShape {
            base: (Shape([1, 0, 0, 0, 0, 1]), 4),
            ..Default::default()
        },
    );
    proof
        .members
        .insert((17, path.clone()), Shape([3, 2, 2, 3, 0, 1]));
    let mut p = PatchPack::new(
        object("data-member", ObjectKind::Data),
        17,
        false,
        1,
        1,
        (1, 1),
        vec![(0, 0, 1)],
    );
    p = p.with_stream(Stream {
        selector: Selector::Member(path.clone()),
        codec: 2,
        flags: 1,
        slot: 0,
        total: 1,
    });
    file.patches = file
        .patches
        .with_proof(Arc::new(proof))
        .bind(vec![p], 10)
        .unwrap();
    let layout = layout();
    let shard = Shard::build(&layout, std::slice::from_ref(&file)).unwrap();
    let index = shard
        .batch
        .column_by_name("patch_index")
        .unwrap()
        .as_any()
        .downcast_ref::<BinaryArray>()
        .unwrap();
    let bytes = index.value(0);
    assert_eq!(&bytes[..8], b"KPB5\x20\x00\x30\x00");
    assert_eq!(bytes.len(), 32 + 168 + 60 + path.encoded().len() + 48);
    assert_eq!(shard.entry(&layout, 0, 1024).unwrap().patches, file.patches);
    for offset in [
        0,
        6,
        8,
        12,
        16,
        18,
        20,
        24,
        26,
        28,
        200,
        212,
        bytes.len() - 40,
        bytes.len() - 38,
        bytes.len() - 22,
        bytes.len() - 4,
    ] {
        let mut damaged = bytes.to_vec();
        damaged[offset] ^= 128;
        let mut columns = shard.batch.columns().to_vec();
        *columns.last_mut().unwrap() = Arc::new(BinaryArray::from_vec(vec![&damaged]));
        let batch = RecordBatch::try_new(shard.batch.schema(), columns).unwrap();
        assert!(
            Shard::checked(batch)
                .and_then(|s| s.patch_bindings(0, 10))
                .is_err(),
            "offset {offset}"
        );
    }
}

#[test]
fn m9_path_clean_proofs() {
    use crate::domain::path::CanonicalPath;
    let key = |p: &str| CanonicalPath::new(p.split('.').map(str::to_owned).collect(), 64).unwrap();
    let mut words = [0; 4];
    bloom::include_path(&mut words, 7, &key("a.b.c"));
    for p in ["a", "a.b", "a.b.c", "a.b.c.d"] {
        assert!(bloom::overlaps(words, 7, &key(p)));
    }
    for p in ["a.d", "category", "a.b.d"] {
        assert!(!bloom::overlaps(words, 7, &key(p)));
    }
    assert!(!bloom::overlaps(words, 8, &key("a.b.c")));
    assert!(bloom::overlaps([u64::MAX; 4], 7, &key("category")));
}

#[test]
fn m9_zonemap_unsupported_version_rejected() {
    use crate::domain::error::EngineError;
    let layout = layout();
    let shard = Shard::build(&layout, &[entry(1, 0, 100)]).unwrap();
    let encode = |version: &str| {
        let mut schema = layout.shard.as_ref().clone();
        schema.metadata.insert(
            "kivodb.format",
            format!("analytics-zonemap-shard/{version}"),
        );
        let batch = RecordBatch::try_new(Arc::new(schema), shard.batch.columns().to_vec()).unwrap();
        codec::encode(&batch, caps()).unwrap()
    };
    let decode = |bytes: Vec<u8>| {
        codec::decode_authenticated(bytes.into(), layout.shard.clone(), caps(), 4096)
    };
    for version in ["3", "4", "9"] {
        let bytes = encode(version);
        let err = decode(bytes.clone()).unwrap_err();
        assert!(matches!(
            err,
            FormatError::Unsupported("zonemap shard format version")
        ));
        assert!(matches!(
            crate::format::format_error(err),
            EngineError::Unsupported { .. }
        ));
        let verified = object_store::VerifiedBytes::hash(
            object_store::ObjectBytes::new(bytes, usize::MAX).unwrap(),
        );
        assert!(matches!(
            graph::children(&verified, caps()),
            Err(EngineError::Unsupported { .. })
        ));
    }
    let mut truncated = encode("4");
    truncated.pop();
    for bytes in [truncated, encode("bad"), vec![0; 100]] {
        assert!(matches!(
            decode(bytes),
            Err(FormatError::Corruption("zonemap IPC file"))
        ));
    }
}

#[test]
fn directory_counts_check_overflow_and_pruning() {
    let shard = Shard::build(&layout(), &[entry(1, 1, 3), entry(2, 2, 4)]).unwrap();
    let stats = shard.summary().unwrap();
    assert_eq!((stats.files, stats.rows, stats.covered), (2, 20, 2));
    assert!(stats.overlaps(&4u64.to_be_bytes(), &9u64.to_be_bytes()));
    assert!(!stats.overlaps(&5u64.to_be_bytes(), &9u64.to_be_bytes()));
    let mut impossible = stats;
    impossible.rows = u64::MAX;
    assert!(impossible.append(stats).is_err());
    assert!(roots::Counts::new(stats, stats).is_err());
}

#[test]
fn directory_transition_checks_unique_ownership_and_rebases_ordinals() {
    let one = |id| {
        stored(
            Shard::build(&layout(), &[entry(id, id, id)]).unwrap(),
            id as usize,
        )
    };
    let old = Directory::new(vec![one(1), one(3)]).unwrap();
    let last = &old.shards.resident[1];
    let keep = || StoredShard {
        shard: last.shard.clone(),
        object: last.object.clone(),
    };
    let key = last.shard.key(0).unwrap();
    let next = old.transition(vec![keep()]).unwrap();
    assert_eq!(next.recovery_ordinal(&key, 1).unwrap(), 1);
    assert_eq!(old.recovery_ordinal(&key, 1).unwrap(), 11);
    let mut file = entry(2, 2, 2);
    file.file = Arc::new(
        DataFileRef::new(
            "2".into(),
            object("data-3", ObjectKind::Data),
            10,
            [2; 32],
            1,
            [3; 32],
            2u64.to_be_bytes().to_vec(),
            2u64.to_be_bytes().to_vec(),
            object("metadata-2", ObjectKind::FileMetadata),
            64,
        )
        .unwrap(),
    );
    let duplicate = || {
        stored(
            Shard::build(&layout(), std::slice::from_ref(&file)).unwrap(),
            2,
        )
    };
    assert!(matches!(
        Directory::new(vec![duplicate(), keep()]),
        Err(FormatError::Corruption("duplicate physical file owner"))
    ));
    assert!(old.transition(vec![duplicate(), keep()]).is_err());
    let patch = |id| {
        let mut file = entry(id, id, id);
        let pack = crate::format::PatchPack::new(
            object("data-patch", ObjectKind::Data),
            1,
            false,
            1,
            1,
            (1, 1),
            vec![(0, 0, 1)],
        );
        file.patches = crate::format::FilePatches::default()
            .bind(vec![pack], 10)
            .unwrap();
        stored(Shard::build(&layout(), &[file]).unwrap(), id as usize)
    };
    assert!(matches!(
        Directory::new(vec![patch(1), patch(2)]),
        Err(FormatError::Corruption("duplicate physical file owner"))
    ));
}

#[test]
fn incompatible_directory_markers_are_read_only() {
    let layout = layout();
    let directory = Directory::new(vec![]).unwrap();
    for (index, bytes) in [
        (true, directory.index(&layout, caps()).unwrap()),
        (false, deletions(&layout, &[], caps()).unwrap()),
    ] {
        let digest = object_store::digest(&bytes);
        assert!(matches!(
            codec::decode(
                Bytes::copy_from_slice(&bytes),
                &digest,
                layout.marker(index),
                caps(),
                1
            ),
            Err(FormatError::Unsupported(_))
        ));
        assert_eq!(object_store::digest(&bytes), digest);
    }
}
