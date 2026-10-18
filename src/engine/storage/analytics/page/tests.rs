use super::*;
use crate::common::config::AnalyticsFormatLimits;
fn binding(directory: DirectoryKind, level: u8) -> PageSchema {
    PageSchema {
        directory,
        level,
        table: "t".into(),
        history: "h".into(),
        comparator: [7; 32],
    }
}
fn object(kind: ObjectKind) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/{}", kind as u8),
            "v".repeat(4096),
            10000,
            [1; 32],
            kind,
        )
        .unwrap(),
    )
}
fn file() -> Arc<DataFileRef> {
    Arc::new(
        DataFileRef::new(
            "f".into(),
            object(ObjectKind::Data),
            100,
            [2; 32],
            1,
            [7; 32],
            vec![0],
            vec![255],
            object(ObjectKind::Integrity),
            object(ObjectKind::FileMetadata),
            100,
        )
        .unwrap(),
    )
}
fn roundtrip(page: &Page, key_cap: usize) {
    let frozen = page.encode().unwrap();
    assert!(frozen.bytes().len() as u64 <= page.bounds().encoded);
    let decoded = Page::decode(
        frozen.bytes(),
        frozen.digest(),
        frozen.schema(),
        page.binding().clone(),
        frozen.shape(),
        key_cap,
        AnalyticsFormatLimits::correctness_profile().directory_page,
    )
    .unwrap();
    assert_eq!(page.entries(), decoded.entries());
    assert_eq!(page.summary(), decoded.summary());
}
#[test]
fn typed_directories_roundtrip_and_pk_table_is_deduplicated() {
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let f = file();
    let cases = vec![
        (
            DirectoryKind::Primary,
            vec![
                LeafEntry {
                    key: vec![1],
                    value: LeafValue::Primary(PrimaryValue {
                        revision: 1,
                        mutation_ordinal: 0,
                        location: (FileKey::from_file(&f.clone()), 0),
                    }),
                },
                LeafEntry {
                    key: vec![2],
                    value: LeafValue::Primary(PrimaryValue {
                        revision: 2,
                        mutation_ordinal: 1,
                        location: (FileKey::from_file(&f.clone()), 99),
                    }),
                },
                LeafEntry {
                    key: vec![3],
                    value: LeafValue::Primary(PrimaryValue {
                        revision: 3,
                        mutation_ordinal: 0,
                        location: (FileKey::from_file(&file()), 0),
                    }),
                },
            ],
        ),
        (
            DirectoryKind::File,
            vec![LeafEntry {
                key: file_key(&f),
                value: LeafValue::File(
                    FileState::new(
                        "t",
                        "h",
                        f,
                        Arc::new(
                            SelectionRoot::new(
                                "t".into(),
                                "h".into(),
                                "f".into(),
                                100,
                                0,
                                SelectionMode::None,
                            )
                            .unwrap(),
                        ),
                    )
                    .unwrap(),
                ),
            }],
        ),
        (
            DirectoryKind::Operation,
            vec![LeafEntry {
                key: b"operation".to_vec(),
                value: LeafValue::Operation {
                    segment: object(ObjectKind::Results),
                    record_index: 0,
                    revision: 1,
                },
            }],
        ),
        (
            DirectoryKind::Revision,
            (1u64..=2)
                .map(|r| LeafEntry {
                    key: r.to_be_bytes().to_vec(),
                    value: LeafValue::Revision {
                        segment: object(ObjectKind::Results),
                        record_index: r - 1,
                        kind: if r == 1 {
                            ResultKind::Schema
                        } else {
                            ResultKind::Data
                        },
                        schema: [2; 32],
                    },
                })
                .collect(),
        ),
        (
            DirectoryKind::Selection,
            vec![LeafEntry {
                key: 0u64.to_be_bytes().to_vec(),
                value: LeafValue::Selection {
                    page: object(ObjectKind::Selection),
                    span_start: 0,
                    span_end: 65536,
                    cardinality: 23,
                },
            }],
        ),
    ];
    for (kind, rows) in cases {
        let page = Page::new(binding(kind, 0), Entries::Leaf(rows), 256, caps).unwrap();
        if kind == DirectoryKind::Primary {
            assert_eq!(page.shape().file_keys, 1);
        }
        roundtrip(&page, 256);
    }
}
#[test]
fn key_alignment_maximum_and_four_child_pages() {
    let limits = AnalyticsFormatLimits::correctness_profile();
    let cap = derive_schema_limits(&limits).unwrap().max_key_bytes;
    let maximal_file = Arc::new(
        DataFileRef::new(
            "f".repeat(IDENTITY_CAP),
            object(ObjectKind::Data),
            100,
            [2; 32],
            1,
            [7; 32],
            vec![1; cap],
            vec![2; cap],
            object(ObjectKind::Integrity),
            object(ObjectKind::FileMetadata),
            cap,
        )
        .unwrap(),
    );
    let deleted = Arc::new(
        SelectionRoot::new(
            "t".into(),
            "h".into(),
            maximal_file.file_id().into(),
            100,
            0,
            SelectionMode::None,
        )
        .unwrap(),
    );
    let file_page = Page::new(
        binding(DirectoryKind::File, 0),
        Entries::Leaf(vec![LeafEntry {
            key: file_key(&maximal_file),
            value: LeafValue::File(FileState::new("t", "h", maximal_file, deleted).unwrap()),
        }]),
        cap,
        limits.directory_page,
    )
    .unwrap();
    roundtrip(&file_page, cap);
    for width in [1, 7, 8, 63, 64, 65, 255, 256, cap] {
        let page = Page::new(
            binding(DirectoryKind::Primary, 0),
            Entries::Leaf(vec![LeafEntry {
                key: vec![1; width],
                value: LeafValue::Primary(PrimaryValue {
                    revision: u64::MAX,
                    mutation_ordinal: u64::MAX,
                    location: (FileKey::from_file(&file()), 99),
                }),
            }]),
            cap,
            limits.directory_page,
        )
        .unwrap();
        roundtrip(&page, cap);
        let schema =
            schema_identity(&page_schema(&binding(DirectoryKind::Primary, 0)).unwrap()).unwrap();
        let children = (0..4)
            .map(|i| {
                let pack = Arc::new(
                    PackRef::new(
                        object(ObjectKind::DirectoryPack),
                        ByteRange::new(9000, 100, 10000).unwrap(),
                        [2; 32],
                    )
                    .unwrap(),
                );
                ChildEntry {
                    lower: if i == 0 {
                        None
                    } else {
                        Some(vec![i as u8; width])
                    },
                    page: Arc::new(
                        PageRef::new(
                            pack,
                            ByteRange::new(64 + i * 1024, 1024, 10000).unwrap(),
                            [3; 32],
                            schema,
                            4096,
                            1,
                            SubtreeSummary::Count(1),
                        )
                        .unwrap(),
                    ),
                }
            })
            .collect();
        roundtrip(
            &Page::new(
                binding(DirectoryKind::Primary, 1),
                Entries::Internal(children),
                cap,
                limits.directory_page,
            )
            .unwrap(),
            cap,
        );
    }
}
#[test]
fn malformed_semantics_identity_and_limits_fail() {
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let row = LeafEntry {
        key: vec![1],
        value: LeafValue::Primary(PrimaryValue {
            revision: 1,
            mutation_ordinal: 0,
            location: (FileKey::from_file(&file()), 0),
        }),
    };
    let bind = binding(DirectoryKind::Primary, 0);
    assert!(
        Page::new(
            bind.clone(),
            Entries::Leaf(vec![row.clone(), row.clone()]),
            256,
            caps
        )
        .is_err()
    );
    let page = Page::new(bind.clone(), Entries::Leaf(vec![row]), 256, caps).unwrap();
    let f = page.encode().unwrap();
    assert!(
        Page::decode(
            f.bytes(),
            [0; 32],
            f.schema(),
            bind.clone(),
            f.shape(),
            256,
            caps
        )
        .is_err()
    );
    let mut wrong = bind.clone();
    wrong.history = "other".into();
    assert!(
        Page::decode(
            f.bytes(),
            f.digest(),
            f.schema(),
            wrong,
            f.shape(),
            256,
            caps
        )
        .is_err()
    );
    assert!(matches!(
        Page::decode(
            f.bytes(),
            f.digest(),
            f.schema(),
            bind,
            f.shape(),
            256,
            ArtifactCaps {
                encoded: caps.encoded,
                decoded: 1
            }
        ),
        Err(FormatError::ResourceExhausted(_))
    ));
    let revision = |r: u64| LeafEntry {
        key: r.to_be_bytes().to_vec(),
        value: LeafValue::Revision {
            segment: object(ObjectKind::Results),
            record_index: 0,
            kind: ResultKind::Data,
            schema: [0; 32],
        },
    };
    assert!(
        Page::new(
            binding(DirectoryKind::Revision, 0),
            Entries::Leaf(vec![revision(1), revision(3)]),
            256,
            caps
        )
        .is_err()
    );
    let bad = LeafEntry {
        key: vec![1],
        value: LeafValue::Primary(PrimaryValue {
            revision: 1,
            mutation_ordinal: 0,
            location: (FileKey::new(vec![1; 257], "f".into()).unwrap(), 100),
        }),
    };
    assert!(
        Page::new(
            binding(DirectoryKind::Primary, 0),
            Entries::Leaf(vec![bad]),
            256,
            caps
        )
        .is_err()
    );
}

#[test]
fn pk_wire_rejects_duplicate_keys_bad_indices_null_locations_and_legacy_kind() {
    use arrow_schema::{DataType, Field, Schema};
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let bind = binding(DirectoryKind::Primary, 0);
    let page = Page::new(
        bind.clone(),
        Entries::Leaf(vec![LeafEntry {
            key: vec![1],
            value: LeafValue::Primary(PrimaryValue {
                revision: 1,
                mutation_ordinal: 0,
                location: (FileKey::from_file(&file()), u64::MAX),
            }),
        }]),
        256,
        caps,
    )
    .unwrap();
    // Ordinal validation requires FileState and belongs to the same-manifest reader.
    roundtrip(&page, 256);
    let schema = page_schema(&bind).unwrap();
    assert_eq!(schema.fields().len(), 4);
    assert_eq!(schema.field(3).name(), "file_keys");
    assert!(!schema.field(2).is_nullable());
    for case in 0..4 {
        let mut rows = page.cells().unwrap();
        let mut shape = page.shape();
        let mut wire_schema = schema.clone();
        match case {
            0 => {
                let Cell::List(keys) = &mut rows[0][3] else {
                    panic!()
                };
                keys.push(keys[0].clone());
                shape.file_keys += 1;
            }
            1 => rows[0][2] = Cell::Fields(vec![Cell::U(1), Cell::U(0)]),
            2 => {
                rows[0][2] = Cell::Null;
                let mut fields = schema.fields().to_vec();
                fields[2] = Arc::new(fields[2].as_ref().clone().with_nullable(true));
                wire_schema =
                    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
            }
            3 => {
                rows[0].insert(2, Cell::U(1));
                let mut fields = schema.fields().to_vec();
                fields.insert(2, Arc::new(Field::new("kind", DataType::UInt8, false)));
                wire_schema =
                    Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
            }
            _ => unreachable!(),
        }
        let columns = wire_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| arrays::array(f, &[rows[0][i].clone()]).unwrap())
            .collect();
        let bytes = encode_batch(&RecordBatch::try_new(wire_schema, columns).unwrap()).unwrap();
        assert!(
            Page::decode(
                &bytes,
                crate::object_store::digest(&bytes),
                schema_identity(&schema).unwrap(),
                bind.clone(),
                shape,
                256,
                caps
            )
            .is_err(),
            "case {case}"
        );
    }
}
