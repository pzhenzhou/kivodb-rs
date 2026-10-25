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
/// What a parent reference records about this frozen page.
fn expect(f: &FrozenPage) -> PageExpectation {
    PageExpectation {
        rows: f.shape().rows,
        decoded_bytes: f.bounds().decoded,
    }
}
fn roundtrip(page: &Page, key_cap: usize) {
    let frozen = page.encode().unwrap();
    assert!(frozen.bytes().len() as u64 <= page.bounds().encoded);
    // A reader observes exactly the shape that the writer sized.
    assert_eq!(
        super::super::preflight::observe_shape(
            frozen.bytes(),
            &page_schema(page.binding()).unwrap()
        )
        .unwrap(),
        page.shape()
    );
    let decoded = Page::decode(
        frozen.bytes(),
        frozen.digest(),
        frozen.schema(),
        page.binding().clone(),
        expect(&frozen),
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
        // Object strings are sized by their actual length (4,096 here).
        let objects = if kind == DirectoryKind::Primary {
            0
        } else {
            4096
        };
        assert_eq!(page.shape().object_bytes, objects);
        // Builders size and summarize prefixes incrementally; each prefix must
        // match a page constructed and validated from the same entries.
        let Entries::Leaf(entries) = page.entries() else {
            unreachable!()
        };
        let mut layout = LeafShape::default();
        for (i, e) in entries.iter().enumerate() {
            layout.push(e);
            let prefix = Page::new(
                binding(kind, 0),
                Entries::Leaf(entries[..=i].to_vec()),
                256,
                caps,
            )
            .unwrap();
            assert_eq!(layout.shape(), prefix.shape());
            assert_eq!(
                &leaf_summary(&binding(kind, 0), &entries[..=i]).unwrap(),
                prefix.summary()
            );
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
            expect(&f),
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
            expect(&f),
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
            expect(&f),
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
                PageExpectation {
                    rows: shape.rows,
                    decoded_bytes: u64::MAX,
                },
                256,
                caps
            )
            .is_err(),
            "case {case}"
        );
    }
}
#[test]
fn verified_pages_check_order_eagerly_and_entries_lazily() {
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let bind = binding(DirectoryKind::Primary, 0);
    let row = |key: u8| LeafEntry {
        key: vec![key],
        value: LeafValue::Primary(PrimaryValue {
            revision: 1,
            mutation_ordinal: 0,
            location: (FileKey::from_file(&file()), u64::from(key)),
        }),
    };
    let page = Page::new(
        bind.clone(),
        Entries::Leaf(vec![row(1), row(2), row(3)]),
        256,
        caps,
    )
    .unwrap();
    let schema = page_schema(&bind).unwrap();
    // Re-encode altered rows; the reference authenticates the altered bytes.
    let encode = |rows: &[Vec<Cell>]| {
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| {
                arrays::array(f, &rows.iter().map(|r| r[i].clone()).collect::<Vec<_>>()).unwrap()
            })
            .collect();
        bytes::Bytes::from(
            encode_batch(&RecordBatch::try_new(schema.clone(), columns).unwrap()).unwrap(),
        )
    };
    let verify = |bytes: bytes::Bytes| {
        let length = bytes.len() as u64;
        let object = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/lazy".into(),
                "v".into(),
                length + 128,
                [0; 32],
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let pack = Arc::new(
            PackRef::new(
                object,
                ByteRange::new(length + 8, 100, length + 128).unwrap(),
                [0; 32],
            )
            .unwrap(),
        );
        let reference = Arc::new(
            PageRef::new(
                pack,
                ByteRange::new(8, length, length + 128).unwrap(),
                crate::object_store::digest(&bytes),
                schema_identity(&schema).unwrap(),
                page.bounds().decoded,
                3,
                SubtreeSummary::Count(3),
            )
            .unwrap(),
        );
        VerifiedPage::decode(reference, bytes, bind.clone(), 256, caps)
    };
    // Unordered keys fail at construction, before any entry is materialized.
    let mut rows = page.cells().unwrap();
    let (a, b) = (rows[0][0].clone(), rows[1][0].clone());
    rows[0][0] = b;
    rows[1][0] = a;
    assert_eq!(
        verify(encode(&rows)).unwrap_err(),
        FormatError::Corruption("leaf key order or size")
    );
    // A semantically invalid entry is an error wherever it is read: a lookup
    // that hits it and full materialization. Other rows stay readable.
    let mut rows = page.cells().unwrap();
    rows[1][1] = Cell::Fields(vec![Cell::U(0), Cell::U(0)]);
    let lazy = verify(encode(&rows)).unwrap();
    assert_eq!(lazy.find(&[1]).unwrap(), Some(row(1).value));
    assert_eq!(lazy.find(&[4]).unwrap(), None);
    assert!(lazy.find(&[2]).is_err());
    assert!(lazy.page().is_err());
    // An intact page reads the same through columns and materialization.
    let intact = verify(encode(&page.cells().unwrap())).unwrap();
    for key in 1..=3 {
        assert_eq!(intact.find(&[key]).unwrap(), Some(row(key).value));
    }
    assert_eq!(intact.page().unwrap().entries(), page.entries());
}

fn gc_record(name: &str) -> gc_work::WorkRecord {
    use crate::object_store::{ListedObject, ObjectKey, ObjectVersion};
    gc_work::WorkRecord {
        object: ListedObject {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
            version: ObjectVersion("v".repeat(4096)),
            length: u64::MAX,
        },
        sha256: None,
        source: gc_work::WorkSource::Sweep { sweep_id: 1 },
        state: gc_work::WorkState::Unknown,
        attempts: 3,
        retry_at_ms: u64::MAX,
        error_code: 9,
    }
}

#[test]
fn gc_work_roundtrip_preserves_unknown_and_optional_digest() {
    use gc_work::{CandidateOrdinal, WorkSource, WorkState};

    use crate::object_store::ObjectIdentity;
    let mut manifest = gc_record("a");
    manifest.sha256 = Some([0; 32]);
    manifest.source = WorkSource::Manifest {
        manifest: ObjectIdentity {
            key: manifest.object.key.clone(),
            version: manifest.object.version.clone(),
            length: 10,
            sha256: [7; 32],
        },
        ordinal: CandidateOrdinal(u64::MAX),
    };
    let states = [
        WorkState::Discovered,
        WorkState::Protected,
        WorkState::DeleteIntent,
        WorkState::Unknown,
        WorkState::CompletionPending,
        WorkState::Paused,
    ];
    for state in states {
        manifest.state = state;
        let sweep = gc_record("b");
        let entries = vec![manifest.clone(), sweep]
            .into_iter()
            .map(|record| LeafEntry {
                key: record.object.key.as_str().as_bytes().to_vec(),
                value: LeafValue::GcWork(Arc::new(record)),
            })
            .collect();
        let page = Page::new(
            binding(DirectoryKind::GcWork, 0),
            Entries::Leaf(entries),
            1024,
            AnalyticsFormatLimits::correctness_profile().directory_page,
        )
        .unwrap();
        roundtrip(&page, 1024);
    }
    assert!(WorkState::try_from(0).is_err());
    assert!(WorkState::try_from(7).is_err());
}

#[test]
fn gc_work_rejects_scope_key_binding_and_capacity() {
    use crate::object_store::ObjectKey;
    let limits = AnalyticsFormatLimits::correctness_profile();
    let record = gc_record("a");
    let entry = LeafEntry {
        key: record.object.key.as_str().as_bytes().to_vec(),
        value: LeafValue::GcWork(Arc::new(record.clone())),
    };
    let bind = binding(DirectoryKind::GcWork, 0);
    let build = |entry, caps| Page::new(bind.clone(), Entries::Leaf(vec![entry]), 1024, caps);
    let mut wrong = entry.clone();
    wrong.key.push(b'x');
    assert!(build(wrong, limits.directory_page).is_err());
    for key in [
        "rust-analytics-1/gc/CURRENT.json",
        "catalog/CURRENT.json",
        "rust-analytics-1/pack",
    ] {
        let mut wrong = record.clone();
        wrong.object.key = ObjectKey::new(key).unwrap();
        assert!(
            build(
                LeafEntry {
                    key: key.as_bytes().to_vec(),
                    value: LeafValue::GcWork(Arc::new(wrong))
                },
                limits.directory_page
            )
            .is_err()
        );
    }
    assert!(
        build(
            entry.clone(),
            ArtifactCaps {
                encoded: 1,
                decoded: 1
            }
        )
        .is_err()
    );
    let mut wrong = record.clone();
    wrong.object.version.0.clear();
    assert!(
        build(
            LeafEntry {
                value: LeafValue::GcWork(Arc::new(wrong)),
                ..entry.clone()
            },
            limits.directory_page
        )
        .is_err()
    );
    let mut wrong = record;
    wrong.source = gc_work::WorkSource::Sweep { sweep_id: 0 };
    assert!(
        build(
            LeafEntry {
                value: LeafValue::GcWork(Arc::new(wrong)),
                ..entry.clone()
            },
            limits.directory_page
        )
        .is_err()
    );
    assert!(
        Page::new(
            binding(DirectoryKind::Operation, 0),
            Entries::Leaf(vec![entry]),
            1024,
            limits.directory_page
        )
        .is_err()
    );
}

#[test]
fn gc_source_roundtrip_and_identity_validation() {
    use gc_source::{SourceRecord, Traversal};
    use gc_work::CandidateOrdinal;

    use crate::common::identity::LogIdentity;
    use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};

    let manifest = |name: &str| ObjectIdentity {
        key: ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
        version: ObjectVersion("v".repeat(4096)),
        length: u64::MAX,
        sha256: [9; 32],
    };
    let idle = SourceRecord {
        history: LogIdentity {
            table_id: "t".repeat(256),
            history_epoch: "h".repeat(256),
        },
        completed_through: None,
        traversal: None,
    };
    let mut active = idle.clone();
    active.completed_through = Some(manifest("previous"));
    active.traversal = Some(Traversal {
        target_head: manifest("head"),
        current: manifest("current"),
        next_parent: Some(manifest("previous")),
        next_candidate: CandidateOrdinal(u64::MAX),
    });
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    for record in [idle.clone(), active.clone()] {
        let page = Page::new(
            binding(DirectoryKind::GcSource, 0),
            Entries::Leaf(vec![LeafEntry {
                key: record.key().unwrap(),
                value: LeafValue::GcSource(Arc::new(record)),
            }]),
            1024,
            caps,
        )
        .unwrap();
        roundtrip(&page, 1024);
    }
    assert!(active.validate(b"wrong history").is_err());
    let mut wrong = active.clone();
    wrong.traversal.as_mut().unwrap().next_parent = Some(manifest("current"));
    assert!(wrong.validate(&wrong.key().unwrap()).is_err());
    let mut wrong = active.clone();
    wrong.traversal.as_mut().unwrap().target_head = manifest("current");
    wrong.traversal.as_mut().unwrap().target_head.version = ObjectVersion("different".into());
    assert!(wrong.validate(&wrong.key().unwrap()).is_err());
    let mut wrong = active.clone();
    wrong.completed_through.as_mut().unwrap().key =
        ObjectKey::new("rust-analytics-1/gc/other").unwrap();
    assert!(wrong.validate(&wrong.key().unwrap()).is_err());
    let mut wrong = active.clone();
    wrong.completed_through.as_mut().unwrap().version = ObjectVersion("v".repeat(4097));
    assert!(wrong.validate(&wrong.key().unwrap()).is_err());
    let mut wrong = idle.clone();
    wrong.history.table_id = "t".repeat(257);
    assert!(wrong.key().is_err());
    let mut other = idle;
    other.history = LogIdentity {
        table_id: "ab".into(),
        history_epoch: "c".into(),
    };
    let key = other.key().unwrap();
    other.history = LogIdentity {
        table_id: "a".into(),
        history_epoch: "bc".into(),
    };
    assert_ne!(
        key,
        other.key().unwrap(),
        "history concatenation must be unambiguous"
    );
    assert!(
        Page::new(
            binding(DirectoryKind::GcWork, 0),
            Entries::Leaf(vec![LeafEntry {
                key: active.key().unwrap(),
                value: LeafValue::GcSource(Arc::new(active)),
            }]),
            1024,
            caps
        )
        .is_err()
    );
}

#[test]
fn gc_graph_nodes_edges_roundtrip_and_local_validation() {
    use gc_graph::{Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node};

    use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};

    let parent = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/graph-parent").unwrap(),
        version: ObjectVersion("v".repeat(4096)),
        length: u64::MAX,
        sha256: [3; 32],
    };
    let mut child = parent.clone();
    child.key = ObjectKey::new("rust-analytics-1/pack/graph-child").unwrap();
    let node = GraphRecord {
        object: parent.clone(),
        value: GraphValue::Node(Node {
            incoming: u64::MAX,
            roots: 0,
            coverage: Coverage::Prefix {
                next: EdgeOrdinal(0),
            },
        }),
    };
    let edge = GraphRecord {
        object: parent,
        value: GraphValue::Edge {
            ordinal: EdgeOrdinal(u64::MAX - 1),
            child,
        },
    };
    let mut complete = node.clone();
    complete.value = GraphValue::Node(Node {
        incoming: 0,
        roots: u64::MAX,
        coverage: Coverage::Complete { edges: u64::MAX },
    });
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    for record in [&node, &complete] {
        let page = Page::new(
            binding(DirectoryKind::GcGraph, 0),
            Entries::Leaf(vec![
                LeafEntry {
                    key: record.key().unwrap(),
                    value: LeafValue::GcGraph(Arc::new(record.clone())),
                },
                LeafEntry {
                    key: edge.key().unwrap(),
                    value: LeafValue::GcGraph(Arc::new(edge.clone())),
                },
            ]),
            16384,
            caps,
        )
        .unwrap();
        roundtrip(&page, 16384);
        assert!(
            Page::new(
                page.binding().clone(),
                page.entries().clone(),
                16384,
                ArtifactCaps {
                    encoded: 1,
                    decoded: caps.decoded
                }
            )
            .is_err()
        );
        assert!(
            Page::new(
                page.binding().clone(),
                page.entries().clone(),
                16384,
                ArtifactCaps {
                    encoded: caps.encoded,
                    decoded: 1
                }
            )
            .is_err()
        );
    }
    assert!(node.key().unwrap() < edge.key().unwrap());
    let mut other_version = node.clone();
    other_version.object.version = ObjectVersion("other".into());
    assert_ne!(node.key().unwrap(), other_version.key().unwrap());
    assert!(node.validate(&edge.key().unwrap()).is_err());

    let mut invalid = vec![];
    let mut overflow = node.clone();
    if let GraphValue::Node(node) = &mut overflow.value {
        node.roots = 1;
    }
    invalid.push(overflow);
    let mut self_edge = edge.clone();
    if let GraphValue::Edge { child, .. } = &mut self_edge.value {
        *child = self_edge.object.clone();
        child.version = ObjectVersion("different-version".into());
    }
    invalid.push(self_edge);
    let mut bad_ordinal = edge.clone();
    if let GraphValue::Edge { ordinal, .. } = &mut bad_ordinal.value {
        *ordinal = EdgeOrdinal(u64::MAX);
    }
    invalid.push(bad_ordinal);
    let mut bad_child = edge;
    if let GraphValue::Edge { child, .. } = &mut bad_child.value {
        child.length = 0;
    }
    invalid.push(bad_child);
    for record in invalid {
        assert!(
            Page::new(
                binding(DirectoryKind::GcGraph, 0),
                Entries::Leaf(vec![LeafEntry {
                    key: record.key().unwrap(),
                    value: LeafValue::GcGraph(Arc::new(record))
                },]),
                16384,
                caps
            )
            .is_err()
        );
    }
    for (key, version, length) in [
        ("rust-analytics-1/gc/pack/foreign", "v".into(), 1),
        ("rust-analytics-1/pack/valid", String::new(), 1),
        ("rust-analytics-1/pack/valid", "v".repeat(4097), 1),
        ("rust-analytics-1/pack/valid", "v".into(), 0),
    ] {
        let mut invalid = node.clone();
        invalid.object.key = ObjectKey::new(key).unwrap();
        invalid.object.version = ObjectVersion(version);
        invalid.object.length = length;
        assert!(invalid.key().is_err());
    }
}

#[test]
fn gc_graph_decode_rejects_missing_digest_invalid_union_and_unknown_coverage() {
    use gc_graph::{Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node};

    use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};

    let record = GraphRecord {
        object: ObjectIdentity {
            key: ObjectKey::new("rust-analytics-1/pack/node").unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
            sha256: [1; 32],
        },
        value: GraphValue::Node(Node {
            incoming: 0,
            roots: 1,
            coverage: Coverage::Prefix {
                next: EdgeOrdinal(0),
            },
        }),
    };
    let mut fields = vec![arrow_schema::Field::new(
        "key",
        arrow_schema::DataType::Binary,
        false,
    )];
    fields.extend(gc_graph::fields());
    let field =
        arrow_schema::Field::new("row", arrow_schema::DataType::Struct(fields.into()), false);
    for case in 0..4 {
        let mut cells = vec![Cell::Bytes(record.key().unwrap())];
        cells.extend(record.cells());
        match case {
            0 => {
                let Cell::Fields(identity) = &mut cells[1] else {
                    unreachable!()
                };
                identity[3] = Cell::Null;
            }
            1 => cells[2] = Cell::Null,
            2 => {
                let Cell::Fields(node) = &mut cells[2] else {
                    unreachable!()
                };
                node[2] = Cell::U(99);
            }
            3 => cells[3] = Cell::Fields(vec![Cell::U(0), cells[1].clone()]),
            _ => unreachable!(),
        }
        let array = arrays::array(&field, &[Cell::Fields(cells)]).unwrap();
        let structure = values::structure(array.as_ref(), true).unwrap();
        let error = gc_graph::Columns::new(structure)
            .unwrap()
            .get(0)
            .unwrap_err();
        if case == 2 {
            assert!(matches!(error, FormatError::Unsupported(_)));
        } else {
            assert!(matches!(error, FormatError::Corruption(_)));
        }
    }
}

fn graph_job_record() -> gc_graph_job::GraphJobRecord {
    use gc_graph::EdgeOrdinal;
    use gc_graph_job::{ChunkSequence, GraphJobRecord, JobOrdinal, JobPhase, TransitionId};

    use crate::object_store::{ObjectIdentity, ObjectKey, ObjectVersion};

    let root = ObjectIdentity {
        key: ObjectKey::new("rust-analytics-1/checkpoint/job-root").unwrap(),
        version: ObjectVersion("v".repeat(4096)),
        length: u64::MAX,
        sha256: [6; 32],
    };
    GraphJobRecord {
        transition: TransitionId::new("t".repeat(256)).unwrap(),
        job: JobOrdinal(0),
        phase: JobPhase::Add,
        root: root.clone(),
        retained_root: None,
        object: root,
        next_edge: EdgeOrdinal(0),
        applied_chunk: ChunkSequence(0),
    }
}

#[test]
fn gc_graph_job_roundtrip_initial_and_applied_add_remove_records() {
    use gc_graph::EdgeOrdinal;
    use gc_graph_job::{ChunkSequence, JobOrdinal, JobPhase};

    use crate::object_store::ObjectKey;

    let initial = graph_job_record();
    let mut applied = initial.clone();
    applied.job = JobOrdinal(u64::MAX);
    applied.phase = JobPhase::Remove;
    applied.next_edge = EdgeOrdinal(u64::MAX);
    applied.applied_chunk = ChunkSequence(u64::MAX);
    let mut retained = applied.root.clone();
    retained.key = ObjectKey::new("rust-analytics-1/checkpoint/old-root").unwrap();
    applied.retained_root = Some(retained);
    applied.object.key = ObjectKey::new("rust-analytics-1/pack/child").unwrap();
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let entries = Entries::Leaf(vec![
        LeafEntry {
            key: initial.key(),
            value: LeafValue::GcGraphJob(Arc::new(initial.clone())),
        },
        LeafEntry {
            key: applied.key(),
            value: LeafValue::GcGraphJob(Arc::new(applied)),
        },
    ]);
    let page = Page::new(
        binding(DirectoryKind::GcGraphJob, 0),
        entries.clone(),
        1024,
        caps,
    )
    .unwrap();
    roundtrip(&page, 1024);
    for limits in [
        ArtifactCaps {
            encoded: 1,
            decoded: caps.decoded,
        },
        ArtifactCaps {
            encoded: caps.encoded,
            decoded: 1,
        },
    ] {
        assert!(matches!(
            Page::new(page.binding().clone(), entries.clone(), 1024, limits),
            Err(FormatError::ResourceExhausted(_))
        ));
    }
    assert!(Page::new(binding(DirectoryKind::GcGraph, 0), entries, 1024, caps).is_err());
    assert!(initial.validate(b"wrong job").is_err());
}

#[test]
fn gc_graph_job_rejects_invalid_identity_cursor_and_phase() {
    use arrow_schema::{DataType, Field};
    use gc_graph::EdgeOrdinal;
    use gc_graph_job::TransitionId;

    use crate::object_store::{ObjectKey, ObjectVersion};

    for transition in [String::new(), "t".repeat(257), "bad\nidentity".into()] {
        assert!(TransitionId::new(transition).is_err());
    }
    let initial = graph_job_record();
    let mut invalid = initial.clone();
    invalid.next_edge = EdgeOrdinal(1);
    assert!(invalid.validate(&invalid.key()).is_err());
    let mut invalid = initial.clone();
    invalid.object.version = ObjectVersion("other-version".into());
    assert!(invalid.validate(&invalid.key()).is_err());
    let mut invalid = initial.clone();
    let mut retained = invalid.root.clone();
    retained.sha256 = [9; 32];
    invalid.retained_root = Some(retained);
    assert!(invalid.validate(&invalid.key()).is_err());
    for key in ["rust-analytics-1/gc/pack/foreign", "outside/data"] {
        let mut invalid = initial.clone();
        invalid.root.key = ObjectKey::new(key).unwrap();
        assert!(invalid.validate(&invalid.key()).is_err());
    }

    let mut fields = vec![Field::new("key", DataType::Binary, false)];
    fields.extend(gc_graph_job::fields());
    let row_field = Field::new("row", DataType::Struct(fields.into()), false);
    for case in 0..5 {
        let mut cells = vec![Cell::Bytes(initial.key())];
        cells.extend(initial.cells());
        match case {
            0 => cells[3] = Cell::U(99),
            1 => {
                let Cell::Fields(root) = &mut cells[4] else {
                    unreachable!()
                };
                root[3] = Cell::Null;
            }
            2 => cells[1] = Cell::Text("bad\nidentity".into()),
            3 => cells[7] = Cell::U(1),
            4 => {
                cells[5] = cells[4].clone();
                let Cell::Fields(retained) = &mut cells[5] else {
                    unreachable!()
                };
                retained[3] = Cell::Null;
            }
            _ => unreachable!(),
        }
        let array = arrays::array(&row_field, &[Cell::Fields(cells)]).unwrap();
        let structure = values::structure(array.as_ref(), true).unwrap();
        let error = gc_graph_job::Columns::new(structure)
            .unwrap()
            .get(0)
            .and_then(|record| record.validate(&initial.key()))
            .unwrap_err();
        if case == 0 {
            assert!(matches!(error, FormatError::Unsupported(_)));
        } else {
            assert!(matches!(error, FormatError::Corruption(_)));
        }
    }
}
