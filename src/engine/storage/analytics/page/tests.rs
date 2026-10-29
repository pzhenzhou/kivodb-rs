use bytes::Bytes;

use super::*;
use crate::common::config::AnalyticsFormatLimits;
use crate::object_store;
#[test]
fn protocol_directories_roundtrip_and_prefix_bounds_match() {
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let cases = vec![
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
    ];
    for (kind, rows) in cases {
        let page = Page::new(binding(kind, 0), Entries::Leaf(rows), 256, caps).unwrap();
        assert_eq!(page.shape().object_bytes, 4096);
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
    for width in [1, 7, 8, 63, 64, 65, 255, 256] {
        let page = Page::new(
            binding(DirectoryKind::Operation, 0),
            Entries::Leaf(vec![LeafEntry {
                key: vec![1; width],
                value: LeafValue::Operation {
                    segment: object(ObjectKind::Results),
                    record_index: 0,
                    revision: u64::MAX,
                },
            }]),
            cap,
            limits.directory_page,
        )
        .unwrap();
        roundtrip(&page, cap);
        let schema =
            schema_identity(&page_schema(&binding(DirectoryKind::Operation, 0)).unwrap()).unwrap();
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
                binding(DirectoryKind::Operation, 1),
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
        value: LeafValue::Operation {
            segment: object(ObjectKind::Results),
            record_index: 0,
            revision: 1,
        },
    };
    let bind = binding(DirectoryKind::Operation, 0);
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
        key: vec![1; 257],
        value: LeafValue::Operation {
            segment: object(ObjectKind::Results),
            record_index: 0,
            revision: 1,
        },
    };
    assert!(
        Page::new(
            binding(DirectoryKind::Operation, 0),
            Entries::Leaf(vec![bad]),
            256,
            caps
        )
        .is_err()
    );
}

#[test]
fn verified_pages_check_order_eagerly_and_entries_lazily() {
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let bind = binding(DirectoryKind::Operation, 0);
    let row = |key: u8| LeafEntry {
        key: vec![key],
        value: LeafValue::Operation {
            segment: object(ObjectKind::Results),
            record_index: 0,
            revision: 1,
        },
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
        Bytes::from(encode_batch(&RecordBatch::try_new(schema.clone(), columns).unwrap()).unwrap())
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
                object_store::digest(&bytes),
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
    rows[1][3] = Cell::U(0);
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

mod gc;

mod fixtures;
use fixtures::{binding, expect, object, roundtrip};
