use arrow_schema::{DataType, Field};

use super::*;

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
    let mut fields = vec![Field::new("key", DataType::Binary, false)];
    fields.extend(crate::format::schema::gc_graph_fields());
    let field = Field::new("row", DataType::Struct(fields.into()), false);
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
    fields.extend(crate::format::schema::gc_graph_job_fields());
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
