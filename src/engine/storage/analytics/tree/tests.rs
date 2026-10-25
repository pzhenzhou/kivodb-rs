use std::collections::BTreeMap;

use super::super::fixtures::StoredPages;
use super::super::page::FileKey;
use super::*;
fn tree() -> Tree {
    let limits = AnalyticsFormatLimits {
        directory_page: crate::common::config::ArtifactCaps {
            encoded: 128 << 10,
            decoded: 1 << 20,
        },
        ..AnalyticsFormatLimits::correctness_profile()
    };
    Tree::empty(
        PageSchema {
            directory: DirectoryKind::Operation,
            level: 0,
            table: "t".into(),
            history: "h".into(),
            comparator: [8; 32],
        },
        limits,
    )
    .unwrap()
}
fn mutation(key: u64, rev: u64) -> Mutation {
    Mutation {
        expected: Default::default(),
        key: format!("{key:06}").into_bytes(),
        value: Some(LeafValue::Operation {
            segment: Arc::new(
                // Worst-case version strings keep these pages small, so the
                // fixtures exercise multi-level trees.
                ObjectRef::new(
                    "rust-analytics-1/results".into(),
                    "v".repeat(4096),
                    100,
                    [1; 32],
                    ObjectKind::Results,
                )
                .unwrap(),
            ),
            record_index: key,
            revision: rev,
        }),
    }
}
fn entries(tree: &Tree, pages: &PageSet) -> BTreeMap<Vec<u8>, LeafValue> {
    tree.scan(None, None, pages, 10000)
        .unwrap()
        .into_iter()
        .map(|e| (e.key, e.value))
        .collect()
}
/// Freeze a candidate child first into fixture packs and reopen it cold.
/// The returned page set holds every page decoded from its exact IPC bytes.
fn freeze(candidate: &Candidate) -> (Tree, PageSet, StoredPages) {
    let mut refs = BTreeMap::new();
    let mut stored = StoredPages::new(
        candidate.tree.key_cap(),
        candidate.tree.limits().directory_page,
    );
    let mut seen = std::collections::BTreeSet::new();
    for node in &candidate.pages {
        if let Contents::Internal(children) = node.contents() {
            for child in children {
                if let Link::Local(child) = &child.link {
                    assert!(seen.contains(&child.id()));
                }
            }
        }
        assert!(seen.insert(node.id()));
        let page = node
            .freeze(
                candidate.tree.binding(),
                candidate.tree.key_cap(),
                candidate.tree.limits(),
                |id| {
                    refs.get(&id)
                        .cloned()
                        .ok_or(FormatError::Corruption("parent before child"))
                },
            )
            .unwrap();
        assert!(node.bounds.fits(
            candidate.tree.limits.directory_page.encoded,
            candidate.tree.limits.directory_page.decoded
        ));
        let reference = stored.store(&page);
        assert!(reference.range().length() <= node.bounds.encoded);
        refs.insert(node.id, reference);
    }
    let root = match candidate.tree.root().unwrap() {
        Link::Local(n) => refs[&n.id].clone(),
        Link::Remote(p) => p.clone(),
    };
    (
        Tree::reopen(
            candidate.tree.binding.clone(),
            root,
            candidate.tree.limits.clone(),
        )
        .unwrap(),
        stored.page_set(),
        stored,
    )
}
/// Decode each requested page from the fixture store, in request order.
fn verified(
    stored: &StoredPages,
    references: &[Arc<PageRef>],
) -> Result<Vec<VerifiedPage>, crate::api::EngineError> {
    references
        .iter()
        .map(|r| {
            stored
                .verified(r)
                .map_err(|e| crate::api::EngineError::Corruption {
                    reason: e.to_string(),
                })
        })
        .collect()
}
#[test]
fn model_updates_splits_old_roots_and_cold_reopen() {
    let mut tree = tree();
    let pages = PageSet::default();
    let mut model = BTreeMap::new();
    let mut seed = 7u64;
    for batch in 0..30 {
        let old = tree.clone();
        let before = model.clone();
        let mut changes = Vec::new();
        for _ in 0..20 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let mut m = mutation((seed >> 32) % 350, batch + 1);
            if seed.is_multiple_of(5) {
                m.value = None;
            }
            changes.push(m);
        }
        changes.sort_by(|a, b| a.key.cmp(&b.key));
        for m in &changes {
            match &m.value {
                Some(v) => {
                    model.insert(m.key.clone(), v.clone());
                }
                None => {
                    model.remove(&m.key);
                }
            }
        }
        let candidate = tree.apply(&changes, &pages, 512 << 20).unwrap();
        assert_eq!(entries(&old, &pages), before);
        assert_eq!(entries(&candidate.tree, &pages), model);
        let (cold, loaded, _) = freeze(&candidate);
        assert_eq!(entries(&cold, &loaded), model);
        for (k, v) in &model {
            assert_eq!(cold.lookup(k, &loaded).unwrap().as_ref(), Some(v));
        }
        tree = candidate.tree;
    }
    // A put-only batch with repeated keys copies each touched node once: every
    // constructed node is reachable, and no superseded intermediate exists.
    let mut changes = (0..60)
        .map(|i| mutation((i * 7) % 40, 100 + i))
        .collect::<Vec<_>>();
    changes.sort_by(|a, b| a.key.cmp(&b.key));
    for m in &changes {
        model.insert(m.key.clone(), m.value.clone().unwrap());
    }
    let candidate = tree.apply(&changes, &pages, 512 << 20).unwrap();
    assert_eq!(entries(&candidate.tree, &pages), model);
    let created = candidate.tree.next_id - tree.next_id;
    assert_eq!(
        created as usize,
        candidate
            .pages
            .iter()
            .filter(|n| n.id().0 >= tree.next_id)
            .count()
    );
    tree = candidate.tree;
    assert!(tree.binding.level >= 2);
    let keys = model.keys().cloned().collect::<Vec<_>>();
    for key in keys {
        tree = tree
            .apply(
                &[Mutation {
                    expected: Default::default(),
                    key: key.clone(),
                    value: None,
                }],
                &pages,
                64 << 20,
            )
            .unwrap()
            .tree;
        model.remove(&key);
        assert_eq!(entries(&tree, &pages), model);
    }
    assert!(tree.root().is_none());
}
#[test]
fn local_references_must_fit_the_planned_bound() {
    // Parents are planned for short pack versions before children upload.
    let planned = tree().with_reference_bound(ReferenceBound::new(1).unwrap());
    let candidate = planned
        .apply(
            &(0..300).map(|i| mutation(i, 1)).collect::<Vec<_>>(),
            &PageSet::default(),
            1 << 30,
        )
        .unwrap();
    assert!(candidate.tree.binding.level > 0);
    let mut stored = StoredPages::new(
        candidate.tree.key_cap(),
        candidate.tree.limits().directory_page,
    );
    let mut refs = BTreeMap::new();
    for node in &candidate.pages {
        let frozen = node.freeze(
            candidate.tree.binding(),
            candidate.tree.key_cap(),
            candidate.tree.limits(),
            |id| {
                refs.get(&id)
                    .cloned()
                    .ok_or(FormatError::Corruption("parent before child"))
            },
        );
        if node.level() == 0 {
            // Children upload with longer versions than the parent planned.
            refs.insert(
                node.id(),
                stored.store_with_version(&frozen.unwrap(), "v".repeat(200)),
            );
        } else {
            assert_eq!(
                frozen.unwrap_err(),
                FormatError::Corruption("resolved page exceeds logical bound")
            );
            return;
        }
    }
    panic!("no parent page");
}
#[test]
fn missing_pages_retry_and_workspace_failure_are_atomic() {
    let base = tree()
        .apply(
            &(0..120).map(|i| mutation(i, 1)).collect::<Vec<_>>(),
            &PageSet::default(),
            1 << 30,
        )
        .unwrap();
    let (cold, full, stored) = freeze(&base);
    let original = entries(&cold, &full);
    let deletes: Vec<_> = (0..119)
        .map(|i| Mutation {
            expected: Default::default(),
            key: mutation(i, 1).key,
            value: None,
        })
        .collect();
    let reduced = cold.apply(&deletes, &full, 1 << 30).unwrap();
    assert_eq!(reduced.tree.binding.level, 0);
    assert_eq!(entries(&reduced.tree, &full).len(), 1);
    assert_eq!(entries(&cold, &full), original);
    let changes = vec![mutation(5, 2), mutation(110, 3)];
    assert!(matches!(
        cold.apply(&changes, &full, 1),
        Err(BuildError::Format(FormatError::ResourceExhausted(_)))
    ));
    let once = cold.apply(&changes, &full, 64 << 20).unwrap();
    assert!(matches!(
        cold.apply(&changes, &full, once.workspace_charged - 1),
        Err(BuildError::Format(FormatError::ResourceExhausted(
            "candidate page cursor"
        )))
    ));
    assert_eq!(entries(&cold, &full), original);
    let mut partial = PageSet::default();
    let retried = loop {
        match cold.apply(&changes, &partial, 64 << 20) {
            Ok(result) => break result,
            Err(BuildError::NeedPages(refs)) => {
                for r in refs {
                    partial.insert(stored.verified(&r).unwrap());
                }
            }
            Err(e) => panic!("{e:?}"),
        }
    };
    assert_eq!(entries(&retried.tree, &full), entries(&once.tree, &full));
    assert_eq!(entries(&cold, &full), original);
    assert!(once.pages.len() < base.pages.len());
    assert!(once.replaced.len() < full.len());
    let scanned = cold
        .scan(Some(b"000020"), Some(b"000030"), &full, 10)
        .unwrap();
    assert_eq!(scanned.len(), 10);
    assert!(cold.scan(None, None, &full, 1).is_err());
}

#[test]
fn maximum_primary_keys_split_without_changing_retained_locations() {
    let limits = AnalyticsFormatLimits::correctness_profile();
    let tree = Tree::empty(
        PageSchema {
            directory: DirectoryKind::Primary,
            level: 0,
            table: "t".into(),
            history: "h".into(),
            comparator: [8; 32],
        },
        limits,
    )
    .unwrap();
    let object = |kind| {
        Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/{}", kind as u8),
                "v".into(),
                1024,
                [1; 32],
                kind,
            )
            .unwrap(),
        )
    };
    let file = Arc::new(
        DataFileRef::new(
            "f".into(),
            object(ObjectKind::Data),
            100,
            [1; 32],
            1,
            [8; 32],
            vec![0],
            vec![255],
            object(ObjectKind::Integrity),
            object(ObjectKind::FileMetadata),
            256,
        )
        .unwrap(),
    );
    let changes: Vec<_> = (0u64..80)
        .map(|i| {
            let mut key = vec![1; tree.key_cap];
            key[..8].copy_from_slice(&i.to_be_bytes());
            Mutation {
                expected: Default::default(),
                key,
                value: Some(LeafValue::Primary(page::PrimaryValue {
                    revision: 1,
                    mutation_ordinal: i,
                    location: (FileKey::from_file(&file.clone()), i),
                })),
            }
        })
        .collect();
    let base = tree.apply(&changes, &PageSet::default(), 1 << 30).unwrap();
    let old = entries(&base.tree, &PageSet::default());
    let (cold, pages, _) = freeze(&base);
    let updated = cold
        .apply(
            &[Mutation {
                expected: Default::default(),
                key: changes[40].key.clone(),
                value: None,
            }],
            &pages,
            64 << 20,
        )
        .unwrap();
    assert_eq!(entries(&cold, &pages), old);
    assert_eq!(entries(&updated.tree, &pages).len(), 79);
    if let Some(LeafValue::Primary(v)) = base
        .tree
        .lookup(&changes[41].key, &PageSet::default())
        .unwrap()
    {
        assert_eq!(v.location.0, FileKey::from_file(&file));
    } else {
        panic!("missing primary")
    }
    assert!(updated.pages.len() < base.pages.len());
}

#[test]
fn reserved_nodes_share_charges_and_failed_build_preserves_old_root() {
    use crate::resources::{Claim, Ledger};
    let ledger = Arc::new(Ledger::default());
    let tree = tree();
    let charge =
        crate::common::config::index_node_charge(tree.limits.directory_page.decoded).unwrap();
    let reserve = |count| {
        let lease = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("Q retained", charge * count, charge * 4)],
                "test",
            )
            .unwrap();
        NodeReservation::new(
            crate::api::LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            charge,
            lease,
        )
    };
    let mut budget = reserve(1);
    let first = tree
        .apply_reserved(
            &[mutation(1, 1)],
            &PageSet::default(),
            16 << 20,
            &mut budget,
        )
        .unwrap();
    drop(budget);
    // A node is charged its own bound, not a whole page-cap unit.
    let one = ledger.used("Q retained");
    assert!(one > 0 && one < charge);
    let pin = first.tree.clone();
    let mut empty = reserve(0);
    assert!(matches!(
        first
            .tree
            .apply_reserved(&[mutation(2, 2)], &PageSet::default(), 16 << 20, &mut empty),
        Err(BuildError::Resource(_))
    ));
    assert!(
        pin.lookup(b"000001", &PageSet::default())
            .unwrap()
            .is_some()
    );
    assert!(
        pin.lookup(b"000002", &PageSet::default())
            .unwrap()
            .is_none()
    );
    let mut budget = reserve(1);
    let next = first
        .tree
        .apply_reserved(
            &[mutation(2, 2)],
            &PageSet::default(),
            16 << 20,
            &mut budget,
        )
        .unwrap();
    drop(budget);
    let both = ledger.used("Q retained");
    assert!(both > one && both < one + charge);
    drop(first);
    assert_eq!(ledger.used("Q retained"), both);
    drop(pin);
    assert_eq!(ledger.used("Q retained"), both - one);
    drop(next);
    assert_eq!(ledger.used("Q retained"), 0);
}

#[tokio::test]
async fn scheduler_batches_shared_paths_preserves_model_and_returns_failed_reservations() {
    use std::sync::Mutex;

    use scheduler::*;

    use crate::api::{EngineError, LogIdentity};
    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::resources::{Claim, Ledger};
    use crate::storage::analytics::read::ReadCancellation;
    struct Source {
        stored: StoredPages,
        requests: Mutex<Vec<Vec<Arc<PageRef>>>>,
    }
    impl PageSource for Source {
        fn load(
            &self,
            request: PageRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
            Box::pin(async move {
                assert!(request.references.len() <= 16);
                self.requests
                    .lock()
                    .unwrap()
                    .push(request.references.clone());
                verified(&self.stored, &request.references)
            })
        }
    }
    let base = tree()
        .apply(
            &(0..80).map(|i| mutation(i, 1)).collect::<Vec<_>>(),
            &PageSet::default(),
            1 << 30,
        )
        .unwrap();
    let (cold, pages, stored) = freeze(&base);
    let source = Arc::new(Source {
        stored,
        requests: Mutex::new(Vec::new()),
    });
    let ledger = Arc::new(Ledger::default());
    let bytes = index_node_charge(cold.limits.directory_page.decoded).unwrap();
    let reserve = || {
        NodeReservation::new(
            LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            bytes,
            ledger
                .reserve(
                    &mut ledger.lock(),
                    vec![Claim::global("Q retained", bytes * 256, bytes * 512)],
                    "fixture",
                )
                .unwrap(),
        )
    };
    // An early mutation allocates nodes, then a later cold path requires a page.
    // The failed attempt must restore all precharged capacity for replay.
    let mut reserved = reserve();
    let before = reserved.remaining_bytes();
    let mut partial = PageSet::default();
    for reference in source.stored.references() {
        let page = source.stored.verified(reference).unwrap();
        if !matches!(page.page().unwrap().entries(), Entries::Leaf(entries) if entries.iter().any(|e| e.key == mutation(79, 1).key))
        {
            partial.insert(page);
        }
    }
    let failed = cold.apply_reserved(
        &[mutation(0, 2), mutation(79, 2)],
        &partial,
        64 << 20,
        &mut reserved,
    );
    assert!(matches!(failed, Err(BuildError::NeedPages(_))));
    assert_eq!(reserved.remaining_bytes(), before);
    drop(reserved);
    let scheduler = Scheduler::new(
        ledger.clone(),
        TreeBuildConfig::default(),
        source.clone(),
        ReferenceBound::CAP,
    )
    .unwrap();
    let mut changes = (0..8)
        .map(|i| {
            if i % 2 == 0 {
                Mutation {
                    expected: Default::default(),
                    key: mutation(i, 2).key,
                    value: None,
                }
            } else {
                mutation(i, 2)
            }
        })
        .collect::<Vec<_>>();
    for (index, change) in changes.iter_mut().enumerate() {
        change.expected = if index % 3 == 0 {
            Expectation::Absent
        } else {
            Expectation::Value(mutation(index as u64, 1).value.unwrap())
        };
    }
    let expected = cold.apply(&changes, &pages, 1 << 30).unwrap();
    let result = scheduler
        .build(
            cold.clone(),
            changes.clone(),
            reserve(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        entries(&result.tree, &pages),
        entries(&expected.tree, &pages)
    );
    assert_eq!(result.mismatches, expected.mismatches);
    assert_eq!(result.mismatches.len(), 3);
    assert_eq!(entries(&cold, &pages).len(), 80);
    let requested = source
        .requests
        .lock()
        .unwrap()
        .iter()
        .flatten()
        .cloned()
        .collect::<Vec<_>>();
    for (i, r) in requested.iter().enumerate() {
        assert!(!requested[..i].contains(r));
    }
    assert_eq!(ledger.used("Q workspace"), 0);
    assert_eq!(ledger.used("directory CPU"), 0);
    drop(result);
    assert_eq!(ledger.used("Q retained"), 0);
    let deadline = || tokio::time::Instant::now() + std::time::Duration::from_secs(30);
    // Batched lookup equals per-key lookup, through the scheduler and directly.
    let mut keys = (0..90).map(|i| mutation(i, 1).key).collect::<Vec<_>>();
    keys.sort();
    let direct = keys
        .iter()
        .map(|k| cold.lookup(k, &pages).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(cold.lookup_batch(&keys, &pages).unwrap(), direct);
    let found = scheduler
        .lookup(&cold, &keys, deadline(), &ReadCancellation::default())
        .await
        .unwrap();
    assert_eq!(found, direct);
    // Without pages, a batch reports the shared root once.
    assert!(matches!(
        cold.lookup_batch(&keys, &PageSet::default()),
        Err(BuildError::NeedPages(refs)) if refs.len() == 1
    ));
    // Shrinking keeps exactly the present path pages of the reduced chunk.
    let mut retained = source.stored.page_set();
    let mut decoded = 0;
    shrink(
        &cold,
        mutation_keys(&changes[..2]),
        &mut retained,
        &mut decoded,
    )
    .unwrap();
    let present = path_pages(&cold, mutation_keys(&changes[..2]), &pages)
        .unwrap()
        .present;
    assert_eq!(retained.len(), present.len());
    assert!(retained.len() < pages.len());
    assert_eq!(
        decoded,
        present.iter().map(|r| r.decoded_bytes()).sum::<u64>()
    );
    assert!(
        path_pages(&cold, mutation_keys(&changes[..2]), &retained)
            .unwrap()
            .needed
            .is_empty()
    );
    // A workspace that fits single mutations makes progress on a chunk that
    // spans several leaves by halving it, and still produces the model result.
    let spread = (0..8).map(|i| mutation(i * 10, 3)).collect::<Vec<_>>();
    let spread_expected = cold.apply(&spread, &pages, 1 << 30).unwrap();
    let largest = source
        .stored
        .references()
        .map(|r| r.decoded_bytes())
        .max()
        .unwrap();
    let step = largest.div_ceil(16);
    let mut fitted = None;
    for units in 1..=1024u64 {
        let config = TreeBuildConfig {
            workspace_bytes: units * step,
            keys_per_chunk: 1,
            ..TreeBuildConfig::default()
        };
        let one =
            Scheduler::new(ledger.clone(), config, source.clone(), ReferenceBound::CAP).unwrap();
        let built = one
            .build(
                cold.clone(),
                spread.clone(),
                reserve(),
                deadline(),
                ReadCancellation::default(),
            )
            .unwrap()
            .wait()
            .await;
        if built.is_ok() {
            fitted = Some(units * step);
            break;
        }
    }
    let config = TreeBuildConfig {
        workspace_bytes: fitted.unwrap(),
        keys_per_chunk: 8,
        ..TreeBuildConfig::default()
    };
    let chunked =
        Scheduler::new(ledger.clone(), config, source.clone(), ReferenceBound::CAP).unwrap();
    let result = chunked
        .build(
            cold.clone(),
            spread.clone(),
            reserve(),
            deadline(),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        entries(&result.tree, &pages),
        entries(&spread_expected.tree, &pages)
    );
    drop(result);
    assert_eq!(ledger.used("Q workspace"), 0);
    assert_eq!(ledger.used("Q retained"), 0);
    let unavailable = Scheduler::new(
        ledger.clone(),
        TreeBuildConfig::default(),
        Arc::new(UnavailablePageSource),
        ReferenceBound::CAP,
    )
    .unwrap();
    let result = unavailable
        .build(
            cold,
            vec![mutation(0, 3)],
            reserve(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await;
    assert!(matches!(
        result,
        Err(ScheduleError::Engine(EngineError::Unsupported { .. }))
    ));
    assert_eq!(ledger.used("Q workspace"), 0);
    assert_eq!(ledger.used("Q retained"), 0);
}

#[tokio::test]
async fn scheduler_cancelled_observer_keeps_io_lease_until_close_joins() {
    use scheduler::*;

    use crate::api::{EngineError, LogIdentity};
    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::resources::{Claim, Ledger};
    use crate::storage::analytics::read::ReadCancellation;
    struct Paused {
        stored: StoredPages,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }
    impl PageSource for Paused {
        fn load(
            &self,
            request: PageRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                let pages = verified(&self.stored, &request.references);
                drop(request);
                pages
            })
        }
    }
    let candidate = tree()
        .apply(&[mutation(1, 1)], &PageSet::default(), 64 << 20)
        .unwrap();
    let (cold, _, stored) = freeze(&candidate);
    let source = Arc::new(Paused {
        stored,
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let ledger = Arc::new(Ledger::default());
    let scheduler = Scheduler::new(
        ledger.clone(),
        TreeBuildConfig::default(),
        source.clone(),
        ReferenceBound::CAP,
    )
    .unwrap();
    let bytes = index_node_charge(cold.limits.directory_page.decoded).unwrap() * 8;
    let reservation = NodeReservation::new(
        LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
        bytes / 8,
        ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("Q retained", bytes, bytes)],
                "fixture",
            )
            .unwrap(),
    );
    let ticket = scheduler
        .build(
            cold,
            vec![mutation(1, 2)],
            reservation,
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap();
    source.entered.acquire().await.unwrap().forget();
    drop(ticket);
    assert!(ledger.used("Q workspace") > 0);
    assert_eq!(ledger.used("directory CPU"), 0);
    let registry = scheduler.registry();
    registry.seal();
    let close = tokio::spawn(async move { registry.close().await });
    tokio::task::yield_now().await;
    assert!(!close.is_finished());
    source.release.add_permits(1);
    close.await.unwrap().unwrap();
    assert_eq!(ledger.used("Q workspace"), 0);
    assert_eq!(ledger.used("Q retained"), 0);
}

#[test]
fn conditional_apply_checks_each_expected_value_and_keeps_matching_changes() {
    let pages = PageSet::default();
    let base = tree()
        .apply(&[mutation(1, 1), mutation(2, 1)], &pages, 1 << 30)
        .unwrap();
    let mut changes = vec![
        mutation(1, 2),
        mutation(2, 2),
        mutation(3, 2),
        mutation(4, 2),
    ];
    changes[0].expected = Expectation::Absent;
    changes[1].expected = Expectation::Value(mutation(2, 1).value.unwrap());
    changes[2].expected = Expectation::Absent;
    changes[3].expected = Expectation::Value(mutation(4, 1).value.unwrap());
    let result = base.tree.apply(&changes, &pages, 1 << 30).unwrap();
    assert_eq!(
        result.mismatches,
        vec![
            Mismatch {
                key: mutation(1, 1).key
            },
            Mismatch {
                key: mutation(4, 1).key
            }
        ]
    );
    assert_eq!(
        result.tree.lookup(&mutation(1, 1).key, &pages).unwrap(),
        mutation(1, 1).value
    );
    assert_eq!(
        result.tree.lookup(&mutation(2, 1).key, &pages).unwrap(),
        mutation(2, 2).value
    );
    assert_eq!(
        result.tree.lookup(&mutation(3, 1).key, &pages).unwrap(),
        mutation(3, 2).value
    );
    assert_eq!(
        result.tree.lookup(&mutation(4, 1).key, &pages).unwrap(),
        None
    );
    // Repeated keys compare against the successful preceding change.
    let mut first = mutation(1, 3);
    first.expected = Expectation::Value(mutation(1, 1).value.unwrap());
    let mut second = mutation(1, 4);
    second.expected = Expectation::Value(mutation(1, 3).value.unwrap());
    let result = result
        .tree
        .apply(&[first, second], &pages, 1 << 30)
        .unwrap();
    assert!(result.mismatches.is_empty());
    assert_eq!(
        result.tree.lookup(&mutation(1, 1).key, &pages).unwrap(),
        mutation(1, 4).value
    );
    let empty = tree()
        .apply(
            &[Mutation {
                key: mutation(1, 1).key,
                expected: Expectation::Value(mutation(1, 1).value.unwrap()),
                value: mutation(1, 2).value,
            }],
            &pages,
            1 << 30,
        )
        .unwrap();
    assert_eq!(empty.mismatches.len(), 1);
    assert!(empty.tree.root().is_none());
}

#[test]
fn conditional_primary_expectation_compares_file_ordinal_and_stamp() {
    let value = page::PrimaryValue {
        revision: 7,
        mutation_ordinal: 9,
        location: (FileKey::new(vec![1], "old".into()).unwrap(), 4),
    };
    let mut tree = tree();
    tree.binding.directory = DirectoryKind::Primary;
    let base = tree
        .apply(
            &[Mutation {
                key: vec![1],
                expected: Expectation::Absent,
                value: Some(LeafValue::Primary(value.clone())),
            }],
            &PageSet::default(),
            1 << 30,
        )
        .unwrap();
    for field in 0..4 {
        let mut wrong = value.clone();
        match field {
            0 => wrong.revision += 1,
            1 => wrong.mutation_ordinal += 1,
            2 => wrong.location.1 += 1,
            _ => wrong.location.0 = FileKey::new(vec![1], "other".into()).unwrap(),
        }
        let result = base
            .tree
            .apply(
                &[Mutation {
                    key: vec![1],
                    expected: Expectation::Value(LeafValue::Primary(wrong)),
                    value: None,
                }],
                &PageSet::default(),
                1 << 30,
            )
            .unwrap();
        assert_eq!(result.mismatches, vec![Mismatch { key: vec![1] }]);
        assert_eq!(
            result.tree.lookup(&[1], &PageSet::default()).unwrap(),
            Some(LeafValue::Primary(value.clone()))
        );
    }
}

#[test]
fn gc_work_tree_cold_reopen_update_and_completion() {
    use crate::object_store::{ListedObject, ObjectKey, ObjectVersion};
    use crate::storage::analytics::page::gc_work::{WorkRecord, WorkSource, WorkState};
    let mut tree = tree();
    tree.binding.directory = DirectoryKind::GcWork;
    let changes: Vec<_> = (0..120)
        .map(|index| {
            let key = format!("rust-analytics-1/checkpoint/{index:06}");
            Mutation {
                expected: Expectation::Absent,
                key: key.as_bytes().to_vec(),
                value: Some(LeafValue::GcWork(Arc::new(WorkRecord {
                    object: ListedObject {
                        key: ObjectKey::new(key).unwrap(),
                        version: ObjectVersion("v".repeat(4096)),
                        length: index,
                    },
                    sha256: None,
                    source: WorkSource::Sweep { sweep_id: 1 },
                    state: WorkState::DeleteIntent,
                    attempts: 1,
                    retry_at_ms: 0,
                    error_code: 0,
                }))),
            }
        })
        .collect();
    let candidate = tree
        .apply(&changes, &PageSet::default(), 512 << 20)
        .unwrap();
    assert!(
        candidate.pages.len() > 1,
        "exercise GC internal pages and splits"
    );
    let (reopened, pages, _) = freeze(&candidate);
    assert_eq!(entries(&reopened, &pages).len(), changes.len());
    let updates: Vec<_> = changes
        .iter()
        .take(60)
        .map(|change| {
            let mut updated = change.value.clone().unwrap();
            if let LeafValue::GcWork(record) = &mut updated {
                let record = Arc::make_mut(record);
                record.state = WorkState::Unknown;
                record.attempts += 1;
            }
            Mutation {
                expected: Expectation::Value(change.value.clone().unwrap()),
                key: change.key.clone(),
                value: Some(updated),
            }
        })
        .collect();
    let updated = reopened.apply(&updates, &pages, 512 << 20).unwrap();
    let original = entries(&reopened, &pages);
    let current = entries(&updated.tree, &pages);
    assert_ne!(current[&changes[0].key], original[&changes[0].key]);
    let remove: Vec<_> = current
        .into_iter()
        .map(|(key, value)| Mutation {
            expected: Expectation::Value(value),
            key,
            value: None,
        })
        .collect();
    let completed = updated.tree.apply(&remove, &pages, 512 << 20).unwrap();
    assert!(
        completed.tree.root().is_none(),
        "completion removes work without tombstones"
    );
    assert_eq!(
        entries(&reopened, &pages),
        original,
        "old root remains immutable"
    );
}
