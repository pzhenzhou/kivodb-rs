use std::collections::BTreeMap;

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
        key: format!("{key:06}").into_bytes(),
        value: Some(LeafValue::Operation {
            segment: Arc::new(
                ObjectRef::new(
                    "rust-analytics-1/results".into(),
                    "version".into(),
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
/// Local receipt fixture only. Re-decode exact IPC bytes to test cold roots.
fn freeze(candidate: &Candidate) -> (Tree, PageSet) {
    let mut refs = BTreeMap::new();
    let mut pages = PageSet::default();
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
        let f = page.encode().unwrap();
        assert!(f.bytes().len() as u64 <= node.bounds.encoded);
        assert!(node.bounds.fits(
            candidate.tree.limits.directory_page.encoded,
            candidate.tree.limits.directory_page.decoded
        ));
        let length = f.bytes().len() as u64;
        let object = Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/page-{}", node.id.0),
                "confirmed-version".into(),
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
                f.digest(),
                f.schema(),
                page.bounds().decoded,
                page.shape().rows,
                page.summary().clone(),
            )
            .unwrap(),
        );
        let decoded = Page::decode(
            f.bytes(),
            f.digest(),
            f.schema(),
            page.binding().clone(),
            f.shape(),
            candidate.tree.key_cap(),
            candidate.tree.limits.directory_page,
        )
        .unwrap();
        pages.insert(reference.clone(), decoded).unwrap();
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
        pages,
    )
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
        let (cold, loaded) = freeze(&candidate);
        assert_eq!(entries(&cold, &loaded), model);
        for (k, v) in &model {
            assert_eq!(cold.lookup(k, &loaded).unwrap().as_ref(), Some(v));
        }
        tree = candidate.tree;
    }
    assert!(tree.binding.level >= 2);
    let keys = model.keys().cloned().collect::<Vec<_>>();
    for key in keys {
        tree = tree
            .apply(
                &[Mutation {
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
fn missing_pages_retry_and_workspace_failure_are_atomic() {
    let base = tree()
        .apply(
            &(0..120).map(|i| mutation(i, 1)).collect::<Vec<_>>(),
            &PageSet::default(),
            1 << 30,
        )
        .unwrap();
    let (cold, full) = freeze(&base);
    let original = entries(&cold, &full);
    let deletes: Vec<_> = (0..119)
        .map(|i| Mutation {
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
                    let p = full
                        .pages
                        .iter()
                        .find(|(id, _)| id == &r)
                        .unwrap()
                        .1
                        .as_ref()
                        .clone();
                    partial.insert(r, p).unwrap();
                }
            }
            Err(e) => panic!("{e:?}"),
        }
    };
    assert_eq!(entries(&retried.tree, &full), entries(&once.tree, &full));
    assert_eq!(entries(&cold, &full), original);
    assert!(once.pages.len() < base.pages.len());
    assert!(once.replaced.len() < full.pages.len());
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
    let (cold, pages) = freeze(&base);
    let updated = cold
        .apply(
            &[Mutation {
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
    assert_eq!(ledger.used("Q retained"), charge);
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
    assert_eq!(ledger.used("Q retained"), charge * 2);
    drop(first);
    assert_eq!(ledger.used("Q retained"), charge * 2);
    drop(pin);
    assert_eq!(ledger.used("Q retained"), charge);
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
        pages: PageSet,
        requests: Mutex<Vec<Vec<Arc<PageRef>>>>,
    }
    impl PageSource for Source {
        fn load(
            &self,
            request: PageRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<Page>, EngineError>> {
            Box::pin(async move {
                assert!(request.references.len() <= 16);
                self.requests
                    .lock()
                    .unwrap()
                    .push(request.references.clone());
                request
                    .references
                    .iter()
                    .map(|r| {
                        self.pages
                            .pages
                            .iter()
                            .find(|(id, _)| id == r)
                            .map(|(_, page)| page.as_ref().clone())
                            .ok_or_else(|| EngineError::Corruption {
                                reason: "missing fixture page".into(),
                            })
                    })
                    .collect()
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
    let (cold, pages) = freeze(&base);
    let source = Arc::new(Source {
        pages,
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
    for (reference, page) in &source.pages.pages {
        if !matches!(page.entries(), Entries::Leaf(entries) if entries.iter().any(|e| e.key == mutation(79, 1).key))
        {
            partial
                .insert(reference.clone(), page.as_ref().clone())
                .unwrap();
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
    let scheduler =
        Scheduler::new(ledger.clone(), TreeBuildConfig::default(), source.clone()).unwrap();
    let changes = (0..8)
        .map(|i| {
            if i % 2 == 0 {
                Mutation {
                    key: mutation(i, 2).key,
                    value: None,
                }
            } else {
                mutation(i, 2)
            }
        })
        .collect::<Vec<_>>();
    let expected = cold.apply(&changes, &source.pages, 1 << 30).unwrap();
    let result = scheduler
        .build(
            cold.clone(),
            changes,
            reserve(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        entries(&result.tree, &source.pages),
        entries(&expected.tree, &source.pages)
    );
    assert_eq!(entries(&cold, &source.pages).len(), 80);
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
    let unavailable = Scheduler::new(
        ledger.clone(),
        TreeBuildConfig::default(),
        Arc::new(UnavailablePageSource),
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
        pages: PageSet,
        entered: tokio::sync::Semaphore,
        release: tokio::sync::Semaphore,
    }
    impl PageSource for Paused {
        fn load(
            &self,
            request: PageRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<Vec<Page>, EngineError>> {
            Box::pin(async move {
                self.entered.add_permits(1);
                self.release.acquire().await.unwrap().forget();
                let pages = request
                    .references
                    .iter()
                    .map(|r| {
                        self.pages
                            .pages
                            .iter()
                            .find(|(p, _)| p == r)
                            .unwrap()
                            .1
                            .as_ref()
                            .clone()
                    })
                    .collect();
                drop(request);
                Ok(pages)
            })
        }
    }
    let candidate = tree()
        .apply(&[mutation(1, 1)], &PageSet::default(), 64 << 20)
        .unwrap();
    let (cold, pages) = freeze(&candidate);
    let source = Arc::new(Paused {
        pages,
        entered: tokio::sync::Semaphore::new(0),
        release: tokio::sync::Semaphore::new(0),
    });
    let ledger = Arc::new(Ledger::default());
    let scheduler =
        Scheduler::new(ledger.clone(), TreeBuildConfig::default(), source.clone()).unwrap();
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
