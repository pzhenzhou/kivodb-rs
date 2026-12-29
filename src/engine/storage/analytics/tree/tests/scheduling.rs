use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::task;
use tokio::time::Instant;

use super::*;
use crate::format::page::Entries;
use crate::storage::analytics::{PageRef, ReferenceBound};

#[tokio::test]
async fn scheduler_batches_shared_paths_preserves_model_and_returns_failed_reservations() {
    use std::sync::Mutex;

    use scheduler::{
        PageRequest, PageSource, ScheduleError, Scheduler, UnavailablePageSource, mutation_keys,
        path_pages, shrink,
    };

    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::common::identity::TableHistory;
    use crate::domain::error::EngineError;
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
        ) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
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
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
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
    let before = reserved.remaining_bytes().unwrap();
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
    assert_eq!(reserved.remaining_bytes().unwrap(), before);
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
            Instant::now() + Duration::from_secs(30),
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
    let deadline = || Instant::now() + Duration::from_secs(30);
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
            Instant::now() + Duration::from_secs(30),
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
    use scheduler::{PageRequest, PageSource, Scheduler};

    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::common::identity::TableHistory;
    use crate::domain::error::EngineError;
    use crate::resources::{Claim, Ledger};
    use crate::storage::analytics::read::ReadCancellation;
    struct Paused {
        stored: StoredPages,
        entered: Semaphore,
        release: Semaphore,
    }
    impl PageSource for Paused {
        fn load(
            &self,
            request: PageRequest,
        ) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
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
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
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
        TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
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
    let observer = scheduler
        .build(
            cold,
            vec![mutation(1, 2)],
            reservation,
            Instant::now() + Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap();
    source.entered.acquire().await.unwrap().forget();
    drop(observer);
    assert!(ledger.used("Q workspace") > 0);
    assert_eq!(ledger.used("directory CPU"), 0);
    let registry = scheduler.registry();
    registry.seal();
    let close = tokio::spawn(async move { registry.close().await });
    task::yield_now().await;
    assert!(!close.is_finished());
    source.release.add_permits(1);
    close.await.unwrap().unwrap();
    assert_eq!(ledger.used("Q workspace"), 0);
    assert_eq!(ledger.used("Q retained"), 0);
}

#[tokio::test]
async fn scheduler_reuses_verified_pages_across_lookup_chunks() {
    use std::sync::Mutex;

    use scheduler::{PageRequest, PageSource, Scheduler};

    use crate::common::config::TreeBuildConfig;
    use crate::domain::error::EngineError;
    use crate::resources::Ledger;
    use crate::storage::analytics::read::ReadCancellation;

    struct CountingSource {
        stored: StoredPages,
        loaded: Mutex<Vec<Arc<PageRef>>>,
    }
    impl PageSource for CountingSource {
        fn load(
            &self,
            request: PageRequest,
        ) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
            Box::pin(async move {
                self.loaded
                    .lock()
                    .unwrap()
                    .extend(request.references.iter().cloned());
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
    let source = Arc::new(CountingSource {
        stored,
        loaded: Mutex::new(Vec::new()),
    });
    let ledger = Arc::new(Ledger::default());
    let config = TreeBuildConfig {
        keys_per_chunk: 4,
        ..TreeBuildConfig::default()
    };
    let scheduler = Scheduler::new(ledger, config, source.clone(), ReferenceBound::CAP).unwrap();
    let mut keys = (0..80).map(|i| mutation(i, 1).key).collect::<Vec<_>>();
    keys.sort();
    let expected = cold.lookup_batch(&keys, &pages).unwrap();
    let found = scheduler
        .lookup(
            &cold,
            &keys,
            Instant::now() + Duration::from_secs(30),
            &ReadCancellation::default(),
        )
        .await
        .unwrap();
    assert_eq!(found, expected);
    let loaded = source.loaded.lock().unwrap();
    let unique: std::collections::HashSet<_> = loaded.iter().collect();
    assert_eq!(
        loaded.len(),
        unique.len(),
        "shared tree pages must not be reloaded across lookup chunks"
    );
}

#[tokio::test(start_paused = true)]
async fn m9_operation_insert_once() {
    use std::sync::Mutex;

    use scheduler::{PageRequest, PageSource, Scheduler};

    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::common::identity::TableHistory;
    use crate::domain::error::EngineError;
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
        ) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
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
            &(0..80).map(|i| mutation(i * 2, 1)).collect::<Vec<_>>(),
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
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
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
    let scheduler = Scheduler::new(
        ledger.clone(),
        TreeBuildConfig::default(),
        source.clone(),
        ReferenceBound::CAP,
    )
    .unwrap();

    let mut original = cold;
    original.unique_insert = Some("occupied");
    let mut edits: Vec<_> = (0..8).map(|i| mutation(i * 2 + 1, 2)).collect();
    for m in &mut edits {
        m.expected = Expectation::Absent;
    }
    let result = scheduler
        .build(
            original,
            edits,
            reserve(),
            Instant::now() + Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(entries(&result.tree, &pages).len(), 88);
    let loads = source.requests.lock().unwrap();
    let mut seen = std::collections::HashSet::new();
    for r in loads.iter().flatten() {
        assert!(seen.insert(r));
    }
    assert!(!seen.is_empty());
}

#[tokio::test(start_paused = true)]
async fn unique_insert_capacity_verifies_late_collision() {
    use scheduler::{ScheduleError, Scheduler, UnavailablePageSource};

    use crate::common::config::{TreeBuildConfig, index_node_charge};
    use crate::resources::{Claim, Ledger};
    use crate::storage::analytics::read::ReadCancellation;
    let mut base = tree()
        .apply(&[mutation(3, 1)], &PageSet::default(), 1 << 30)
        .unwrap()
        .tree;
    base.unique_insert = Some("occupied");
    let ledger = Arc::new(Ledger::default());
    let reserve = NodeReservation::new(
        TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        },
        index_node_charge(base.limits.directory_page.decoded).unwrap(),
        ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("Q retained", 1, 1)],
                "tiny",
            )
            .unwrap(),
    );
    let scheduler = Scheduler::new(
        ledger,
        TreeBuildConfig {
            keys_per_chunk: 1,
            ..Default::default()
        },
        Arc::new(UnavailablePageSource),
        ReferenceBound::CAP,
    )
    .unwrap();
    let mut changes = vec![mutation(1, 2), mutation(3, 2)];
    for m in &mut changes {
        m.expected = Expectation::Absent;
    }
    let result = scheduler
        .build(
            base,
            changes,
            reserve,
            Instant::now() + Duration::from_secs(30),
            ReadCancellation::default(),
        )
        .unwrap()
        .wait()
        .await;
    assert!(matches!(
        result,
        Err(ScheduleError::Build(BuildError::Format(
            FormatError::Corruption("occupied")
        )))
    ));
}
