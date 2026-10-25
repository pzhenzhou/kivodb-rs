use std::collections::BTreeMap;
use std::sync::Arc;

use super::super::fixtures::StoredPages;
use super::super::page::FileKey;
use super::*;
use crate::api::LogIdentity;
use crate::common::config;
use crate::common::config::AnalyticsFormatLimits;
use crate::storage::analytics::{
    DataFileRef, DirectoryKind, FormatError, ObjectKind, ObjectRef, PageSchema, ReferenceBound,
    page,
};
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
    let charge = config::index_node_charge(tree.limits.directory_page.decoded).unwrap();
    let reserve = |count| {
        let lease = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("Q retained", charge * count, charge * 4)],
                "test",
            )
            .unwrap();
        NodeReservation::new(
            LogIdentity {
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

mod conditional;
mod scheduling;

mod fixtures;
use fixtures::{entries, freeze, mutation, tree, verified};
