use std::sync::Arc;

use super::*;
use crate::storage::analytics::DirectoryKind;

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
fn gc_work_tree_cold_reopen_update_and_completion() {
    use crate::format::page::gc_work::{WorkRecord, WorkSource, WorkState};
    use crate::object_store::{ListedObject, ObjectKey, ObjectVersion};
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

#[test]
fn m9_operation_duplicate_precedence() {
    let pages = PageSet::default();
    let mut base = tree()
        .apply(&[mutation(1, 1)], &pages, 1 << 30)
        .unwrap()
        .tree;
    base.unique_insert = Some("operation already in base");
    let mut change = mutation(1, 2);
    change.expected = Expectation::Absent;
    let budget = base
        .root
        .as_ref()
        .map(|r| match r {
            Link::Local(n) => n.bounds.decoded,
            _ => 0,
        })
        .unwrap();
    assert!(matches!(
        base.apply(&[change], &pages, budget),
        Err(BuildError::Format(FormatError::Corruption(
            "operation already in base"
        )))
    ));
}
