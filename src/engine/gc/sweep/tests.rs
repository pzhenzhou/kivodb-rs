use super::advance;
use crate::object_store::{ListedObject, ObjectKey, ObjectPage, ObjectVersion};
use crate::storage::analytics::page::gc_sweep::{SweepId, SweepPrefix, SweepRecord, SweepState};

fn record() -> SweepRecord {
    SweepRecord {
        sweep: SweepId(7),
        prefix: SweepPrefix::Checkpoint,
        after_key: None,
        state: SweepState::Scanning,
        attempts: 2,
        retry_at_ms: 123,
        error_code: 1,
    }
}

fn page(names: &[&str], more: bool) -> ObjectPage {
    let objects: Vec<_> = names
        .iter()
        .map(|name| ListedObject {
            key: ObjectKey::new(format!("rust-analytics-1/checkpoint/{name}")).unwrap(),
            version: ObjectVersion("v".into()),
            length: 1,
        })
        .collect();
    let after = more.then(|| objects.last().unwrap().key.clone());
    ObjectPage { objects, after }
}

#[test]
fn partial_page_restart_keeps_unprocessed_tail_after_earlier_key_disappears() {
    let original = record();
    let first = page(&["a", "b", "c"], false);
    assert_eq!(advance(&original, &first, 0).unwrap(), original);
    let committed = advance(&original, &first, 1).unwrap();
    assert_eq!(committed.after_key, Some(first.objects[0].key.clone()));
    assert_eq!(committed.state, SweepState::Scanning);
    // A disappeared. The next exclusive LIST contains B, C, without a numeric offset.
    let remaining = page(&["b", "c"], false);
    let second = advance(&committed, &remaining, 1).unwrap();
    assert_eq!(second.after_key, Some(remaining.objects[0].key.clone()));
    assert_eq!(second.state, SweepState::Scanning);
    let finished = advance(&second, &page(&["c"], false), 1).unwrap();
    assert_eq!(finished.state, SweepState::Complete);
    assert_eq!(finished.sweep, original.sweep);
    assert_eq!(finished.attempts, 0);
    assert_eq!(finished.retry_at_ms, 0);
    assert_eq!(finished.error_code, 0);
}

#[test]
fn full_page_continuation_requires_eof_and_new_round_can_find_late_keys() {
    let current = advance(&record(), &page(&["b", "c"], true), 2).unwrap();
    assert_eq!(current.state, SweepState::Scanning);
    let complete = advance(&current, &page(&[], false), 0).unwrap();
    assert_eq!(complete.state, SweepState::Complete);
    assert!(advance(&complete, &page(&["d"], false), 1).is_err());
    let next_round = SweepRecord {
        sweep: SweepId(8),
        ..record()
    };
    let discovered = advance(&next_round, &page(&["a"], false), 1).unwrap();
    assert_eq!(
        discovered.after_key,
        Some(page(&["a"], false).objects[0].key.clone())
    );
}

#[test]
fn malformed_responses_cannot_advance_discovery() {
    let current = advance(&record(), &page(&["b"], true), 1).unwrap();
    for response in [
        page(&["a"], false),
        page(&["b"], false),
        page(&["c", "c"], false),
        page(&["d", "c"], false),
    ] {
        assert!(advance(&current, &response, 1).is_err());
    }
    let mut foreign = page(&["c"], false);
    foreign.objects[0].key = ObjectKey::new("rust-analytics-1/gc/CURRENT.json").unwrap();
    assert!(advance(&current, &foreign, 1).is_err());
    let mut invalid = page(&["c"], true);
    invalid.after = Some(ObjectKey::new("rust-analytics-1/checkpoint/d").unwrap());
    assert!(advance(&current, &invalid, 1).is_err());
    invalid.objects.clear();
    assert!(advance(&current, &invalid, 0).is_err());
    assert!(advance(&current, &page(&["c"], false), 2).is_err());
    let paused = SweepRecord {
        state: SweepState::Paused,
        ..current
    };
    assert!(advance(&paused, &page(&["c"], false), 1).is_err());
}
