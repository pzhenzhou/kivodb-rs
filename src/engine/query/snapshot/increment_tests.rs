//! Complete increment resolution and adjacent pin ownership.
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Int64Array, NullArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use tokio::runtime::Handle;

use super::{Increment, QuerySnapshot};
use crate::catalog::TableSpec;
use crate::common::config::{SchemaLimits, WriteConfig};
use crate::common::identity::{RunId, TableHistory};
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::domain::key::KeyCodec;
use crate::domain::record::{
    CommitBody, CommitRecord, Mutation, MutationKind, OperationResult, OperationStatus,
};
use crate::index::{IndexSnapshot, snapshot};
use crate::query::snapshot as query_snapshot;
use crate::resources::{Claim, Ledger};
use crate::storage::Retention;
use crate::storage::runs::{RawRecord, RunPin};
use crate::visibility::ReadView;

pub(super) fn definition() -> Arc<TableDef> {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"increment", "columns":{"id":{"type":"int64"}},
        "keys":{"pk":["id"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    Arc::new(
        spec.compile(
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap(),
    )
}

fn pin(definition: &TableDef) -> RunPin {
    let ledger = Arc::new(Ledger::default());
    let mut records = Vec::new();
    let mut seed = 731_u64;
    for csn in 1..=32 {
        let ids = (0..17)
            .map(|_| {
                seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                (seed >> 32) as i64 % 29
            })
            .collect::<Vec<_>>();
        let payload = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Null, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(NullArray::new(17)),
            ],
        )
        .unwrap();
        let codec = KeyCodec::new(definition.limits());
        let bound = codec.bind(definition, &payload).unwrap();
        let delete = csn % 7 == 0;
        let mutations = (0..17)
            .map(|row| Mutation {
                primary_key: bound.primary_at(row).unwrap().as_bytes().to_vec(),
                kind: if delete {
                    MutationKind::Delete
                } else {
                    MutationKind::Put
                },
                payload_row: (!delete).then_some(row as u64),
            })
            .collect();
        let lease = ledger
            .reserve(
                &mut ledger.lock(),
                vec![Claim::global("Q retained", 1 << 20, u64::MAX)],
                "increment test",
            )
            .unwrap();
        records.push(Arc::new(RawRecord {
            record: CommitRecord {
                csn,
                schema_version: definition.schema_version(),
                body: CommitBody::Data {
                    path_effect: None,
                    effect_digest: None,
                    operation_id: format!("revision-{csn}"),
                    request_digest: [0; 32],
                    result: OperationResult {
                        status: OperationStatus::Succeeded,
                        csn,
                        observed_checkpoint: 0,
                        affected_rows: 17,
                    },
                    mutations,
                    payload: (!delete).then_some(payload),
                },
            },
            run: RunId::fresh(),
            q_workspace: 1 << 20,
            q_lease: Some(Arc::new(lease)),
            logical_bytes: 4096,
            cumulative_bytes: csn * 4096,
            cumulative_mutations: csn * 17,
            cumulative_results: 1,
            retention: Arc::new(Retention::new(None)),
            committed_at: Instant::now(),
            tail_bounds: std::sync::OnceLock::new(),
        }));
    }
    RunPin::from_records(definition.identity().clone(), 0, records)
}

pub(in crate::query) fn empty_snapshot() -> QuerySnapshot {
    let definition = definition();
    let tail = RunPin::from_records(definition.identity().clone(), 0, []);
    QuerySnapshot::new(view(definition, tail), None)
}

fn view(definition: Arc<TableDef>, tail: RunPin) -> Arc<ReadView> {
    let view = ReadView {
        reader: None,
        schema: definition.clone(),
        history_format: None,
        base: None,
        protection: None,
        directories: None,
        view_generation: 0,
        indexed_csn: 0,
        roots: Arc::new(IndexSnapshot::empty(&definition)),
        tail,
    };
    Arc::new(view)
}

fn query(definition: Arc<TableDef>, pin: RunPin) -> QuerySnapshot {
    let view = view(definition, pin.subinterval(0, 0).unwrap());
    QuerySnapshot::new(view, Some(Increment::new(pin)))
}

#[tokio::test]
async fn t2_resolution_matches_batched_index_and_reaches_i() {
    let definition = definition();
    let pin = pin(&definition);
    let config = WriteConfig {
        index_max_revisions: 2,
        ..WriteConfig::default()
    };
    let workspace = pin.records().map(|raw| raw.q_workspace).sum();
    let mut small = query_snapshot::resolution_budget(&config, workspace);
    small.index_max_revisions = 2;
    let mut reference = IndexSnapshot::empty(&definition);
    let mut through = 0;
    while through < pin.through {
        let built = snapshot::build(
            &reference,
            &definition,
            &pin.subinterval(through, pin.through).unwrap(),
            &small,
            || false,
        )
        .unwrap();
        assert!(built.through > through);
        through = built.through;
        reference = built.roots;
    }
    let resolved = query(definition, pin)
        .resolve(&Handle::current(), &config, || false)
        .await
        .unwrap();
    assert_eq!(resolved.view().indexed_csn(), through);
    let actual = resolved.view().roots();
    assert_eq!(actual.winners().len(), reference.winners().len());
    for (key, expected) in reference.winners() {
        let actual = actual.winner(key.as_bytes()).unwrap();
        assert_eq!(actual.stamp, expected.stamp);
        assert_eq!(actual.kind, expected.kind);
        assert_eq!(actual.location, expected.location);
    }
    let live = |roots: &IndexSnapshot| {
        roots
            .live_pages()
            .map(|(id, page)| (*id, page.offsets().collect::<Vec<_>>()))
            .collect::<Vec<_>>()
    };
    assert_eq!(live(actual), live(&reference));
}

#[test]
fn t3_adjacent_pins_share_records_and_reject_other_histories() {
    let pin = pin(&definition());
    let left = pin.subinterval(0, 16).unwrap();
    let right = pin.subinterval(16, 32).unwrap();
    let joined = left.extend(&right).unwrap();
    assert_eq!(joined.interval(), pin.interval());
    for csn in 1..=32 {
        assert!(Arc::ptr_eq(
            joined.record(csn).unwrap(),
            pin.record(csn).unwrap()
        ));
    }
    assert!(matches!(
        left.extend(&pin.subinterval(17, 32).unwrap()),
        Err(EngineError::Corruption { .. })
    ));
    let mut other = right;
    other.identity.history_id = "other".into();
    assert!(matches!(
        left.extend(&other),
        Err(EngineError::Corruption { .. })
    ));
}

#[tokio::test]
async fn resolution_preserves_error_categories_and_rejects_missing_reservations() {
    let definition = definition();
    let mut missing = pin(&definition);
    Arc::get_mut(&mut missing.records[0]).unwrap().q_lease = None;
    assert!(matches!(
        Increment::new(missing).grant_bytes(),
        Err(EngineError::Corruption { .. })
    ));
    let error = query(definition.clone(), pin(&definition))
        .resolve(&Handle::current(), &WriteConfig::default(), || true)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, EngineError::Cancelled));
    let mut invalid = pin(&definition);
    Arc::get_mut(&mut invalid.records[0])
        .unwrap()
        .record
        .schema_version += 1;
    let error = query(definition.clone(), invalid)
        .resolve(&Handle::current(), &WriteConfig::default(), || false)
        .await
        .err()
        .unwrap();
    assert!(matches!(error, EngineError::Corruption { .. }));
    let error = query(definition.clone(), pin(&definition))
        .resolve(&Handle::current(), &WriteConfig::default(), || {
            panic!("resolution panic")
        })
        .await
        .err()
        .unwrap();
    assert!(matches!(
        error,
        EngineError::ComponentFailed {
            component: "increment resolution",
            ..
        }
    ));
}

#[tokio::test]
async fn increment_cache_coalesces_exact_and_extends_prefix_incrementally() {
    let definition = definition();
    let full = pin(&definition);
    let prefix = full.subinterval(0, 16).unwrap();
    let config = WriteConfig::default();
    let cache = super::IncrementCache::default();

    // Build shared base ReadView so Arc::ptr_eq identifies the same (epoch, Q, roots).
    let base_view = Arc::new(ReadView {
        reader: None,
        schema: definition.clone(),
        history_format: None,
        base: None,
        protection: None,
        directories: None,
        view_generation: 1,
        indexed_csn: 0,
        roots: Arc::new(IndexSnapshot::empty(&definition)),
        tail: full.subinterval(0, 0).unwrap(),
    });

    // 1) First resolution builds revisions 1..=16 (16 revisions).
    let first = cache
        .resolve(
            QuerySnapshot::new(base_view.clone(), Some(Increment::new(prefix.clone()))),
            &Handle::current(),
            &config,
            None,
            || false,
        )
        .await
        .unwrap();
    assert_eq!(first.view().indexed_csn(), 16);
    assert_eq!(cache.built_revisions(), 16);

    // 2) Second resolution at identical (Q, 16] reuses active CachedIncrement (0 new builds).
    let exact_hit = cache
        .resolve(
            QuerySnapshot::new(base_view.clone(), Some(Increment::new(prefix))),
            &Handle::current(),
            &config,
            None,
            || false,
        )
        .await
        .unwrap();
    assert_eq!(exact_hit.view().indexed_csn(), 16);
    assert_eq!(cache.built_revisions(), 16);

    // 3) Third resolution at (Q, 32] incrementally extends 16..=32 (+16 revisions, total 32).
    let extended = cache
        .resolve(
            QuerySnapshot::new(base_view.clone(), Some(Increment::new(full.clone()))),
            &Handle::current(),
            &config,
            None,
            || false,
        )
        .await
        .unwrap();
    assert_eq!(extended.view().indexed_csn(), 32);
    assert_eq!(cache.built_revisions(), 32);

    // 4) Parity check against an independent full build from scratch.
    let reference = QuerySnapshot::new(base_view, Some(Increment::new(full)))
        .resolve(&Handle::current(), &config, || false)
        .await
        .unwrap();
    assert_eq!(
        extended.view().roots().winners().len(),
        reference.view().roots().winners().len()
    );
    for (key, expected) in reference.view().roots().winners() {
        let actual = extended.view().roots().winner(key.as_bytes()).unwrap();
        assert_eq!(actual.stamp, expected.stamp);
        assert_eq!(actual.kind, expected.kind);
        assert_eq!(actual.location, expected.location);
    }
    let live = |roots: &IndexSnapshot| {
        roots
            .live_pages()
            .map(|(id, page)| (*id, page.offsets().collect::<Vec<_>>()))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        live(extended.view().roots()),
        live(reference.view().roots())
    );
    drop((first, exact_hit, extended, reference));
}
