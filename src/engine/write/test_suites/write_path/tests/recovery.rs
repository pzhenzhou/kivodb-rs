use arrow_array::{DurationMicrosecondArray, Float64Array};
use arrow_schema::{TimeUnit, UnionFields};
use tokio::task;

use super::*;
use crate::api::{IndexTracker, OperationState, OperationTracker, Put, Writer};
use crate::common::identity::OperationId;
use crate::domain::error::EngineError;
use crate::wal::{CommitPoint, WalStore};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dynamic_null_containers_recover_privately() {
    use arrow_array::types::Int64Type;
    use arrow_array::{ArrayRef, ListArray, NullArray, StructArray, UnionArray};
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (store, service, tables) = fixture(&c, &["one"]).await;
    let t = &tables[0];
    let branches: Vec<ArrayRef> = vec![
        Arc::new(NullArray::new(3)),
        Arc::new(StructArray::new_empty_fields(3, None)),
        Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("present", DataType::Int64, true)),
            Arc::new(Int64Array::from(vec![None; 3])) as ArrayRef,
        )])),
    ];
    let fields = UnionFields::try_new(
        [0, 2, 4],
        branches
            .iter()
            .enumerate()
            .map(|(i, a)| Field::new(i.to_string(), a.data_type().clone(), true)),
    )
    .unwrap();
    let union =
        Arc::new(UnionArray::try_new(fields, vec![0_i8, 2, 4].into(), None, branches).unwrap())
            as ArrayRef;
    let arrays: Vec<ArrayRef> = vec![
        union,
        Arc::new(StructArray::new_empty_fields(
            2,
            Some(vec![false, true].into()),
        )),
        Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            None,
            Some(Vec::<Option<i64>>::new()),
        ])),
    ];
    for value in arrays {
        let records = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", value.data_type().clone(), true),
            ])),
            vec![Arc::new(Int64Array::from(vec![1; value.len()])), value],
        )
        .unwrap();
        t.put(Put {
            records,
            timeout: None,
        })
        .await
        .unwrap();
    }
    // An invalid overwritten row must reject the entire request before revision.
    let bad = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Float64, false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(Float64Array::from(vec![f64::NAN, 1.0])),
        ],
    )
    .unwrap();
    assert!(matches!(
        t.put(Put {
            records: bad,
            timeout: None
        })
        .await,
        Err(EngineError::InvalidInput { .. })
    ));
    let unsupported = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("value", DataType::Duration(TimeUnit::Microsecond), false),
        ])),
        vec![
            Arc::new(Int64Array::from(vec![1, 1])),
            Arc::new(DurationMicrosecondArray::from(vec![1, 2])),
        ],
    )
    .unwrap();
    assert!(matches!(
        t.put(Put {
            records: unsupported,
            timeout: None
        })
        .await,
        Err(EngineError::Unsupported { .. })
    ));
    let pin = t.pin_committed(0, 3).unwrap();
    let original = pin.records().map(|r| r.record.clone()).collect::<Vec<_>>();
    close(&service, &tables).await;
    drop(tables);
    drop(service);
    drop(store);
    let cfg = c.wal.clone();
    let store = Arc::new(
        task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let table = WriteTable::prepared(definition("one"), service.clone());
    let owner = table.clone();
    let s = store.clone();
    task::spawn_blocking(move || {
        let mut reader = s
            .recover(RecoveryBaseline {
                checkpoint: CommitPoint {
                    history: owner.identity().clone(),
                    csn: 0,
                },
                manifest_generation: 1,
                schemas: vec![],
            })
            .unwrap();
        let mut seen = Vec::new();
        while let Some(record) = reader.next().unwrap() {
            seen.push(record.clone());
            owner.replay(record).unwrap();
        }
        assert_eq!(seen, original);
        s.finish_recovery(reader).unwrap();
    })
    .await
    .unwrap();
    table.activate().unwrap();
    assert_eq!(table.put(batch(vec![2])).await.unwrap().original.csn, 4);
    close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn schema_and_result_only_replay_keep_original_coverage() {
    use crate::wal::{AppendGroup, CommitBody, CommitRecord, OperationResult, OperationStatus};
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let def = definition("one");
    let cfg = c.wal.clone();
    let d = def.clone();
    task::spawn_blocking(move || {
        let store = WalStore::initialize(cfg, "test".into()).unwrap();
        let schema = SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(d.as_ref()).unwrap(),
        };
        store
            .create_history(d.identity().clone(), schema.clone())
            .unwrap();
        store
            .append_group(AppendGroup {
                identity: d.identity().clone(),
                records: vec![
                    CommitRecord {
                        csn: 1,
                        schema_version: 1,
                        body: CommitBody::Schema { definition: schema },
                    },
                    CommitRecord {
                        csn: 2,
                        schema_version: 1,
                        body: CommitBody::Data {
                            path_effect: None,
                            operation_id: "result-only".into(),
                            effect_digest: None,
                            request_digest: [19; 32],
                            result: OperationResult {
                                status: OperationStatus::ConditionNotMet,
                                csn: 2,
                                observed_checkpoint: 0,
                                affected_rows: 0,
                            },
                            mutations: vec![],
                            payload: None,
                        },
                    },
                ],
            })
            .unwrap();
        store.close().unwrap();
    })
    .await
    .unwrap();
    let cfg = c.wal.clone();
    let store = Arc::new(
        task::spawn_blocking(move || WalStore::open(cfg, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new(store.clone(), &c).unwrap();
    let table = WriteTable::prepared(def, service.clone());
    let owner = table.clone();
    let s = store.clone();
    task::spawn_blocking(move || {
        let mut reader = s
            .recover(RecoveryBaseline {
                checkpoint: CommitPoint {
                    history: owner.identity().clone(),
                    csn: 0,
                },
                manifest_generation: 1,
                schemas: vec![],
            })
            .unwrap();
        while let Some(record) = reader.next().unwrap() {
            owner.replay(record).unwrap();
        }
        s.finish_recovery(reader).unwrap();
    })
    .await
    .unwrap();
    table.activate().unwrap();
    table
        .await_indexed(CommitPoint {
            history: table.identity().clone(),
            csn: 2,
        })
        .await
        .unwrap();
    assert_eq!(table.read_view().unwrap().indexed_csn(), 2);
    assert!(table.read_view().unwrap().roots().has_no_winners());
    let resolved = table
        .resolve_operation(OperationId::new("result-only".into()).unwrap())
        .await
        .unwrap();
    assert_eq!((resolved.retained_from, resolved.retained_through), (1, 2));
    let OperationState::Committed(result) = resolved.state else {
        panic!()
    };
    assert_eq!(
        result.result.original.status,
        OperationStatus::ConditionNotMet
    );
    assert_eq!(result.request_digest, [19; 32]);
    assert_eq!(table.pin_committed(0, 2).unwrap().records().count(), 2);
    assert_eq!(table.put(batch(vec![9])).await.unwrap().original.csn, 3);
    close(&service, &[table]).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn replay_rejection_releases_reservations() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_, service, tables) = fixture(&c, &["one"]).await;
    let table = &tables[0];
    let put = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    let pin = table.pin_committed(0, 1).unwrap();
    let mut record = pin.record(1).unwrap().record.clone();
    let before = service.resources.write_credit_snapshot(table.identity());
    for (csn, reason) in [
        (1, "nonconsecutive raw record"),
        (2, "duplicate operation identity"),
    ] {
        record.csn = csn;
        assert!(
            matches!(table.replay(record.clone()), Err(EngineError::Corruption { reason: observed }) if observed == reason)
        );
        let after = service.resources.write_credit_snapshot(table.identity());
        assert_eq!(after.exclusive_used, before.exclusive_used);
        assert_eq!(after.floating_used, before.floating_used);
    }
    drop(pin);
    close(&service, &tables).await;
}
