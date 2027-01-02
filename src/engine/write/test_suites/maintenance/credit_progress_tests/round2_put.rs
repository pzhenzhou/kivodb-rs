//! Escaped key growth must settle against capacity after admission.
use arrow_array::types::Int16Type;
use arrow_array::{Array, BinaryArray, DictionaryArray, Int16Array, StructArray};
use arrow_schema::{DataType, Field};

use super::*;

fn defaults(dir: &tempfile::TempDir) -> KivoConfig {
    let mut cfg = KivoConfig::default();
    cfg.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
    cfg.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
    cfg.s3.bucket = "checkpoint-test".into();
    cfg
}

async fn binary(db: &Database<Memory>, partition: bool) -> WriteTable {
    let mut spec = json!({"name":"binary_tags","columns":{"tag":{"type":"binary"}},
        "keys":{"pk":["tag"]},"primary_key":"pk",
        "value":{"mode":"nested","fields":{"v":{"type":"int64"}}}});
    if partition {
        spec["partition_key"] = json!("pk");
    }
    create(db, spec).await
}

fn records(w: &WriteTable, tags: ArrayRef) -> Put {
    let n = tags.len();
    let v = StructArray::new(
        vec![Field::new("v", DataType::Int64, false)].into(),
        vec![ints(&vec![1; n])],
        None,
    );
    let schema = crate::storage::relation::table_schema(&w.inner.definition);
    let fields = vec![
        schema
            .field(0)
            .clone()
            .with_data_type(tags.data_type().clone()),
        schema.field(1).clone(),
    ];
    Put::new(
        RecordBatch::try_new(
            Arc::new(arrow_schema::Schema::new(fields)),
            vec![tags, Arc::new(v)],
        )
        .unwrap(),
    )
}

fn escaped(w: &WriteTable, n: usize, width: usize, dictionary: bool) -> Put {
    let tag = vec![0u8; width];
    let tags: ArrayRef = if dictionary {
        Arc::new(
            DictionaryArray::<Int16Type>::try_new(
                Int16Array::from(vec![0; n]),
                Arc::new(BinaryArray::from(vec![tag.as_slice()])),
            )
            .unwrap(),
        )
    } else {
        Arc::new(BinaryArray::from(vec![tag.as_slice(); n]))
    };
    records(w, tags)
}

#[tokio::test]
async fn escaped_binary_settlement() {
    for (n, dictionary) in [(2000, false), (5000, false), (5000, true)] {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = defaults(&dir);
        if n == 5000 {
            cfg.write.index_workspace_bytes = 256 << 20;
            cfg.write.maintenance_bytes = 2 << 30;
            cfg.wal.max_record_bytes = 16 << 20;
        }
        let db = database(cfg).await;
        let w = binary(&db, false).await;
        let ticket = w.submit_put(escaped(&w, n, 500, dictionary)).await.unwrap();
        let result = ticket.wait().await.unwrap();
        assert_eq!(result.original.affected_rows, n as u64);
        w.await_indexed(result.commit_point()).await.unwrap();
        assert_eq!(count(&w, "SELECT count(*) FROM binary_tags").await, 1);
        close(db, [w]).await;
    }
}

#[tokio::test]
async fn accepted_growth_backlog_refund() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = defaults(&dir);
    cfg.backlog.enabled = true;
    // The default 2,000-row control reserves ~9 MB and prepares ~15 MB.
    cfg.backlog.pending_bytes = 12 << 20;
    let db = database(cfg).await;
    let w = binary(&db, false).await;
    let ticket = w.submit_put(escaped(&w, 2000, 500, false)).await.unwrap();
    assert!(matches!(
        ticket.wait().await,
        Err(EngineError::Backlog {
            reason: "prepare accepted headroom"
        })
    ));
    uncommitted(&w, &ticket, 0).await;
    assert_eq!(w.inner.service.resources.used("accepted bytes"), 0);
    close(db, [w]).await;
}

#[tokio::test]
async fn decided_put_workspace() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = defaults(&dir);
    cfg.write.retained_bytes = 32 << 20;
    cfg.write.index_workspace_bytes = 8 << 20;
    let db = database(cfg).await;
    let w = binary(&db, true).await;
    // Timeline repeats the escaped tag as partition, order and primary.
    let ticket = w.submit_put(escaped(&w, 128, 1400, false)).await.unwrap();
    let result = ticket.wait().await;
    assert!(
        matches!(
            result,
            Err(EngineError::ResourceExhausted {
                resource: "prepare Q workspace"
            })
        ),
        "{result:?}"
    );
    uncommitted(&w, &ticket, 0).await;
    close(db, [w]).await;
}

async fn concurrent(finish: Finish) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = defaults(&dir);
    cfg.write.prepare_workers = 1;
    cfg.write.index_retained_bytes = 32 << 20;
    cfg.write.index_retained_global_bytes = 32 << 20;
    let db = database(cfg).await;
    let w = binary(&db, true).await;
    let ledger = &w.inner.service.resources;
    let clock = ledger.pause_credit_clock();
    let tags = BinaryArray::from_iter_values((0..1000u32).map(|i| {
        let mut tag = vec![1u8; 256];
        tag[..4].copy_from_slice(&i.to_be_bytes());
        tag
    }));
    let seed = w.put(records(&w, Arc::new(tags))).await.unwrap();
    w.await_indexed(seed.commit_point()).await.unwrap();
    idle(&w).await;
    w.inner.checkpoint_hooks.hold();
    // Admit both requests before either worker can prepare. One CPU permit
    // must suffice to reach both growth waits while the checkpoint is held.
    let cpu = &w.inner.service.cpu;
    let permit = cpu.acquire().await.unwrap();
    let a = w.try_submit_put(escaped(&w, 32, 1400, false)).unwrap();
    let b = w.try_submit_put(escaped(&w, 32, 1400, false)).unwrap();
    let pin = pin_global(&w, 0);
    drop(permit);
    tokio::select! {
        r = a.wait() => panic!("first Put did not wait: {r:?}"),
        r = b.wait() => panic!("second Put did not wait: {r:?}"),
        _ = until(|| waiters(&w) == 2 && w.inner.checkpoint_hooks.entered()) => {}
    }
    assert_eq!(cpu.available_permits(), 1);
    assert!(ledger.credit_demand().unwrap().0.global_q_deficit > 0);
    assert_eq!(committed(&w), 1);
    match finish {
        Finish::Commit => {
            w.inner.checkpoint_hooks.release();
            // Both grants fit together here. The single-grant FIFO test below
            // also controls which preparation reaches the queue first.
            let mut csns = [
                a.wait().await.unwrap().original.csn,
                b.wait().await.unwrap().original.csn,
            ];
            csns.sort();
            assert_eq!(csns, [2, 3]);
            assert!(checkpoint(&w) > 0);
        }
        Finish::Timeout => {
            clock.send_modify(|now| *now += w.inner.service.config.write.admission_timeout);
            let results = [a.wait().await, b.wait().await];
            w.inner.checkpoint_hooks.release();
            for result in results {
                assert!(
                    matches!(result,Err(EngineError::ReservationRejected(e)) if e.dimension==Q_RETAINED && e.history.is_none())
                );
            }
            uncommitted(&w, &a, 1).await;
            uncommitted(&w, &b, 1).await;
        }
        Finish::Seal => {
            w.seal();
            w.inner.checkpoint_hooks.release();
            for ticket in [&a, &b] {
                assert!(matches!(ticket.wait().await, Err(EngineError::Closed)));
            }
            assert_eq!(committed(&w), 1);
        }
    }
    drop(pin);
    idle(&w).await;
    close(db, [w]).await;
}

#[tokio::test]
async fn concurrent_put_growth_progress() {
    concurrent(Finish::Commit).await;
}
#[tokio::test]
async fn concurrent_put_growth_timeout() {
    concurrent(Finish::Timeout).await;
}
#[tokio::test]
async fn concurrent_put_growth_seal() {
    concurrent(Finish::Seal).await;
}

#[tokio::test]
async fn drop_drains_escaped_put_with_immediate_growth() {
    use crate::catalog::DropOptions;

    let dir = tempfile::tempdir().unwrap();
    let mut cfg = defaults(&dir);
    cfg.write.prepare_workers = 1;
    let db = database(cfg).await;
    let w = binary(&db, true).await;
    let permit = w.inner.service.cpu.acquire().await.unwrap();
    let ticket = w.try_submit_put(escaped(&w, 32, 1400, false)).unwrap();
    db.catalog()
        .drop_table(
            "binary_tags",
            DropOptions {
                operation_id: "drop-binary".into(),
                if_exists: false,
            },
        )
        .await
        .unwrap();
    drop(permit);
    assert_eq!(ticket.wait().await.unwrap().original.csn, 1);
    until(|| w.inner.close_done.borrow().is_some()).await;
    close(db, [w]).await;
}

// The first column drives the preparation hook. The primary key expands
// when the timeline encodes the same escaped bytes in several positions.
fn tagged(id: i64, tags: BinaryArray) -> Put {
    let n = tags.len();
    Put::new(
        RecordBatch::try_from_iter([
            ("id", ints(&vec![id; n])),
            ("tag", Arc::new(tags) as ArrayRef),
            ("value", strings("x", n)),
        ])
        .unwrap(),
    )
}

fn escaped_tags(id: i64) -> Put {
    tagged(
        id,
        BinaryArray::from_iter_values((1..=4).map(|i| {
            let mut key = vec![0_u8; 1400];
            key[0] = i;
            key[1] = id.unsigned_abs() as u8;
            key
        })),
    )
}

#[derive(Clone, Copy)]
enum First {
    Mutation,
    Put,
}

async fn pipeline(head: First) {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = config(&dir);
    cfg.write.prepare_workers = 2;
    cfg.write.index_retained_bytes = 32 << 20;
    cfg.write.index_retained_global_bytes = 32 << 20;
    let db = database(cfg).await;
    let w = create(
        &db,
        json!({"name":"tags","columns":{"id":{"type":"int64"},"tag":{"type":"binary"}},
        "keys":{"pk":["tag"]},"primary_key":"pk","partition_key":"pk"}),
    )
    .await;
    let ledger = &w.inner.service.resources;
    let _clock = ledger.pause_credit_clock();
    let keys = |n| BinaryArray::from_iter_values((1..=n).map(|i| [i]));
    let seed = w.put(tagged(0, keys(12))).await.unwrap();
    w.await_indexed(seed.commit_point()).await.unwrap();
    idle(&w).await;
    // Publication precedes the final shrink of the seed's retained claim.
    until(|| *w.inner.index_idle.borrow()).await;
    let relief = held(&w, Q_RETAINED);
    w.inner.checkpoint_hooks.hold();
    let hooks = &w.inner.hooks;
    let permit = w.inner.service.cpu.acquire().await.unwrap();
    // Park the second waiter at before_prepare. Both writes must pass
    // admission before either competes for growth, regardless of submit order.
    let first = if matches!(head, First::Mutation) {
        hooks.group.hold();
        let values = StringArray::from(vec!["a".repeat(60000), "b".repeat(20000)]);
        let patch = RecordBatch::try_from_iter([
            ("tag", Arc::new(keys(2)) as ArrayRef),
            ("value", Arc::new(values) as ArrayRef),
        ])
        .unwrap();
        let ticket = w.try_submit_update(Update::new(patch)).unwrap();
        hooks.group.ready(1).await;
        Some(ticket)
    } else {
        None
    };
    hooks.prepare.lock().unwrap().0 = true;
    let second = w.try_submit_put(escaped_tags(-1)).unwrap();
    until(|| hooks.prepare.lock().unwrap().1).await;
    let first = first.unwrap_or_else(|| w.try_submit_put(escaped_tags(2)).unwrap());
    let pin = pin_global(&w, 0);
    drop(permit);
    if matches!(head, First::Mutation) {
        hooks.group.release();
    }
    blocked(&w, &w, &first).await;
    let growth = ledger.credit_demand().unwrap().0.global_q_deficit;
    hooks.release();
    tokio::select! {
        r = second.wait() => panic!("second Put did not wait: {r:?}"),
        _ = until(|| waiters(&w) == 2) => {}
    }
    let front = ledger.credit_demand().unwrap().0.global_q_deficit;
    // Return just enough pinned capacity for the first checkpoint to fund
    // one grant. Keep the next index build from returning any more bytes.
    let slack = growth.saturating_sub(relief);
    pin.shrink(Q_RETAINED, pin.amount(Q_RETAINED) - slack);
    assert_eq!(waiters(&w), 2);
    w.hold_index_builds();
    w.inner.checkpoint_hooks.release();
    assert_eq!(growth, front);
    assert!(growth > slack);
    let csn = tokio::select! {
        r = first.wait() => r.unwrap().original.csn,
        r = second.wait() => panic!("second Put overtook first: {r:?}"),
    };
    assert_eq!(csn, 2);
    assert_eq!(checkpoint(&w), 1);
    assert_eq!(waiters(&w), 1);
    // The second grant would also fit by itself. If it passed a mutation
    // it would sit behind that blocked worker with no further relief.
    let deficit = ledger.credit_demand().unwrap().0.global_q_deficit;
    assert!(
        deficit > 0 && deficit <= growth,
        "deficit={deficit} growth={growth}"
    );
    w.release_index_builds();
    assert_eq!(second.wait().await.unwrap().original.csn, 3);
    drop(pin);
    idle(&w).await;
    close(db, [w]).await;
}

#[tokio::test]
async fn commit_head_growth_precedes_later_preparation() {
    pipeline(First::Mutation).await;
}

#[tokio::test]
async fn concurrent_put_growth_fifo() {
    pipeline(First::Put).await;
}
