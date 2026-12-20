use std::sync::Arc;

use super::{Result, Table, config, create, model, oracle, queries};
use crate::api::{EngineError, IndexTracker, QueryRequest, Visibility};
use crate::common::config::{AnalyticsFormatLimits, index_node_charge};
use crate::database::Database;
use crate::write::publication_tests::Memory;

// Exercise the same input with a full ledger, with capacity for the effect,
// and with no other reservation. Check the same bound across histories for Put.
async fn readings_write_pressure(kind: model::Kind) -> Result<()> {
    let limits = AnalyticsFormatLimits::correctness_profile();
    let unit = index_node_charge(limits.directory_page.decoded)?;
    let ids = [138, 1, 143, 125, 52, 141, 151, 132, 121, 107];
    for (remaining, other_histories) in [
        (0, false),
        (8 << 20, false),
        (8 << 20, true),
        (1 << 30, false),
    ] {
        if other_histories && kind == model::Kind::Delete {
            continue;
        }
        let dir = tempfile::tempdir()?;
        let cfg = config(&dir, "base");
        let global_limit = cfg.write.index_retained_global_bytes;
        let history_limit = cfg.write.index_retained_bytes;
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into()).await?;
        let t = create(&db, Table::Readings).await?;
        for &id in &ids[..7] {
            let receipt = model::fixture(Table::Readings, id, 0, 1)
                .submit(&t)?
                .wait()
                .await?;
            t.await_indexed(receipt.commit_point()).await?;
        }
        let batches: Vec<_> = ids
            .iter()
            .map(|id| {
                model::fixture(
                    Table::Readings,
                    if kind == model::Kind::Put { 1 } else { *id },
                    0,
                    7,
                )
                .batch
            })
            .collect();
        let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches)?;
        let put = model::Op {
            kind: model::Kind::Put,
            batch,
        };
        let op = if kind == model::Kind::Put {
            put
        } else {
            put.project(kind, &["id"])
        };
        let before = t.watermarks()?.committed();
        let initial = t.golden_retained_bytes();
        let mut leases = Vec::new();
        let mut exact_hold = None;
        if other_histories {
            let mut nodes = (global_limit - initial - remaining) / unit;
            for name in [Table::Telemetry, Table::Ledger] {
                let filler = create(&db, name).await?;
                let count = nodes.min((history_limit - filler.golden_retained_bytes()) / unit);
                leases.push(filler.reserve_index_nodes(&limits, count)?);
                nodes -= count;
            }
            assert_eq!(nodes, 0);
        } else if remaining == 0 {
            exact_hold = Some(t.hold_retained_for_test(history_limit - initial));
        } else {
            let nodes = (history_limit - initial).saturating_sub(remaining) / unit;
            if nodes > 0 {
                leases.push(t.reserve_index_nodes(&limits, nodes)?);
            }
        }
        let used = t.golden_retained_bytes();
        let mut used_global = initial;
        for lease in &leases {
            used_global += lease.remaining_bytes()?;
        }
        if exact_hold.is_some() {
            used_global += history_limit - initial;
        }
        let old = t.read_view()?;
        println!(
            "{kind:?} history_available={} global_available={} old_index={}",
            history_limit - used,
            global_limit - used_global,
            old.roots().estimated_bytes()
        );
        let result = async { op.submit(&t)?.wait().await }.await;
        let expected = if remaining == 0 {
            assert!(
                matches!(&result,Err(EngineError::ReservationRejected(e)) if e.dimension=="Q retained"),
                "{result:?}"
            );
            assert_eq!(before, t.watermarks()?.committed());
            assert_eq!(used, t.golden_retained_bytes());
            "7"
        } else {
            let receipt = result?;
            assert_eq!(
                receipt.original.affected_rows,
                if kind == model::Kind::Delete { 7 } else { 10 }
            );
            t.await_indexed(receipt.commit_point()).await?;
            println!(
                "decided_charge={} new_index={}",
                t.golden_retained_bytes() - used,
                t.read_view()?.roots().estimated_bytes()
            );
            if kind == model::Kind::Delete {
                "0"
            } else {
                "7"
            }
        };
        let (out, err) =
            oracle::actual(&t, QueryRequest::new("SELECT count(*) FROM readings")).await;
        assert!(err.is_none(), "{err:?}");
        assert_eq!(out.rows, [[Some(expected.into())]]);
        drop(old);
        drop(exact_hold);
        drop(leases);
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn bounded_delete_with_secondary_indexes() -> Result<()> {
    readings_write_pressure(model::Kind::Delete).await
}

#[tokio::test]
async fn bounded_put_with_repeated_keys() -> Result<()> {
    readings_write_pressure(model::Kind::Put).await
}

// An identical partial Update can match no rows, or copy long stored keys.
// The commit-ordered lookup determines which charge the writer can retain.
#[tokio::test]
async fn partial_update_charges_only_matched_assignments() -> Result<()> {
    let mut charges = Vec::new();
    for sample in [None, Some(1), Some(7)] {
        let dir = tempfile::tempdir()?;
        let db = Database::initialize(
            Arc::new(Memory::default()),
            config(&dir, "base"),
            "db".into(),
        )
        .await?;
        let t = create(&db, Table::Readings).await?;
        if let Some(n) = sample {
            let receipt = model::fixture(Table::Readings, 1, 0, n)
                .submit(&t)?
                .wait()
                .await?;
            t.await_indexed(receipt.commit_point()).await?;
        }
        let old = t.read_view()?;
        let before = t.golden_retained_bytes();
        let batches: Vec<_> = [1, 1, 2]
            .map(|id| model::fixture(Table::Readings, id, 0, 1).batch)
            .into();
        let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches)?;
        let op = model::Op {
            kind: model::Kind::Put,
            batch,
        }
        .project(model::Kind::Update, &["id", "value"]);
        let receipt = op.submit(&t)?.wait().await?;
        assert_eq!(
            receipt.original.affected_rows,
            if sample.is_some() { 2 } else { 0 }
        );
        t.await_indexed(receipt.commit_point()).await?;
        let charge = t.golden_retained_bytes() - before;
        println!(
            "update sample={sample:?} affected={} retained={charge} old_index={} new_index={}",
            receipt.original.affected_rows,
            old.roots().estimated_bytes(),
            t.read_view()?.roots().estimated_bytes()
        );
        charges.push(charge);
        drop(old);
        db.close().await?;
    }
    assert!(
        charges[0] < charges[1] && charges[1] == charges[2],
        "{charges:?}"
    );
    Ok(())
}

#[tokio::test]
async fn delete_with_capacity_for_every_encoded_tombstone() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let limits = AnalyticsFormatLimits::correctness_profile();
    let unit = index_node_charge(limits.directory_page.decoded)?;
    let mut cfg = config(&dir, "base");
    let available = 2_208_864;
    let nodes = (cfg.write.index_retained_bytes - available) / unit;
    cfg.write.index_retained_bytes = nodes * unit + available;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into()).await?;
    let table = create(&db, Table::Ledger).await?;
    let batches: Vec<_> = (1..=12)
        .map(|id| model::fixture(Table::Ledger, id, 0, 1).batch)
        .collect();
    let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches)?;
    let put = model::Op {
        kind: model::Kind::Put,
        batch,
    };
    let delete = put.project(model::Kind::Delete, Table::Ledger.keys());
    let receipt = put.submit(&table)?.wait().await?;
    table.await_indexed(receipt.commit_point()).await?;
    super::checkpoint(&table).await?;
    let held = table.reserve_index_nodes(&limits, nodes)?;
    let receipt = delete.submit(&table)?.wait().await?;
    assert_eq!(receipt.original.affected_rows, 12);
    table.await_indexed(receipt.commit_point()).await?;
    drop(held);
    db.close().await?;
    Ok(())
}

// Advance the generator in writer order, including every preceding draw.
fn generated_update(table: Table, seed: u64, index: usize) -> model::Op {
    let mut rng = model::Random(seed);
    for previous in 0..index {
        model::generated(table, previous / 25, previous, &mut rng);
    }
    let mut operations = model::generated(table, index / 25, index, &mut rng);
    assert_eq!(operations.len(), 1);
    let op = operations.pop().unwrap();
    assert_eq!(op.kind, model::Kind::Update);
    op
}

#[tokio::test]
async fn synchronous_update_at_original_history_balance() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = config(&dir, "shredded");
    let limit = cfg.write.index_retained_bytes;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), cfg.clone(), "db".into()).await?;
    let t = create(&db, Table::Ledger).await?;
    let put = model::fixture(Table::Ledger, 1, 0, 1);
    let receipt = put.submit(&t)?.wait().await?;
    t.await_indexed(receipt.commit_point()).await?;
    super::checkpoint(&t).await?;
    let patch = generated_update(Table::Ledger, 17, 90);
    let schema = oracle::schema(&t, Table::Ledger).await?;
    let mut reference = model::Model::default();
    reference.apply(Table::Ledger, 1, &put);
    let held = t.hold_retained_for_test(limit - 7_124_320);
    let start = std::time::Instant::now();
    let observer = patch.submit(&t)?;
    println!(
        "pressure submit rows={} elapsed={:?}",
        patch.batch.num_rows(),
        start.elapsed()
    );
    let receipt = observer.wait().await?;
    assert_eq!(receipt.original.affected_rows, 12);
    t.await_indexed(receipt.commit_point()).await?;
    assert_eq!(reference.apply(Table::Ledger, 2, &patch), 12);
    let req = QueryRequest::new("SELECT * FROM ledger");
    let (actual, error) = oracle::actual(&t, req.clone()).await;
    assert!(error.is_none());
    let ctx = oracle::context(Table::Ledger, schema, &reference.at(2))?;
    assert_eq!(actual, oracle::expected(&ctx, &req).await?);
    drop(held);
    let view = t.read_view()?;
    let charge = t.golden_retained_bytes();
    super::checkpoint(&t).await?;
    assert_eq!(t.golden_retained_bytes(), charge);
    drop(view);
    assert_eq!(t.golden_retained_bytes(), 0);
    let start = std::time::Instant::now();
    let observer = patch.submit(&t)?;
    println!(
        "ordinary submit rows={} elapsed={:?}",
        patch.batch.num_rows(),
        start.elapsed()
    );
    let receipt = observer.wait().await?;
    t.await_indexed(receipt.commit_point()).await?;
    super::checkpoint(&t).await?;
    let admit_bytes = {
        let full = t.hold_accepted_for_test(0);
        let Err(EngineError::ReservationRejected(error)) = patch.submit(&t) else {
            panic!("expected synchronous accepted-bytes rejection when balance is zero")
        };
        drop(full);
        assert_eq!(error.dimension, "accepted bytes");
        error.required
    };
    // With one byte less than the patch reservation, no decision is possible.
    let short = t.hold_accepted_for_test(admit_bytes - 1);
    assert!(
        matches!(patch.submit(&t), Err(EngineError::ReservationRejected(ref e)) if e.dimension=="accepted bytes" && e.required==admit_bytes)
    );
    assert_eq!(t.watermarks()?.committed(), receipt.commit_point());
    drop(short);
    let accepted = t.hold_accepted_for_test(admit_bytes);
    let history = t.hold_retained_for_test(limit - 7_124_320);
    let observer = patch.submit(&t)?;
    let id = observer.operation_id().clone();
    let receipt = observer.wait().await?;
    assert_eq!(receipt.original.affected_rows, 12);
    t.await_indexed(receipt.commit_point()).await?;
    assert_eq!(t.watermarks()?.committed(), receipt.commit_point());
    drop(accepted);
    drop(history);
    assert!(db.close().await?.unresolved_operation.is_none());
    let reopened = Database::open(store, cfg, "db".into()).await?;
    let recovered = reopened.writer(t.identity())?;
    use crate::api::{OperationState, OperationTracker};
    assert!(matches!(
        recovered.resolve_operation(id).await?.state,
        OperationState::Committed(_)
    ));
    assert_eq!(recovered.watermarks()?.committed(), receipt.commit_point());
    reopened.close().await?;
    Ok(())
}

#[tokio::test]
async fn synchronous_update_checks_both_retained_balances() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = config(&dir, "base");
    let history = cfg.write.index_retained_bytes;
    let global = cfg.write.index_retained_global_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into()).await?;
    let table = create(&db, Table::Telemetry).await?;
    let other = create(&db, Table::Ledger).await?;
    let patch = generated_update(Table::Telemetry, 101, 137);
    let bound = {
        let full = table.hold_retained_for_test(history);
        let Err(EngineError::ReservationRejected(e)) = patch.submit(&table) else {
            panic!("expected synchronous rejection when history balance is zero")
        };
        drop(full);
        assert_eq!(e.dimension, "Q retained");
        assert!(e.required > 0);
        e.required
    };
    for (balance, local) in [
        (bound.saturating_mul(4), false),
        (bound - 1, false),
        (bound - 1, true),
        (bound, true),
        (bound, false),
    ] {
        let own_bytes = history - balance;
        let own = table.hold_retained_for_test(own_bytes);
        let foreign = (!local).then(|| other.hold_retained_for_test(global - balance - own_bytes));
        let before = table.watermarks()?;
        if balance < bound {
            let Err(EngineError::ReservationRejected(e)) = patch.submit(&table) else {
                panic!("expected synchronous rejection")
            };
            assert_eq!(
                (e.required, e.available, e.history.is_some()),
                (bound, balance, local)
            );
            assert_eq!(table.watermarks()?.committed(), before.committed());
            assert_eq!(table.watermarks()?.indexed(), before.indexed());
            assert_eq!(table.golden_retained_bytes(), own_bytes);
        } else {
            let receipt = patch.submit(&table)?.wait().await?;
            assert_eq!(receipt.original.affected_rows, 0);
            table.await_indexed(receipt.commit_point()).await?;
        }
        drop(foreign);
        drop(own);
        let pin = table.read_view()?;
        let charge = table.golden_retained_bytes();
        if charge > 0 {
            super::checkpoint(&table).await?;
            assert_eq!(table.golden_retained_bytes(), charge);
        }
        drop(pin);
        assert_eq!(table.golden_retained_bytes(), 0);
        assert_eq!(other.golden_retained_bytes(), 0);
    }
    db.close().await?;
    Ok(())
}

#[tokio::test]
async fn update_bounds_nonconsecutive_repeated_keys_and_missing_variable_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = config(&dir, "base");
    let limit = cfg.write.index_retained_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), cfg, "db".into()).await?;
    let ledger = create(&db, Table::Ledger).await?;
    let rows: Vec<_> = [1, 1, 2, 3, 1, 3, 2]
        .iter()
        .enumerate()
        .map(|(sample, id)| model::fixture(Table::Ledger, *id, 2, sample).batch)
        .collect();
    let full = model::Op {
        kind: model::Kind::Put,
        batch: arrow_select::concat::concat_batches(&rows[0].schema(), &rows)?,
    };
    let patch = full.project(model::Kind::Update, &["account", "at", "seq", "value"]);
    ledger.check_update_subsets(&full.batch, &patch.batch);
    let telemetry = create(&db, Table::Telemetry).await?;
    let op = model::fixture(Table::Telemetry, 1, 2, 3);
    let known = op.project(
        model::Kind::Update,
        &["tenant", "device", "ts", "site", "value"],
    );
    let unknown = op.project(model::Kind::Update, &["tenant", "device", "ts", "value"]);
    let held = telemetry.hold_retained_for_test(limit);
    let Err(EngineError::ReservationRejected(measured)) = known.submit(&telemetry) else {
        panic!("full key columns must take measured path")
    };
    let Err(EngineError::ReservationRejected(error)) = unknown.submit(&telemetry) else {
        panic!("missing site must take coarse path")
    };
    assert_eq!(error.available, 0);
    assert!(
        error.required > measured.required,
        "missing variable-width key must keep coarse bound ({} <= {})",
        error.required,
        measured.required
    );
    drop(held);
    db.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readings_stage_c_writes_commit_within_retained_budget() -> Result<()> {
    use arrow_select::concat;

    let dir = tempfile::tempdir()?;
    let table_config = config(&dir, "base");
    let limit = table_config.write.index_retained_bytes;
    let db = Database::initialize(Arc::new(Memory::default()), table_config, "db".into()).await?;
    let table = create(&db, Table::Readings).await?;
    let mut reference = model::Model::default();

    let init_batches: Vec<_> = (1..=10)
        .map(|id| model::fixture(Table::Readings, id, 0, 1).batch)
        .collect();
    let init_put = model::Op {
        kind: model::Kind::Put,
        batch: concat::concat_batches(&init_batches[0].schema(), &init_batches)?,
    };
    let receipt = init_put.submit(&table)?.wait().await?;
    assert_eq!(receipt.original.affected_rows, 10);
    reference.apply(Table::Readings, receipt.commit_point().csn, &init_put);
    super::checkpoint(&table).await?;
    assert_eq!(table.golden_retained_bytes(), 0);
    let schema = oracle::schema(&table, Table::Readings).await?;

    let held = table.hold_retained_for_test(limit - 3_517_728);
    let put_batches: Vec<_> = (41..=44)
        .map(|id| model::fixture(Table::Readings, id, 0, 7).batch)
        .collect();
    let put_four = model::Op {
        kind: model::Kind::Put,
        batch: concat::concat_batches(&put_batches[0].schema(), &put_batches)?,
    };
    let receipt = put_four.submit(&table)?.wait().await?;
    assert_eq!(receipt.original.affected_rows, 4);
    reference.apply(Table::Readings, receipt.commit_point().csn, &put_four);
    table.await_indexed(receipt.commit_point()).await?;
    drop(held);
    super::checkpoint(&table).await?;
    assert_eq!(table.golden_retained_bytes(), 0);

    let held = table.hold_retained_for_test(limit - (16 << 20));
    let update_batches: Vec<_> = (1..=10)
        .chain(41..=43)
        .map(|id| model::fixture(Table::Readings, id, 1, 7).batch)
        .collect();
    let update_thirteen = model::Op {
        kind: model::Kind::Put,
        batch: concat::concat_batches(&update_batches[0].schema(), &update_batches)?,
    }
    .project(model::Kind::Update, &["id", "name", "value"]);
    let receipt = update_thirteen.submit(&table)?.wait().await?;
    assert_eq!(receipt.original.affected_rows, 13);
    let final_csn = receipt.commit_point().csn;
    reference.apply(Table::Readings, final_csn, &update_thirteen);
    table.await_indexed(receipt.commit_point()).await?;
    drop(held);

    let request = QueryRequest::new("SELECT * FROM readings ORDER BY id");
    let (actual, error) = oracle::actual(&table, request.clone()).await;
    assert!(error.is_none(), "{error:?}");
    let context = oracle::context(Table::Readings, schema, &reference.at(final_csn))?;
    assert_eq!(actual, oracle::expected(&context, &request).await?);

    let view = table.read_view()?;
    super::checkpoint(&table).await?;
    assert!(table.golden_retained_bytes() > 0);
    drop(view);
    assert_eq!(table.golden_retained_bytes(), 0);
    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ledger_realtime_aggregate_admits_unindexed_increment() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let table_config = config(&dir, "base");
    let db = Database::initialize(Arc::new(Memory::default()), table_config, "db".into()).await?;
    let table = create(&db, Table::Ledger).await?;
    let mut reference = model::Model::default();
    let mut rng = model::Random(65537);

    for phase in 0..=1 {
        let mut operations = Vec::new();
        if phase == 0 {
            operations.extend((0..10).map(|n| model::fixture(Table::Ledger, 100_100 + n, 0, n)));
            operations.extend((0..18).map(|n| model::cold(Table::Ledger, n)));
        } else {
            table.hold_index_builds();
        }
        for i in 0..34 {
            operations.extend(model::generated(Table::Ledger, phase, i, &mut rng));
        }
        for operation in operations {
            if operation.kind == model::Kind::Update
                && operation.batch.num_columns() == Table::Ledger.keys().len()
            {
                continue;
            }
            let receipt = operation.submit(&table)?.wait().await?;
            reference.apply(Table::Ledger, receipt.commit_point().csn, &operation);
        }
        if phase == 0 {
            table.await_indexed(table.watermarks()?.committed()).await?;
        }
    }

    let progress = table.watermarks()?;
    assert_eq!(
        (
            progress.committed().csn,
            progress.indexed().csn,
            progress.checkpointed().csn,
        ),
        (95, 61, 0)
    );

    let schema = oracle::schema(&table, Table::Ledger).await?;

    let mut request = queries::cases(Table::Ledger)
        .into_iter()
        .find(|case| case.id == "R05")
        .unwrap()
        .req;
    request.visibility = Visibility::RealTime;
    let (actual_realtime, error_realtime) = oracle::actual(&table, request.clone()).await;
    assert!(
        error_realtime.is_none(),
        "RealTime R05 failed: {error_realtime:?}"
    );
    let context_95 = oracle::context(Table::Ledger, schema.clone(), &reference.at(95))?;
    assert_eq!(
        actual_realtime,
        oracle::expected(&context_95, &request).await?
    );

    request.visibility = Visibility::Indexed;
    let (actual_indexed, error_indexed) = oracle::actual(&table, request.clone()).await;
    assert!(
        error_indexed.is_none(),
        "Indexed R05 failed: {error_indexed:?}"
    );
    let context_61 = oracle::context(Table::Ledger, schema, &reference.at(61))?;
    assert_eq!(
        actual_indexed,
        oracle::expected(&context_61, &request).await?
    );

    table.release_index_builds();
    table.await_indexed(progress.committed()).await?;
    assert!(db.close().await?.unresolved_operation.is_none());
    Ok(())
}
