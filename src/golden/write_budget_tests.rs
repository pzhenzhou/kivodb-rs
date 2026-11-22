use std::sync::Arc;

use super::{Result, Table, config, create, model, oracle};
use crate::api::{EngineError, QueryRequest, QueryableTracker};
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
            t.await_queryable(receipt.revision()).await?;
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
        let before = t.progress()?.ingested();
        let initial = t.golden_retained_bytes();
        let mut leases = Vec::new();
        if other_histories {
            let mut nodes = (global_limit - initial - remaining) / unit;
            for name in [Table::Telemetry, Table::Ledger] {
                let filler = create(&db, name).await?;
                let count = nodes.min((history_limit - filler.golden_retained_bytes()) / unit);
                leases.push(filler.reserve_index_nodes(&limits, count)?);
                nodes -= count;
            }
            assert_eq!(nodes, 0);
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
        let old = t.read_view()?;
        println!(
            "{kind:?} history_available={} global_available={} old_index={}",
            history_limit - used,
            global_limit - used_global,
            old.roots().estimated_bytes
        );
        let result = async { op.submit(&t)?.wait().await }.await;
        let expected = if remaining == 0 {
            assert!(
                matches!(&result,Err(EngineError::ReservationRejected(e)) if e.dimension=="Q retained"),
                "{result:?}"
            );
            assert_eq!(before, t.progress()?.ingested());
            assert_eq!(used, t.golden_retained_bytes());
            "7"
        } else {
            let receipt = result?;
            assert_eq!(
                receipt.original.affected_rows,
                if kind == model::Kind::Delete { 7 } else { 10 }
            );
            t.await_queryable(receipt.revision()).await?;
            println!(
                "decided_charge={} new_index={}",
                t.golden_retained_bytes() - used,
                t.read_view()?.roots().estimated_bytes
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
async fn partial_update_charges_the_materialized_keys() -> Result<()> {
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
            t.await_queryable(receipt.revision()).await?;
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
        t.await_queryable(receipt.revision()).await?;
        let charge = t.golden_retained_bytes() - before;
        println!(
            "update sample={sample:?} affected={} retained={charge} old_index={} new_index={}",
            receipt.original.affected_rows,
            old.roots().estimated_bytes,
            t.read_view()?.roots().estimated_bytes
        );
        charges.push(charge);
        drop(old);
        db.close().await?;
    }
    assert!(
        charges[0] < charges[1] && charges[1] < charges[2],
        "{charges:?}"
    );
    Ok(())
}
