//! Write admission through the same schema and public API as the telemetry workload.
use std::sync::Arc;

use super::model::{Kind, Op};
use super::{Result, Table, config, create, oracle, stages};
use crate::api::{EngineError, IndexTracker, QueryRequest};
use crate::common::config::{AnalyticsFormatLimits, index_node_charge};
use crate::database::Database;
use crate::write::publication_tests::Memory;

#[tokio::test]
async fn structural_write_errors_under_q_retained_pressure() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let config = config(&dir, "base");
    let limits = AnalyticsFormatLimits::correctness_profile();
    let nodes =
        config.write.index_retained_bytes / index_node_charge(limits.directory_page.decoded)?;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into()).await?;
    let table = create(&db, Table::Telemetry).await?;
    // This update supplies only the primary key columns.
    let keys = [
        ("t0", "d3", 119),
        ("t1", "d0", 1),
        ("t2", "d2", 66),
        ("t1", "d5", 69),
        ("t1", "d2", 91),
        ("t1", "d3", 64),
        ("t1", "d5", 113),
        ("t1", "d1", 94),
        ("t2", "d5", 10),
        ("t2", "d1", 7),
        ("t1", "d1", 106),
        ("t1", "d5", 99),
    ];
    let rows = keys.map(|(tenant, device, ts)| (tenant, device, ts, "site", None));
    let put = stages::telemetry(&rows);
    let invalid = [
        put.project(Kind::Update, Table::Telemetry.keys()),
        put.project(Kind::Put, &["tenant", "device", "site", "value"]),
        put.project(Kind::Delete, &["tenant", "device", "ts", "site"]),
    ];
    let valid = [
        put.clone(),
        put.project(Kind::Update, &["tenant", "device", "ts", "site"]),
        put.project(Kind::Delete, Table::Telemetry.keys()),
    ];
    let count = QueryRequest::new("SELECT count(*) FROM telemetry");
    let start = table.watermarks()?.committed();
    let submit = async |op: &Op| op.submit(&table)?.wait().await;
    let mut rejected = Vec::new();
    for pressured in [false, true] {
        let lease = pressured
            .then(|| table.reserve_index_nodes(&limits, nodes))
            .transpose()?;
        let charge = table.golden_retained_bytes();
        for op in &invalid {
            let err = submit(op).await.unwrap_err();
            rejected.push((pressured, op.kind, err));
        }
        if pressured {
            for op in &valid {
                let err = submit(op).await.unwrap_err();
                assert!(
                    matches!(err, EngineError::ReservationRejected(ref e) if e.dimension == "Q retained"),
                    "{err:?}"
                );
            }
        }
        assert_eq!(table.watermarks()?.committed(), start);
        let (out, error) = oracle::actual(&table, count.clone()).await;
        assert!(error.is_none(), "{error:?}");
        assert_eq!(out.rows, [[Some("0".into())]]);
        assert_eq!(table.golden_retained_bytes(), charge);
        drop(lease);
        assert_eq!(table.golden_retained_bytes(), 0);
    }
    for (op, remaining) in valid.iter().zip(["12", "12", "0"]) {
        let receipt = submit(op).await?;
        assert_eq!(receipt.original.affected_rows, 12);
        table.await_indexed(receipt.commit_point()).await?;
        let (out, error) = oracle::actual(&table, count.clone()).await;
        assert!(error.is_none(), "{error:?}");
        assert_eq!(out.rows, [[Some(remaining.into())]]);
    }
    db.close().await?;
    assert!(
        rejected
            .iter()
            .all(|(_, _, err)| matches!(err, EngineError::InvalidInput { .. })),
        "{rejected:#?}"
    );
    Ok(())
}
