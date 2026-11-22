use std::sync::Arc;

use super::{Result, Table, checkpoint, config, create, model, oracle};
use crate::api::{QueryRequest, QueryableTracker};
use crate::database::Database;
use crate::write::publication_tests::Memory;

#[tokio::test]
async fn static_columns_survive_mutations_checkpoint_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let cfg = config(&dir, "base");
    let objects = Arc::new(Memory::default());
    let mut db = Database::initialize(objects.clone(), cfg.clone(), "db".into()).await?;
    let name = Table::StaticCols;
    let mut t = create(&db, name).await?;
    let identity = t.identity().clone();
    let operations = [
        model::fixture(name, 1, 0, 3),
        model::fixture(name, 2, 0, 2),
        model::fixture(name, 3, 0, 7),
        model::fixture(name, 2, 0, 25).project(model::Kind::Update, &["id", "price"]),
        model::fixture(name, 3, 0, 7).project(model::Kind::Delete, &["id"]),
    ];
    for op in operations {
        let receipt = op.submit(&t)?.wait().await?;
        assert_eq!(receipt.original.affected_rows, 1);
        t.await_queryable(receipt.revision()).await?;
    }
    for step in 0..3 {
        if step == 1 {
            checkpoint(&t).await?;
        }
        if step == 2 {
            db.close().await?;
            db = Database::open(objects.clone(), cfg.clone(), "db".into()).await?;
            t = db.writer(&identity)?;
        }
        let cases: &[(&str, &[&[Option<&str>]])] = &[
            (
                "SELECT id,price,note,try_variant_get(value,'$.status','STRING') FROM static_cols ORDER BY id",
                &[
                    &[Some("1"), None, None, Some("alarm")],
                    &[Some("2"), Some("0.06"), Some("s2"), Some("ok")],
                ],
            ),
            (
                "SELECT id FROM static_cols WHERE score IS NULL ORDER BY id",
                &[&[Some("1")]],
            ),
            (
                "SELECT count(*),count(price),sum(price) FROM static_cols",
                &[&[Some("2"), Some("1"), Some("0.06")]],
            ),
        ];
        for (sql, expected) in cases {
            let (out, error) = oracle::actual(&t, QueryRequest::new(*sql)).await;
            assert!(error.is_none(), "{sql}: {error:?}");
            let rows: Vec<Vec<_>> = out
                .rows
                .iter()
                .map(|r| r.iter().map(Option::as_deref).collect())
                .collect();
            assert_eq!(rows, *expected, "{step} {sql}");
        }
    }
    db.close().await?;
    Ok(())
}
