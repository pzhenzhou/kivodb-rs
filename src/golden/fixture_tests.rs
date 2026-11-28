//! Literal checks for query and Variant fixtures that both engines consume.
use datafusion::prelude::SessionContext;
use parquet_variant::{Variant, VariantDecimal4, VariantDecimal8, VariantDecimal16};
use parquet_variant_compute::VariantArray;

use super::{Result, Table, model, oracle, queries};
use crate::api::QueryRequest;

fn readings() -> Result<SessionContext> {
    let mut state = model::Model::default();
    for sample in 0..3 {
        let op = model::fixture(Table::Readings, sample, 0, sample);
        state.apply(Table::Readings, sample as u64 + 1, &op);
    }
    let schema = model::fixture(Table::Readings, 0, 0, 0).batch.schema();
    oracle::context(Table::Readings, schema, &state.at(3))
}

async fn check_residual_path(id: &str, expected: &[&[Option<&str>]]) -> Result<()> {
    use std::sync::Arc;

    use serde_json::json;

    use super::{checkpoint, config, create, stages};
    use crate::api::{QueryableTracker, Visibility};
    use crate::database::Database;
    use crate::write::publication_tests::Memory;

    let input = stages::telemetry(&[
        (
            "t",
            "d",
            1,
            "s",
            Some(json!({"hot":1, "tags":["x"], "a":{"b":{"c":{"d":{"e":7}}}}})),
        ),
        (
            "t",
            "d",
            2,
            "s",
            Some(json!({"hot":2, "tags":["x"], "a":{"b":{"c":{"d":{"e":-3}}}}})),
        ),
        ("t", "d", 3, "s", Some(json!({"hot":3, "tags":[]}))),
        ("t", "d", 4, "s", None),
    ]);
    let mut request = queries::cases(Table::Telemetry)
        .into_iter()
        .find(|case| case.id == id)
        .expect("telemetry path query")
        .req;
    for profile in ["base", "shredded"] {
        let dir = tempfile::tempdir()?;
        let db = Database::initialize(
            Arc::new(Memory::default()),
            config(&dir, profile),
            "db".into(),
        )
        .await?;
        let table = create(&db, Table::Telemetry).await?;
        let receipt = input.submit(&table)?.wait().await?;
        table.await_queryable(receipt.revision()).await?;
        let mut model = model::Model::default();
        model.apply(Table::Telemetry, receipt.original.revision, &input);
        let ctx = oracle::context(
            Table::Telemetry,
            oracle::schema(&table, Table::Telemetry).await?,
            &model.at(receipt.original.revision),
        )?;
        let reference = oracle::expected(&ctx, &request).await?;
        let rows: Vec<Vec<_>> = reference
            .rows
            .iter()
            .map(|r| r.iter().map(Option::as_deref).collect())
            .collect();
        assert_eq!(rows, expected, "{id} reference");
        for published in [false, true] {
            if published {
                checkpoint(&table).await?;
            }
            for visibility in [Visibility::RealTime, Visibility::Indexed] {
                request.visibility = visibility;
                let (actual, error) = oracle::actual(&table, request.clone()).await;
                assert!(
                    error.is_none(),
                    "{profile} {id} {visibility:?} checkpoint={published}: {error:?}"
                );
                assert_eq!(actual, reference);
            }
        }
        db.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn residual_path_array_group_after_checkpoint() -> Result<()> {
    check_residual_path(
        "Q19",
        &[
            &[Some("t"), None, Some("2")],
            &[Some("t"), Some("x"), Some("2")],
        ],
    )
    .await
}

#[tokio::test]
async fn residual_path_nested_sum_after_checkpoint() -> Result<()> {
    check_residual_path("Q20", &[&[Some("7")]]).await
}

fn reading_query(id: &str, expression: &str) -> QueryRequest {
    queries::cases(Table::Readings)
        .into_iter()
        .find(|case| case.id == id && case.req.sql.contains(expression))
        .expect("readings query fixture")
        .req
}

#[tokio::test]
async fn binary_byte_lengths_include_non_utf8() -> Result<()> {
    let ctx = readings()?;
    let actual = oracle::expected(&ctx, &reading_query("F14", "length(")).await?;
    let lengths: Vec<_> = actual.rows.iter().map(|row| row[1].as_deref()).collect();
    assert_eq!(lengths, [Some("0"), Some("1"), Some("2")]);
    Ok(())
}

#[tokio::test]
async fn integer_overflow_requires_no_matching_rows() -> Result<()> {
    let schema = model::fixture(Table::Readings, 0, 0, 0).batch.schema();
    let ctx = oracle::context(Table::Readings, schema, &model::Snapshot::new())?;
    let error = oracle::expected(&ctx, &reading_query("E04", ""))
        .await
        .expect_err("integer overflow on an empty readings table");
    assert!(
        error.to_string().to_lowercase().contains("overflow"),
        "{error}"
    );
    Ok(())
}

#[tokio::test]
async fn sign_query_executes_in_reference_registry() -> Result<()> {
    let ctx = readings()?;
    let actual = oracle::expected(&ctx, &reading_query("F11", "sign")).await?;
    let signs: Vec<f64> = actual
        .rows
        .iter()
        .map(|row| {
            row[1]
                .as_ref()
                .expect("non-null sign")
                .parse()
                .expect("numeric sign")
        })
        .collect();
    assert_eq!(signs, [-1.0, -1.0, 0.0]);
    Ok(())
}

#[test]
fn price_fixtures_preserve_decimal_width_coefficient_and_scale() -> Result<()> {
    for (index, expected) in [
        (54, Variant::Decimal4(VariantDecimal4::try_new(120, 2)?)),
        (55, Variant::Decimal8(VariantDecimal8::try_new(-5, 3)?)),
        (
            56,
            Variant::Decimal16(VariantDecimal16::try_new(123_456_789_012_345_678, 4)?),
        ),
    ] {
        let batch = model::typed(index).batch;
        let input = batch.column_by_name("value").expect("value column");
        let variant = VariantArray::try_new(input.as_ref())?;
        assert_eq!(
            variant.value(0).get_object_field("price"),
            Some(expected.clone())
        );
        assert_eq!(variant.value(1), expected);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn decimal_json_text_after_checkpoint() -> Result<()> {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use arrow_array::Int64Array;

    use super::{checkpoint, config, create};
    use crate::database::Database;
    use crate::write::publication_tests::Memory;

    let dir = tempfile::tempdir()?;
    let db = Database::initialize(
        Arc::new(Memory::default()),
        config(&dir, "base"),
        "db".into(),
    )
    .await?;
    let table = create(&db, Table::DynTypes).await?;
    let mut before = BTreeMap::new();
    for index in 54..=56 {
        let op = model::typed(index);
        let values = op.batch.column_by_name("value").expect("price fixture");
        let ids = op
            .batch
            .column_by_name("id")
            .expect("id fixture")
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("Int64 id");
        let json = parquet_variant_compute::variant_to_json(values)?;
        before.extend(
            ids.values()
                .iter()
                .copied()
                .zip(json.iter().map(|s| s.map(str::to_owned))),
        );
        op.submit(&table)?.wait().await?;
    }
    checkpoint(&table).await?;
    let query =
        QueryRequest::new("SELECT variant_to_json(value) AS price FROM dyn_types ORDER BY id");
    let (actual, error) = oracle::actual(&table, query).await;
    db.close().await?;
    if let Some(error) = error {
        return Err(error.into());
    }
    let values: Vec<_> = actual.rows.iter().map(|row| row[0].as_deref()).collect();
    assert_eq!(
        values,
        before.values().map(Option::as_deref).collect::<Vec<_>>()
    );
    assert_eq!(
        values,
        [
            Some(r#"{"price":1.2}"#),
            Some(r#"{"price":-0.005}"#),
            Some(r#"{"price":12345678901234.5678}"#),
            Some("1.2"),
            Some("-0.005"),
            Some("12345678901234.5678"),
        ]
    );
    Ok(())
}

#[test]
fn expected_errors_exclude_corruption_and_unavailable_storage() {
    use super::stages;
    use crate::api::EngineError;
    use crate::object_store::ObjectError;

    assert!(stages::expected_query_error(
        &EngineError::ComponentFailed {
            component: "query",
            reason: "test".into(),
        }
    ));
    for error in [
        EngineError::Corruption {
            reason: "test".into(),
        },
        EngineError::Object(ObjectError::Corruption("test".into())),
        EngineError::Object(ObjectError::Transient("test".into())),
    ] {
        assert!(!stages::expected_query_error(&error));
    }
}

// Multi-thread runtime is needed to interact with blocking WAL close/open and
// concurrent child process spawns across threads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn database_reopen_succeeds_during_concurrent_process_spawns() -> Result<()> {
    use std::process::Command;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;

    use super::{checkpoint, config, create};
    use crate::api::{OperationState, OperationTracker, QueryableTracker};
    use crate::database::Database;
    use crate::write::recovery_tests::Disk;

    struct StopSpawners(Arc<AtomicBool>);

    impl Drop for StopSpawners {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut cfg = config(&dir, "base");
    // Keep disk-tier cache enabled with one 64 MiB region so simultaneous old/new
    // Database instances stay within macOS's default 256-descriptor soft limit.
    cfg.query.cache.disk_bytes = 64 << 20;
    let mut db = Database::initialize(Disk::new(root), cfg.clone(), "db".into()).await?;
    let mut table = create(&db, Table::DynTypes).await?;
    let id = table.identity().clone();
    let op = model::fixture(Table::DynTypes, 0, 0, 1);
    let receipt = op.submit(&table)?.wait().await?;
    let mut expected_rows = op.batch.num_rows();
    table.await_queryable(receipt.revision()).await?;

    let stop = Arc::new(AtomicBool::new(false));
    let mut workers = Vec::new();
    let _guard = StopSpawners(stop.clone());
    for _ in 0..2 {
        let stop = stop.clone();
        workers.push(thread::spawn(move || {
            while !stop.load(Ordering::Acquire) {
                assert!(Command::new("/usr/bin/true").status().unwrap().success());
            }
        }));
    }

    for round in 0..10 {
        let next = model::fixture(Table::DynTypes, round + 1, round, 1);
        let next_receipt = next.submit(&table)?.wait().await?;
        expected_rows += next.batch.num_rows();
        table.await_queryable(next_receipt.revision()).await?;
        if round == 0 || round == 4 || round == 8 {
            checkpoint(&table).await?;
        }
        // Keep both `db` and `table` bindings alive across close -> open,
        // matching `golden::stages`.
        db.close().await?;
        db = Database::open(Disk::new(root), cfg.clone(), "db".into()).await?;
        table = db.writer(&id)?;
        table.await_queryable(table.progress()?.ingested()).await?;
        let state = table
            .resolve_operation(receipt.operation.clone())
            .await?
            .state;
        assert!(matches!(state, OperationState::Committed(found) if found.result == receipt));
        let (actual, error) =
            oracle::actual(&table, QueryRequest::new("SELECT count(*) FROM dyn_types")).await;
        assert!(error.is_none(), "round={round}: {error:?}");
        assert_eq!(
            actual.rows,
            vec![vec![Some(expected_rows.to_string())]],
            "round={round}"
        );
    }

    drop(_guard);
    for worker in workers {
        worker.join().expect("spawner thread panicked");
    }
    db.close().await?;
    Ok(())
}
