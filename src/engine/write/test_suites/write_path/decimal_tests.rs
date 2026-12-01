use std::sync::Arc;

use arrow_array::{ArrayRef, Decimal128Array, Int64Array, RecordBatch, StructArray};
use datafusion::common::ScalarValue;
use serde_json::json;

use super::{cells, checkpoint, encoded_json, put, run};
use crate::api::{Put, QueryableTracker, Writer};
use crate::domain::error::EngineError;
use crate::write::analytics_checkpoint_tests::database::Database;
use crate::write::{maintenance_tests, publication_tests, query_tests};

#[tokio::test]
async fn dynamic_decimal_strict_and_tolerant_extraction() {
    let dir = tempfile::tempdir().unwrap();
    let db = query_tests::database(&dir).await;
    let table = maintenance_tests::create(&db, "prices").await;
    let values = encoded_json(&[
        Some(json!({"n": "1.20"})),
        Some(json!({"n": "bad"})),
        None,
        Some(json!({})),
        Some(json!({"n": null})),
        Some(json!({"n": "1000"})),
        Some(json!({"n": 1250.5})),
    ]);
    let revision = put(&table, (0..7).collect(), values).await;
    table.await_queryable(revision).await.unwrap();
    for persisted in [false, true] {
        if persisted {
            checkpoint(&table).await;
        }
        let rows = run(
            &table,
            "SELECT try_variant_get(value,'$.n','DECIMAL(5,2)') FROM prices ORDER BY id",
        )
        .await
        .unwrap();
        let expected = [Some(120), None, None, None, None, None, None]
            .map(|v| ScalarValue::Decimal128(v, 5, 2));
        assert_eq!(cells(&rows, 0), expected);
        for id in [1, 5, 6] {
            let err = run(
                &table,
                &format!(
                    "SELECT variant_get(value,'$.n','DECIMAL(5,2)') FROM prices WHERE id={id}"
                ),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, EngineError::InvalidInput { .. }), "{err:?}");
        }
        let rows = run(
            &table,
            "SELECT variant_get(value,'$.n','DECIMAL(5,2)') FROM prices \
             WHERE id IN (0,2,3,4) ORDER BY id",
        )
        .await
        .unwrap();
        assert_eq!(
            cells(&rows, 0),
            [Some(120), None, None, None].map(|v| ScalarValue::Decimal128(v, 5, 2))
        );
    }
    db.close().await.unwrap();
}

#[tokio::test]
async fn dynamic_decimal_typed_put_checkpoint_round_trip() {
    for shredded in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        if shredded {
            config.analytics_write.shred_max_fields = 6;
            config.analytics_write.shred_min_percent = 1;
        }
        let db = Database::initialize(
            Arc::new(publication_tests::Memory::default()),
            config,
            "db".into(),
        )
        .await
        .unwrap();
        let table = maintenance_tests::create(&db, "prices").await;
        let decimals: ArrayRef = Arc::new(
            Decimal128Array::from(vec![Some(120), Some(-999_999_999_999), None])
                .with_precision_and_scale(12, 2)
                .unwrap(),
        );
        let nested = StructArray::from(vec![(
            Arc::new(arrow_schema::Field::new(
                "price",
                decimals.data_type().clone(),
                true,
            )),
            decimals.clone(),
        )]);
        for (first, values) in [(1, decimals), (4, Arc::new(nested) as ArrayRef)] {
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(first..first + 3));
            let records = RecordBatch::try_from_iter([("id", ids), ("value", values)]).unwrap();
            let receipt = table
                .put(Put {
                    records,
                    timeout: None,
                })
                .await
                .unwrap();
            assert_eq!(receipt.original.affected_rows, 3);
            table.await_queryable(receipt.revision()).await.unwrap();
        }
        let before = table.progress().unwrap().ingested();
        let invalid: ArrayRef = Arc::new(
            Decimal128Array::from(vec![10, 100])
                .with_precision_and_scale(2, 0)
                .unwrap(),
        );
        let records = RecordBatch::try_from_iter([
            ("id", Arc::new(Int64Array::from(vec![7, 8])) as ArrayRef),
            ("value", invalid),
        ])
        .unwrap();
        assert!(matches!(
            table
                .put(Put {
                    records,
                    timeout: None
                })
                .await,
            Err(EngineError::InvalidInput { .. })
        ));
        assert_eq!(table.progress().unwrap().ingested(), before);
        for persisted in [false, true] {
            if persisted {
                checkpoint(&table).await;
            }
            for (path, filter) in [("$", "id<=3"), ("$.price", "id>=4")] {
                let sql = format!(
                    "SELECT variant_get(value,'{path}','DECIMAL(12,2)') FROM prices \
                     WHERE {filter} ORDER BY id"
                );
                let rows = run(&table, &sql).await.unwrap();
                assert_eq!(
                    cells(&rows, 0),
                    [Some(120), Some(-999_999_999_999), None]
                        .map(|v| ScalarValue::Decimal128(v, 12, 2))
                );
            }
        }
        db.close().await.unwrap();
    }
}
