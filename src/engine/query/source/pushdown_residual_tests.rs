//! Adapter capability decisions cannot remove an unenforced SQL conjunct.
use std::sync::Arc;

use arrow_array::{RecordBatch, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::source::DataSource;
use datafusion::execution::TaskContext;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{Column, LikeExpr};
use datafusion::physical_plan::filter::batch_filter;
use futures_util::TryStreamExt;

use super::{adapter, binary, definition, literal};
use crate::query::source::{Pushdown, conform};

#[tokio::test]
async fn m9_adapter_no_runs_exact_residual_before_dropping_filter_inputs() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("v", DataType::Utf8, true),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(UInt64Array::from(vec![0, 1, 2, 3])),
            Arc::new(StringArray::from(vec![
                Some("Abc"),
                Some("abc"),
                Some("xyz"),
                None,
            ])),
        ],
    )
    .unwrap();
    let numeric = binary(
        Arc::new(Column::new("id", 0)),
        Operator::Gt,
        literal(ScalarValue::UInt64(Some(0))),
    );
    let text: Arc<dyn PhysicalExpr> = Arc::new(LikeExpr::new(
        false,
        true,
        Arc::new(Column::new("v", 1)),
        literal(ScalarValue::Utf8(Some("A%".into()))),
    ));
    let predicate = binary(numeric.clone(), Operator::And, text.clone());
    let table = definition("Utf8");
    let stored = RecordBatch::try_new(
        conform::file_schema(&table, &schema),
        batch.columns().to_vec(),
    )
    .unwrap();
    let memory: Arc<dyn DataSource> = Arc::new(
        MemorySourceConfig::try_new(&[vec![stored.clone()]], stored.schema(), None).unwrap(),
    );
    let vortex: Arc<dyn DataSource> = Arc::new(adapter(stored, &[0, 1, 2, 3]).await);
    for (source, expected_residuals) in [(memory, 2), (vortex, 1)] {
        let applied = Pushdown::new(Some(&predicate), &table, &schema, None)
            .with_exact(vec![numeric.clone(), text.clone()], schema.clone())
            .apply(source, &ConfigOptions::new())
            .unwrap();
        let residual = applied.residual_for(&schema).unwrap().unwrap();
        assert_eq!(
            datafusion::physical_expr::utils::split_conjunction(&residual).len(),
            expected_residuals
        );
        let batches = applied
            .source
            .open(0, Arc::new(TaskContext::default()))
            .unwrap()
            .try_collect::<Vec<_>>()
            .await
            .unwrap();
        let mut ids = Vec::new();
        for b in batches {
            let public = RecordBatch::try_new(schema.clone(), b.columns().to_vec()).unwrap();
            // The unsafe variant omits this residual and admits nonmatching rows.
            assert!(public.num_rows() > 1);
            let result = batch_filter(&public, &residual)
                .unwrap()
                .project(&[0])
                .unwrap();
            ids.extend_from_slice(
                result
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .unwrap()
                    .values(),
            );
        }
        assert_eq!(ids, vec![1]);
    }
}
