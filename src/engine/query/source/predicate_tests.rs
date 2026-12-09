//! Exact acceptance preserves whole conjuncts and excludes unsafe backend semantics.
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray, StringViewArray,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::filter::batch_filter;
use datafusion::prelude::SessionContext;

use super::filter::ScanFilter;
use super::predicate;

#[tokio::test]
async fn m9_exact_predicates_keep_constant_subtrees_and_view_semantics() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("f", DataType::Float64, true),
        Field::new("s", DataType::Utf8, true),
        Field::new("b", DataType::Boolean, true),
    ]));
    let strings = vec![Some("Abc"), Some("a_c"), Some("a%c"), None];
    let columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![0, 1, 2, 3])),
        Arc::new(Float64Array::from(vec![
            Some(-0.0),
            Some(0.0),
            Some(f64::NAN),
            None,
        ])),
        Arc::new(StringArray::from(strings.clone())),
        Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            Some(false),
        ])),
    ];
    let batch = RecordBatch::try_new(schema.clone(), columns.clone()).unwrap();
    let context = SessionContext::new();
    context.register_batch("t", batch.clone()).unwrap();
    for (text, accepted) in [
        ("id NOT IN (0,NULL)", true),
        ("NOT(b OR id=0)", true),
        ("b OR id=2", true),
        ("s LIKE 'a\\_c'", true),
        ("s ILIKE 'a%'", true),
        ("s IN ('Abc','a_c',NULL)", true),
        ("f=0.0", false),
        ("f IN (0.0,1.0,2.0,3.0,4.0)", false),
        ("id=f", false),
        ("CAST(s AS BIGINT)>0", false),
        ("id/0>0", false),
    ] {
        let frame = context
            .sql(&format!("SELECT * FROM t WHERE {text}"))
            .await
            .unwrap();
        let plan = context
            .state()
            .optimize(&frame.into_unoptimized_plan())
            .unwrap();
        let mut predicate_plan = None;
        plan.apply(|node| {
            if let LogicalPlan::Filter(filter) = node {
                predicate_plan = Some((filter.predicate.clone(), filter.input.schema().clone()));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        let (expression, input) = predicate_plan.unwrap();
        let expression = context
            .state()
            .create_physical_expr(expression, &input)
            .unwrap();
        assert_eq!(
            predicate::exact(&expression, &schema, 4),
            accepted,
            "{text}"
        );
        if !accepted {
            continue;
        }
        let expected = batch_filter(&batch, &expression).unwrap();
        let expected = expected
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .values()
            .to_vec();
        let filter = ScanFilter::new(Some(&expression), &schema, 4, None);
        let mut viewed = columns.clone();
        viewed[2] = Arc::new(StringViewArray::from(strings.clone()));
        for input in [&columns, &viewed] {
            let mask = filter
                .base_mask(
                    BooleanBuffer::new_set(4),
                    |index| Some(input[index].clone()),
                    |_| None,
                )
                .unwrap();
            let actual = mask
                .set_indices()
                .map(|index| index as i64)
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "{text}");
        }
    }
}
