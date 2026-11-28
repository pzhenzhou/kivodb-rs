use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray,
};
use arrow_schema::{DataType, Field};
use datafusion::dataframe::DataFrame;
use datafusion::datasource::MemTable;
use datafusion::prelude::{SessionConfig, SessionContext};

fn session() -> SessionContext {
    let loc = StructArray::new(
        vec![
            Field::new("lat", DataType::Float64, true),
            Field::new("zone", DataType::Utf8, true),
        ]
        .into(),
        vec![
            Arc::new(Float64Array::from(vec![
                Some(9.),
                Some(2.),
                Some(2.),
                Some(2.),
                None,
            ])),
            Arc::new(StringArray::from(vec![
                Some("hidden"),
                None,
                Some("z"),
                Some(""),
                None,
            ])),
        ],
        Some(vec![false, true, true, true, true].into()),
    );
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from(vec![0, 1, 2, 3, 4])) as ArrayRef,
        ),
        ("loc", Arc::new(loc)),
        (
            "score",
            Arc::new(Float64Array::from(vec![0.0, -0.0, 0.0, -0.0, 0.0])),
        ),
    ])
    .unwrap();
    // Interleave partial aggregate states and keep equal keys in different batches.
    let partitions = vec![
        vec![batch.slice(0, 1), batch.slice(2, 1), batch.slice(4, 1)],
        vec![batch.slice(1, 1), batch.slice(3, 1)],
    ];
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(2));
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(batch.schema(), partitions).unwrap()),
    )
    .unwrap();
    ctx
}

async fn run(ctx: &SessionContext, sql: &str) -> RecordBatch {
    let (state, plan) = ctx.sql(sql).await.unwrap().into_parts();
    let schema = Arc::new(plan.schema().as_arrow().clone());
    let frame = DataFrame::new(state, super::plan(plan).unwrap());
    arrow_select::concat::concat_batches(&schema, &frame.collect().await.unwrap()).unwrap()
}

fn ids(batch: &RecordBatch) -> Vec<i64> {
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .values()
        .to_vec()
}

#[tokio::test]
async fn extrema_merge_partial_groups_and_skip_only_null_parents() {
    let ctx = session();
    let batch = run(&ctx, "SELECT min(loc), max(loc), min(loc) FILTER (WHERE id=0), max(loc) FILTER (WHERE id<4) FROM t").await;
    let structs = |i: usize| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
    };
    let zones = |i: usize| {
        structs(i)
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
    };
    assert_eq!(batch.schema().field(0).name(), "min(t.loc)");
    assert_eq!(zones(0).iter().collect::<Vec<_>>(), [Some("")]);
    assert!(structs(1).is_valid(0) && structs(1).column(0).is_null(0) && zones(1).is_null(0));
    assert!(structs(2).is_null(0));
    assert!(structs(3).is_valid(0) && structs(3).column(0).is_valid(0) && zones(3).is_null(0));

    let batch = run(&ctx, "SELECT min(loc) AS lo FROM t WHERE id<0").await;
    assert!(batch.column(0).is_null(0));
}

#[tokio::test]
async fn struct_top_k_preserves_direction_null_position_and_ties() {
    let ctx = session();
    for (order, expected) in [
        ("ASC NULLS FIRST", [4, 1, 3]),
        ("DESC NULLS FIRST", [4, 1, 2]),
        ("ASC NULLS LAST", [2, 1, 4]),
        ("DESC NULLS LAST", [3, 1, 4]),
    ] {
        let sql = format!("SELECT id FROM t ORDER BY loc {order},id LIMIT 3 OFFSET 1");
        assert_eq!(ids(&run(&ctx, &sql).await), expected);
    }
    assert_eq!(
        ids(&run(&ctx, "SELECT id FROM t ORDER BY score,id LIMIT 3").await),
        [1, 3, 0]
    );
}

#[tokio::test]
async fn moving_struct_extremum_retracts_the_outgoing_value() {
    let batch = run(&session(),"SELECT id,min(loc) OVER (ORDER BY id ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS lo FROM t ORDER BY id").await;
    let loc = batch
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let zones = loc
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .unwrap();
    assert!(loc.is_null(0) && loc.is_valid(1));
    assert_eq!(
        zones.iter().collect::<Vec<_>>(),
        [None, None, Some("z"), Some(""), Some("")]
    );
}

#[tokio::test]
async fn top_k_keeps_candidates_across_single_row_batches() {
    let zones = StringArray::from_iter((0..12).map(|i| (i % 2 == 1).then_some("z")));
    let loc = StructArray::new(
        vec![
            Field::new("lat", DataType::Float64, false),
            Field::new("zone", DataType::Utf8, true),
        ]
        .into(),
        vec![
            Arc::new(Float64Array::from(vec![2.25; 12])),
            Arc::new(zones),
        ],
        None,
    );
    let batch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..12)) as ArrayRef,
        ),
        ("loc", Arc::new(loc)),
        (
            "score",
            Arc::new(Float64Array::from_iter_values(
                (0..12).map(|i| if i % 3 == 0 { 0.0 } else { -0.0 }),
            )),
        ),
    ])
    .unwrap();
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let batches = (0..12).map(|i| batch.slice(i, 1)).collect();
    ctx.register_table(
        "t",
        Arc::new(MemTable::try_new(batch.schema(), vec![batches]).unwrap()),
    )
    .unwrap();
    let sorted =
        |col| format!("SELECT id FROM t ORDER BY {col} ASC NULLS LAST,id LIMIT 7 OFFSET 1");
    assert_eq!(
        ids(&run(&ctx, &sorted("loc")).await),
        [3, 5, 7, 9, 11, 0, 2]
    );
    assert_eq!(
        ids(&run(&ctx, &sorted("score")).await),
        [2, 4, 5, 7, 8, 10, 11]
    );
}

#[tokio::test]
async fn null_structs_with_different_hidden_values_tie_on_the_id() {
    let loc = StructArray::new(
        vec![Field::new("lat", DataType::Float64, false)].into(),
        vec![Arc::new(Float64Array::from(vec![9.0, 1.0, 5.0]))],
        Some(vec![false, false, true].into()),
    );
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![0, 1, 2])) as ArrayRef),
        ("loc", Arc::new(loc)),
    ])
    .unwrap();
    let ctx = SessionContext::new();
    ctx.register_batch("t", batch).unwrap();
    for order in ["ASC", "DESC"] {
        let sql = format!("SELECT id FROM t ORDER BY loc {order} NULLS FIRST,id LIMIT 2");
        assert_eq!(ids(&run(&ctx, &sql).await), [0, 1]);
    }
}
