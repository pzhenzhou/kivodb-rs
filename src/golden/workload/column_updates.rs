//! Exact reads and checkpoint placement on a fragmented clustered table.
use std::sync::Arc;
use std::time::Duration;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};

use super::super::model::{Kind, Model, Op};
use super::super::{Result, Table, checkpoint, config, create, oracle};
use crate::api::{IndexTracker, QueryRequest, Visibility};
use crate::database::Database;
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

const TABLE: Table = Table::Telemetry;
const ROWS: i64 = 12288;

fn operation(kind: Kind, ids: &[i64], site: Option<&str>, value: Option<&str>) -> Op {
    let text = |s: &str| Arc::new(StringArray::from(vec![s; ids.len()])) as ArrayRef;
    let mut fields = vec![
        ("tenant", text("t")),
        ("device", text("device")),
        ("ts", Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef),
    ];
    if let Some(site) = site {
        fields.push(("site", text(site)));
    }
    if let Some(value) = value {
        fields.push(("value", text(value)));
    }
    Op {
        kind,
        batch: RecordBatch::try_from_iter(fields).unwrap(),
    }
}

async fn apply(t: &WriteTable, model: &mut Model, op: Op) -> Result<()> {
    let result = op.submit(t)?.wait().await?;
    assert_eq!(
        model.apply(TABLE, result.original.csn, &op),
        result.original.affected_rows
    );
    t.await_indexed(result.commit_point()).await?;
    Ok(())
}

async fn verify(t: &WriteTable, model: &Model) -> Result<()> {
    let rev = t.watermarks()?.committed().csn;
    let ctx = oracle::context(TABLE, oracle::schema(t, TABLE).await?, &model.at(rev))?;
    let mut req = QueryRequest::new(
        "SELECT ts,site,value FROM telemetry WHERE ts % 1024 = 0 OR site = 'changed' ORDER BY ts",
    );
    let expected = oracle::expected(&ctx, &req).await?;
    for visibility in [Visibility::RealTime, Visibility::Indexed] {
        req.visibility = visibility;
        let (actual, error) = oracle::actual(t, req.clone()).await;
        assert!(error.is_none(), "{error:?}");
        assert!(actual == expected, "{}", actual.diff(&expected));
    }
    Ok(())
}

fn layout(t: &WriteTable) -> (usize, usize, usize) {
    let view = t.read_view().unwrap();
    let field = |name: &str| {
        view.schema()
            .fields()
            .iter()
            .find(|f| f.name == name)
            .unwrap()
            .id
    };
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    (
        files.iter().filter(|f| f.data().row_count() > 8192).count(),
        files
            .iter()
            .filter(|f| f.patches().has_blocks(field("site")))
            .count(),
        files
            .iter()
            .filter(|f| f.patches().has_blocks(field("value")))
            .count(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn multi_split_column_updates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut c = config(&dir, "shredded");
    c.dynamic.max_input_bytes = 64 << 20;
    c.dynamic.max_output_bytes = 64 << 20;
    c.checkpoint.rows_per_file = ROWS as usize;
    c.checkpoint.max_files = 4;
    c.checkpoint.memory_bytes = 128 << 20;
    c.checkpoint.temp_bytes = 256 << 20;
    c.write.maintenance_bytes = 1 << 30;
    c.compaction.target_rows = 32768;
    c.compaction.interval = Duration::from_millis(50);
    c.compaction.enabled = true;
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into()).await?;
    let t = create(&db, TABLE).await?;
    t.set_compaction_enabled(false)?;
    let mut model = Model::default();
    let wide = "x".repeat(160);
    for i in 0..6 {
        let ids = (i * ROWS..(i + 1) * ROWS).collect::<Vec<_>>();
        for part in ids.chunks(2048) {
            apply(
                &t,
                &mut model,
                operation(Kind::Put, part, Some(&wide), Some("old")),
            )
            .await?;
        }
        checkpoint(&t).await?;
    }
    assert_eq!(layout(&t).0, 6);
    let keys = (0..6)
        .flat_map(|i| [i * ROWS, i * ROWS + ROWS - 1])
        .collect::<Vec<_>>();
    apply(
        &t,
        &mut model,
        operation(Kind::Update, &keys, Some("changed"), None),
    )
    .await?;
    checkpoint(&t).await?;
    assert_eq!(layout(&t), (6, 6, 0));
    apply(
        &t,
        &mut model,
        operation(Kind::Update, &keys, None, Some("sparse")),
    )
    .await?;
    checkpoint(&t).await?;
    assert_eq!(layout(&t), (6, 6, 6));
    let dense = (0..2048).chain([ROWS - 1]).collect::<Vec<_>>();
    apply(
        &t,
        &mut model,
        operation(Kind::Update, &dense, None, Some("dense")),
    )
    .await?;
    verify(&t, &model).await?;
    checkpoint(&t).await?;
    assert_eq!(layout(&t).2, 5);
    verify(&t, &model).await?;
    t.set_compaction_enabled(true)?;
    tokio::time::timeout(Duration::from_secs(90), async {
        while layout(&t).1 == 6 {
            let sample = t.maintenance_sample();
            assert!(
                sample.compaction.failure.is_none(),
                "{:?}",
                sample.compaction.failure
            );
            tokio::task::yield_now().await;
        }
    })
    .await?;
    verify(&t, &model).await?;
    drop(t);
    db.close().await?;
    Ok(())
}
