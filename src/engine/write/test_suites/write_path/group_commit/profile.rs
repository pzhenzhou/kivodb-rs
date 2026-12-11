//! One small Put followed by a large disjoint Update; local scheduling control.
use std::time::Instant;

use super::*;

#[tokio::test]
#[ignore = "local release group-collection latency control"]
async fn small_put_large_update() {
    if cfg!(debug_assertions) {
        panic!("run this profile with --release");
    }
    let directory = tempfile::tempdir().unwrap();
    let mut config = configured(&directory);
    config.dynamic.max_input_bytes = 8 << 20;
    config.dynamic.max_output_bytes = 8 << 20;
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let identity = events(&db).await;
    let writer = db.writer(&identity).unwrap();
    let ids: Vec<_> = (0..1000).collect();
    let ranks = vec![1; ids.len()];
    let value = "x".repeat(1024);
    let values = vec![Some(value.as_str()); ids.len()];
    writer
        .put(Put::new(cols(&ids, Some(&ranks), Some(&values))))
        .await
        .unwrap();
    let before = writer.write_totals();
    writer.inner.hooks.group.hold();
    let prefix = writer
        .try_submit_put(Put::new(cols(&[2000], Some(&[1]), Some(&[Some("small")]))))
        .unwrap();
    writer.inner.hooks.group.ready(1).await;
    let update = writer
        .try_submit_update(Update::new(cols(&ids, Some(&ranks), None)))
        .unwrap();
    writer.inner.hooks.group.ready(2).await;
    let started = Instant::now();
    writer.inner.hooks.group.release();
    prefix.wait().await.unwrap();
    let prefix_us = started.elapsed().as_micros();
    assert_eq!(update.wait().await.unwrap().original.affected_rows, 1000);
    let total_us = started.elapsed().as_micros();
    let after = writer.write_totals();
    eprintln!(
        "GROUP_BURST {}",
        serde_json::json!({"prefix_us":prefix_us,"total_us":total_us,"sync_calls":after.wal_sync_calls-before.wal_sync_calls,"mutation_us":after.mutation_prepare_us-before.mutation_prepare_us})
    );
    db.close().await.unwrap();
}
