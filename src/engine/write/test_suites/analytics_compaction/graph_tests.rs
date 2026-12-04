//! Real S3 publication, retained ReadView roots, graph recovery, and release.
use std::time::Duration;

use tokio::time::Instant;

use super::{batch, s3_setup};
use crate::api::{QueryableTracker, ServiceLifecycle, Writer};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::LogIdentity;
use crate::format::page::LeafValue;
use crate::format::page::gc_graph::GraphValue;
use crate::gc::owner;
use crate::gc::snapshot::recovery::Recovery;
use crate::resources::Retained;
use crate::storage::analytics::file_write::FileWriter;
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{BuildError, PageSet};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires isolated real S3 fixture"]
async fn analytics_checkpoint_s3_graph_covers_retained_views_and_recovers_release() {
    let address = std::env::var("KIVODB_E2E_S3_ADDR").unwrap();
    let directory = tempfile::tempdir().unwrap();
    let (config, table, store) = s3_setup(&format!("http://{address}"), &directory).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_queryable(first.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let old = table.read_view().unwrap();
    let old_manifest = old.base_manifest().unwrap().clone();
    let second = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_queryable(second.revision()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    let writer = FileWriter::new(
        store.clone(),
        table.inner.service.resources.clone(),
        config.analytics_write.clone(),
        directory.path().join("gc-graph"),
        LogIdentity {
            table_id: "graph".into(),
            history_epoch: "metadata".into(),
        },
    )
    .unwrap();
    let mut recovery = Recovery::initialize(
        store.clone(),
        writer.clone(),
        "graph".into(),
        AnalyticsFormatLimits::correctness_profile(),
        config.gc.persistence.clone(),
        Retained::new(()),
    )
    .unwrap();
    let current = recovery
        .finish(Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    recovery.join().await.unwrap();
    drop(recovery);
    let graph = owner::start(
        current,
        writer.clone(),
        store.clone(),
        table.inner.service.resources.clone(),
        table.inner.service.protection.clone(),
        table.inner.service.gc_client.clone(),
        config.gc.clone(),
    )
    .await
    .unwrap();
    graph.close().await.unwrap();
    let current = graph.current.lock().unwrap().take().unwrap();
    assert!(current.source().root().is_some());
    assert!(current.graph_job().root().is_none());
    let reader = current
        .reader(writer.clone(), config.gc.persistence.clone())
        .unwrap();
    let mut pages = PageSet::default();
    let rows = loop {
        match current.graph().scan(None, None, &pages, 10000) {
            Ok(rows) => break rows,
            Err(BuildError::NeedPages(references)) => {
                let decoded_bytes = references
                    .iter()
                    .map(|reference| reference.decoded_bytes())
                    .sum();
                for page in reader
                    .load(PageRequest {
                        references,
                        binding: current.graph().binding().clone(),
                        decoded_bytes,
                        deadline: Instant::now() + Duration::from_secs(30),
                        cancellation: ReadCancellation::default(),
                        lease: Retained::new(()),
                    })
                    .await
                    .unwrap()
                {
                    pages.insert(page);
                }
            }
            Err(error) => panic!("graph scan: {error}"),
        }
    };
    assert!(rows.iter().any(|row| matches!(&row.value, LeafValue::GcGraph(record) if record.object==old_manifest && matches!(&record.value,GraphValue::Node(node) if node.roots==1))));
    reader.close().await.unwrap();
    drop((old, graph, current, reader, pages, rows));
    let mut recovery = Recovery::new(
        store.clone(),
        writer.clone(),
        "graph".into(),
        config.gc.persistence.clone(),
        Retained::new(()),
    )
    .unwrap();
    let current = recovery
        .finish(Instant::now() + Duration::from_secs(30))
        .await
        .unwrap();
    recovery.join().await.unwrap();
    drop(recovery);
    let graph = owner::start(
        current,
        writer.clone(),
        store.clone(),
        table.inner.service.resources.clone(),
        table.inner.service.protection.clone(),
        table.inner.service.gc_client.clone(),
        config.gc.clone(),
    )
    .await
    .unwrap();
    graph.close().await.unwrap();
    let current = graph.current.lock().unwrap().take().unwrap();
    assert!(current.graph_job().root().is_none());
    let reader = current
        .reader(writer.clone(), config.gc.persistence.clone())
        .unwrap();
    let key = crate::format::page::gc_graph::GraphRecord {
        object: old_manifest.clone(),
        value: GraphValue::Node(crate::format::page::gc_graph::Node {
            incoming: 0,
            roots: 0,
            coverage: crate::format::page::gc_graph::Coverage::Complete { edges: 0 },
        }),
    }
    .key()
    .unwrap();
    let mut pages = PageSet::default();
    loop {
        match current.graph().lookup(&key, &pages) {
            Ok(value) => {
                assert!(value.is_none(), "last old ReadView released its root");
                break;
            }
            Err(BuildError::NeedPages(references)) => {
                let decoded_bytes = references
                    .iter()
                    .map(|reference| reference.decoded_bytes())
                    .sum();
                for page in reader
                    .load(PageRequest {
                        references,
                        binding: current.graph().binding().clone(),
                        decoded_bytes,
                        deadline: Instant::now() + Duration::from_secs(30),
                        cancellation: ReadCancellation::default(),
                        lease: Retained::new(()),
                    })
                    .await
                    .unwrap()
                {
                    pages.insert(page);
                }
            }
            Err(error) => panic!("graph lookup: {error}"),
        }
    }
    // Graph release is metadata only. This task must not delete the old object.
    use crate::object_store::ReadTarget;
    assert!(
        store
            .read(
                ReadTarget::Pinned(old_manifest.clone()),
                old_manifest.length as usize
            )
            .await
            .is_ok()
    );
    reader.close().await.unwrap();
    drop((graph, current, reader, pages));
    writer.close().await.unwrap();
    table.close().await.unwrap();
}
