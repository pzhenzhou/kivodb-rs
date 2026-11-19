//! Controlled readers for the analytics writer acceptance tests. No production
//! reader is installed by these fixtures; every read pins a supplied root.
use arrow_array::{Array, FixedSizeBinaryArray, StringArray, UInt8Array, UInt64Array};
use futures_util::future::BoxFuture;

use super::tests::batch;
use super::*;
use crate::format::page::{Entries, FileKey, LeafValue, VerifiedPage};
use crate::object_store::{MetadataObjects, ObjectBytes, ObjectKey, WriteCondition};
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::{StoreRole, encode_marker};

#[path = "../../../test/e2e/support/proxy.rs"]
#[allow(dead_code)]
mod proxy;
#[cfg(test)]
mod startup_format_tests {
    use std::path::PathBuf;

    use super::*;
    use crate::catalog::CatalogError;
    const LOCAL: &str = "ANALYTICS.json";
    const CATALOG: &str = "rust-analytics-1/catalog/FORMAT.json";
    use crate::database::Database;
    use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};
    struct NoDecoder;
    impl RecoverySource for NoDecoder {
        fn load(
            &self,
            _: RecoveryRequest,
        ) -> futures_util::future::BoxFuture<
            '_,
            Result<RecoveryRoots, crate::domain::error::EngineError>,
        > {
            panic!("format rejection must precede the reader")
        }
    }
    #[tokio::test]
    async fn analytics_startup_rejects_missing_old_and_unknown_markers_before_wal_or_reader() {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::write::publication_tests::configured(&dir);
        let objects = Arc::new(crate::write::publication_tests::Memory::default());
        let path = PathBuf::from(&c.wal.dir);
        std::fs::create_dir_all(&path).unwrap();
        for bytes in [
            None,
            Some(br#"{"format":1}"#.to_vec()),
            Some(br#"{"format":"kivodb.analytics-local","version":"9","database":"db"}"#.to_vec()),
        ] {
            if let Some(bytes) = bytes {
                std::fs::write(path.join(LOCAL), bytes).unwrap();
            }
            assert!(matches!(
                Database::open_with_analytics_recovery(
                    crate::RuntimeObjects::new(objects.clone()).unwrap(),
                    c.clone(),
                    "db".into(),
                    Arc::new(NoDecoder)
                )
                .await,
                Err(CatalogError::Unsupported(_))
            ));
            assert!(!path.join("STORE.json").exists());
            assert!(objects.objects.lock().unwrap().is_empty());
        }
        std::fs::write(
            path.join(LOCAL),
            encode_marker(StoreRole::Local, "db").unwrap(),
        )
        .unwrap();
        objects
            .put(
                ObjectKey::new(CATALOG).unwrap(),
                ObjectBytes::new(br#"{"format":1}"#.to_vec(), 4096).unwrap(),
                crate::object_store::WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        assert!(matches!(
            Database::open_with_analytics_recovery(
                crate::RuntimeObjects::new(objects).unwrap(),
                c,
                "db".into(),
                Arc::new(NoDecoder)
            )
            .await,
            Err(CatalogError::Unsupported(_))
        ));
    }
}
#[path = "analytics_checkpoint_capacity_tests.rs"]
mod capacity_tests;
#[path = "analytics_checkpoint_gc_tests.rs"]
mod gc_tests;
#[path = "analytics_checkpoint_graph_tests.rs"]
mod graph_tests;
#[path = "analytics_checkpoint_measure_tests.rs"]
mod measure_tests;

mod reader;
pub(super) use reader::Reader;
use reader::{ChunkedRowsFixture, RepeatedRowSource, WrongStampSource};
mod fixtures;
use fixtures::{
    BadEndSource, FilesFixture, HeldCompactionSource, RecoveryFixture, RowsStreamFixture,
    fixed_compaction, persist_and_replay, s3_setup, s3_setup_configured, s3_store,
    setup_with_layout, setup_with_limits, wait_s3,
};
pub(super) use fixtures::{
    FilesStreamFixture, compaction_flush_values, compaction_potential, fixture_files, setup,
};
mod checkpoint;
mod compaction_commit;
mod compaction_layout;
mod compaction_lifecycle;
mod compaction_policy;
mod recovery;
mod retirement;
mod s3;
use retirement::{retired_manifest, retirement_selection};

mod exact;
mod zonemap;

mod pk_publish;

mod b10;

mod pk_files;

mod pk_types;

mod compaction_exact;

pub(in crate::write) mod database;

mod s3_database;

mod execution;

#[tokio::test]
async fn default_database_checkpoint_restart() {
    use crate::api::{QueryableTracker, Writer};
    use crate::catalog::{CreateOptions, TableSpec};
    use crate::database::Database;
    use crate::write::publication_tests::{Memory, configured};

    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"events","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"
    }))
    .unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    let writer = db.writer(&created.identity).unwrap();
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_queryable(put.revision()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    db.close().await.unwrap();
    store.reads.lock().unwrap().clear();
    store.ranges.lock().unwrap().requests.clear();
    let reopened = Database::open(store.clone(), config, "db".into())
        .await
        .unwrap();
    let data = |key: &ObjectKey| {
        key.as_str()
            .rsplit('/')
            .next()
            .unwrap()
            .starts_with("data-")
    };
    assert!(!store.reads.lock().unwrap().iter().any(data));
    assert!(
        !store
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .any(|r| data(&r.key))
    );
    let reads = store.reads.lock().unwrap().clone();
    let shards: Vec<_> = reads
        .iter()
        .filter(|k| k.as_str().contains("/zonemap-shard"))
        .collect();
    assert_eq!(
        shards.len(),
        shards
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
    );
    let writer = reopened.writer(&created.identity).unwrap();
    assert_eq!(writer.progress().unwrap().checkpoint(), put.revision());
    let next = writer.put(batch(vec![2, 3])).await.unwrap();
    writer.await_queryable(next.revision()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        writer.publish_checkpoint().unwrap().wait().await.unwrap(),
        next.revision()
    );
    reopened.close().await.unwrap();
}
