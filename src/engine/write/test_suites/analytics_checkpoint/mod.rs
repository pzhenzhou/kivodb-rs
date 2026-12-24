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

#[path = "../../../../../test/e2e/support/proxy.rs"]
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
#[path = "../analytics_compaction/capacity_tests.rs"]
mod capacity_tests;
#[path = "../analytics_compaction/gc_tests.rs"]
pub(in crate::write) mod gc_tests;
#[path = "../analytics_compaction/graph_tests.rs"]
mod graph_tests;
#[path = "../analytics_measure/measure_tests.rs"]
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
#[path = "../analytics_compaction/compaction_commit.rs"]
mod compaction_commit;
#[path = "../analytics_compaction/compaction_layout.rs"]
mod compaction_layout;
#[path = "../analytics_compaction/compaction_lifecycle.rs"]
mod compaction_lifecycle;
#[path = "../analytics_compaction/compaction_policy.rs"]
mod compaction_policy;
mod recovery;
mod retirement;
mod s3;
use retirement::{retired_manifest, retirement_selection};

mod exact;
mod zonemap;

#[path = "../analytics_compaction/pk_publish.rs"]
mod pk_publish;

#[path = "../analytics_compaction/b10.rs"]
mod b10;

#[path = "../analytics_compaction/pk_files.rs"]
mod pk_files;

#[path = "../analytics_compaction/pk_types.rs"]
mod pk_types;

#[path = "../analytics_compaction/compaction_exact.rs"]
mod compaction_exact;

pub(in crate::write) mod database;

mod s3_database;

mod execution;

pub(in crate::write) mod availability;
