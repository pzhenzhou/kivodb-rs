use super::super::publication_tests;
use super::super::publication_tests::Memory;
use super::*;
use crate::api::{EngineError, ServiceLifecycle};
use crate::catalog::PhysicalLayoutSpec;
use crate::checkpoint::compaction::Readers;
use crate::common::config::AnalyticsFormatLimits;
use crate::object_store::{ObjectIdentity, ObjectVersion};
use crate::storage::analytics::{DirectoryKind, FileState, ObjectRef, SelectionMode};

pub(super) async fn retired_manifest(
    table: &WriteTable,
    reader: &Reader<Memory>,
) -> Vec<ObjectIdentity> {
    let view = table.read_view().unwrap();
    let object = reader
        .object(view.directories().unwrap().manifest.as_ref().unwrap())
        .await
        .unwrap();
    let value: serde_json::Value = serde_json::from_slice(object.bytes.as_slice()).unwrap();
    serde_json::from_value(value["retired"].clone())
        .expect("manifest must contain retirement candidates")
}

pub(super) fn retirement_identity(reference: &ObjectRef) -> ObjectIdentity {
    ObjectIdentity {
        key: ObjectKey::new(reference.key()).unwrap(),
        version: ObjectVersion(reference.version().into()),
        length: reference.length(),
        sha256: *reference.digest(),
    }
}

pub(super) async fn retirement_selection(
    reader: &Reader<Memory>,
    file: &FileState,
) -> Vec<ObjectIdentity> {
    if let SelectionMode::Flat(object) = file.deleted().mode() {
        return vec![retirement_identity(object)];
    }
    let SelectionMode::Paged(root) = file.deleted().mode() else {
        return Vec::new();
    };
    let mut objects = Vec::new();
    for number in 0..file.data().row_count().div_ceil(65536) {
        if let Some(LeafValue::Selection { page, .. }) = reader
            .lookup(
                DirectoryKind::Selection,
                Some(root.clone()),
                &number.to_be_bytes(),
            )
            .await
            .unwrap()
        {
            objects.push(retirement_identity(&page));
        }
    }
    objects
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retired_objects_follow_flush_and_compaction() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, _memory, reader) = setup_with_layout(
        &config,
        AnalyticsFormatLimits::correctness_profile(),
        PhysicalLayoutSpec {
            cluster_by: None,
            bloom_keys: vec![1],
        },
    )
    .await;
    compaction_flush_values(&table, vec![1, 2, 3, 4]).await;
    assert!(retired_manifest(&table, &reader).await.is_empty());
    compaction_flush_values(&table, vec![2]).await;
    assert!(retired_manifest(&table, &reader).await.is_empty());
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    let mut expected = Vec::new();
    for file in &files {
        expected.extend(retirement_selection(&reader, file).await);
    }
    assert_eq!(expected.len(), 1);
    compaction_flush_values(&table, vec![3]).await;
    assert_eq!(retired_manifest(&table, &reader).await, expected);
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot).await;
    let original = files
        .iter()
        .find(|file| file.data().row_count() == 4)
        .unwrap();
    expected = retirement_selection(&reader, original).await;
    compaction_flush_values(&table, vec![1, 4]).await;
    assert_eq!(
        retired_manifest(&table, &reader).await,
        expected,
        "All must retire the old paged selection"
    );
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let before = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot,
                files: before.clone(),
            }),
            rows: reader.clone(),
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let snapshot = table.read_view().unwrap().directories().unwrap().clone();
    let after = fixture_files(&reader, snapshot).await;
    expected.clear();
    for file in &before {
        if after
            .iter()
            .any(|remaining| remaining.data() == file.data())
        {
            continue;
        }
        for reference in [
            file.data().data(),
            file.data().integrity(),
            file.data().metadata(),
        ] {
            expected.push(retirement_identity(reference));
        }
        let object = reader.object(file.data().metadata()).await.unwrap();
        let refs: Vec<(Option<u64>, serde_json::Value)> =
            serde_json::from_slice(object.bytes.as_slice()).unwrap();
        assert!(
            refs.iter()
                .any(|(_, reference)| reference["kind"] == "Bloom")
        );
        for (_, mut reference) in refs {
            reference.as_object_mut().unwrap().remove("kind");
            expected.push(serde_json::from_value(reference).unwrap());
        }
        expected.extend(retirement_selection(&reader, file).await);
    }
    assert!(!expected.is_empty());
    let mut actual = retired_manifest(&table, &reader).await;
    expected.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    actual.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
    assert_eq!(actual, expected, "all input attachments, no shared packs");
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retired_manifest_limit_keeps_head() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.checkpoint.max_manifest_bytes = 10_000;
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_service, table, memory, reader) = setup(&config).await;
    for values in [
        vec![1, 2],
        vec![10, 11],
        vec![20, 21],
        vec![30, 31],
        vec![40, 41],
    ] {
        compaction_flush_values(&table, values).await;
    }
    let before = table.read_view().unwrap();
    let snapshot = before.directories().unwrap().clone();
    let files = fixture_files(&reader, snapshot.clone()).await;
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    memory.attempts.lock().unwrap().clear();
    let failure = table.publish_checkpoint().unwrap().wait().await;
    assert!(
        matches!(
            failure,
            Err(EngineError::CheckpointCapacity {
                resource: "analytics manifest",
                ..
            })
        ),
        "{failure:?}"
    );
    assert!(
        memory.attempts.lock().unwrap().is_empty(),
        "oversized manifest must not send CURRENT CAS"
    );
    let after = table.read_view().unwrap();
    assert_eq!(after.directories().unwrap().generation, snapshot.generation);
    assert_eq!(after.directories().unwrap().manifest, snapshot.manifest);
    assert_eq!(after.directories().unwrap().files, snapshot.files);
    assert_eq!(after.queryable(), before.queryable());
    assert_eq!(after.checkpoint(), before.checkpoint());
    // Definite pre-CAS rejection releases the owner and leaves flush usable.
    compaction_flush_values(&table, vec![100]).await;
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_retirement_metadata_failure_prevents_cas() {
    for corrupt_bytes in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = publication_tests::configured(&dir);
        config.compaction.enabled = true;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let (_service, table, memory, reader) = setup(&config).await;
        compaction_flush_values(&table, vec![1, 2]).await;
        compaction_flush_values(&table, vec![10, 11]).await;
        compaction_flush_values(&table, vec![20, 21]).await;
        let snapshot = table.read_view().unwrap().directories().unwrap().clone();
        let files = fixture_files(&reader, snapshot.clone()).await;
        let metadata = ObjectKey::new(files[0].data().metadata().key()).unwrap();
        table
            .bind_analytics_compaction(Readers {
                files: Arc::new(FilesFixture {
                    snapshot: snapshot.clone(),
                    files,
                }),
                rows: reader,
            })
            .await
            .unwrap();
        table.request_compaction().unwrap().wait().await.unwrap();
        let original = {
            let mut objects = memory.objects.lock().unwrap();
            let original = objects.remove(&metadata).unwrap();
            if corrupt_bytes {
                let mut corrupt = original.clone();
                corrupt.bytes =
                    ObjectBytes::new(vec![0; original.bytes.as_slice().len()], usize::MAX).unwrap();
                objects.insert(metadata.clone(), corrupt);
            }
            original
        };
        memory.attempts.lock().unwrap().clear();
        let result = table.publish_checkpoint().unwrap().wait().await;
        assert!(
            result.is_err(),
            "missing or corrupt attachments cannot produce partial candidates"
        );
        assert!(memory.attempts.lock().unwrap().is_empty());
        assert_eq!(
            table.read_view().unwrap().directories().unwrap().manifest,
            snapshot.manifest
        );
        memory.objects.lock().unwrap().insert(metadata, original);
        compaction_flush_values(&table, vec![100]).await;
        table.close().await.unwrap();
    }
}
