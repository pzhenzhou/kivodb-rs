//! Process restart at the confirmed-remote/local-install boundary.
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::future::BoxFuture;
use tokio::time::Instant;

use super::fixtures::{self, FilesFixture, RecoveryFixture};
use super::reader::Reader;
use crate::api::{CheckpointPhase, IndexTracker, ServiceLifecycle, Writer};
use crate::catalog::persistence::Limits;
use crate::checkpoint::compaction::Readers;
use crate::directory::ExactLocation;
use crate::directory::bbtree::local;
use crate::domain::error::EngineError;
use crate::index::base::{DirectorySnapshot, PkRequest};
use crate::object_store::{Object, ObjectBytes, ObjectIdentity};
use crate::resources::Retained;
use crate::storage::analytics::{
    ByteRange, Coverage, ObjectKind, ObjectRef, PackRef, PageRef, SubtreeSummary, zonemap,
};
use crate::write::publication_tests::Memory;
use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};
use crate::write::{WriteTable, publication_tests, tests};
use crate::{authority, lifecycle};

fn page(value: &serde_json::Value) -> Option<Arc<PageRef>> {
    if value.is_null() {
        return None;
    }
    let range = |value: &serde_json::Value| {
        ByteRange::new(
            value["offset"].as_u64().unwrap(),
            value["length"].as_u64().unwrap(),
            u64::MAX,
        )
        .unwrap()
    };
    let pack = &value["pack"];
    let pack = Arc::new(
        PackRef::new(
            serde_json::from_value(pack["object"].clone()).unwrap(),
            range(&pack["footer"]),
            serde_json::from_value(pack["footer_digest"].clone()).unwrap(),
        )
        .unwrap(),
    );
    let summary = &value["summary"];
    let summary = if let Some(count) = summary["Count"].as_u64() {
        SubtreeSummary::Count(count)
    } else {
        let c = &summary["Revisions"];
        SubtreeSummary::Revisions(
            Coverage::new(
                c["first"].as_u64().unwrap(),
                c["last"].as_u64().unwrap(),
                c["revisions"].as_u64().unwrap(),
                c["data"].as_u64().unwrap(),
                c["schema"].as_u64().unwrap(),
            )
            .unwrap(),
        )
    };
    Some(Arc::new(
        PageRef::new(
            pack,
            range(&value["range"]),
            serde_json::from_value(value["sha256"].clone()).unwrap(),
            serde_json::from_value(value["schema"].clone()).unwrap(),
            value["decoded_bytes"].as_u64().unwrap(),
            value["entries"].as_u64().unwrap(),
            summary,
        )
        .unwrap(),
    ))
}

pub(super) struct RemoteRoots<S = Memory>(pub(super) Arc<Reader<S>>);
impl<S: crate::catalog::MetadataObjects + 'static> RecoverySource for RemoteRoots<S> {
    fn load(&self, request: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async move {
            let value: serde_json::Value =
                serde_json::from_slice(request.bytes.as_slice()).unwrap();
            let statistics =
                crate::checkpoint::analytics::metadata::statistics_schema(&request.schema);
            let identity = request.schema.identity().clone();
            let layout = zonemap::Layout::new(
                &identity.table_id,
                &identity.history_id,
                statistics,
                self.0.format.layout().bloom_keys().to_vec(),
            )
            .unwrap();
            let dir = tempfile::tempdir().unwrap();
            let resources = crate::directory::bbtree::ExactResources::new(Default::default())?;
            let (files, _) = zonemap::load(
                self.0.objects.as_ref(),
                zonemap::LoadRequest {
                    pages: self.0.as_ref(),
                    generation: request.generation,
                    schema: *request.schema.fingerprint(),
                    project: &|| resources.projection_writer(dir.path()),
                    index: serde_json::from_value(value["zonemap_index"].clone()).unwrap(),
                    deletions: serde_json::from_value(value["deletions"].clone()).unwrap(),
                    layout,
                    caps: self.0.format.limits().zonemap,
                    budget: request.output_bytes,
                    retention: request.lease.clone(),
                },
                std::time::Duration::from_secs(30),
            )
            .await?;
            let snapshot = Arc::new(DirectorySnapshot {
                identity,
                manifest: Some(Arc::new(
                    ObjectRef::new(
                        request.manifest.key.as_str().into(),
                        request.manifest.version.0.clone(),
                        request.manifest.length,
                        request.manifest.sha256,
                        ObjectKind::Manifest,
                    )
                    .unwrap(),
                )),
                generation: request.generation,
                checkpoint: request.checkpoint,
                operations: page(&value["operations"]),
                revisions: page(&value["revisions"]),
                exact: None,
                files: Some(files),
                format: self.0.format.clone(),
                lease: None,
            });
            RecoveryFixture {
                reader: self.0.clone(),
                snapshot,
            }
            .load(request)
            .await
        })
    }
}

fn request(snapshot: Arc<DirectorySnapshot>) -> PkRequest {
    let keys = snapshot
        .exact
        .as_ref()
        .unwrap()
        .scan_prefix(&[], 1 << 20)
        .map(|entry| entry.unwrap().key)
        .collect();
    PkRequest {
        snapshot,
        keys,
        output_bytes: 1 << 20,
        deadline: Instant::now() + Duration::from_secs(30),
        lease: Retained::new(()),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_pk_crash_child() {
    let Ok(root) = std::env::var("KIVO_COMPACTION_PK_CHILD") else {
        return;
    };
    let root = Path::new(&root);
    let dir = tempfile::tempdir_in(root).unwrap();
    let mut config = publication_tests::configured(&dir);
    config.compaction.enabled = true;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let (_, table, objects, reader) = fixtures::setup(&config).await;
    for values in [vec![1, 2, 3], vec![2, 3]] {
        let put = table.put(tests::batch(values)).await.unwrap();
        table.await_indexed(put.commit_point()).await.unwrap();
        table.request_checkpoint().unwrap().wait().await.unwrap();
        table.publish_checkpoint().unwrap().wait().await.unwrap();
        table.discard_local_checkpoint().await.unwrap();
    }
    let old = table.read_view().unwrap();
    let snapshot = old.directories().unwrap().clone();
    let before = snapshot
        .exact
        .as_ref()
        .unwrap()
        .lookup_batch(&request(snapshot.clone()).keys, 1 << 20)
        .unwrap();
    table
        .bind_analytics_compaction(Readers {
            files: Arc::new(FilesFixture {
                snapshot: snapshot.clone(),
                files: fixtures::fixture_files(&reader, snapshot.clone()).await,
            }),
            rows: reader,
        })
        .await
        .unwrap();
    table.request_compaction().unwrap().wait().await.unwrap();
    table.inner.publication_hooks.arm(CheckpointPhase::Install);
    let _publication = table.publish_checkpoint().unwrap();
    tests::until(|| {
        table
            .inner
            .publication_hooks
            .entered
            .load(Ordering::Acquire)
    })
    .await;
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: table.inner.definition.limits().clone(),
    };
    let head = authority::restore(objects.as_ref(), &table.inner.definition, &limits)
        .await
        .unwrap();
    assert_eq!(head.current.checkpoint, old.checkpoint_csn());
    assert_eq!(head.current.generation, snapshot.generation + 1);
    assert_eq!(
        snapshot
            .exact
            .as_ref()
            .unwrap()
            .lookup_batch(&request(snapshot.clone()).keys, 1 << 20)
            .unwrap(),
        before
    );
    // Export immutable object bodies as binary. JSON contains object identities only.
    let saved = objects.objects.lock().unwrap();
    let mut identities = Vec::new();
    for (index, object) in saved.values().enumerate() {
        std::fs::write(
            root.join(format!("object-{index}")),
            object.bytes.as_slice(),
        )
        .unwrap();
        identities.push(object.identity.clone());
    }
    std::fs::write(
        root.join("objects.json"),
        serde_json::to_vec(&identities).unwrap(),
    )
    .unwrap();
    std::fs::write(
        root.join("config.json"),
        serde_json::to_vec(&config).unwrap(),
    )
    .unwrap();
    // CURRENT already names the complete relocation delta. No local install or
    // coverage-confirmation generation has run. Exit bypasses all destructors.
    std::process::exit(86);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_fixed_c_crash_recovers_relocations_and_confirms_coverage() {
    let root = tempfile::tempdir().unwrap();
    let status = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "write::analytics_checkpoint_tests::compaction_exact::compaction_pk_crash_child",
            "--nocapture",
        ])
        .env("KIVO_COMPACTION_PK_CHILD", root.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(86));
    let identities: Vec<ObjectIdentity> =
        serde_json::from_slice(&std::fs::read(root.path().join("objects.json")).unwrap()).unwrap();
    let child_config: crate::common::config::KivoConfig =
        serde_json::from_slice(&std::fs::read(root.path().join("config.json")).unwrap()).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut config = publication_tests::configured(&dir);
    config.checkpoint.directory = child_config.checkpoint.directory;
    config.compaction.enabled = false;
    let (service, seed, objects, reader) = fixtures::setup(&config).await;
    // Supply the same durable WAL coverage to this index-only restart fixture.
    for values in [vec![1, 2, 3], vec![2, 3]] {
        let put = seed.put(tests::batch(values)).await.unwrap();
        seed.await_indexed(put.commit_point()).await.unwrap();
    }
    let definition = seed.inner.definition.clone();
    seed.close().await.unwrap();
    let local_path = local::directory(
        Path::new(&config.checkpoint.directory),
        definition.identity(),
    );
    assert!(local_path.exists());
    std::fs::remove_dir_all(&local_path).unwrap();
    assert!(!local_path.exists());
    {
        let mut saved = objects.objects.lock().unwrap();
        saved.clear();
        for (index, identity) in identities.into_iter().enumerate() {
            let bytes = std::fs::read(root.path().join(format!("object-{index}"))).unwrap();
            saved.insert(
                identity.key.clone(),
                Object {
                    identity,
                    bytes: ObjectBytes::new(bytes, usize::MAX).unwrap(),
                },
            );
        }
    }
    let limits = Limits {
        catalog: config.catalog.clone(),
        objects: config.objects.clone(),
        schema: definition.limits().clone(),
    };
    let head = authority::restore(objects.as_ref(), &definition, &limits)
        .await
        .unwrap();
    let generation = head.current.generation;
    let checkpoint = head.current.checkpoint;
    let table = WriteTable::prepared(definition, service.clone());
    table.bind_base(&head).unwrap();
    table.bind_remote(objects.clone(), lifecycle::remote_bounds(&limits), head);
    table
        .recover_analytics(&RemoteRoots(reader.clone()), objects.as_ref())
        .await
        .unwrap();
    table
        .bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(objects.clone()).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader,
        )
        .unwrap();
    // Keep background publication from consuming the uncovered generation.
    table.inner.publication_hooks.arm(CheckpointPhase::Upload);
    table.activate().unwrap();
    let uncovered = table.read_view().unwrap().directories().unwrap().clone();
    assert_eq!(uncovered.generation, generation);
    assert!(
        !uncovered
            .files
            .as_ref()
            .unwrap()
            .has_uncovered_files()
            .unwrap()
    );
    let source = table.inner.pk_source.lock().unwrap().clone();
    let data_keys: Vec<_> = uncovered
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap()
        .iter()
        .map(|file| file.data().data().key().to_owned())
        .collect();
    objects.reads.lock().unwrap().clear();
    let found = source
        .lookup_batch(request(uncovered.clone()))
        .await
        .unwrap();
    assert_eq!(found.len(), 3);
    let wanted = uncovered
        .exact
        .as_ref()
        .unwrap()
        .lookup_batch(&request(uncovered.clone()).keys, 1 << 20)
        .unwrap();
    for ((_, found), wanted) in found.iter().zip(&wanted) {
        let found = found.as_ref().unwrap();
        assert_eq!(
            Some(ExactLocation {
                stamp: found.stamp,
                file: found.file_key.clone(),
                ordinal: found.ordinal
            }),
            *wanted
        );
    }
    let data_reads = objects
        .reads
        .lock()
        .unwrap()
        .iter()
        .filter(|key| data_keys.iter().any(|data| data == key.as_str()))
        .count();
    let uncovered_files = uncovered.files.as_ref().unwrap();
    let uncovered_count = uncovered_files
        .directory
        .test_shards()
        .iter()
        .map(|stored| {
            (0..stored.shard.len())
                .filter(|row| {
                    !stored
                        .shard
                        .entry(&uncovered_files.layout, *row, usize::MAX)
                        .unwrap()
                        .pk_covered
                })
                .count()
        })
        .sum::<usize>();
    assert_eq!(uncovered_count, 0);
    assert_eq!(data_reads, uncovered_count);
    table.inner.publication_hooks.release.notify_one();
    table.request_maintenance().unwrap();
    let confirmation = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if table.read_view().unwrap().directories().unwrap().generation >= generation
                && table.checkpoint_sample().phase == CheckpointPhase::Idle
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await;
    assert!(
        confirmation.is_ok(),
        "checkpoint={:?} maintenance={:?}",
        table.checkpoint_sample(),
        table.maintenance_sample()
    );
    let view = table.read_view().unwrap();
    let covered = view.directories().unwrap();
    assert_eq!(view.checkpoint_csn(), checkpoint);
    assert_eq!(covered.generation, generation);
    assert!(
        !covered
            .files
            .as_ref()
            .unwrap()
            .has_uncovered_files()
            .unwrap()
    );
    objects.reads.lock().unwrap().clear();
    let found = source.lookup_batch(request(covered.clone())).await.unwrap();
    assert_eq!(found.len(), 3);
    assert!(
        !objects
            .reads
            .lock()
            .unwrap()
            .iter()
            .any(|key| data_keys.iter().any(|data| data == key.as_str()))
    );
    assert!(
        !uncovered
            .files
            .as_ref()
            .unwrap()
            .has_uncovered_files()
            .unwrap()
    );
    println!(
        "COMPACTION_PK fixed_c={checkpoint} uncovered_generation={generation} covered_generation={} uncovered_data_reads={data_reads} covered_data_reads=0",
        covered.generation
    );
    table.close().await.unwrap();
    service.retire_exact(table.identity()).await.unwrap();
    service.wal.close().await.unwrap();
}
