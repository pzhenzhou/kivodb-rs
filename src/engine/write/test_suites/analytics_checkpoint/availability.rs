//! Startup acceptance through the default database entry points.
use super::*;
use crate::api::{IndexTracker, Writer};
use crate::authority::{Current, current_key};
use crate::catalog::{CatalogError, CreateOptions, TableSpec};
use crate::database::Database;
use crate::object_store::{Object, ObjectIdentity};
use crate::write::publication_tests::{Memory, configured};

pub(in crate::write) async fn create<S: DataObjects + 'static>(
    db: &Database<S>,
    name: &str,
) -> WriteTable {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk"
    }))
    .unwrap();
    let created = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: format!("create-{name}"),
                if_not_exists: false,
            },
        )
        .await
        .unwrap();
    db.writer(&created.identity).unwrap()
}

#[tokio::test]
async fn default_database_checkpoint_restart() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let id = writer.identity().clone();
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    db.close().await.unwrap();
    store.reads.lock().unwrap().clear();
    store.ranges.lock().unwrap().requests.clear();
    let started = std::time::Instant::now();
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
    assert!(!shards.is_empty());
    eprintln!(
        "default open elapsed_us={} GET={} Range={} shard_GET={} business_GET=0 business_Range=0",
        started.elapsed().as_micros(),
        reads.len(),
        store.ranges.lock().unwrap().requests.len(),
        shards.len()
    );
    assert_eq!(
        shards.len(),
        shards
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
    );
    let writer = reopened.writer(&id).unwrap();
    assert_eq!(
        writer.watermarks().unwrap().checkpointed(),
        put.commit_point()
    );
    let next = writer.put(batch(vec![2, 3])).await.unwrap();
    writer.await_indexed(next.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        writer.publish_checkpoint().unwrap().wait().await.unwrap(),
        next.commit_point()
    );
    reopened.close().await.unwrap();
}
fn current(store: &Memory, key: &ObjectKey) -> Current {
    let objects = store.objects.lock().unwrap();
    serde_json::from_slice(objects[key].bytes.as_slice()).unwrap()
}

fn bytes(data: Vec<u8>) -> ObjectBytes {
    ObjectBytes::new(data, usize::MAX).unwrap()
}

async fn replace(store: &Memory, old: &Object, data: Vec<u8>) -> ObjectIdentity {
    store
        .put(
            old.identity.key.clone(),
            bytes(data),
            WriteCondition::IfVersion(old.identity.version.clone()),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn default_open_rejects_corrupt_pins_missing_coverage_and_capacity() {
    use crate::common::config::ArtifactCaps;
    use crate::directory::Generation;
    use crate::directory::bbtree::persist;

    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    let id = writer.identity().clone();
    db.close().await.unwrap();
    drop((db, writer));
    let key = current_key(&id).unwrap();
    let head = current(&store, &key);
    let original = store.objects.lock().unwrap().clone();
    let manifest = &original[&head.manifest.key];
    let wire: serde_json::Value = serde_json::from_slice(manifest.bytes.as_slice()).unwrap();
    for fault in [
        "digest",
        "version",
        "directory",
        "coverage",
        "budget",
        "retained",
        "workspace",
    ] {
        let mut limits = config.clone();
        let mut expected = head.manifest.clone();
        match fault {
            "digest" => {
                let mut corrupt = manifest.bytes.as_slice().to_vec();
                corrupt[0] ^= 1;
                store
                    .objects
                    .lock()
                    .unwrap()
                    .get_mut(&head.manifest.key)
                    .unwrap()
                    .bytes = bytes(corrupt);
            }
            "version" => {
                store
                    .objects
                    .lock()
                    .unwrap()
                    .get_mut(&head.manifest.key)
                    .unwrap()
                    .identity
                    .version
                    .0
                    .push('x');
            }
            "directory" => {
                let pack = wire["operations"]["pack"]["object"]["key"]
                    .as_str()
                    .unwrap();
                store
                    .objects
                    .lock()
                    .unwrap()
                    .remove(&ObjectKey::new(pack).unwrap())
                    .unwrap();
            }
            "coverage" => {
                let mut altered = wire.clone();
                let delta = &mut altered["pk"]["deltas"][0];
                let object = &original[&ObjectKey::new(delta["key"].as_str().unwrap()).unwrap()];
                let data = persist::delta(
                    &id,
                    Generation(head.generation - 1),
                    Generation(head.generation),
                    head.checkpoint,
                    &[],
                    ArtifactCaps {
                        encoded: 1 << 20,
                        decoded: 1 << 20,
                    },
                )
                .unwrap();
                let empty = replace(&store, object, data).await;
                delta["sha256"] = serde_json::json!(empty.sha256);
                delta["length"] = serde_json::json!(empty.length);
                delta["version"] = serde_json::json!(empty.version);
                expected = replace(&store, manifest, serde_json::to_vec(&altered).unwrap()).await;
                let mut altered_head = head.clone();
                altered_head.manifest = expected.clone();
                replace(
                    &store,
                    &original[&key],
                    serde_json::to_vec(&altered_head).unwrap(),
                )
                .await;
            }
            "budget" => limits.checkpoint.max_manifest_bytes = 1,
            "retained" => limits.write.index_retained_bytes = 4096,
            "workspace" => {
                limits.write.index_retained_bytes = 1 << 20;
                limits.write.index_handoff_bytes = (1 << 20) + (64 << 10);
            }
            _ => unreachable!(),
        }
        limits.validate().unwrap();
        let error = Database::open(store.clone(), limits, "db".into())
            .await
            .err()
            .unwrap();
        match fault {
            "budget" | "retained" | "workspace" => assert!(
                matches!(error, CatalogError::ResourceExhausted),
                "{error:?}"
            ),
            "coverage" => assert!(
                matches!(&error, CatalogError::Corruption(reason) if reason.contains("missing exact PK coverage")),
                "{error:?}"
            ),
            _ => assert!(
                matches!(error, CatalogError::Corruption(_)),
                "{fault}: {error:?}"
            ),
        }
        let chosen = current(&store, &key);
        assert_eq!(
            (chosen.manifest, chosen.checkpoint, chosen.generation),
            (expected, head.checkpoint, head.generation)
        );
        *store.objects.lock().unwrap() = original.clone();
    }
    let reopened = Database::open(store, config, "db".into()).await.unwrap();
    assert_eq!(
        reopened
            .writer(&id)
            .unwrap()
            .watermarks()
            .unwrap()
            .checkpointed(),
        put.commit_point()
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn default_compaction_rejects_truncated_data_and_keeps_head() {
    use crate::domain::error::EngineError;
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    for ids in [vec![1, 2, 3], vec![2, 3]] {
        let put = writer.put(batch(ids)).await.unwrap();
        writer.await_indexed(put.commit_point()).await.unwrap();
        writer.request_checkpoint().unwrap().wait().await.unwrap();
        writer.publish_checkpoint().unwrap().wait().await.unwrap();
        writer.discard_local_checkpoint().await.unwrap();
    }
    let id = writer.identity().clone();
    let key = current_key(&id).unwrap();
    let before = current(&store, &key);
    let mut saved = Vec::new();
    {
        let mut objects = store.objects.lock().unwrap();
        for object in objects
            .values_mut()
            .filter(|object| object.identity.key.as_str().contains("/data-"))
        {
            saved.push(object.clone());
            object.bytes = bytes(object.bytes.as_slice()[..object.bytes.len() - 1].to_vec());
        }
    }
    assert!(!saved.is_empty());
    writer.set_compaction_enabled(true).unwrap();
    let result = writer.request_compaction().unwrap().wait().await;
    assert!(
        matches!(
            result,
            Err(EngineError::Corruption { .. }
                | EngineError::Object(crate::object_store::ObjectError::Corruption(_)))
        ),
        "{result:?}"
    );
    assert_eq!(current(&store, &key), before);
    writer.set_compaction_enabled(false).unwrap();
    for object in saved {
        store
            .objects
            .lock()
            .unwrap()
            .insert(object.identity.key.clone(), object);
    }
    db.close().await.unwrap();
    let reopened = Database::open(store, config, "db".into()).await.unwrap();
    assert_eq!(
        reopened
            .writer(&id)
            .unwrap()
            .watermarks()
            .unwrap()
            .checkpointed()
            .csn,
        before.checkpoint
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn default_open_replays_a_decided_delete_and_preserves_its_result() {
    use crate::api::{OperationState, OperationTracker, QueryRequest, Reader, RecordCursor};
    use crate::domain::key::KeyCodec;
    use crate::wal::{
        AppendGroup, CommitBody, CommitRecord, Mutation, MutationKind, OperationResult,
        OperationStatus,
    };
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    let id = writer.identity().clone();
    let definition = writer.read_view().unwrap().schema().clone();
    let rows = batch(vec![2]).records;
    let key = KeyCodec::new(definition.limits())
        .bind(&definition, &rows)
        .unwrap()
        .primary_at(0)
        .unwrap();
    let csn = put.commit_point().csn + 1;
    let result = OperationResult {
        status: OperationStatus::Succeeded,
        affected_rows: 1,
        csn,
        observed_checkpoint: put.commit_point().csn,
    };
    // Exercise recovery of a legacy Delete without a separate effect digest.
    writer
        .inner
        .service
        .wal
        .submit(AppendGroup {
            identity: id.clone(),
            records: vec![CommitRecord {
                csn,
                schema_version: definition.schema_version(),
                body: CommitBody::Data {
                    operation_id: "delete-2".into(),
                    effect_digest: None,
                    request_digest: [2; 32],
                    result: result.clone(),
                    mutations: vec![Mutation {
                        primary_key: key.as_bytes().to_vec(),
                        kind: MutationKind::Delete,
                        payload_row: None,
                    }],
                    payload: None,
                },
            }],
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    db.close().await.unwrap();
    for checkpoint in [true, false] {
        let db = Database::open(store.clone(), config.clone(), "db".into())
            .await
            .unwrap();
        let writer = db.writer(&id).unwrap();
        let token = writer.watermarks().unwrap().committed();
        writer.await_indexed(token).await.unwrap();
        for (sql, expected) in [
            ("SELECT id FROM events", vec![1]),
            ("SELECT id FROM events WHERE id=2", vec![]),
        ] {
            let mut cursor = writer.query(QueryRequest::new(sql)).await.unwrap();
            let mut rows = Vec::new();
            while let Some(batch) = cursor.next().await.unwrap() {
                rows.extend_from_slice(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<arrow_array::Int64Array>()
                        .unwrap()
                        .values(),
                );
            }
            assert_eq!(rows, expected);
        }
        assert!(
            matches!(writer.resolve_operation(crate::common::identity::OperationId::new("delete-2".into()).unwrap()).await.unwrap().state, OperationState::Committed(r) if r.result.original == result)
        );
        if checkpoint {
            writer.request_checkpoint().unwrap().wait().await.unwrap();
            writer.publish_checkpoint().unwrap().wait().await.unwrap();
        }
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn compaction_splits_heads_and_preserves_all_live_keys() {
    use crate::api::{Reader, RecordCursor};

    // 1,800 rows fit a single physical split but exceed one merge head.
    // 2,048 rows also exercise a Vortex split boundary.
    for total in [1800, 2048] {
        let dir = tempfile::tempdir().unwrap();
        let mut config = configured(&dir);
        // Exercise streaming a large live set for a small dead fraction.
        config.compaction.reference_ranges = 4096;
        config.compaction.deleted_percent = 1;
        config.write.maintenance_bytes += config.compaction.memory_bytes;
        let store = Arc::new(Memory::default());
        let db = Database::initialize(store, config, "db".into())
            .await
            .unwrap();
        let writer = create(&db, "events").await;
        for ids in [
            (0..total).collect::<Vec<i64>>(),
            (total - 32..total).collect(),
        ] {
            for chunk in ids.chunks(1024) {
                let put = writer.put(batch(chunk.to_vec())).await.unwrap();
                writer.await_indexed(put.commit_point()).await.unwrap();
            }
            writer.request_checkpoint().unwrap().wait().await.unwrap();
            writer.publish_checkpoint().unwrap().wait().await.unwrap();
            writer.discard_local_checkpoint().await.unwrap();
        }
        writer.set_compaction_enabled(true).unwrap();
        let ready = writer.request_compaction().unwrap().wait().await.unwrap();
        assert_eq!(ready.compaction.as_ref().unwrap().removed_dead_rows, 32);
        writer.publish_checkpoint().unwrap().wait().await.unwrap();
        let mut cursor = writer
            .query(crate::query::QueryRequest::new(
                "SELECT id FROM events ORDER BY id",
            ))
            .await
            .unwrap();
        let mut ids = Vec::<i64>::new();
        while let Some(batch) = cursor.next().await.unwrap() {
            ids.extend_from_slice(
                batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::Int64Array>()
                    .unwrap()
                    .values(),
            );
        }
        drop(cursor);
        assert_eq!(ids, (0..total).collect::<Vec<_>>());
        db.close().await.unwrap();
    }
}

#[tokio::test]
async fn cold_open_with_64_mib_handoff() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.write.index_retained_bytes = 64 << 20;
    config.write.index_handoff_bytes = (64 << 20) + (64 << 10);
    config.validate().unwrap();
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    db.close().await.unwrap();
    let id = writer.identity().clone();
    drop((writer, db));
    store.reads.lock().unwrap().clear();
    let reopened = Database::open(store.clone(), config, "db".into())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .writer(&id)
            .unwrap()
            .watermarks()
            .unwrap()
            .checkpointed(),
        put.commit_point()
    );
    assert_eq!(
        store
            .reads
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.as_str().contains("/zonemap-shard"))
            .count(),
        1
    );
    reopened.close().await.unwrap();
}

#[tokio::test]
async fn exact_batch_reads_shared_selection_page_once() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config, "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    for ids in [(0..64).collect::<Vec<_>>(), vec![63]] {
        let put = writer.put(batch(ids)).await.unwrap();
        writer.await_indexed(put.commit_point()).await.unwrap();
        writer.request_checkpoint().unwrap().wait().await.unwrap();
        writer.publish_checkpoint().unwrap().wait().await.unwrap();
        writer.discard_local_checkpoint().await.unwrap();
    }
    // Start with a cold selection page even when publication warmed ReadCache.
    crate::query::cache_tests::clear(&writer.inner.service.queries).await;
    store.reads.lock().unwrap().clear();
    let put = writer.put(batch((0..32).collect())).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    let reads = store
        .reads
        .lock()
        .unwrap()
        .iter()
        .filter(|k| k.as_str().contains("/selection-"))
        .count();
    assert_eq!(reads, 1);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_spans_file_segments_and_keeps_one_revision_atomic() {
    for (batch_rows, total_rows) in [(8, 1024), (16, 16)] {
        let dir = tempfile::tempdir().unwrap();
        let fixture = configured(&dir);
        let mut config = crate::common::config::KivoConfig::default();
        config.wal.dir = fixture.wal.dir;
        config.checkpoint.directory = fixture.checkpoint.directory;
        config.s3.bucket = fixture.s3.bucket;
        if batch_rows == total_rows {
            config.checkpoint.rows_per_file = 2;
            // One revision crosses several file segments with the default max_rows.
        } else {
            // Keep the 8 MiB multi-batch payload spanning > max_files (4) byte-split segments.
            config.checkpoint.memory_bytes = 4 << 20;
        }
        let store = Arc::new(Memory::default());
        let db = Database::initialize(store.clone(), config.clone(), "db".into())
            .await
            .unwrap();
        let w = create(&db, "events").await;
        for start in (0..total_rows as i64).step_by(batch_rows) {
            let mut input = batch((start..start + batch_rows as i64).collect());
            if batch_rows == 8 {
                input.records = arrow_array::RecordBatch::try_new(
                    input.records.schema(),
                    vec![
                        input.records.column(0).clone(),
                        Arc::new(StringArray::from(vec!["x".repeat(8192); batch_rows])),
                    ],
                )
                .unwrap();
            }
            let r = w.put(input).await.unwrap();
            w.await_indexed(r.commit_point()).await.unwrap();
        }
        let ready = w.request_checkpoint().unwrap().wait().await.unwrap();
        assert!(ready.utilization.artifact_count > config.checkpoint.max_files);
        assert_eq!(w.watermarks().unwrap().checkpointed().csn, 0);
        w.publish_checkpoint().unwrap().wait().await.unwrap();
        let id = w.identity().clone();
        db.close().await.unwrap();
        let reopened = Database::open(store, config, "db".into()).await.unwrap();
        let writer = reopened.writer(&id).unwrap();
        assert_eq!(writer.watermarks().unwrap().checkpointed(), ready.target);
        assert_eq!(
            read_ids_after_open(&writer).await,
            (0..total_rows as i64).collect::<Vec<_>>()
        );
        writer.put(batch(vec![1024])).await.unwrap();
        reopened.close().await.unwrap();
    }
}

async fn read_ids_after_open(writer: &WriteTable) -> Vec<i64> {
    use crate::api::{QueryRequest, Reader, RecordCursor};
    let mut cursor = writer
        .query(QueryRequest::new("SELECT id FROM events ORDER BY id"))
        .await
        .unwrap();
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next().await.unwrap() {
        ids.extend_from_slice(
            batch
                .column(0)
                .as_any()
                .downcast_ref::<arrow_array::Int64Array>()
                .unwrap()
                .values(),
        );
    }
    ids
}

#[tokio::test]
async fn replay_uses_recovery_budget_for_already_admitted_input() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.dynamic.max_input_bytes = 4096;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let w = create(&db, "events").await;
    let id = w.identity().clone();
    let expected = (0..64).collect::<Vec<_>>();
    let r = w.put(batch(expected.clone())).await.unwrap();
    w.await_indexed(r.commit_point()).await.unwrap();
    db.close().await.unwrap();
    let db = Database::open(store, config, "db".into()).await.unwrap();
    assert_eq!(
        read_ids_after_open(&db.writer(&id).unwrap()).await,
        expected
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn finished_cursor_releases_registration_before_drop() {
    use crate::api::{QueryRequest, Reader, RecordCursor};
    let dir = tempfile::tempdir().unwrap();
    let db = Database::initialize(Arc::new(Memory::default()), configured(&dir), "db".into())
        .await
        .unwrap();
    let w = create(&db, "events").await;
    let mut cursor = w
        .query(QueryRequest::new("SELECT id FROM events"))
        .await
        .unwrap();
    while cursor.next().await.unwrap().is_some() {}
    tokio::time::timeout(std::time::Duration::from_secs(3), db.close())
        .await
        .unwrap()
        .unwrap();
    assert!(cursor.next().await.unwrap().is_none());
}

#[tokio::test]
async fn accepted_arrow_slices_release_external_owners() {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use arrow_buffer::{Buffer, OffsetBuffer};
    struct Owner(Vec<u8>);
    impl AsRef<[u8]> for Owner {
        fn as_ref(&self) -> &[u8] {
            &self.0
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let mut c = configured(&dir);
    c.write.accepted_bytes = 4 << 20;
    let db = Database::initialize(Arc::new(Memory::default()), c, "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    for owner_bytes in [8, 16 << 20] {
        let cpu = writer.inner.service.cpu.clone();
        let barrier = cpu
            .clone()
            .acquire_many_owned(cpu.available_permits() as u32)
            .await
            .unwrap();
        let mut owners = Vec::new();
        let mut tickets = Vec::new();
        for i in 0..4 {
            let owner = Arc::new(Owner(vec![b'x'; owner_bytes]));
            struct Wrapped(Arc<Owner>);
            impl AsRef<[u8]> for Wrapped {
                fn as_ref(&self) -> &[u8] {
                    self.0.as_ref().as_ref()
                }
            }
            let weak = Arc::downgrade(&owner);
            let bytes = bytes::Bytes::from_owner(Wrapped(owner)).slice(..8);
            let value = Arc::new(StringArray::new(
                OffsetBuffer::new(vec![0_i32, 8].into()),
                Buffer::from(bytes),
                None,
            )) as ArrayRef;
            let records = RecordBatch::try_from_iter([
                ("id", Arc::new(Int64Array::from(vec![i])) as ArrayRef),
                ("value", value),
            ])
            .unwrap();
            tickets.push(
                writer
                    .try_submit_put(crate::api::Put {
                        records,
                        timeout: None,
                    })
                    .unwrap(),
            );
            owners.push(weak);
        }
        let live: usize = owners
            .iter()
            .filter_map(|o| o.upgrade())
            .map(|o| o.0.len())
            .sum();
        let charge = writer.inner.service.resources.used("accepted bytes");
        println!(
            "SCENARIO owner accepted={} visible_bytes=32 retained_owner_bytes={live} accepted_byte_charge={charge} configured_accepted_bytes={}",
            tickets.len(),
            4 << 20
        );
        assert_eq!(live, 0);
        drop(barrier);
        for waiter in tickets {
            waiter.wait().await.unwrap();
        }
        println!(
            "SCENARIO owner after_commit live_owners={}",
            owners.iter().filter(|o| o.upgrade().is_some()).count()
        );
    }
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "compare local Put and checkpoint cost on identical workloads"]
async fn checkpoint_write_cost_profile() {
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let db = Database::initialize(Arc::new(Memory::default()), config, "profile".into())
        .await
        .unwrap();
    let w = create(&db, "events").await;
    let mut latencies = Vec::new();
    let mut build = Vec::new();
    let mut publish = Vec::new();
    let mut artifact_bytes = 0;
    let mut artifact_count = 0;
    let wall = std::time::Instant::now();
    for round in 0..8 {
        for request in 0..16 {
            let start = (round * 16 + request) * 8;
            let mut put = batch((start..start + 8).collect());
            put.records = arrow_array::RecordBatch::try_new(
                put.records.schema(),
                vec![
                    put.records.column(0).clone(),
                    Arc::new(StringArray::from(vec!["x".repeat(8192); 8])),
                ],
            )
            .unwrap();
            let now = std::time::Instant::now();
            let receipt = w.put(put).await.unwrap();
            latencies.push(now.elapsed().as_micros());
            w.await_indexed(receipt.commit_point()).await.unwrap();
        }
        let now = std::time::Instant::now();
        let ready = w.request_checkpoint().unwrap().wait().await.unwrap();
        build.push(now.elapsed().as_micros());
        artifact_bytes = artifact_bytes.max(ready.utilization.artifact_bytes);
        artifact_count = artifact_count.max(ready.utilization.artifact_count);
        let now = std::time::Instant::now();
        w.publish_checkpoint().unwrap().wait().await.unwrap();
        publish.push(now.elapsed().as_micros());
        w.discard_local_checkpoint().await.unwrap();
    }
    let total = wall.elapsed().as_micros();
    latencies.sort_unstable();
    build.sort_unstable();
    publish.sort_unstable();
    eprintln!(
        "PROFILE total_us={total} put_p50_us={} put_p95_us={} build_p50_us={} publish_p50_us={} max_data_bytes={artifact_bytes} max_files={artifact_count}",
        latencies[64], latencies[121], build[4], publish[4]
    );
    db.close().await.unwrap();
}

#[tokio::test]
async fn failed_checkpoint_capacity_keeps_reads_writes_and_retry_available() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = configured(&dir);
    config.checkpoint.temp_bytes = 256;
    config.checkpoint.max_object_bytes = 256;
    config.checkpoint.max_result_bytes = 256;
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let put = writer.put(batch((0..64).collect())).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    for _ in 0..2 {
        let err = writer
            .request_checkpoint()
            .unwrap()
            .wait()
            .await
            .unwrap_err();
        assert!(
            matches!(
                err,
                crate::api::EngineError::ResourceExhausted {
                    resource: "checkpoint sort temporary capacity"
                }
            ),
            "{err:?}"
        );
        assert_eq!(writer.watermarks().unwrap().checkpointed().csn, 0);
        assert_eq!(read_ids_after_open(&writer).await.len(), 64);
    }
    writer.put(batch(vec![65])).await.unwrap();
    let id = writer.identity().clone();
    db.close().await.unwrap();
    let db = Database::open(store, configured(&dir), "db".into())
        .await
        .unwrap();
    let writer = db.writer(&id).unwrap();
    let target = writer.watermarks().unwrap().committed();
    writer.await_indexed(target.clone()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        writer.publish_checkpoint().unwrap().wait().await.unwrap(),
        target
    );
    assert_eq!(read_ids_after_open(&writer).await.len(), 65);
    db.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn accepted_delete_finishes_through_close_and_resolves_after_replay() {
    use std::sync::atomic::Ordering;

    use crate::api::{Delete, OperationState, OperationTracker};
    let dir = tempfile::tempdir().unwrap();
    let config = configured(&dir);
    let store = Arc::new(Memory::default());
    let db = Database::initialize(store.clone(), config.clone(), "db".into())
        .await
        .unwrap();
    let writer = create(&db, "events").await;
    let put = writer.put(batch(vec![1, 2])).await.unwrap();
    writer.await_indexed(put.commit_point()).await.unwrap();
    writer.request_checkpoint().unwrap().wait().await.unwrap();
    writer.publish_checkpoint().unwrap().wait().await.unwrap();
    let id = writer.identity().clone();
    let keys = batch(vec![1, 1, 3]).records.project(&[0]).unwrap();
    writer
        .inner
        .hooks
        .pause_ingest
        .store(true, Ordering::Release);
    let waiter = writer
        .try_submit_delete(Delete {
            keys,
            timeout: None,
        })
        .unwrap();
    let operation = waiter.operation_id().clone();
    crate::write::tests::until(|| writer.inner.hooks.ingest_entered.load(Ordering::Acquire)).await;
    drop(waiter);
    let close = db.close();
    tokio::pin!(close);
    assert!(futures_util::poll!(close.as_mut()).is_pending());
    writer.inner.hooks.release();
    close.await.unwrap();
    let db = Database::open(store, config, "db".into()).await.unwrap();
    let writer = db.writer(&id).unwrap();
    assert_eq!(read_ids_after_open(&writer).await, [2]);
    assert!(
        matches!(writer.resolve_operation(operation).await.unwrap().state,
        OperationState::Committed(found) if found.result.original.affected_rows == 1)
    );
    db.close().await.unwrap();
}
