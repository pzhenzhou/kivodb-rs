use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use vortex::io::runtime::tokio::TokioRuntime;

use super::super::{analytics_tests, input, publication_tests};
use super::*;
use crate::api::{IndexTracker, OperationState, OperationTracker, ServiceLifecycle, Writer};
use crate::common::config::{AnalyticsFormatLimits, ArtifactCaps, StorageLimits};
use crate::common::identity::OperationId;
use crate::domain::error::EngineError;
use crate::index::base::UnavailableOperationSource;
use crate::object_store::ReadTarget;
use crate::storage::VortexCodec;
use crate::storage::analytics::{
    IpcBounds, OBJECT_STRING_CAP, ObjectKind, PageShape, SubtreeSummary, result_schema,
};
use crate::wal::{CommitBody, CommitPoint, Mutation, MutationKind};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_unavailable_result_reader_cannot_authorize_reclamation() {
    let dir = tempfile::tempdir().unwrap();
    let c = publication_tests::configured(&dir);
    let (_service, table, _) = analytics_tests::fixture(&c).await;
    let memory = publication_tests::bind_authority(&table, &c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    assert!(matches!(
        table.bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(memory.clone()).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader,
            Arc::new(UnavailableOperationSource),
        ),
        Err(EngineError::Unsupported { .. })
    ));
    let put = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(put.commit_point()).await.unwrap();
    assert!(matches!(
        table.request_checkpoint().unwrap().wait().await,
        Err(EngineError::Unsupported { .. })
    ));
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert!(matches!(
        table.resolve_operation(put.operation).await.unwrap().state,
        OperationState::Committed(_)
    ));
    table.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_splits_result_segments_at_history_caps() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let mut limits = AnalyticsFormatLimits::correctness_profile();
    // The single-record bound remains legal. A 128-record batch must split.
    let single = IpcBounds::for_schema(
        &result_schema(),
        PageShape {
            rows: 1,
            file_keys: 0,
            key_bytes: 0,
            object_bytes: OBJECT_STRING_CAP as u64,
            selection_items: 0,
        },
    )
    .unwrap();
    limits.result_segment = ArtifactCaps {
        encoded: single.encoded,
        decoded: single.decoded,
    };
    let (_service, table, memory, _reader) = setup_with_limits(&c, limits.clone()).await;
    let mut results = Vec::new();
    for i in 0..129 {
        results.push(table.put(batch(vec![i % 3])).await.unwrap());
    }
    table
        .await_indexed(results.last().unwrap().commit_point())
        .await
        .unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let segments = memory
        .objects
        .lock()
        .unwrap()
        .iter()
        .filter(|(key, _)| key.as_str().contains("/results-"))
        .map(|(_, value)| value.identity.length)
        .collect::<Vec<_>>();
    assert!(segments.len() > 2, "{segments:?}");
    assert!(segments.iter().all(|n| *n <= limits.result_segment.encoded));
    let checkpoint = table.read_view().unwrap().checkpoint_csn();
    drop(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .runs
            .trim_results(checkpoint),
    );
    for original in results {
        let resolved = table
            .resolve_operation(original.operation.clone())
            .await
            .unwrap();
        assert!(matches!(resolved.state, OperationState::Committed(r) if r.result == original));
    }
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_reclamation_requires_install_and_consumer_floor() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let (_service, table, memory, reader) = setup(&c).await;
    let consumer = table
        .retain_wal(CommitPoint {
            history: table.identity().clone(),
            csn: 0,
        })
        .unwrap();
    let first = table.put(batch(vec![1, 1, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    let old = table.read_view().unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert_eq!(table.read_view().unwrap().checkpoint_csn(), 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    table.discard_local_checkpoint().await.unwrap();
    table.request_maintenance().unwrap();
    wait_s3(|| table.maintenance_sample().retained_view_bytes > 0).await;
    assert_eq!(table.maintenance_sample().reclaimed_through, 0);
    assert_eq!(old.tail().records().count(), 1);
    let publications = memory.attempts.lock().unwrap().len();
    consumer.advance(first.commit_point()).unwrap();
    wait_s3(|| table.maintenance_sample().reclaimed_through == first.original.csn).await;
    assert_eq!(memory.attempts.lock().unwrap().len(), publications);
    let resolved = table
        .resolve_operation(first.operation.clone())
        .await
        .unwrap();
    let OperationState::Committed(result) = resolved.state else {
        panic!("lost original result")
    };
    assert_eq!(result.result, first);
    assert!(reader.reads.lock().unwrap().contains(&ObjectKind::Results));
    assert!(table.maintenance_sample().retained_view_bytes > 0);
    drop(old);
    wait_s3(|| table.maintenance_sample().retained_view_bytes == 0).await;
    drop(consumer);
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_incremental_rebase_results_and_file_reuse() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![3, 1, 3, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    let old = table.read_view().unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![2, 4])).await.unwrap();
    table.await_indexed(survivor.commit_point()).await.unwrap();
    let published = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(published, first.commit_point());
    let view = table.read_view().unwrap();
    assert_eq!(view.indexed_csn(), survivor.original.csn);
    assert_eq!(view.roots().overlays().len(), 1);
    assert_eq!(old.checkpoint_csn(), 0);
    let base = view.directories().unwrap().clone();
    let old_key = view
        .roots()
        .overlays()
        .map(|(key, _)| key)
        .next()
        .unwrap()
        .clone();
    let first_file = base
        .files
        .as_ref()
        .unwrap()
        .file(&old_key)
        .unwrap()
        .unwrap();
    let payload = match &old.tail().record(first.original.csn).unwrap().record.body {
        CommitBody::Data {
            payload: Some(p), ..
        } => p.clone(),
        _ => panic!("missing original payload"),
    };
    let logical =
        arrow_select::take::take_record_batch(&payload, &UInt64Array::from(vec![1, 3, 2])).unwrap();
    let expected = crate::checkpoint::analytics::data::physical(
        old.schema(),
        &logical,
        UInt64Array::from(vec![first.original.csn; 3]),
        UInt64Array::from(vec![1, 3, 2]),
    )
    .unwrap();
    let object = memory
        .read(
            ReadTarget::Latest(ObjectKey::new(first_file.data().data().key()).unwrap()),
            usize::MAX,
        )
        .await
        .unwrap();
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let actual = codec
        .restore(object.bytes.as_slice().to_vec(), expected.schema(), 3)
        .await
        .unwrap();
    assert_eq!(actual, expected);

    table.discard_local_checkpoint().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let next = table.read_view().unwrap();
    assert_eq!(next.checkpoint_csn(), survivor.original.csn);
    assert!(next.roots().has_no_winners());
    assert_ne!(base.files, next.directories().unwrap().files);
    table.discard_local_checkpoint().await.unwrap();
    let third = table.put(batch(vec![1, 1])).await.unwrap();
    table.await_indexed(third.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let last = table.read_view().unwrap();
    let cumulative = last
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .file(&old_key)
        .unwrap()
        .unwrap();
    assert_eq!(cumulative.data(), first_file.data());
    assert_eq!(cumulative.deleted().cardinality(), 2);

    assert_eq!(
        memory
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.as_str().contains("/data-"))
            .count(),
        3
    );
    assert!(!reader.reads.lock().unwrap().contains(&ObjectKind::Data));
    {
        let mut p = table.inner.publication.lock().unwrap();
        drop(p.runs.trim_results(last.checkpoint_csn()));
    }
    let resolved = table
        .resolve_operation(first.operation.clone())
        .await
        .unwrap();
    let OperationState::Committed(result) = resolved.state else {
        panic!("missing original result")
    };
    assert_eq!(result.result, first);
    drop((old, view, next, last));
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_unknown_keeps_original_prepared_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(10);
    let (_service, table, memory, _reader) = setup(&c).await;
    let first = table.put(batch(vec![1, 2])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![2, 3])).await.unwrap();
    table.await_indexed(survivor.commit_point()).await.unwrap();
    memory.mode.store(1, Ordering::Release);
    let waiter = table.publish_checkpoint().unwrap();
    let id = waiter.publication_id.clone();
    assert!(matches!(
        waiter.wait().await,
        Err(EngineError::PublicationUnknown { .. })
    ));
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    assert!(matches!(
        table.try_submit_put(batch(vec![4])),
        Err(EngineError::PublicationUnknown { .. })
    ));
    let before = memory.attempts.lock().unwrap().clone();
    memory.mode.store(0, Ordering::Release);
    table.resume_publication(&id).unwrap().wait().await.unwrap();
    assert_eq!(
        table.watermarks().unwrap().checkpointed(),
        first.commit_point()
    );
    assert_eq!(
        table.watermarks().unwrap().indexed(),
        survivor.commit_point()
    );
    let after = memory.attempts.lock().unwrap().clone();
    assert!(after.iter().all(|(bytes,condition)| bytes.as_slice()==before[0].0.as_slice() && matches!((condition,&before[0].1),(WriteCondition::IfVersion(a),WriteCondition::IfVersion(b)) if a==b)));
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_rebase_reader_failure_restores_owned_pause() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.retry_round_timeout = Duration::from_secs(10);
    let (_service, table, memory, reader) = setup(&c).await;
    let first = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(first.commit_point()).await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    let survivor = table.put(batch(vec![1])).await.unwrap();
    table.await_indexed(survivor.commit_point()).await.unwrap();
    // Inject at the PK consumer boundary. Covered exact lookup no longer reads
    // the legacy Primary page fixture, so its I/O flag alone cannot fail rebase.
    let installed = std::mem::replace(&mut *table.inner.pk_source.lock().unwrap(), reader.clone());
    reader.fail.store(true, Ordering::Release);
    assert!(matches!(
        table.publish_checkpoint().unwrap().wait().await,
        Err(EngineError::Unsupported {
            operation: "injected analytics reader"
        })
    ));
    assert!(memory.attempts.lock().unwrap().is_empty());
    assert_eq!(table.watermarks().unwrap().checkpointed().csn, 0);
    assert!(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .pause
            .is_none()
    );
    reader.fail.store(false, Ordering::Release);
    *table.inner.pk_source.lock().unwrap() = installed;
    table.discard_local_checkpoint().await.unwrap();
    table.request_checkpoint().unwrap().wait().await.unwrap();
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        table.watermarks().unwrap().checkpointed(),
        survivor.commit_point()
    );
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn analytics_checkpoint_schema_result_only_and_delete_have_complete_coverage() {
    use crate::wal::{CommitRecord, OperationResult, OperationStatus, SchemaDefinition};
    let dir = tempfile::tempdir().unwrap();
    let c = publication_tests::configured(&dir);
    let (service, initial, _) = analytics_tests::fixture(&c).await;
    let def = initial.inner.definition.clone();
    initial.close().await.unwrap();
    let table = WriteTable::prepared(def.clone(), service);
    persist_and_replay(
        &table,
        CommitRecord {
            csn: 1,
            schema_version: 1,
            body: CommitBody::Schema {
                definition: SchemaDefinition {
                    format_version: 1,
                    definition: serde_json::to_value(def.as_ref()).unwrap(),
                },
            },
        },
    )
    .await;
    let original = OperationResult {
        status: OperationStatus::ConditionNotMet,
        csn: 2,
        observed_checkpoint: 0,
        affected_rows: 0,
    };
    persist_and_replay(
        &table,
        CommitRecord {
            csn: 2,
            schema_version: 1,
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "condition".into(),
                effect_digest: None,
                request_digest: [7; 32],
                result: original.clone(),
                mutations: vec![],
                payload: None,
            },
        },
    )
    .await;
    let (payload, mutations, request_digest) =
        input::prepare(&def, batch(vec![7]).records, &c.dynamic).unwrap();
    let pk = mutations[0].primary_key.clone();
    persist_and_replay(
        &table,
        CommitRecord {
            csn: 3,
            schema_version: 1,
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "put".into(),
                effect_digest: None,
                request_digest,
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: 3,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations,
                payload: Some(payload),
            },
        },
    )
    .await;
    persist_and_replay(
        &table,
        CommitRecord {
            csn: 4,
            schema_version: 1,
            body: CommitBody::Data {
                path_effect: None,
                operation_id: "delete".into(),
                effect_digest: None,
                request_digest: [8; 32],
                result: OperationResult {
                    status: OperationStatus::Succeeded,
                    csn: 4,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations: vec![Mutation {
                    primary_key: pk,
                    kind: MutationKind::Delete,
                    payload_row: None,
                }],
                payload: None,
            },
        },
    )
    .await;
    let memory = publication_tests::bind_authority(&table, &c).await;
    let reader = Arc::new(Reader {
        objects: memory.clone(),
        definition: def,
        format: table.inner.history_format.clone().unwrap(),
        fail: AtomicBool::new(false),
        reads: Mutex::new(Vec::new()),
        pk_reads: AtomicUsize::new(0),
    });
    table
        .bind_analytics_checkpoint(
            &crate::RuntimeObjects::new(memory.clone()).unwrap(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
            reader.clone(),
        )
        .unwrap();
    table.activate().unwrap();
    table
        .await_indexed(CommitPoint {
            history: table.identity().clone(),
            csn: 4,
        })
        .await
        .unwrap();
    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.utilization.winners, 0);
    table.publish_checkpoint().unwrap().wait().await.unwrap();
    let view = table.read_view().unwrap();
    let snapshot = view.directories().unwrap();
    assert!(snapshot.exact.is_some());
    assert!(snapshot.files.as_ref().unwrap().directory.is_empty());
    assert!(
        matches!(snapshot.revisions.as_ref().unwrap().summary(),SubtreeSummary::Revisions(c) if c.fields()==[1,4,4,3,1])
    );
    {
        let mut p = table.inner.publication.lock().unwrap();
        drop(p.runs.trim_results(4));
    }
    let result = table
        .resolve_operation(OperationId::new("condition".into()).unwrap())
        .await
        .unwrap();
    assert!(
        matches!(result.state,OperationState::Committed(r) if r.result.original==original && r.request_digest==[7;32])
    );
    table.discard_local_checkpoint().await.unwrap();
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn incremental_anchors_checkpoint_multiple_bounded_rounds_and_release_memory() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = publication_tests::configured(&dir);
    c.checkpoint.interval = Duration::ZERO;
    c.checkpoint.trigger_bytes = u64::MAX;
    c.checkpoint.retry_round_timeout = Duration::from_secs(30);
    c.checkpoint.batch_bytes = 64 << 20;
    c.checkpoint.batch_rows = 2_000;
    c.checkpoint.max_anchors = 8;
    // Small checkpoint workspace forces PkChangeRun external streaming and
    // proves per-row primary_changes no longer blow memory_bytes.
    c.checkpoint.memory_bytes = 4 << 20;
    c.checkpoint.temp_bytes = 16 << 20;
    c.checkpoint.upload_concurrency = 2;
    let (_service, table, _memory, _reader) = setup(&c).await;

    // Write 10,000 rows across 20 batches (including repeated overwrites of
    // earlier keys in later rounds to test cross-round anchor overlay rebase).
    let mut last_rev = None;
    for round in 0_i64..20 {
        let keys: Vec<i64> = (0..500)
            .map(|i| {
                if round >= 10 && i < 50 {
                    i
                } else {
                    round * 500 + i
                }
            })
            .collect();
        last_rev = Some(table.put(batch(keys)).await.unwrap().commit_point());
    }
    let final_rev = last_rev.unwrap();
    table.await_indexed(final_rev.clone()).await.unwrap();

    let anchor_count = table.inner.publication.lock().unwrap().index.anchors.len();
    assert!(
        anchor_count >= 4,
        "expected >= 4 incremental anchors for 10,000 rows at batch_rows=2000, got {anchor_count}"
    );
    let peak_q_retained = table.golden_retained_bytes();
    assert!(peak_q_retained > 0);

    // Drain incremental rounds until C catches up to Q.
    let mut rounds = 0usize;
    let mut prev_c = 0u64;
    while table.watermarks().unwrap().checkpointed().csn < final_rev.csn {
        let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
        let published = table.publish_checkpoint().unwrap().wait().await.unwrap();
        assert_eq!(published.csn, ready.target.csn);
        assert!(published.csn > prev_c);
        prev_c = published.csn;
        rounds += 1;
        table.discard_local_checkpoint().await.unwrap();
        if rounds == 1 {
            // Releasing Round 1 must reduce retained Q memory immediately even
            // while later anchors remain uncheckpointed.
            assert!(
                table.golden_retained_bytes() < peak_q_retained,
                "round 1 must release Q retained memory ({} >= {})",
                table.golden_retained_bytes(),
                peak_q_retained
            );
        }
        assert!(rounds <= 10, "too many checkpoint rounds: {rounds}");
    }
    assert!(
        rounds >= 4,
        "expected >= 4 bounded incremental checkpoint rounds, got {rounds}"
    );
    let view = table.read_view().unwrap();
    assert_eq!(view.checkpoint_csn(), final_rev.csn);
    assert!(view.roots().has_no_winners());
    assert!(view.directories().unwrap().generation >= 4);
    assert!(
        table
            .inner
            .publication
            .lock()
            .unwrap()
            .index
            .anchors
            .is_empty()
    );
    drop(view);
    assert_eq!(table.golden_retained_bytes(), 0);
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn checkpoint_resets_anchor_counters_and_preresolves_survivors_without_tiny_slices() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.checkpoint.batch_rows = 10;
    cfg.checkpoint.batch_bytes = 1 << 20;
    cfg.checkpoint.max_anchors = 8;
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;

    let (_service, table, _memory, _reader) = setup(&cfg).await;

    // Write 8 rows (< batch_rows = 10), index them, and start checkpoint A.
    let first = table
        .put(batch((1..=8).collect()))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(first.clone()).await.unwrap();
    let ready_a = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready_a.target.csn, first.csn);

    // While checkpoint A is ready (before publication), write 3 more batches:
    // overlapping keys (1, 2) plus fresh keys (9, 10, 11) so two-phase survivor
    // pre-resolution resolves base overrides and Q > C when A installs.
    let mut latest = first.clone();
    for keys in [vec![1, 9], vec![2, 10], vec![11]] {
        latest = table.put(batch(keys)).await.unwrap().commit_point();
    }
    table.await_indexed(latest.clone()).await.unwrap();

    // Publish checkpoint A (`c = first`, `q = latest > c`).
    let published_a = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(published_a.csn, first.csn);
    table.discard_local_checkpoint().await.unwrap();

    // Verify anchor counters reset to surviving tail instead of keeping pre-C rows.
    {
        let pub_state = table.inner.publication.lock().unwrap();
        assert!(pub_state.index.anchors.is_empty());
        assert!(
            pub_state.index.anchor_rows <= 5,
            "anchor_rows must reflect only surviving tail keys, got {}",
            pub_state.index.anchor_rows
        );
    }

    // Write 3 more rows (total surviving = 8 <= batch_rows = 10) and confirm the
    // next checkpoint advances directly to Q in a single round with no tiny slice.
    let final_rev = table
        .put(batch(vec![12, 13, 14]))
        .await
        .unwrap()
        .commit_point();
    table.await_indexed(final_rev.clone()).await.unwrap();

    let ready_b = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(
        ready_b.target.csn, final_rev.csn,
        "next checkpoint must not slice to a stale tiny anchor"
    );
    let published_b = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(published_b.csn, final_rev.csn);
    table.discard_local_checkpoint().await.unwrap();

    let view = table.read_view().unwrap();
    assert_eq!(view.checkpoint_csn(), final_rev.csn);
    assert!(view.roots().has_no_winners());
    drop(view);
    assert_eq!(table.golden_retained_bytes(), 0);
    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectorized_materializer_packs_full_file_without_fragmentation() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = publication_tests::configured(&dir);
    cfg.checkpoint.memory_bytes = 16 << 20;
    cfg.checkpoint.rows_per_file = 8_192;
    cfg.checkpoint.max_rows = 16_384;
    cfg.checkpoint.batch_rows = 16_384;
    cfg.checkpoint.batch_bytes = 64 << 20;
    cfg.checkpoint.interval = Duration::ZERO;
    cfg.checkpoint.trigger_bytes = u64::MAX;

    let (_service, table, _memory, _reader) = setup(&cfg).await;

    // Write 6,000 rows across 60 batches (100 rows each), mixing ascending and
    // interleaved keys so the materializer exercises both contiguous same-revision
    // takes and cross-revision micro-batch concatenation.
    let mut latest = None;
    for chunk in 0..60_i64 {
        let start = chunk * 100;
        let keys: Vec<i64> = if chunk % 2 == 0 {
            (start..start + 100).collect()
        } else {
            (start..start + 100).rev().collect()
        };
        latest = Some(table.put(batch(keys)).await.unwrap().commit_point());
    }
    let last_rev = latest.expect("at least one batch written");
    table.await_indexed(last_rev.clone()).await.unwrap();

    let ready = table.request_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(ready.target.csn, last_rev.csn);
    assert_eq!(ready.utilization.winners, 6_000);
    assert_eq!(
        ready.utilization.artifact_count, 1,
        "vectorized materializer must pack 6,000 rows into 1 file under 16 MiB checkpoint workspace, got {}",
        ready.utilization.artifact_count
    );

    let published = table.publish_checkpoint().unwrap().wait().await.unwrap();
    assert_eq!(published.csn, last_rev.csn);
    table.discard_local_checkpoint().await.unwrap();

    let view = table.read_view().unwrap();
    let files = view
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert_eq!(files.len(), 1);
    assert_eq!(files[0].data().row_count(), 6_000);
    drop(view);

    let report = table.close().await.unwrap();
    assert!(report.failures.is_empty(), "{report:?}");
}
