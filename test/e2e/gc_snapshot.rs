use std::sync::Arc;

use kivodb::database::Database;
use kivodb::object_store::{ListedObject, ObjectError, ReadTarget, WriteCondition};
use kivodb::resources::Retained;

use super::proxy::{Fault, Proxy};
use super::{bytes, config, key, options, runtime, spec, store, upstream};

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_s3_exact_absence_after_lost_delete_response() {
    use kivodb::object_store::{MaintenanceObjects, Presence};
    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("gc-delete/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        let s3 = store(&cfg);
        s3.check_delete_capability().await.unwrap();
        let identity = s3
            .put(
                key("rust-analytics-1/checkpoint/orphan/data"),
                bytes(b"owned"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let object = ListedObject {
            key: identity.key,
            version: identity.version,
            length: identity.length,
        };
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
        assert_eq!(
            s3.probe(object.clone(), deadline).await.unwrap(),
            Presence::Present
        );
        proxy.arm_object(object.key.as_str(), Fault::LoseNextDelete);
        let result = s3.clone().delete(object.clone(), deadline).await;
        assert!(
            matches!(result, Err(ObjectError::OutcomeUnknown(_))),
            "DELETE lost response: {result:?}"
        );
        assert_eq!(s3.probe(object, deadline).await.unwrap(), Presence::Absent);
        s3.close().await;
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_control_s3_lost_response_and_reopen() {
    use std::time::Duration;

    use kivodb::api::EngineError;
    use kivodb::gc::control::{self, Publication};
    use tokio::time::Instant;

    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("rust-e2e/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        let s3 = store(&cfg);
        // This test verifies control publication, not the GC snapshot reader.
        let snapshot = s3
            .put(
                key("rust-analytics-1/gc/snapshot/control-fixture"),
                bytes(b"{}"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let mut publication = Publication::prepare(
            s3.clone(),
            None,
            "fixture".into(),
            "first-owner".into(),
            snapshot.clone(),
            8192,
            Retained::new(()),
        )
        .unwrap();
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        let deadline = || Instant::now() + Duration::from_secs(20);
        assert!(matches!(
            publication.finish(deadline()).await,
            Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
        ));
        let confirmed = publication.finish(deadline()).await.unwrap();
        assert_eq!(confirmed.revision().value(), 1);
        publication.join().await.unwrap();
        let recovered = control::load(s3.as_ref(), "fixture", 8192, deadline())
            .await
            .unwrap();
        assert_eq!(recovered.snapshot(), &snapshot);
        assert_eq!(recovered.fence(), "first-owner");
        let mut fence = Publication::prepare(
            s3.clone(),
            Some(&recovered),
            "fixture".into(),
            "second-owner".into(),
            snapshot.clone(),
            8192,
            Retained::new(()),
        )
        .unwrap();
        assert_eq!(
            fence.finish(deadline()).await.unwrap().revision().value(),
            2
        );
        let mut stale = Publication::prepare(
            s3.clone(),
            Some(&confirmed),
            "fixture".into(),
            "first-owner".into(),
            snapshot,
            8192,
            Retained::new(()),
        )
        .unwrap();
        assert!(stale.finish(deadline()).await.is_err());
        assert!(matches!(
            stale.finish(deadline()).await,
            Err(EngineError::Conflict { .. })
        ));
        s3.close().await;
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_work_snapshot_s3_publish_reopen_and_complete() {
    use std::time::Duration;

    use kivodb::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
    use kivodb::common::identity::LogIdentity;
    use kivodb::gc::snapshot::recovery::Recovery;
    use kivodb::gc::snapshot::{self, Commit};
    use kivodb::storage::analytics::page::LeafValue;
    use kivodb::storage::analytics::page::gc_graph::{
        Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node,
    };
    use kivodb::storage::analytics::page::gc_graph_job::{
        ChunkSequence, GraphJobRecord, JobOrdinal, JobPhase, TransitionId,
    };
    use kivodb::storage::analytics::page::gc_source::{SourceRecord, Traversal};
    use kivodb::storage::analytics::page::gc_sweep::{
        SweepId, SweepPrefix, SweepRecord, SweepState,
    };
    use kivodb::storage::analytics::page::gc_work::{
        CandidateOrdinal, WorkRecord, WorkSource, WorkState,
    };
    use kivodb::storage::analytics::read::ReadCancellation;
    use kivodb::storage::analytics::tree::scheduler::{PageRequest, PageSource};
    use kivodb::storage::analytics::tree::{BuildError, Expectation, Mutation, PageSet};
    use tokio::time::Instant;

    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let cfg = config(
            &proxy.endpoint,
            &format!("gc-work/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        let s3 = store(&cfg);
        let database = Database::initialize(s3.clone(), cfg, "gc-fixture".into())
            .await
            .unwrap();
        let table = database
            .catalog()
            .create_table(spec("gc_fixture"), options("create"))
            .await
            .unwrap();
        let table = database.writer(&table.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), directory.path().join("gc"))
            .unwrap();
        let object = s3
            .put(
                key("rust-analytics-1/checkpoint/orphan-fixture"),
                bytes(b"retired data"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let manifest = s3
            .put(
                key("rust-analytics-1/checkpoint/source-fixture"),
                bytes(b"{}"),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        let source_record = SourceRecord {
            history: LogIdentity {
                table_id: "gc_fixture".into(),
                history_epoch: "history".into(),
            },
            completed_through: None,
            traversal: Some(Traversal {
                target_head: manifest.clone(),
                current: manifest.clone(),
                next_parent: None,
                next_candidate: CandidateOrdinal(1),
            }),
        };
        let sweep_record = SweepRecord {
            sweep: SweepId(1),
            prefix: SweepPrefix::Checkpoint,
            after_key: Some(object.key.clone()),
            state: SweepState::Scanning,
            attempts: 0,
            retry_at_ms: 0,
            error_code: 0,
        };
        let sweep_key = sweep_record.key();
        let sweep_value = LeafValue::GcSweep(Arc::new(sweep_record));
        let source_key = source_record.key().unwrap();
        let source_value = LeafValue::GcSource(Arc::new(source_record));
        let graph_record = GraphRecord {
            object: object.clone(),
            value: GraphValue::Node(Node {
                incoming: 0,
                roots: 0,
                coverage: Coverage::Complete { edges: 0 },
            }),
        };
        let job_record = GraphJobRecord {
            transition: TransitionId::new("s3-root-transition".into()).unwrap(),
            job: JobOrdinal(0),
            phase: JobPhase::Remove,
            root: object.clone(),
            retained_root: None,
            object: object.clone(),
            next_edge: EdgeOrdinal(0),
            applied_chunk: ChunkSequence(1),
        };
        let job_key = job_record.key();
        let job_value = LeafValue::GcGraphJob(Arc::new(job_record));
        let graph_key = graph_record.key().unwrap();
        let graph_value = LeafValue::GcGraph(Arc::new(graph_record));
        let work = LeafValue::GcWork(Arc::new(WorkRecord {
            object: ListedObject {
                key: object.key.clone(),
                version: object.version.clone(),
                length: object.length,
            },
            sha256: Some(object.sha256),
            source: WorkSource::Manifest {
                manifest,
                ordinal: CandidateOrdinal(0),
            },
            state: WorkState::Unknown,
            attempts: 1,
            retry_at_ms: 0,
            error_code: 1,
        }));
        let tree = snapshot::empty_work("gc-fixture", AnalyticsFormatLimits::correctness_profile())
            .unwrap();
        let candidate = tree
            .apply(
                &[Mutation {
                    expected: Expectation::Absent,
                    key: object.key.as_str().as_bytes().to_vec(),
                    value: Some(work.clone()),
                }],
                &PageSet::default(),
                16 << 20,
            )
            .unwrap();
        let settings = GcPersistenceConfig::default();
        let mut commit = Commit::prepare(
            s3.clone(),
            writer.clone(),
            None,
            "owner".into(),
            snapshot::Candidates {
                sweep: snapshot::empty_sweep(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: sweep_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(sweep_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
                graph_job: snapshot::empty_graph_job(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: job_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(job_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
                graph: snapshot::empty_graph(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: graph_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(graph_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
                work: candidate,
                source: snapshot::empty_source(
                    "gc-fixture",
                    AnalyticsFormatLimits::correctness_profile(),
                )
                .unwrap()
                .apply(
                    &[Mutation {
                        key: source_key.clone(),
                        expected: Expectation::Absent,
                        value: Some(source_value.clone()),
                    }],
                    &PageSet::default(),
                    16 << 20,
                )
                .unwrap(),
            },
            settings.clone(),
            Retained::new(()),
        )
        .unwrap();
        let deadline = || Instant::now() + Duration::from_secs(30);
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        assert!(commit.finish(deadline()).await.is_err());
        let confirmed = commit.finish(deadline()).await.unwrap();
        drop(commit);
        let mut recovery = Recovery::new(
            s3.clone(),
            writer.clone(),
            "gc-fixture".into(),
            settings.clone(),
            Retained::new(()),
        )
        .unwrap();
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        assert!(recovery.finish(deadline()).await.is_err());
        assert!(recovery.join().await.is_err());
        let fenced = recovery.finish(deadline()).await.unwrap();
        recovery.join().await.unwrap();
        assert_ne!(fenced.current().fence(), confirmed.current().fence());
        assert_eq!(
            fenced.current().revision().value(),
            confirmed.current().revision().value() + 1
        );
        let recovered =
            snapshot::recover(s3.as_ref(), &writer, "gc-fixture", &settings, deadline())
                .await
                .unwrap();
        assert_eq!(fenced.current().snapshot(), recovered.current().snapshot());
        let reader = recovered.reader(writer.clone(), settings.clone()).unwrap();
        let mut pages = PageSet::default();
        loop {
            match recovered
                .work()
                .lookup(object.key.as_str().as_bytes(), &pages)
            {
                Ok(value) => {
                    assert_eq!(value, Some(work.clone()));
                    break;
                }
                Err(BuildError::NeedPages(references)) => {
                    let decoded_bytes = references.iter().map(|page| page.decoded_bytes()).sum();
                    let loaded = reader
                        .load(PageRequest {
                            references,
                            binding: recovered.work().binding().clone(),
                            decoded_bytes,
                            deadline: deadline(),
                            cancellation: ReadCancellation::default(),
                            lease: Retained::new(()),
                        })
                        .await
                        .unwrap();
                    for page in loaded {
                        pages.insert(page);
                    }
                }
                Err(error) => panic!("GC cold read failed: {error}"),
            }
        }
        for (index, key, expected) in [
            (recovered.source(), &source_key, &source_value),
            (recovered.graph(), &graph_key, &graph_value),
            (recovered.graph_job(), &job_key, &job_value),
            (recovered.sweep(), &sweep_key, &sweep_value),
        ] {
            loop {
                match index.lookup(key, &pages) {
                    Ok(value) => {
                        assert_eq!(value, Some(expected.clone()));
                        break;
                    }
                    Err(BuildError::NeedPages(references)) => {
                        let decoded_bytes =
                            references.iter().map(|page| page.decoded_bytes()).sum();
                        for page in reader
                            .load(PageRequest {
                                references,
                                binding: index.binding().clone(),
                                decoded_bytes,
                                deadline: deadline(),
                                cancellation: ReadCancellation::default(),
                                lease: Retained::new(()),
                            })
                            .await
                            .unwrap()
                        {
                            pages.insert(page);
                        }
                    }
                    Err(error) => panic!("GC index cold read: {error}"),
                }
            }
        }
        let candidate = recovered
            .work()
            .apply(
                &[Mutation {
                    expected: Expectation::Value(work),
                    key: object.key.as_str().as_bytes().to_vec(),
                    value: None,
                }],
                &pages,
                16 << 20,
            )
            .unwrap();
        let mut complete = Commit::prepare(
            s3.clone(),
            writer.clone(),
            Some(recovered.current()),
            recovered.current().fence().into(),
            snapshot::Candidates {
                sweep: recovered.sweep().apply(&[], &pages, 16 << 20).unwrap(),
                graph_job: recovered.graph_job().apply(&[], &pages, 16 << 20).unwrap(),
                graph: recovered.graph().apply(&[], &pages, 16 << 20).unwrap(),
                work: candidate,
                source: recovered.source().apply(&[], &pages, 16 << 20).unwrap(),
            },
            settings.clone(),
            Retained::new(()),
        )
        .unwrap();
        assert!(
            complete
                .finish(deadline())
                .await
                .unwrap()
                .work()
                .root()
                .is_none()
        );
        assert!(
            snapshot::recover(s3.as_ref(), &writer, "gc-fixture", &settings, deadline())
                .await
                .unwrap()
                .work()
                .root()
                .is_none()
        );
        // Work removal tests persistence only; no collector has deletion authority.
        assert!(s3.read(ReadTarget::Pinned(object), 1024).await.is_ok());
        reader.close().await.unwrap();
        drop((
            reader, recovered, confirmed, fenced, recovery, complete, pages,
        ));
        writer.close().await.unwrap();
        database.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn gc_database_s3_bootstrap_reopens_after_lost_fence_responses() {
    use std::time::Duration;

    use kivodb::gc::control;
    use kivodb::write::recovery::UnavailableRecoverySource;
    use tokio::time::Instant;

    runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = Proxy::start(upstream());
        let mut cfg = config(
            &proxy.endpoint,
            &format!("gc-bootstrap/{}/", uuid::Uuid::new_v4()),
            &directory,
        );
        cfg.gc.enabled = true;
        cfg.write.maintenance_bytes += 2 * cfg.gc.scan_bytes;
        let s3 = store(&cfg);
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        let database = Database::initialize_with_analytics_recovery(
            kivodb::RuntimeObjects::new(s3.clone()).unwrap(),
            cfg.clone(),
            "gc-bootstrap".into(),
            Arc::new(UnavailableRecoverySource),
        )
        .await
        .unwrap();
        let root = control::load(
            s3.as_ref(),
            "gc-bootstrap",
            cfg.gc.persistence.snapshot_bytes,
            Instant::now() + Duration::from_secs(20),
        )
        .await
        .unwrap();
        assert_eq!(root.revision().value(), 1);
        database.close().await.unwrap();
        let s3 = store(&cfg);
        proxy.arm_object("rust-analytics-1/gc/CURRENT.json", Fault::LoseNextPut);
        let reopened = Database::open_with_analytics_recovery(
            kivodb::RuntimeObjects::new(s3.clone()).unwrap(),
            cfg.clone(),
            "gc-bootstrap".into(),
            Arc::new(UnavailableRecoverySource),
        )
        .await
        .unwrap();
        let fenced = control::load(
            s3.as_ref(),
            "gc-bootstrap",
            cfg.gc.persistence.snapshot_bytes,
            Instant::now() + Duration::from_secs(20),
        )
        .await
        .unwrap();
        assert_eq!(fenced.revision().value(), 2);
        assert_ne!(fenced.fence(), root.fence());
        assert_ne!(fenced.snapshot(), root.snapshot());
        reopened.close().await.unwrap();
    });
}
