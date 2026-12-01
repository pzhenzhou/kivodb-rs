use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize};

use super::tests::{batch, close, config, fixture, until};
use super::*;
use crate::api::{
    OperationState, OperationTracker, Put, QueryableTracker, ServiceLifecycle, Writer,
};
use crate::domain::error::EngineError;
use crate::wal::LogIdentity;

impl WriteTable {
    pub(crate) fn hold_index_builds(&self) {
        self.inner.index_hooks.hold();
    }

    pub(crate) fn release_index_builds(&self) {
        self.inner.index_hooks.release();
    }

    pub(crate) fn hold_write_ingest(&self) {
        self.inner
            .hooks
            .ingest_entered
            .store(false, Ordering::Release);
        self.inner.hooks.pause_ingest.store(true, Ordering::Release);
    }

    pub(crate) fn write_ingest_entered(&self) -> bool {
        self.inner.hooks.ingest_entered.load(Ordering::Acquire)
    }

    pub(crate) fn release_write_ingest(&self) {
        self.inner.hooks.release();
    }

    pub(crate) fn reset_golden_spill_files(&self) {
        self.inner
            .service
            .queries
            .hooks
            .spill_files
            .store(0, Ordering::Relaxed);
    }

    pub(crate) fn golden_retained_bytes(&self) -> u64 {
        let key = crate::resources::Key {
            dimension: "Q retained",
            history: Some(self.identity().clone()),
        };
        self.inner
            .service
            .resources
            .lock()
            .get(&key)
            .copied()
            .unwrap_or_default()
    }

    pub(crate) fn golden_spill_files(&self) -> usize {
        self.inner
            .service
            .queries
            .hooks
            .spill_files
            .load(Ordering::Relaxed)
    }
}

pub(super) struct WorkspaceBarrier {
    pub captured: tokio::sync::oneshot::Sender<()>,
    pub release: tokio::sync::oneshot::Receiver<()>,
}

#[derive(Default)]
pub(super) struct Hooks {
    pub(super) before_workspace: Mutex<Option<WorkspaceBarrier>>,
    pub fail: AtomicBool,
    pub error: Mutex<Option<EngineError>>,
    state: Mutex<(bool, usize)>,
    changed: std::sync::Condvar,
    entered: AtomicUsize,
}
impl Hooks {
    pub fn before_build(&self) {
        self.entered.fetch_add(1, Ordering::AcqRel);
        let s = self.state.lock().unwrap();
        let (mut s, timeout) = self
            .changed
            .wait_timeout_while(s, Duration::from_secs(20), |s| s.0 && s.1 == 0)
            .unwrap();
        assert!(!timeout.timed_out());
        if s.1 > 0 {
            s.1 -= 1;
        }
    }

    pub(super) fn hold(&self) {
        self.state.lock().unwrap().0 = true;
    }

    fn step(&self) {
        self.state.lock().unwrap().1 += 1;
        self.changed.notify_all();
    }

    pub(super) fn release(&self) {
        self.state.lock().unwrap().0 = false;
        self.changed.notify_all();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_capture_coalescing_fairness_stale_and_retained_view() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.index_max_revisions = 2;
    let (_, service, tables) = fixture(&c, &["a", "b"]).await;
    let a = &tables[0];
    let b = &tables[1];
    a.inner.index_hooks.hold();
    let first = a.put(batch(vec![7, 9, 7])).await.unwrap();
    until(|| a.inner.index_hooks.entered.load(Ordering::Acquire) == 1).await;
    let empty = a.read_view().unwrap();
    assert_eq!(empty.queryable(), 0);
    let second = a.put(batch(vec![7])).await.unwrap();
    let other = b.put(batch(vec![1])).await.unwrap();
    for _ in 0..10_000 {
        service.index_lane.request(&a.inner);
    }
    assert_eq!(service.index_lane.ready_len(), 1); // B only; A owns its running slot.
    a.inner.index_hooks.step();
    a.await_queryable(first.revision()).await.unwrap();
    b.await_queryable(other.revision()).await.unwrap();
    until(|| a.inner.index_hooks.entered.load(Ordering::Acquire) == 2).await;
    let old = a.read_view().unwrap();
    assert_eq!(old.queryable(), 1);
    assert_eq!(old.roots().primary().len(), 2);
    let winner = old
        .roots()
        .primary()
        .values()
        .find(|v| v.stamp.mutation_ordinal == 2)
        .unwrap();
    let key = winner.keys.as_ref().unwrap().primary.clone();
    assert!(old.contains_tail(&key, winner.stamp, winner.location.unwrap()));
    let foreign = crate::index::MemRef {
        run: crate::common::identity::RunId::fresh(),
        ..winner.location.unwrap()
    };
    assert!(!old.contains_tail(&key, winner.stamp, foreign));
    // Same Q, changed epoch: the captured output must not publish.
    {
        let mut p = a.inner.publication.lock().unwrap();
        let mut view = (*p.index.view).clone();
        view.epoch += 1;
        p.index.view = Arc::new(view);
    }
    a.inner.index_hooks.step();
    until(|| a.inner.index_hooks.entered.load(Ordering::Acquire) == 3).await;
    assert_eq!(a.index_sample().stale_builds, 1);
    assert_eq!(a.progress().unwrap().queryable().revision, 1);
    // A different manifest at the same Q and epoch is independently stale.
    {
        let mut p = a.inner.publication.lock().unwrap();
        let mut view = (*p.index.view).clone();
        view.base = Some(crate::object_store::ObjectIdentity {
            key: crate::object_store::ObjectKey::new("test/manifest").unwrap(),
            version: crate::object_store::ObjectVersion("v2".into()),
            length: 10,
            sha256: [3; 32],
        });
        p.index.view = Arc::new(view);
    }
    a.inner.index_hooks.step();
    until(|| a.inner.index_hooks.entered.load(Ordering::Acquire) == 4).await;
    assert_eq!(a.index_sample().stale_builds, 2);
    assert_eq!(a.progress().unwrap().queryable().revision, 1);
    a.inner.index_hooks.release();
    a.await_queryable(second.revision()).await.unwrap();
    let new = a.read_view().unwrap();
    assert!(!new.contains_tail(&key, winner.stamp, winner.location.unwrap()));
    assert!(old.contains_tail(&key, winner.stamp, winner.location.unwrap()));
    assert_eq!(old.tail().interval(), (0, 1));
    assert_eq!(new.tail().interval(), (0, 2));
    assert_eq!(a.index_sample().publications, 2);
    close(&service, &tables).await;
    assert!(old.contains_tail(&key, winner.stamp, winner.location.unwrap()));
    assert_eq!(empty.roots().primary().len(), 0);
    a.await_queryable(first.revision()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn index_failure_keeps_successful_i_and_close_joins_actual_build() {
    let dir = tempfile::tempdir().unwrap();
    let c = config(&dir);
    let (_, service, tables) = fixture(&c, &["a", "b"]).await;
    let a = &tables[0];
    a.inner.index_hooks.hold();
    a.inner.index_hooks.fail.store(true, Ordering::Release);
    let result = a.put(batch(vec![1])).await.unwrap();
    until(|| a.inner.index_hooks.entered.load(Ordering::Acquire) == 1).await;
    let ticket = a.try_submit_put(batch(vec![2])).unwrap();
    let id = ticket.operation_id().clone();
    drop(ticket);
    until(|| a.progress().unwrap().ingested().revision == 2).await;
    a.inner.index_hooks.release();
    assert!(matches!(
        a.await_queryable(result.revision()).await,
        Err(EngineError::Corruption { .. })
    ));
    assert_eq!(a.progress().unwrap().ingested().revision, 2);
    assert_eq!(a.progress().unwrap().queryable().revision, 0);
    assert!(matches!(
        a.resolve_operation(id).await.unwrap().state,
        OperationState::Committed(_)
    ));
    assert!(matches!(
        a.try_submit_put(batch(vec![3])),
        Err(EngineError::Corruption { .. })
    ));
    let b = &tables[1];
    b.inner.index_hooks.hold();
    b.put(batch(vec![4])).await.unwrap();
    until(|| b.inner.index_hooks.entered.load(Ordering::Acquire) == 1).await;
    let closing = b.clone();
    let wait = tokio::spawn(async move { closing.close().await });
    until(|| b.inner.closing.load(Ordering::Acquire)).await;
    wait.abort();
    assert!(b.inner.close_done.borrow().is_none());
    b.inner.index_hooks.release();
    assert!(b.close().await.unwrap().failures.is_empty());
    assert_eq!(a.close().await.unwrap().failures.len(), 1);
    service.wal.close().await.unwrap();
}

fn raw_store(def: &TableDef, inputs: Vec<Put>) -> runs::RunStore {
    let mut store = runs::RunStore::default();
    for (i, input) in inputs.into_iter().enumerate() {
        let revision = i as u64 + 1;
        let (payload, mutations, digest) = input::prepare(
            def,
            input.records,
            &crate::common::config::DynamicLimits::default(),
        )
        .unwrap();
        let record = crate::wal::DecidedRecord {
            revision,
            schema_version: def.schema_version(),
            body: crate::wal::RecordBody::Data {
                effect_digest: None,
                operation_id: format!("op-{revision}"),
                request_digest: digest,
                result: crate::wal::OperationResult {
                    status: crate::wal::OperationStatus::Succeeded,
                    revision,
                    observed_checkpoint: 0,
                    affected_rows: mutations.len() as u64,
                },
                mutations,
                payload: Some(payload),
            },
        };
        store.append(def.identity(), record, 512 << 20).unwrap();
    }
    store
}
fn roots_equal(a: &crate::index::IndexSnapshot, b: &crate::index::IndexSnapshot, def: &TableDef) {
    let versions = |root: &crate::index::IndexSnapshot| {
        root.primary()
            .iter()
            .map(|(k, v)| (k.clone(), v.stamp, v.kind, v.location))
            .collect::<Vec<_>>()
    };
    assert_eq!(versions(a), versions(b));
    let _ = def;
    let live = |root: &crate::index::IndexSnapshot| {
        root.live()
            .iter()
            .map(|(id, page)| {
                (
                    *id,
                    (0..page.span())
                        .filter(|offset| page.contains(*offset as u16))
                        .collect::<Vec<_>>(),
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(live(a), live(b));
}

#[test]
fn complete_revision_budgets_live_selections_and_tombstones() {
    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    use crate::common::config::SchemaLimits;
    use crate::index::{IndexSnapshot, KeyCodec};
    let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
        "name":"events", "columns":{"id":{"type":"int64"},"part":{"type":"utf8"},"sort":{"type":"int64"}},
        "keys":{"pk":["id"],"part":["part"],"sort":["sort"],"path":["part","sort"],"alias":["part","sort"]},
        "primary_key":"pk","sort_key":"sort"
    })).unwrap();
    let def = spec
        .compile(
            LogIdentity {
                table_id: "events".into(),
                history_epoch: "h".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap();
    let make = |ids, parts: Vec<&str>, sorts| Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("part", DataType::Utf8, false),
                Field::new("sort", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(parts)),
                Arc::new(Int64Array::from(sorts)),
                Arc::new(StringArray::from(vec!["v"; 3])),
            ],
        )
        .unwrap(),
        timeout: None,
    };
    let one = make(vec![7, 9, 7], vec!["A", "A", "B"], vec![10, 11, 12]);
    let two = make(vec![7, 9, 7], vec!["C", "A", "D"], vec![20, 21, 22]);
    let keys = KeyCodec::new(&SchemaLimits::default())
        .bind(&def, &one.records)
        .unwrap()
        .encode_row(0)
        .unwrap();
    let mut raw = raw_store(&def, vec![one, two]);
    let cfg = crate::common::config::WriteConfig {
        index_max_revisions: 1,
        ..Default::default()
    };
    let empty = IndexSnapshot::empty(&def);
    let pin = raw.pin(def.identity().clone(), 0, 2).unwrap();
    let built = crate::index::snapshot::build(&empty, &def, &pin, &cfg, || false).unwrap();
    assert_eq!(built.through, 1);
    assert_eq!(built.rows, 3);
    assert_eq!(
        built
            .roots
            .primary()
            .get(&keys.primary)
            .unwrap()
            .stamp
            .mutation_ordinal,
        2
    );
    let retained_page = built
        .roots
        .live()
        .get(&crate::index::MemPageId {
            run: raw.run_at(1).unwrap().run,
            revision: 1,
            page: 0,
        })
        .unwrap()
        .clone();
    assert!(!retained_page.contains(0));
    assert!(retained_page.contains(1));
    assert_eq!(
        built
            .roots
            .live()
            .values()
            .map(|p| p.cardinality())
            .sum::<u64>(),
        2
    );
    let mut cfg2 = cfg.clone();
    cfg2.index_max_revisions = 64;
    cfg2.index_max_input_bytes = 1;
    assert!(
        crate::index::snapshot::build(&empty, &def, &pin, &cfg2, || false)
            .unwrap()
            .overrun
    );
    cfg2.index_max_input_bytes = u64::MAX;
    cfg2.index_cpu_budget = Duration::from_nanos(1);
    let timed = crate::index::snapshot::build(&empty, &def, &pin, &cfg2, || false).unwrap();
    assert_eq!(timed.through, 1);
    assert!(timed.overrun);
    cfg2.index_cpu_budget = Duration::from_secs(1);
    let sequential = crate::index::snapshot::build_sequential(&empty, &def, &pin, &cfg2).unwrap();
    let reduced = crate::index::snapshot::build(&empty, &def, &pin, &cfg2, || false).unwrap();
    roots_equal(&sequential.roots, &reduced.roots, &def);
    assert_eq!(
        built
            .roots
            .primary()
            .get(&keys.primary)
            .unwrap()
            .stamp
            .revision,
        1
    );
    // A delete after ordered duplicate upserts retains a locator tombstone.
    raw.append(
        def.identity(),
        crate::wal::DecidedRecord {
            revision: 3,
            schema_version: 1,
            body: crate::wal::RecordBody::Data {
                operation_id: "delete".into(),
                effect_digest: None,
                request_digest: [0; 32],
                result: crate::wal::OperationResult {
                    status: crate::wal::OperationStatus::Succeeded,
                    revision: 3,
                    observed_checkpoint: 0,
                    affected_rows: 1,
                },
                mutations: vec![crate::wal::Mutation {
                    primary_key: keys.primary.as_bytes().to_vec(),
                    kind: crate::wal::MutationKind::Delete,
                    payload_row: None,
                }],
                payload: None,
            },
        },
        512 << 20,
    )
    .unwrap();
    let pin = raw.pin(def.identity().clone(), 2, 3).unwrap();
    let deleted =
        crate::index::snapshot::build(&sequential.roots, &def, &pin, &cfg2, || false).unwrap();
    assert_eq!(
        deleted.roots.primary().get(&keys.primary).unwrap().kind,
        crate::wal::MutationKind::Delete
    );
    assert_eq!(
        deleted
            .roots
            .live()
            .values()
            .map(|p| p.cardinality())
            .sum::<u64>(),
        1
    );
    let sequential_delete =
        crate::index::snapshot::build_sequential(&sequential.roots, &def, &pin, &cfg2).unwrap();
    roots_equal(&deleted.roots, &sequential_delete.roots, &def);
    assert!(retained_page.contains(1));
    cfg2.index_workspace_bytes = 4096;
    assert!(matches!(
        crate::index::snapshot::build(
            &empty,
            &def,
            &raw.pin(def.identity().clone(), 0, 3).unwrap(),
            &cfg2,
            || false
        ),
        Err(EngineError::ResourceExhausted { .. })
    ));
}

fn percentile(values: &mut [u128], numerator: usize) -> u128 {
    values.sort_unstable();
    values[(values.len() - 1) * numerator / 100]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "release Q-active write/index profile"]
async fn profile_index_publication() {
    for (name, rows, duplicate, count) in [
        ("tiny", 1, false, 256),
        ("small", 8, false, 256),
        ("unique", 2048, false, 64),
        ("duplicate", 2048, true, 64),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let c = config(&dir);
        let (_, service, tables) = fixture(&c, &[name]).await;
        let t = &tables[0];
        let make = || {
            batch(
                (0..rows)
                    .map(|i| if duplicate { 1 } else { i as i64 })
                    .collect(),
            )
        };
        for _ in 0..8 {
            let r = t.put(make()).await.unwrap();
            t.await_queryable(r.revision()).await.unwrap();
        }
        let before = t.index_sample();
        let start = Instant::now();
        let mut times = Vec::new();
        let mut peak_bytes = 0;
        let mut peak_age = Duration::ZERO;
        let mut peak_lag = 0;
        let mut target = None;
        for _ in 0..count {
            let now = Instant::now();
            let r = t.put(make()).await.unwrap();
            times.push(now.elapsed().as_nanos());
            target = Some(r.revision());
            let sample = t.index_sample();
            peak_bytes = peak_bytes.max(sample.backlog_bytes);
            peak_age = peak_age.max(sample.oldest_unindexed_age);
            let p = t.progress().unwrap();
            peak_lag = peak_lag.max(p.ingested().revision - p.queryable().revision);
        }
        let ingest_elapsed = start.elapsed();
        let drain = Instant::now();
        t.await_queryable(target.unwrap()).await.unwrap();
        let drain = drain.elapsed();
        let total = start.elapsed();
        let after = t.index_sample();
        eprintln!(
            "q_profile,{name},requests={count},rows_per_put={rows},put_p50_ns={},put_p95_ns={},put_p99_ns={},ingest_ns={},total_ns={},drain_ns={},notifications={},publications={},revisions={},mutations={},cpu_ns={},input_bytes={},peak_backlog_bytes={peak_bytes},peak_age_ns={},peak_lag={peak_lag},end_backlog={},soft_overruns={},dispatch_ns={},publication_ns={},max_microbatch={}",
            percentile(&mut times, 50),
            percentile(&mut times, 95),
            percentile(&mut times, 99),
            ingest_elapsed.as_nanos(),
            total.as_nanos(),
            drain.as_nanos(),
            after.notifications - before.notifications,
            after.publications - before.publications,
            after.revisions - before.revisions,
            after.mutations - before.mutations,
            (after.cpu - before.cpu).as_nanos(),
            after.input_bytes - before.input_bytes,
            peak_age.as_nanos(),
            after.backlog_bytes,
            after.soft_overruns - before.soft_overruns,
            (after.dispatch - before.dispatch).as_nanos(),
            (after.publication - before.publication).as_nanos(),
            after.max_microbatch
        );
        assert_eq!(after.backlog_bytes, 0);
        close(&service, &tables).await;
    }
    // Hold maintenance to measure task/publication amortization of tiny arrivals.
    let dir = tempfile::tempdir().unwrap();
    let mut c = config(&dir);
    c.write.index_max_revisions = 16;
    let (_, service, tables) = fixture(&c, &["burst"]).await;
    let t = &tables[0];
    t.inner.index_hooks.hold();
    let mut last = None;
    for _ in 0..128 {
        last = Some(t.put(batch(vec![1])).await.unwrap());
    }
    let debt = t.index_sample();
    t.inner.index_hooks.release();
    let start = Instant::now();
    t.await_queryable(last.unwrap().revision()).await.unwrap();
    let sample = t.index_sample();
    eprintln!(
        "q_burst,revisions=128,notifications={},publications={},cpu_ns={},drain_ns={},held_backlog_bytes={},held_oldest_age_ns={}",
        sample.notifications,
        sample.publications,
        sample.cpu.as_nanos(),
        start.elapsed().as_nanos(),
        debt.backlog_bytes,
        debt.oldest_unindexed_age.as_nanos()
    );
    close(&service, &tables).await;
}

#[test]
#[ignore = "compare index builders on identical revisions"]
fn profile_revision_reduction() {
    // Final-mutation reduction, measured on identical fixed raw input.
    let def = super::tests::definition("comparison");
    let cfg = crate::common::config::WriteConfig {
        index_cpu_budget: Duration::from_secs(1),
        ..Default::default()
    };
    for (name, duplicate) in [("unique", false), ("duplicate", true)] {
        let input = batch((0..2048).map(|i| if duplicate { 1 } else { i }).collect());
        let raw = raw_store(&def, vec![input]);
        let pin = raw.pin(def.identity().clone(), 0, 1).unwrap();
        let empty = crate::index::IndexSnapshot::empty(&def);
        let mut baseline = Vec::new();
        let mut reduced = Vec::new();
        for sample in 0..10 {
            let sequential =
                || crate::index::snapshot::build_sequential(&empty, &def, &pin, &cfg).unwrap();
            let reduced_build =
                || crate::index::snapshot::build(&empty, &def, &pin, &cfg, || false).unwrap();
            let (a, b) = if sample % 2 == 0 {
                (sequential(), reduced_build())
            } else {
                let b = reduced_build();
                (sequential(), b)
            };
            roots_equal(&a.roots, &b.roots, &def);
            assert_eq!(a.edits, 2048);
            assert_eq!(b.edits, if duplicate { 1 } else { 2048 });

            baseline.push(a.cpu.as_nanos());
            reduced.push(b.cpu.as_nanos());
            eprintln!(
                "index_sample,{name},rep={sample},sequential_ns={},reduced_ns={},rows={},tree_updates={}",
                a.cpu.as_nanos(),
                b.cpu.as_nanos(),
                b.rows,
                b.edits
            );
        }
        eprintln!(
            "q_reduction,{name},rows=2048,samples=10,sequential_p50_ns={},reduced_p50_ns={},sequential_p95_ns={},reduced_p95_ns={}",
            percentile(&mut baseline, 50),
            percentile(&mut reduced, 50),
            percentile(&mut baseline, 95),
            percentile(&mut reduced, 95)
        );
    }
}

impl WriteTable {
    pub(crate) fn hold_accepted_for_test(&self, available: u64) -> crate::resources::Lease {
        use crate::resources::Claim;
        let service = &self.inner.service;
        let limit = service.config.write.accepted_bytes;
        service
            .resources
            .reserve(
                &mut service.resources.lock(),
                vec![Claim::global("accepted bytes", limit - available, limit)],
                "test holder",
            )
            .unwrap()
    }

    pub(crate) fn hold_retained_for_test(&self, bytes: u64) -> crate::resources::Lease {
        use crate::resources::Claim;
        let service = &self.inner.service;
        service
            .resources
            .reserve(
                &mut service.resources.lock(),
                vec![
                    Claim::global(
                        "Q retained",
                        bytes,
                        service.config.write.index_retained_global_bytes,
                    ),
                    Claim::history(
                        "Q retained",
                        self.identity(),
                        bytes,
                        service.config.write.index_retained_bytes,
                    ),
                ],
                "test holder",
            )
            .unwrap()
    }
}

impl WriteTable {
    pub(crate) fn check_update_subsets(
        &self,
        full: &arrow_array::RecordBatch,
        patch: &arrow_array::RecordBatch,
    ) {
        let def = &self.inner.definition;
        let limit = self.inner.service.config.write.index_retained_bytes;
        let raw_limit = self.inner.service.config.write.retained_bytes;
        let bound = input::update_input_cost(def, patch, limit, raw_limit).unwrap();
        for mask in 0..(1usize << full.num_rows()) {
            let ordinals = arrow_array::UInt64Array::from_iter_values(
                (0..full.num_rows())
                    .filter(|n| mask & (1 << n) != 0)
                    .map(|n| n as u64),
            );
            let selected = arrow_select::take::take_record_batch(full, &ordinals).unwrap();
            let actual = input::index_cost(def, &selected, limit, raw_limit).unwrap();
            assert!(
                actual.0 <= bound.0 && actual.1 <= bound.1,
                "mask={mask} actual={actual:?} bound={bound:?}"
            );
        }
    }
}
