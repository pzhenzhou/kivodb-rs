//! Concurrent reads pin any one committed revision inside the observed interval.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::model::{self, Kind, Model, Op, Random};
use super::report::Report;
use super::{Result, Table, config, create, oracle, queries, stages};
use crate::api::{
    CheckpointTracker, CommitResult, EngineError, IndexTracker, Visibility, Watermarks,
};
use crate::database::Database;
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

struct Write {
    op: Op,
    result: std::result::Result<CommitResult, EngineError>,
}
async fn writer(t: WriteTable, name: Table, seed: u64, active: Arc<AtomicUsize>) -> Vec<Write> {
    let mut rng = Random(seed);
    let mut journal = Vec::new();
    for index in 0..150 {
        for op in model::generated(name, index / 25, index, &mut rng) {
            let result = async { op.submit(&t)?.wait().await }.await;
            journal.push(Write { op, result });
        }
    }
    active.fetch_sub(1, Ordering::Release);
    journal
}
fn watermark(p: Watermarks, v: Visibility) -> u64 {
    match v {
        Visibility::RealTime => p.committed().csn,
        Visibility::Indexed => p.indexed().csn,
    }
}
struct Observation {
    case: queries::Case,
    lo: u64,
    hi: u64,
    output: oracle::Output,
    error: Option<EngineError>,
}

struct WindowProgress {
    last_checkpoint: u64,
    last_files: u64,
    start_checks: u64,
    advances: usize,
    decreases: usize,
}

impl WindowProgress {
    fn new(start_checkpoint: u64, start_files: u64, start_checks: u64) -> Self {
        Self {
            last_checkpoint: start_checkpoint,
            last_files: start_files,
            start_checks,
            advances: 0,
            decreases: 0,
        }
    }

    fn observe(&mut self, checkpoint: u64, base_files: u64) {
        self.advances += usize::from(checkpoint > self.last_checkpoint);
        self.last_checkpoint = checkpoint;
        self.decreases += usize::from(base_files < self.last_files);
        self.last_files = base_files;
    }

    fn satisfied(&self, cumulative_checks: u64) -> bool {
        self.advances >= 2
            && self.decreases > 0
            && cumulative_checks.saturating_sub(self.start_checks) >= 1
    }
}

fn observe_maintenance(
    t: &WriteTable,
    name: Table,
    c: u64,
    report: &mut Report,
    progress: &mut WindowProgress,
) -> u64 {
    let sample = t.maintenance_sample();
    let cp = t.checkpoint_sample();
    report.line(&format!(
        "sample table={} checkpoint={c} base_files={} compaction.checks={} phase={:?} \
         failure={:?} last_remote_error={:?} attempts={} builds={} target={:?} \
         waiting_for_workspace={} pause_age={:?} checkpoint_lag={} uncheckpointed_bytes={} \
         queue_time={:?} turns={} compaction_active={} compaction.paused={:?} \
         compaction.failure={:?} q_retained_bytes={}",
        name.name(),
        sample.base_files,
        sample.compaction.checks,
        cp.phase,
        cp.failure,
        cp.last_remote_error,
        cp.attempts,
        cp.builds,
        cp.target.map(|target| target.csn),
        cp.waiting_for_workspace,
        cp.pause_age,
        sample.checkpoint_lag,
        sample.uncheckpointed_bytes,
        sample.queue_time,
        sample.turns,
        sample.compaction_active,
        sample.compaction.paused,
        sample.compaction.failure,
        t.golden_retained_bytes(),
    ));
    if let Some(e) = sample.failure {
        report.item(
            "operation",
            "automatic maintenance",
            name.name(),
            &format!("{e:?}"),
            "success",
            false,
        );
    }
    progress.observe(c, sample.base_files);
    sample.compaction.checks
}

async fn run_table(
    t: &WriteTable,
    name: Table,
    seed: u64,
    report: &mut Report,
) -> Result<(Model, arrow_schema::SchemaRef)> {
    tokio::time::timeout(Duration::from_secs(120), main_phase(t, name, seed, report))
        .await
        .map_err(|_| {
            format!(
                "L2 main unresolved; progress={:?}, checkpoint={:?}",
                t.watermarks(),
                t.checkpoint_sample()
            )
        })?
}
async fn main_phase(
    t: &WriteTable,
    name: Table,
    seed: u64,
    report: &mut Report,
) -> Result<(Model, arrow_schema::SchemaRef)> {
    let mut model = Model::default();
    let initial = model::fixture(name, 10000, 5, 3);
    stages::write(t, name, "bootstrap", &initial, &mut model, report).await?;
    let schema = oracle::schema(t, name).await?;
    let active = Arc::new(AtomicUsize::new(2));
    let read = async {
        // Both writers use the public write API. Only automatic maintenance
        // can install a physical rewrite during this observation window.
        let (start, start_checks) = t.start_install_window();
        let mut seen = Vec::new();
        let mut progress = WindowProgress::new(start.checkpoint, start.files, start_checks);
        let mut latest_checks = start_checks;
        'queries: while active.load(Ordering::Acquire) > 0 || seen.is_empty() {
            for v in [Visibility::RealTime, Visibility::Indexed] {
                for mut case in queries::cases(name) {
                    // Expected errors have a separate oracle in the final exact pass.
                    if case.id.starts_with('E') {
                        continue;
                    }
                    case.req.visibility = v;
                    let lo = watermark(t.watermarks()?, v);
                    let (output, error) = oracle::actual(t, case.req.clone()).await;
                    let p = t.watermarks()?;
                    let c = p.checkpointed().csn;
                    let hi = watermark(p, v);
                    latest_checks = observe_maintenance(t, name, c, report, &mut progress);
                    seen.push(Observation {
                        case,
                        lo,
                        hi,
                        output,
                        error,
                    });
                    if active.load(Ordering::Acquire) == 0 {
                        break 'queries;
                    }
                }
            }
        }

        // Let automatic maintenance drain without starting more query sweeps.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while !progress.satisfied(latest_checks) {
            let now = tokio::time::Instant::now();
            if now >= deadline {
                break;
            }
            tokio::time::sleep_until(deadline.min(now + Duration::from_millis(25))).await;
            let c = t.watermarks()?.checkpointed().csn;
            latest_checks = observe_maintenance(t, name, c, report, &mut progress);
        }
        report.coverage(
            "L2",
            "automatic checkpoint advances >= 2",
            progress.advances,
            progress.advances >= 2,
        );
        let (window, end) = t.finish_install_window();
        if !progress.satisfied(latest_checks) {
            let sample = t.maintenance_sample();
            report.line(&format!(
                "missed automatic rewrite active={} compaction={:?}",
                sample.compaction_active, sample.compaction
            ));
        }
        report.line(&format!(
            "automatic rewrite history={:?} start={:?} end={end:?} start_checks={} end_checks={} installs={} merges={} sampled_decreases={} witnesses={:?}",
            t.identity(),
            window.start,
            window.start_checks,
            window.end_checks,
            window.rewrites,
            window.merges,
            progress.decreases,
            window.witnesses
        ));
        report.coverage(
            "L2",
            "base file count decreases",
            progress.decreases,
            progress.decreases > 0,
        );
        let checks = window.checks();
        report.coverage(
            "L2",
            "automatic compaction checks >= 1",
            checks,
            checks >= 1,
        );
        Ok::<_, Box<dyn std::error::Error + Send + Sync>>(seen)
    };
    let (left, right, seen) = tokio::join!(
        writer(t.clone(), name, seed, active.clone()),
        writer(t.clone(), name, seed ^ 0xa501, active.clone()),
        read
    );
    let mut journal = left;
    journal.extend(right);
    journal.sort_by_key(|w| w.result.as_ref().map_or(0, |r| r.original.csn));
    let mut previous = 1; // The bootstrap Put is the first commit in this history.
    for Write { op, result } in journal {
        let invalid = op.kind == Kind::Update && op.batch.num_columns() == name.keys().len();
        let label = format!(
            "stage=L2 table={} op={:?}{}",
            name.name(),
            op.kind,
            op.write_tag()
        );
        if invalid {
            report.item(
                "invalid",
                &label,
                &op.input(),
                &format!("{result:?}"),
                "InvalidInput",
                matches!(result, Err(EngineError::InvalidInput { .. })),
            );
            continue;
        }
        if let Ok(receipt) = &result {
            let csn = receipt.original.csn;
            report.item(
                "operation",
                &label,
                "revision after preceding committed write",
                &csn.to_string(),
                &(previous + 1).to_string(),
                csn == previous + 1,
            );
            previous = csn;
        }
        let expected = result
            .as_ref()
            .ok()
            .map(|r| model.apply(name, r.original.csn, &op));
        report.item(
            "write",
            &label,
            &op.input(),
            &format!("{result:?}"),
            &format!("affected={expected:?}"),
            result
                .as_ref()
                .is_ok_and(|r| Some(r.original.affected_rows) == expected),
        );
    }
    let final_i = t.watermarks()?.committed().csn;
    report.item(
        "operation",
        "L2",
        "I after replaying the write journal",
        &final_i.to_string(),
        &previous.to_string(),
        final_i == previous,
    );
    for o in seen? {
        let mut matched = None;
        let mut oracle_error = None;
        for rev in o.lo..=o.hi {
            let ctx = oracle::context(name, schema.clone(), &model.at(rev))?;
            let expected = match oracle::expected(&ctx, &o.case.req).await {
                Ok(value) => value,
                Err(e) => {
                    oracle_error = Some(e.to_string());
                    break;
                }
            };
            if expected == o.output {
                matched = Some(rev);
                break;
            }
        }
        report.item(
            "interval",
            &format!(
                "id={} table={} visibility={:?} lo={} hi={}",
                o.case.id,
                name.name(),
                o.case.req.visibility,
                o.lo,
                o.hi
            ),
            &o.case.req.sql,
            &format!("{} {:?}", o.output.preview(), o.error),
            &format!("matched model@{matched:?} oracle_error={oracle_error:?}"),
            matched.is_some() && o.error.is_none(),
        );
    }
    report.checkpoint("barrier stage=L2-final await_queryable");
    tokio::time::timeout(
        Duration::from_secs(30),
        t.await_indexed(t.watermarks()?.committed()),
    )
    .await
    .map_err(|_| {
        format!(
            "unresolved queryability barrier: {:?} {:?}",
            t.watermarks(),
            t.checkpoint_sample()
        )
    })??;
    report.checkpoint("barrier stage=L2-final exact queries");
    stages::compare(t, name, schema.clone(), &model, "L2-final", report, false).await?;
    Ok((model, schema))
}
async fn continuation(
    t: &WriteTable,
    name: Table,
    main: Result<(Model, arrow_schema::SchemaRef)>,
    report: &mut Report,
) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(90), finish_phase(t, name, main, report))
        .await
        .map_err(|_| {
            format!(
                "L2 continuation unresolved; progress={:?}, checkpoint={:?}",
                t.watermarks(),
                t.checkpoint_sample()
            )
        })?
}
async fn finish_phase(
    t: &WriteTable,
    name: Table,
    main: Result<(Model, arrow_schema::SchemaRef)>,
    report: &mut Report,
) -> Result<()> {
    let (mut model, schema) = main?;
    report.checkpoint("barrier stage=L2-continue submit");
    stages::write(
        t,
        name,
        "continue",
        &model::fixture(name, 9000, 5, 3),
        &mut model,
        report,
    )
    .await?;
    let target = t.watermarks()?.committed();
    report.checkpoint("barrier stage=L2-continue await_checkpoint");
    t.request_maintenance()?;
    // Bound observation of the service-owned maintenance request. Preserve
    // its diagnostic state if the checkpoint cannot finish.
    if tokio::time::timeout(Duration::from_secs(30), t.await_checkpointed(target))
        .await
        .map_err(|_| {
            format!(
                "continuation barrier unresolved: {:?} {:?}",
                t.watermarks(),
                t.checkpoint_sample()
            )
        })??
        .csn
        < t.watermarks()?.committed().csn
    {
        return Err("continuation checkpoint did not cover final write".into());
    }
    stages::compare(t, name, schema, &model, "L2-continue", report, false).await
}
async fn close(db: &Database<Memory>, report: &mut Report) {
    report.checkpoint("barrier stage=L2-close");
    let result = tokio::time::timeout(Duration::from_secs(45), db.close()).await;
    let ok = matches!(&result,Ok(Ok(closed)) if closed.unresolved_operation.is_none());
    report.item(
        "operation",
        "stage=L2-close",
        "close",
        &format!("{result:?}"),
        "closed without unresolved operations",
        ok,
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn continuous_writers() -> Result<()> {
    let mut ok = true;
    for seed in super::seeds() {
        for profile in ["base", "shredded"] {
            let dir = tempfile::tempdir()?;
            let c = automatic(&dir, profile);
            let db =
                Database::initialize(Arc::new(Memory::default()), c.clone(), "db".into()).await?;
            let a = create(&db, Table::Telemetry).await?;
            let b = create(&db, Table::Ledger).await?;
            let mut telemetry = Report::new("L2-telemetry", profile, seed);
            let mut ledger = Report::new("L2-ledger", profile, seed);
            let config = format!(
                "config checkpoint={:?} compaction={:?}",
                c.checkpoint, c.compaction
            );
            telemetry.line(&config);
            ledger.line(&config);
            let (left, right) = tokio::join!(
                run_table(&a, Table::Telemetry, seed, &mut telemetry),
                run_table(&b, Table::Ledger, seed, &mut ledger)
            );
            let (left, right) = tokio::join!(
                continuation(&a, Table::Telemetry, left, &mut telemetry),
                continuation(&b, Table::Ledger, right, &mut ledger)
            );
            close(&db, &mut telemetry).await;
            ok &= telemetry.finish(left);
            ok &= ledger.finish(right);
        }
    }
    assert!(
        ok,
        "see L2 reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results"
    );
    Ok(())
}

fn automatic(dir: &tempfile::TempDir, profile: &str) -> crate::common::config::KivoConfig {
    let mut c = config(dir, profile);
    c.checkpoint.interval = Duration::from_millis(50);
    c.checkpoint.trigger_bytes = 8192;
    // Cut small checkpoint batches before the writer fills a file. Repeated
    // range reads must pay for merging the resulting partial files.
    c.checkpoint.batch_rows = 512;
    c.compaction.reference_ranges = 1024;
    // Exercise packing. Optional overlap cuts can otherwise turn four files
    // into four better-clustered files and exhaust the available merge debt.
    c.compaction.max_output_files = c.compaction.fan_in / c.compaction.merge_base;
    // Keep partial purges from consuming the merge observation window.
    c.compaction.deleted_percent = 100;
    c.compaction.enabled = true;
    c.compaction.interval = Duration::from_millis(50);
    c
}

#[test]
fn window_progress_counts_only_in_window_advances_and_checks() {
    let mut progress = WindowProgress::new(3, 2, 4);
    progress.observe(3, 2);
    assert_eq!((progress.advances, progress.decreases), (0, 0));
    assert!(!progress.satisfied(4));

    progress.observe(4, 3);
    assert_eq!((progress.advances, progress.decreases), (1, 0));
    assert!(!progress.satisfied(5));

    progress.observe(5, 4);
    assert_eq!((progress.advances, progress.decreases), (2, 0));
    assert!(!progress.satisfied(5));

    progress.observe(5, 1);
    assert_eq!((progress.advances, progress.decreases), (2, 1));
    assert!(!progress.satisfied(4));
    assert!(progress.satisfied(5));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_table_controls() -> Result<()> {
    let seed = 17;
    let mut ok = true;
    for name in [Table::Ledger, Table::Telemetry] {
        let dir = tempfile::tempdir()?;
        let c = automatic(&dir, "base");
        let mut report = Report::new(&format!("L2-control-{}", name.name()), "base", seed);
        report.line(&format!(
            "config checkpoint={:?} compaction={:?}",
            c.checkpoint, c.compaction
        ));
        let db = Database::initialize(Arc::new(Memory::default()), c, "db".into()).await?;
        let t = create(&db, name).await?;
        let main = run_table(&t, name, seed, &mut report).await;
        let r = continuation(&t, name, main, &mut report).await;
        close(&db, &mut report).await;
        ok &= report.finish(r);
    }
    assert!(
        ok,
        "see L2-control reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results"
    );
    Ok(())
}
