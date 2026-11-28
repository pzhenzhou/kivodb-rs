//! Recovery uses a durable client journal. The parent reconstructs committed rows by revision.
use std::collections::BTreeMap;
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{self, Command};

use serde::{Deserialize, Serialize};

use super::model::{self, Model};
use super::report::Report;
use super::{Result, Table, checkpoint, config, create, oracle, stages};
use crate::api::{
    CheckpointTracker, LogIdentity, OperationId, OperationResult, OperationState, OperationTracker,
    QueryableTracker,
};
use crate::common::config::KivoConfig;
use crate::database::Database;
use crate::write::WriteTable;
use crate::write::recovery_tests::Disk;

#[derive(Serialize, Deserialize)]
enum Entry {
    Intent(usize),
    Accepted(usize, String),
    Confirmed(usize, OperationResult),
}
fn log(file: &mut File, entry: Entry) -> Result<()> {
    serde_json::to_writer(&mut *file, &entry)?;
    file.write_all(b"\n")?;
    file.sync_data()?;
    Ok(())
}
fn operation(index: usize, seed: u64) -> model::Op {
    model::fixture(
        Table::Telemetry,
        if index < 32 { index % 8 } else { index },
        5,
        (seed as usize).wrapping_add(index),
    )
}
async fn submit(
    t: &WriteTable,
    file: &mut File,
    index: usize,
    seed: u64,
    observe: bool,
) -> Result<()> {
    log(file, Entry::Intent(index))?;
    let ticket = operation(index, seed).submit(t)?;
    log(
        file,
        Entry::Accepted(index, ticket.operation_id().to_string()),
    )?;
    if observe {
        let receipt = ticket.wait().await?;
        log(file, Entry::Confirmed(index, receipt.original))?;
    }
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn child() -> Result<()> {
    let Some(root) = env::var_os("KIVODB_GOLDEN_CHILD") else {
        return Ok(());
    };
    let root = Path::new(&root);
    let c: KivoConfig = serde_json::from_slice(&fs::read(root.join("config"))?)?;
    let id: LogIdentity = serde_json::from_slice(&fs::read(root.join("identity"))?)?;
    let seed = env::var("KIVODB_GOLDEN_CHILD_SEED")?.parse()?;
    let db = Database::open(Disk::new(root), c, "db".into()).await?;
    let t = db.writer(&id)?;
    let mut file = OpenOptions::new().append(true).open(root.join("journal"))?;
    match env::var("KIVODB_GOLDEN_ACTION")?.as_str() {
        "mid_write" => {
            submit(&t, &mut file, 32, seed, false).await?;
            // A later receipt proves the preceding accepted write has completed,
            // while its own ticket remains unobserved in the client journal.
            submit(&t, &mut file, 33, seed, true).await?;
            for index in 34..44 {
                submit(&t, &mut file, index, seed, false).await?;
            }
            process::exit(86)
        }
        "history" => {
            for index in 32..40 {
                submit(&t, &mut file, index, seed, true).await?;
            }
            create(&db, Table::Ledger).await?;
        }
        "checkpoint" => checkpoint(&t).await?,
        "compaction" => {
            t.set_compaction_enabled(true)?;
            let ready = t.request_compaction()?.wait().await?;
            if ready.compaction.is_some() && ready.publication.is_some() {
                t.publish_checkpoint()?.wait().await?;
            }
        }
        "reclaim" => {
            t.request_maintenance()?;
            t.await_checkpoint(t.progress()?.ingested()).await?;
            // Bounded wait for the reclaim hook, independent of result correctness.
            let target = t.progress()?.checkpoint().revision;
            tokio::time::timeout(std::time::Duration::from_secs(20), async {
                while t.maintenance_sample().reclaimed_through < target {
                    tokio::task::yield_now().await;
                }
            })
            .await?;
        }
        "reopen" => {}
        other => return Err(format!("unknown child action {other}").into()),
    }
    db.close().await?;
    Ok(())
}

async fn scenario(action: &str, point: &str, seed: u64, report: &mut Report) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let c = config(&dir, "base");
    let objects = Disk::new(root);
    let db = Database::initialize(objects.clone(), c.clone(), "db".into()).await?;
    let t = create(&db, Table::Telemetry).await?;
    let id = t.identity().clone();
    let mut file = File::create(root.join("journal"))?;
    for index in 0..32 {
        submit(&t, &mut file, index, seed, true).await?;
        if index == 15 && matches!(action, "reopen" | "compaction") {
            checkpoint(&t).await?;
        }
    }
    if action == "compaction" {
        checkpoint(&t).await?;
    }
    db.close().await?;
    drop(file);
    fs::write(root.join("config"), serde_json::to_vec(&c)?)?;
    fs::write(root.join("identity"), serde_json::to_vec(&id)?)?;
    let status = Command::new(env::current_exe()?)
        .args(["--exact", "golden::crash::child", "--nocapture"])
        .env("KIVO_RECOVERY_CRASH", point)
        .env("KIVODB_GOLDEN_CHILD", root)
        .env("KIVODB_GOLDEN_CHILD_SEED", seed.to_string())
        .env("KIVODB_GOLDEN_ACTION", action)
        .output()?;
    report.coverage(
        point,
        "child exit code 86",
        status.status.code(),
        status.status.code() == Some(86),
    );
    if status.status.code() != Some(86) {
        report.line(&String::from_utf8_lossy(&status.stderr));
    }
    let db = Database::open(objects, c, "db".into()).await?;
    let t = db.writer(&id)?;
    t.await_queryable(t.progress()?.ingested()).await?;
    let mut confirmed = BTreeMap::new();
    let mut accepted = BTreeMap::new();
    for line in BufReader::new(File::open(root.join("journal"))?).lines() {
        match serde_json::from_str(&line?)? {
            Entry::Confirmed(index, result) => {
                confirmed.insert(index, result);
            }
            Entry::Accepted(index, op) => {
                accepted.insert(index, OperationId::new(op)?);
            }
            Entry::Intent(_) => {}
        }
    }
    let mut commits = Vec::new();
    for (index, id) in accepted {
        let expected = confirmed.get(&index);
        let state = t.resolve_operation(id.clone()).await?.state;
        let pass = match &state {
            OperationState::Committed(found) => {
                commits.push((found.result.original.clone(), index));
                found.result.operation == id
                    && found.result.identity == *t.identity()
                    && expected.is_none_or(|r| *r == found.result.original)
            }
            OperationState::NotCommitted => expected.is_none(),
            OperationState::Pending => false,
        };
        report.item(
            "resolve",
            &format!(
                "stage={point} operation={id:?} journal={}",
                if expected.is_some() {
                    "confirmed"
                } else {
                    "unconfirmed"
                }
            ),
            &format!("index={index}"),
            &format!("{state:?}"),
            &format!("{expected:?} or committed-or-not-committed for unconfirmed"),
            pass,
        );
    }
    let mut model = Model::default();
    commits.sort_by_key(|(r, _)| r.revision);
    for (r, index) in commits {
        let op = operation(index, seed);
        let count = model.apply(Table::Telemetry, r.revision, &op);
        report.item(
            "write",
            &format!("stage={point}{}", op.write_tag()),
            &op.input(),
            &format!("{r:?}"),
            &format!("affected={count}"),
            count == r.affected_rows,
        );
    }
    let schema = oracle::schema(&t, Table::Telemetry).await?;
    stages::compare(
        &t,
        Table::Telemetry,
        schema.clone(),
        &model,
        point,
        report,
        false,
    )
    .await?;
    for index in 50..54 {
        stages::write(
            &t,
            Table::Telemetry,
            "continue",
            &operation(index, seed),
            &mut model,
            report,
        )
        .await?;
    }
    checkpoint(&t).await?;
    stages::compare(
        &t,
        Table::Telemetry,
        schema,
        &model,
        "L3-continue",
        report,
        false,
    )
    .await?;
    db.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn recovery() {
    let seed = super::seeds()[0];
    let mut ok = true;
    for (action, points) in [
        (
            "history",
            &["before_history_publish", "after_history_publish"][..],
        ),
        ("checkpoint", &["before_cas", "after_cas", "after_install"]),
        ("compaction", &["before_cas", "after_cas", "after_install"]),
        ("reclaim", &["before_reclaim", "after_reclaim"][..]),
        (
            "reopen",
            &["during_replay", "before_finish", "after_finish"],
        ),
    ] {
        for point in points {
            let mut report = Report::new(&format!("L3-{action}-{point}"), "base", seed);
            let result = scenario(action, point, seed, &mut report).await;
            ok &= report.finish(result);
        }
    }
    assert!(
        ok,
        "see L3 reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mid_write() {
    let seed = super::seeds()[0];
    let mut report = Report::new("L3-mid_write-mid_write", "base", seed);
    let result = scenario("mid_write", "mid_write", seed, &mut report).await;
    assert!(report.finish(result), "see L3-mid_write-mid_write report");
}
