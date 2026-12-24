//! Controlled interleaving of real compaction encoding and checkpoint publication.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex, mpsc};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio::time;

use super::analytics_checkpoint_tests::compaction_flush_values;
use super::publication_tests::{Memory, create_table, packing_config};
use super::tests::batch;
use crate::api::{IndexTracker, ServiceLifecycle, Writer};
use crate::common::identity::TableHistory;
use crate::database::Database;

struct Hold {
    entered: oneshot::Sender<TableHistory>,
    release: mpsc::Receiver<()>,
}

// Each fixture has its own directory. Only its first fully written data file pauses.
static HOLDS: LazyLock<Mutex<HashMap<PathBuf, Hold>>> = LazyLock::new(Mutex::default);

pub(crate) fn after_sync(directory: &Path, identity: &TableHistory) {
    let hold = HOLDS.lock().unwrap().remove(directory);
    if let Some(hold) = hold {
        hold.entered.send(identity.clone()).unwrap();
        hold.release.recv_timeout(Duration::from_secs(30)).unwrap();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Schedule {
    SameHistory,
    CrossHistory,
    ReleasedFirst,
}

async fn compete(schedule: Schedule) {
    let dir = tempfile::tempdir().unwrap();
    let mut config = packing_config(&dir);
    config.compaction.fan_in = 2;
    config.checkpoint.interval = Duration::ZERO;
    config.write.maintenance_bytes += config.compaction.memory_bytes;
    assert_eq!(config.analytics_write.jobs, 1);
    let path = Path::new(&config.checkpoint.directory).join("compaction-files");
    let db = Database::initialize(Arc::new(Memory::default()), config, "db".into())
        .await
        .unwrap();
    let holder = create_table(&db, "holder").await;
    let publisher = if schedule == Schedule::CrossHistory {
        create_table(&db, "publisher").await
    } else {
        holder.clone()
    };
    compaction_flush_values(&holder, vec![1, 2]).await;
    compaction_flush_values(&holder, vec![3, 4]).await;
    let put = publisher.put(batch(vec![100])).await.unwrap();
    publisher.await_indexed(put.commit_point()).await.unwrap();
    let before = publisher.watermarks().unwrap().checkpointed().csn;
    holder.set_compaction_enabled(true).unwrap();

    let (release, wait_release) = mpsc::channel();
    let (entered, wait_entered) = oneshot::channel();
    HOLDS.lock().unwrap().insert(
        path.clone(),
        Hold {
            entered,
            release: wait_release,
        },
    );
    let compaction = holder.request_compaction().unwrap();
    let actual = tokio::select! {
        entered = time::timeout(Duration::from_secs(15), wait_entered) => entered.unwrap().unwrap(),
        done = compaction.clone().wait() => panic!("no encoded compaction output: {done:?}"),
    };
    let ledger = publisher.inner.service.resources.clone();
    assert_eq!(actual, *holder.identity());
    assert_eq!(ledger.used("file encoding jobs"), 1);
    let wait = compaction.wait();
    tokio::pin!(wait);
    if schedule == Schedule::ReleasedFirst {
        release.send(()).unwrap();
        wait.as_mut().await.unwrap();
        assert_eq!(ledger.used("file encoding jobs"), 0);
    }
    let checkpoint = publisher.request_checkpoint().unwrap();
    let observer = checkpoint.clone();
    let original = checkpoint.wait();
    tokio::pin!(original);
    if schedule != Schedule::ReleasedFirst {
        tokio::select! {
            registered = time::timeout(Duration::from_secs(10), async {
                while crate::resources::encoding::waiters(&ledger) != 1 {
                    tokio::task::yield_now().await;
                }
            }) => registered.expect("encoding waiter must register"),
            result = &mut original => panic!("checkpoint completed before grant: {result:?}"),
        }
        let mut cancelled = Box::pin(observer.wait());
        assert!(futures_util::poll!(&mut cancelled).is_pending());
        drop(cancelled);
        assert_eq!(crate::resources::encoding::waiters(&ledger), 1);
        assert_eq!(publisher.watermarks().unwrap().checkpointed().csn, before);
        let closing = holder.close();
        tokio::pin!(closing);
        if schedule == Schedule::CrossHistory {
            assert!(futures_util::poll!(&mut closing).is_pending());
            assert!(holder.inner.close_done.borrow().is_none());
        }
        release.send(()).unwrap();
        let failure = wait.as_mut().await.unwrap_err();
        if schedule == Schedule::SameHistory {
            assert!(matches!(
                failure,
                crate::domain::error::EngineError::ResourceExhausted {
                    resource: "checkpoint encoder reserve"
                }
            ));
        } else {
            assert!(matches!(failure, crate::domain::error::EngineError::Closed));
        }
        if schedule == Schedule::CrossHistory {
            let report = closing.await.unwrap();
            assert!(report.failures.is_empty() && report.unresolved_publications.is_empty());
        }
    }
    let ready = original.await.unwrap();
    let publication = publisher.publish_checkpoint().unwrap();
    assert_eq!(
        Some(&publication.publication_id),
        ready.publication.as_ref()
    );
    let installed = publication.wait().await.unwrap();
    assert_eq!(installed, ready.target);
    assert_eq!(installed, put.commit_point());
    assert_eq!(publisher.watermarks().unwrap().checkpointed(), installed);
    assert_eq!(crate::resources::encoding::waiters(&ledger), 0);
    assert_eq!(ledger.used("file encoding jobs"), 0);
    println!(
        "first ticket installed {schedule:?} C={before}->{} jobs=0",
        installed.csn
    );
    publisher.discard_local_checkpoint().await.unwrap();
    let report = db.close().await.unwrap();
    println!(
        "installed C={} db close={report:?} jobs={} scratch={} temporary={} metadata={}",
        put.original.csn,
        ledger.used("file encoding jobs"),
        ledger.used("file scratch"),
        ledger.used("file temporary"),
        ledger.used("file metadata")
    );
    assert!(report.unresolved_operation.is_none());
    drop((db, publisher, holder));
    println!(
        "after last table and database handles drop: metadata={}",
        ledger.used("file metadata")
    );
    for name in [
        "file encoding jobs",
        "file scratch",
        "file temporary",
        "file metadata",
    ] {
        assert_eq!(ledger.used(name), 0, "{name}");
    }
}

// Blocking Vortex work and the competing maintenance owner execute concurrently.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn same_history() {
    compete(Schedule::SameHistory).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cross_history() {
    compete(Schedule::CrossHistory).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn released_first() {
    compete(Schedule::ReleasedFirst).await;
}
