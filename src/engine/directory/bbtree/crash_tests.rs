//! Real process death bypasses RAII and leaves durable private artifacts behind.
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{self, Command};
use std::sync::Arc;
use std::{env, fs};

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;

use super::budget::ExactResources;
use super::directory::BbtreeDirectory;
use super::persist::{self, Remote};
use super::recover::{Request, Source};
use super::tests;
use crate::common::config::{ArtifactCaps, ExactConfig};
use crate::directory::{ExactDirectory, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;
use crate::format::{ObjectKind, ObjectRef};
use crate::object_store;

const CAPS: ArtifactCaps = ArtifactCaps {
    encoded: 32 << 20,
    decoded: 64 << 20,
};
const CHILD: &str = "KIVO_EXACT_CRASH_ROOT";
thread_local! {
    static TIER_REMAINING: Cell<Option<usize>> = const { Cell::new(None) };
}

pub(super) fn tier_entry() {
    TIER_REMAINING.with(|remaining| {
        if let Some(count) = remaining.get() {
            assert!(count > 0);
            if count == 1 {
                process::exit(86);
            }
            remaining.set(Some(count - 1));
        }
    });
}

struct Objects(PathBuf);
impl Objects {
    fn add(&self, name: &str, kind: ObjectKind, bytes: Vec<u8>) -> Arc<ObjectRef> {
        fs::write(self.0.join(name), &bytes).unwrap();
        Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/checkpoint/crash/{name}"),
                "v1".into(),
                bytes.len() as u64,
                object_store::digest(&bytes),
                kind,
            )
            .unwrap(),
        )
    }
}
impl Source for Objects {
    fn reserve(&self, _: u64) -> Result<crate::resources::Retained, EngineError> {
        Ok(crate::resources::Retained::new(()))
    }

    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>> {
        Box::pin(async move {
            let name = object.key().rsplit('/').next().unwrap();
            let bytes = fs::read(self.0.join(name)).unwrap();
            assert_eq!(object_store::digest(&bytes), *object.digest());
            Ok(bytes.into())
        })
    }
}

fn mutations(generation: u64, width: usize) -> Vec<ExactMutation> {
    // The middle shard stays unchanged, so rewrite needs two separate outputs.
    (0..192)
        .filter(|number| *number < 64 || *number >= 128)
        .map(|number| ExactMutation {
            key: tests::key(number, width),
            value: if (number + generation).is_multiple_of(7) {
                None
            } else {
                Some(tests::location(generation, number))
            },
        })
        .collect()
}
fn apply(model: &mut BTreeMap<EncodedKey, ExactLocation>, mutations: &[ExactMutation]) {
    for mutation in mutations {
        if let Some(value) = &mutation.value {
            model.insert(mutation.key.clone(), value.clone());
        } else {
            model.remove(&mutation.key);
        }
    }
}
fn model(width: usize) -> BTreeMap<EncodedKey, ExactLocation> {
    let mut model = (0..192)
        .map(|number| (tests::key(number, width), tests::location(1, number)))
        .collect();
    for generation in 2..=7 {
        apply(&mut model, &mutations(generation, width));
    }
    model
}
fn assert_model(view: &BbtreeDirectory, expected: &BTreeMap<EncodedKey, ExactLocation>) {
    let actual = view
        .scan_prefix(&[], 1 << 20)
        .map(|entry| {
            let entry = entry.unwrap();
            (entry.key, entry.value)
        })
        .collect::<BTreeMap<_, _>>();
    assert_eq!(&actual, expected);
    let keys: Vec<_> = (0..193)
        .map(|number| tests::key(number, expected.keys().next().unwrap().as_bytes().len()))
        .collect();
    assert_eq!(
        view.lookup_batch(&keys, 1 << 20).unwrap(),
        keys.iter()
            .map(|key| expected.get(key).cloned())
            .collect::<Vec<_>>()
    );
}
fn paths(path: &Path) -> BTreeSet<PathBuf> {
    fs::read_dir(path)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .collect()
}
fn fixture(root: &Path, width: usize) {
    fs::create_dir(root.join("objects")).unwrap();
    let objects = Objects(root.join("objects"));
    let mut base = BbtreeDirectory::empty(
        tests::history(0),
        Generation(1),
        root.join("exact"),
        ExactResources::new(ExactConfig::default()).unwrap(),
    );
    for start in [0, 64, 128] {
        let entries: Vec<_> = (start..start + 64)
            .map(|number| {
                (
                    tests::key(number, width).as_bytes().to_vec(),
                    base.files
                        .encode(Some(&tests::location(1, number)))
                        .unwrap(),
                )
            })
            .collect();
        base.shards.push(
            base.resources
                .build_shard(&base.directory, &entries)
                .unwrap(),
        );
    }
    let shards = (0..3)
        .map(|index| {
            objects.add(
                &format!("pk-shard-{index}"),
                ObjectKind::PkShard,
                base.shard_payload(index).to_vec(),
            )
        })
        .collect();
    base.bind_shards(shards).unwrap();
    base.remote.snapshot = Some(objects.add(
        "pk-index",
        ObjectKind::PkIndex,
        base.snapshot_bytes(1, CAPS).unwrap(),
    ));
    for generation in 2..=7 {
        let changes = mutations(generation, width);
        base.remote.deltas.push(
            objects.add(
                &format!("pk-delta-{generation}"),
                ObjectKind::PkDelta,
                persist::delta(
                    &tests::history(0),
                    Generation(generation - 1),
                    Generation(generation),
                    generation,
                    &changes,
                    CAPS,
                )
                .unwrap(),
            ),
        );
        base = base.updated(Generation(generation), &changes).unwrap();
    }
    assert_eq!(base.layer_counts(), (3, 1));
    assert_model(&base, &model(width));
    base.install_local().unwrap();
    fs::write(
        root.join("remote.json"),
        serde_json::to_vec(&base.remote).unwrap(),
    )
    .unwrap();
}
async fn reopen(root: &Path) -> BbtreeDirectory {
    let remote: Remote =
        serde_json::from_slice(&fs::read(root.join("remote.json")).unwrap()).unwrap();
    Request {
        identity: tests::history(0),
        generation: 7,
        checkpoint: 7,
        remote,
        directory: root.join("exact"),
        resources: ExactResources::new(ExactConfig::default()).unwrap(),
        caps: CAPS,
        work: Arc::new(Semaphore::new(1)),
    }
    .load(&Objects(root.join("objects")))
    .await
    .unwrap()
}
#[tokio::test]
async fn crash_child() {
    let Some(root) = env::var_os(CHILD) else {
        return;
    };
    let root = PathBuf::from(root);
    let view = reopen(&root).await;
    let width = env::var("KIVO_EXACT_WIDTH").unwrap().parse().unwrap();
    match env::var("KIVO_EXACT_CRASH").unwrap().as_str() {
        "tier" => {
            // 128 inputs exist. Exit while the first dense chunk is being filled.
            TIER_REMAINING.with(|remaining| remaining.set(Some(64)));
            view.updated(Generation(8), &mutations(8, width)).unwrap();
        }
        "rewrite" => {
            let _unfinished = view
                .rewrite_with(|completed| {
                    if completed == 1 {
                        process::exit(86);
                    }
                    Ok(())
                })
                .unwrap();
        }
        other => panic!("unknown crash point {other}"),
    }
    panic!("crash hook was not reached");
}
async fn crash_and_reopen(point: &str) {
    for width in [16, 257] {
        let temp = tempfile::tempdir().unwrap();
        fixture(temp.path(), width);
        let path = temp.path().join("exact");
        let installed = fs::read(path.join("installed.json")).unwrap();
        let before = paths(&path);
        let child_root = temp.path().to_path_buf();
        let point = point.to_owned();
        let child_point = point.clone();
        let status = tokio::task::spawn_blocking(move || {
            Command::new(env::current_exe().unwrap())
                .args([
                    "--exact",
                    "directory::bbtree::crash_tests::crash_child",
                    "--nocapture",
                ])
                .env(CHILD, child_root)
                .env("KIVO_EXACT_CRASH", child_point)
                .env("KIVO_EXACT_WIDTH", width.to_string())
                .status()
                .unwrap()
        })
        .await
        .unwrap();
        assert_eq!(status.code(), Some(86));
        assert_eq!(fs::read(path.join("installed.json")).unwrap(), installed);
        if point == "rewrite" {
            assert_eq!(paths(&path).difference(&before).count(), 1);
        }
        let reopened = reopen(temp.path()).await;
        assert_eq!(
            paths(&path),
            before,
            "recovery must remove private rewrite outputs"
        );
        let mut expected = model(width);
        assert_model(&reopened, &expected);
        let changes = mutations(8, width);
        apply(&mut expected, &changes);
        let next = reopened.updated(Generation(8), &changes).unwrap();
        assert_eq!(next.layer_counts(), (1, 1));
        assert_model(&next.rewrite().unwrap().directory, &expected);
    }
}
#[tokio::test]
async fn tier_rebuild_process_crash_recovers_published_model() {
    crash_and_reopen("tier").await;
}
#[tokio::test]
async fn shard_rewrite_process_crash_recovers_published_model() {
    crash_and_reopen("rewrite").await;
}
