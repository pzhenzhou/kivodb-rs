//! Ownership probes used at the writer's explicit Close and DROP boundaries.
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

use memmap2::Mmap;

use super::directory::ChargedLayer;
use super::{BbtreeDirectory, ExactResources, tests};
use crate::api::LogIdentity;
use crate::index::exact::{ExactMutation, Generation};
use crate::object_store;
use crate::storage::analytics::{ObjectKind, ObjectRef};

pub(crate) struct Fixture {
    pub directory: BbtreeDirectory,
    pub probe: Probe,
}

struct InstalledFile {
    path: PathBuf,
    bytes: Vec<u8>,
}

pub(crate) struct Probe {
    mappings: Vec<Weak<Mmap>>,
    layers: Vec<Weak<ChargedLayer>>,
    resources: Arc<ExactResources>,
    installed: Vec<InstalledFile>,
    private: Vec<PathBuf>,
    installed_bytes: u64,
}
impl Probe {
    pub(crate) fn assert_released(&self) {
        assert!(
            self.mappings
                .iter()
                .all(|mapping| mapping.upgrade().is_none())
        );
        assert!(self.layers.iter().all(|layer| layer.upgrade().is_none()));
        assert_eq!(self.resources.memory_bytes().unwrap(), 0);
        assert!(self.private.iter().all(|path| !path.exists()));
    }

    pub(crate) fn assert_installed_retained(&self) {
        for file in &self.installed {
            assert_eq!(fs::read(&file.path).unwrap(), file.bytes);
        }
        assert_eq!(
            self.resources.disk.used("exact local shards"),
            self.installed_bytes
        );
    }

    pub(crate) fn assert_disk_released(&self) {
        assert_eq!(self.resources.disk.used("exact local shards"), 0);
    }
}

pub(crate) fn fixture(
    path: &Path,
    identity: LogIdentity,
    resources: Arc<ExactResources>,
) -> Fixture {
    let entries: Vec<_> = (0..128)
        .map(|number| ExactMutation {
            key: tests::key(number, 16),
            value: Some(tests::location(1, number)),
        })
        .collect();
    let mut base = BbtreeDirectory::from_entries(
        identity,
        Generation(1),
        path.into(),
        resources.clone(),
        &entries,
    )
    .unwrap();
    let bytes = base.shard_payload(0);
    let object = Arc::new(
        ObjectRef::new(
            "rust-analytics-1/checkpoint/release/pk-shard-0".into(),
            "v1".into(),
            bytes.len() as u64,
            object_store::digest(bytes),
            ObjectKind::PkShard,
        )
        .unwrap(),
    );
    base.bind_shards(vec![object]).unwrap();
    base.install_local().unwrap();
    let installed = [
        base.shards[0].path().to_path_buf(),
        path.join("installed.json"),
    ]
    .into_iter()
    .map(|path| {
        let bytes = fs::read(&path).unwrap();
        InstalledFile { path, bytes }
    })
    .collect();
    let installed_bytes = resources.disk.used("exact local shards");
    let changes = [ExactMutation {
        key: tests::key(0, 16),
        value: None,
    }];
    // A private rewrite retains the installed predecessor through remote.shards.
    // Close must drop both mappings but unlink only the unpublished output.
    let mut view = base
        .updated(Generation(2), &changes)
        .unwrap()
        .rewrite()
        .unwrap()
        .directory;
    drop(base);
    for generation in 3..=6 {
        view = view.updated(Generation(generation), &changes).unwrap();
    }
    assert_eq!(view.layer_counts(), (1, 1));
    assert_eq!(view.shards.len(), 1);
    assert_eq!(view.remote.shards.len(), 1);
    let mappings = view
        .shards
        .iter()
        .chain(view.remote.shards.iter().map(|stored| &stored.local))
        .map(|shard| shard.mapping_probe())
        .collect();
    let layers = view
        .tier
        .iter()
        .chain(&view.deltas)
        .map(Arc::downgrade)
        .collect();
    let private = view
        .shards
        .iter()
        .map(|shard| shard.path().to_path_buf())
        .collect();
    assert!(resources.memory_bytes().unwrap() > 0);
    assert!(resources.disk.used("exact local shards") > installed_bytes);
    Fixture {
        directory: view,
        probe: Probe {
            mappings,
            layers,
            resources,
            installed,
            private,
            installed_bytes,
        },
    }
}
