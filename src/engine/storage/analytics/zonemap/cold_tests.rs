use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::*;
use crate::common::config::{AnalyticsFormatLimits, FileWriteConfig};
use crate::domain::error::EngineError;
use crate::format::page::{LeafValue, VerifiedPage};
use crate::format::{DirectoryKind, PageRef, PageSchema};
use crate::object_store::{
    MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey, ObjectVersion,
    ReadTarget, VerifiedBytes, WriteCondition, digest,
};
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::pack::PackProposal;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{Mutation, PageSet, Tree};
#[derive(Default)]
struct Store {
    page_cap: Option<ArtifactCaps>,
    objects: Mutex<HashMap<ObjectKey, Object>>,
    pages: Mutex<PageSet>,
    reads: Mutex<Vec<(String, u64)>>,
    active: AtomicUsize,
    peak: AtomicUsize,
}
impl Store {
    fn save(&self, name: &str, bytes: Vec<u8>) -> Arc<ObjectRef> {
        let key = ObjectKey::new(format!("rust-analytics-1/checkpoint/cold/{name}")).unwrap();
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion("v1".into()),
            length: bytes.len() as u64,
            sha256: object_store::digest(&bytes),
        };
        let reference = Arc::new(
            ObjectRef::new(
                key.as_str().into(),
                "v1".into(),
                identity.length,
                identity.sha256,
                ObjectKind::FileMetadata,
            )
            .unwrap(),
        );
        self.objects.lock().unwrap().insert(
            key,
            Object {
                identity,
                bytes: ObjectBytes::new(bytes, usize::MAX).unwrap(),
            },
        );
        reference
    }
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, limit: usize) -> Result<Object, ObjectError> {
        let active = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(active, Ordering::SeqCst);
        tokio::task::yield_now().await;
        self.active.fetch_sub(1, Ordering::SeqCst);
        let object = self
            .objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)?;
        assert!(object.bytes.len() <= limit);
        let ReadTarget::Pinned(expected) = target else {
            panic!("cold load must pin identity")
        };
        assert_eq!(expected, object.identity);
        let mut reads = self.reads.lock().unwrap();
        if expected.key.as_str().contains("zonemap-shard") {
            assert!(
                reads.iter().any(|(key, _)| key.ends_with("zonemap-index")),
                "shards depend on the completed index read"
            );
        }
        reads.push((expected.key.as_str().into(), expected.length));
        Ok(object)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(&key) {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(format!("v{}", objects.len())),
            length: bytes.len() as u64,
            sha256: digest(bytes.as_slice()),
        };
        objects.insert(
            key,
            Object {
                identity: identity.clone(),
                bytes: ObjectBytes::new(bytes.as_slice().to_vec(), usize::MAX)?,
            },
        );
        Ok(identity)
    }

    async fn close(&self) {}
}
impl DataObjects for Store {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(key, bytes.bytes().clone(), WriteCondition::IfAbsent)
            .await
    }

    async fn verify_data(
        &self,
        _: ObjectKey,
        _: u64,
        _: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        unreachable!()
    }
}
impl PageSource for Store {
    fn load(
        &self,
        r: PageRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async move {
            let pages = self.pages.lock().unwrap();
            Ok(r.references
                .iter()
                .map(|p| pages.get(p).unwrap().clone())
                .collect())
        })
    }
}
impl Store {
    async fn publish(
        self: &Arc<Self>,
        kind: DirectoryKind,
        changes: Vec<Mutation>,
        prior: Option<Arc<PageRef>>,
    ) -> Option<Arc<PageRef>> {
        if changes.is_empty() {
            return None;
        }
        let mut limits = AnalyticsFormatLimits::reader_limits();
        if let Some(cap) = self.page_cap {
            limits.directory_page = cap;
        }
        Roots::limit_pack(
            &mut limits,
            ArtifactCaps {
                encoded: 4 << 20,
                decoded: 4 << 20,
            },
        );
        let mut binding = PageSchema {
            directory: kind,
            table: "t".into(),
            history: "h".into(),
            level: 0,
            comparator: digest(b"kivodb.file-key/1"),
        };
        let tree = if let Some(root) = prior {
            let pages = self.pages.lock().unwrap();
            binding.level = pages.get(&root).unwrap().binding().level;
            Tree::reopen(binding.clone(), root, limits.clone()).unwrap()
        } else {
            Tree::empty(binding.clone(), limits.clone()).unwrap()
        };
        let candidate = tree
            .apply(&changes, &self.pages.lock().unwrap(), 128 << 20)
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let writer = FileWriter::new(
            self.clone(),
            Arc::default(),
            FileWriteConfig::default(),
            dir.path().into(),
            crate::common::identity::TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
        )
        .unwrap();
        let packed = PackProposal::new(candidate)
            .unwrap()
            .finish(&writer)
            .await
            .unwrap();
        if changes.len() == 1 && tree.binding().level > 0 {
            assert!(packed.new_pages.len() <= usize::from(tree.binding().level) + 2);
            assert!(packed.replaced.len() < self.pages.lock().unwrap().len());
        }
        for page in packed.new_pages {
            let objects = self.objects.lock().unwrap();
            let pack = &objects[&ObjectKey::new(page.pack().object().key()).unwrap()];
            binding.level = (0..32)
                .find(|&level| {
                    let mut b = binding.clone();
                    b.level = level;
                    crate::format::schema_identity(&crate::format::page_schema(&b).unwrap())
                        .unwrap()
                        == *page.schema()
                })
                .unwrap();
            let range = page.range();
            let bytes = Bytes::copy_from_slice(
                &pack.bytes.as_slice()[range.offset() as usize..range.end() as usize],
            );
            let decoded = VerifiedPage::decode(
                page,
                bytes,
                binding.clone(),
                tree.key_cap(),
                limits.directory_page,
            )
            .unwrap();
            self.pages.lock().unwrap().insert(decoded);
        }
        packed.root
    }
}
#[tokio::test(start_paused = true)]
async fn cold_paged_file_metadata_has_bounded_waves() {
    let dir = tempfile::tempdir().unwrap();
    let resources = crate::directory::bbtree::ExactResources::new(Default::default()).unwrap();
    let mut prior = None;
    for count in [100, 10000, 16384, 32768] {
        let (loaded, metrics, store, expected, shard_count) =
            cold_snapshot(count, 1024, &resources, &dir).await;
        assert_eq!(loaded.directory.len(), count as usize);
        assert_eq!(loaded.directory.resident_shards(), 0);
        let retained = loaded.directory.lookup_bytes();
        eprintln!("files={count} retained_lookup_bytes={retained}");
        if count >= 16384 {
            assert_eq!(*prior.get_or_insert(retained), retained);
        }
        assert_eq!(metrics.dependency_layers, 3);
        assert_eq!(metrics.gets, 2 + shard_count);
        assert_eq!(metrics.bytes, expected);
        assert_eq!(metrics.waves, 1 + shard_count.div_ceil(4));
        let reads = store.reads.lock().unwrap();
        assert_eq!(reads.len(), metrics.gets);
        assert_eq!(reads.iter().map(|(_, n)| n).sum::<u64>(), metrics.bytes);
        assert!(store.peak.load(Ordering::SeqCst) <= 4);
        eprintln!(
            "S3 cold files={count} dependency_layers={} GET={} bytes={} waves={} peak={}",
            metrics.dependency_layers,
            metrics.gets,
            metrics.bytes,
            metrics.waves,
            store.peak.load(Ordering::SeqCst)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn sparse_generation_crosses_flat_directory_limits_and_traces_every_pack() {
    use crate::storage::analytics::zonemap::DirectoryCursor;
    const FILES: u64 = 25_009;
    let mut config = crate::common::config::KivoConfig::default();
    config.gc.enabled = true;
    config.resources.memory_limit = Some(512 << 20);
    config.resources.local_disk_space = Some(8 << 30);
    config.resolve_resources().unwrap();
    let gc = config.gc.graph_ipc();
    assert_eq!(gc.encoded, 4 << 20);
    let dir = tempfile::tempdir().unwrap();
    let resources = crate::directory::bbtree::ExactResources::new(config.exact.clone()).unwrap();
    let project = || resources.projection_writer(dir.path());
    let store = Arc::new(Store::default());
    let layout = layout();
    let mut shards = Vec::new();
    let mut edits = Vec::new();
    for start in (0..FILES).step_by(32) {
        let entries = (start..(start + 32).min(FILES))
            .map(|i| entry(i, i, i))
            .collect::<Vec<_>>();
        let shard = Shard::build(&layout, &entries).unwrap();
        let object = store.save(
            &format!("zonemap-shard-{start}"),
            shard.encode(caps()).unwrap(),
        );
        let stored = StoredShard {
            object: object.clone(),
            shard: Arc::new(shard),
        };
        edits.push(Mutation {
            key: stored.shard.key(0).unwrap().directory_key(),
            value: Some(stored.leaf().unwrap()),
            expected: Default::default(),
        });
        shards.push(object);
    }
    let files = store.publish(DirectoryKind::Files, edits, None).await;
    let mut prior = None;
    let mut prior_page = None;
    for (generation, count) in [(1, 0), (2, 1), (3, FILES), (4, FILES)] {
        let changed = match generation {
            3 => 1..FILES,
            4 => 0..1,
            _ => 0..count,
        };
        let changes = changed
            .map(|i| {
                let key =
                    crate::format::page::FileKey::new(i.to_be_bytes().to_vec(), i.to_string())
                        .unwrap();
                let flat = i != 1 && generation != 4;
                Mutation {
                    key: key.directory_key(),
                    value: Some(LeafValue::Deletion {
                        rows: 10,
                        deleted: if flat { 1 } else { 10 },
                        object: flat
                            .then(|| object(&format!("selection-{i:0100}"), ObjectKind::Selection)),
                    }),
                    expected: Default::default(),
                }
            })
            .collect();
        let deletions = store
            .publish(DirectoryKind::Deletions, changes, prior_page)
            .await;
        prior_page = deletions.clone();
        let trees = Roots {
            files: files.clone(),
            deletions,
            generation,
            schema: [2; 32],
        };
        let deletions = store.save(
            &format!("g{generation}/deletions"),
            trees.encode_deletions(&layout, caps()).unwrap(),
        );
        let index = store.save(
            &format!("g{generation}/zonemap-index"),
            trees.encode_index(&layout, &deletions, caps()).unwrap(),
        );
        assert!(index.length() + deletions.length() < 32 << 10);
        let request = |generation| LoadRequest {
            pages: store.as_ref(),
            generation,
            schema: [2; 32],
            project: &project,
            index: index.clone(),
            deletions: deletions.clone(),
            layout: layout.clone(),
            caps: caps(),
            budget: config.write.index_retained_bytes,
            retention: Retained::new(()),
        };
        let (loaded, _) = load(
            store.as_ref(),
            request(generation),
            std::time::Duration::from_secs(30),
        )
        .await
        .unwrap();
        let counts = loaded.counts().unwrap();
        assert_eq!(counts.files, FILES);
        assert_eq!(counts.covered_files, FILES);
        assert_eq!(counts.physical_rows, 10 * FILES);
        let empty = u64::from(count > 1) + u64::from(generation == 4);
        assert_eq!(counts.nonempty_files, FILES - empty);
        assert_eq!(counts.deleted_rows, count + 9 * empty);
        assert!(loaded.roots.is_empty());
        assert_eq!(loaded.directory.resident_shards(), 0);
        assert_eq!(loaded.directory.shard_count(), shards.len());
        assert!(loaded.directory.lookup_bytes() < 1 << 20);
        eprintln!(
            "files={FILES} overrides={count} shards={} retained_lookup_bytes={}",
            loaded.directory.shard_count(),
            loaded.directory.lookup_bytes()
        );
        let before = store.reads.lock().unwrap().len();
        assert!(!loaded.has_uncovered_files().unwrap());
        for i in [0, FILES / 2, FILES - 1] {
            let key =
                crate::format::page::FileKey::new(i.to_be_bytes().to_vec(), i.to_string()).unwrap();
            let state = loaded.file(&key).unwrap().unwrap();
            assert_eq!(state.data().row_count(), 10);
            assert_eq!(loaded.domain_root(&key).unwrap(), *state.deleted());
            assert_eq!(
                loaded.directory.recovery_ordinal(&key, 9).unwrap(),
                i * 10 + 9
            );
        }
        assert_eq!(store.reads.lock().unwrap().len(), before);
        assert_eq!(
            loaded.root("0", 10).unwrap().cardinality(),
            if generation == 4 {
                10
            } else {
                u64::from(count > 0)
            }
        );
        assert!(
            load(
                store.as_ref(),
                request(generation + 1),
                std::time::Duration::from_secs(30)
            )
            .await
            .is_err()
        );
        let mut wrong = request(generation);
        wrong.schema = [3; 32];
        assert!(
            load(store.as_ref(), wrong, std::time::Duration::from_secs(30))
                .await
                .is_err()
        );
        if let Some(old) = prior.take() {
            let mut wrong = request(generation);
            wrong.deletions = old;
            assert!(
                load(store.as_ref(), wrong, std::time::Duration::from_secs(30))
                    .await
                    .is_err()
            );
        }
        prior = Some(deletions.clone());
        let mut cursor = DirectoryCursor::new(&layout, &trees, DirectoryKind::Files).unwrap();
        let saved = cursor.clone();
        let mut restarted = saved.clone();
        let reserve = |_| Ok(Retained::new(()));
        let first = cursor
            .next(
                store.as_ref(),
                None,
                &reserve,
                &tokio::time::Instant::now,
                &|| {},
            )
            .await
            .unwrap()
            .unwrap();
        let second = restarted
            .next(
                store.as_ref(),
                None,
                &reserve,
                &tokio::time::Instant::now,
                &|| {},
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.entries.as_slice(), second.entries.as_slice());
        let mut pruned = saved;
        let outside = FILES.to_be_bytes();
        assert!(
            pruned
                .next(
                    store.as_ref(),
                    Some((&outside, &outside)),
                    &reserve,
                    &tokio::time::Instant::now,
                    &|| {}
                )
                .await
                .unwrap()
                .is_none()
        );
        let mut seen = HashSet::new();
        let mut todo = vec![index.key().to_owned(), deletions.key().to_owned()];
        let objects = store.objects.lock().unwrap();
        let mut pack_bytes = 0;
        while let Some(key) = todo.pop() {
            if !seen.insert(key.clone()) {
                continue;
            }
            let Some(obj) = objects.get(&ObjectKey::new(&key).unwrap()) else {
                continue;
            };
            let bytes = VerifiedBytes::hash(obj.bytes.clone());
            let children = if key.starts_with("rust-analytics-1/pack/") {
                pack_bytes += obj.identity.length;
                assert!(obj.identity.length <= caps().encoded);
                crate::format::graph::children(
                    &bytes,
                    &AnalyticsFormatLimits::reader_limits(),
                    4 << 20,
                )
                .unwrap()
            } else {
                graph::children(&bytes, caps()).unwrap()
            };
            todo.extend(children.into_iter().map(|o| o.key.as_str().to_owned()));
        }
        assert!(shards.iter().all(|shard| seen.contains(shard.key())));
        // A reused pack can also retain obsolete leaf blocks.
        for i in 0..count {
            if i != 1 && !(generation == 4 && i == 0) {
                assert!(
                    seen.contains(
                        object(&format!("selection-{i:0100}"), ObjectKind::Selection).key()
                    )
                );
            }
        }
        eprintln!(
            "generation={generation} files={FILES} overrides={count} aggregate_pack_bytes={pack_bytes} markers={} retained_budget={}",
            index.length() + deletions.length(),
            config.write.index_retained_bytes
        );
        assert_eq!(
            seen.iter().filter(|k| k.contains("/data-")).count() as u64,
            FILES
        );
        if count == FILES {
            assert!(pack_bytes > 4 << 20);
        }
    }
}

async fn cold_snapshot(
    count: u64,
    shard_rows: usize,
    resources: &Arc<crate::directory::bbtree::ExactResources>,
    dir: &tempfile::TempDir,
) -> (
    Arc<Snapshot>,
    crate::storage::analytics::zonemap::LoadMetrics,
    Arc<Store>,
    u64,
    usize,
) {
    let store = Arc::new(Store {
        // Force an internal root with the small-shard scan fixture.
        page_cap: (shard_rows == 16).then_some(ArtifactCaps {
            encoded: 64 << 10,
            decoded: 256 << 10,
        }),
        ..Default::default()
    });
    let layout = layout();
    let entries = (0..count)
        .map(|id| entry(id, id * 10, id * 10 + 5))
        .collect::<Vec<_>>();
    let mut shards = Vec::new();
    // Small configured shards force several scheduling waves at 10K.
    for (number, entries) in entries.chunks(shard_rows).enumerate() {
        let shard = Shard::build(&layout, entries).unwrap();
        let object = store.save(
            &format!("zonemap-shard-{number}"),
            shard.encode(caps()).unwrap(),
        );
        shards.push(StoredShard {
            object,
            shard: Arc::new(shard),
        });
    }
    let directory = Directory::new(shards).unwrap();
    let files = store
        .publish(
            DirectoryKind::Files,
            directory
                .test_shards()
                .iter()
                .map(|s| Mutation {
                    key: s.shard.key(0).unwrap().directory_key(),
                    expected: Default::default(),
                    value: Some(s.leaf().unwrap()),
                })
                .collect(),
            None,
        )
        .await;
    let trees = Roots {
        files,
        deletions: None,
        generation: 1,
        schema: [2; 32],
    };
    let deletions = store.save(
        "deletions",
        trees.encode_deletions(&layout, caps()).unwrap(),
    );
    let index = store.save(
        "zonemap-index",
        trees.encode_index(&layout, &deletions, caps()).unwrap(),
    );
    let expected = directory
        .test_shards()
        .iter()
        .map(|shard| shard.object.length())
        .sum::<u64>()
        + index.length()
        + deletions.length();
    let shard_count = directory.shards.len();
    // Drop all decoded source arrays before the cold load.
    drop((directory, entries));
    let (loaded, metrics) = load(
        store.as_ref(),
        LoadRequest {
            pages: store.as_ref(),
            generation: 1,
            schema: [2; 32],
            project: &|| resources.projection_writer(dir.path()),
            index,
            deletions,
            layout,
            caps: caps(),
            budget: 256 << 20,
            retention: Retained::new(()),
        },
        std::time::Duration::from_secs(30),
    )
    .await
    .unwrap();

    (loaded, metrics, store, expected, shard_count)
}

pub(crate) async fn scan_fixture(
    count: u64,
    shard_rows: usize,
    objects: &mut HashMap<ObjectKey, Object>,
) -> (Arc<Snapshot>, u8) {
    let dir = tempfile::tempdir().unwrap();
    let resources = crate::directory::bbtree::ExactResources::new(Default::default()).unwrap();
    let (loaded, _, store, _, _) = cold_snapshot(count, shard_rows, &resources, &dir).await;
    let level = store
        .pages
        .lock()
        .unwrap()
        .get(loaded.directory.trees.files.as_ref().unwrap())
        .unwrap()
        .binding()
        .level;
    objects.extend(store.objects.lock().unwrap().drain());
    (loaded, level)
}

#[tokio::test]
async fn m9_reuse_does_not_open_untouched_shards() {
    let dir = tempfile::tempdir().unwrap();
    let resources = crate::directory::bbtree::ExactResources::new(Default::default()).unwrap();
    let (snap, _, _, _, n) = cold_snapshot(10_000, 100, &resources, &dir).await;
    let source = &snap.directory;
    let first = source.stored(0).unwrap();
    let second = source.stored(1).unwrap();
    assert!(Arc::ptr_eq(&first.shard, &source.stored(0).unwrap().shard));
    assert!(Arc::ptr_eq(&second.shard, &source.stored(1).unwrap().shard));
    let last = source.stored(n - 1).unwrap();
    let index = source.shards.projected.as_ref().unwrap();
    let bytes = index.raw(n - 1).unwrap();
    index.poison_cache();
    assert!(matches!(
        source.stored(0),
        Err(FormatError::ComponentFailed(_))
    ));
    // Rebuild one shard from the original bytes. All others must be
    // reusable even when opening an Arrow header is impossible.
    let mut builder =
        projection::Builder::new(&|| resources.projection_writer(dir.path())).unwrap();
    for i in 0..n - 1 {
        builder.reuse(source, &snap.layout, i, None).unwrap();
    }
    builder.append(&last, &bytes, |_| Ok(None)).unwrap();
    let next = builder
        .finish(source.trees.clone(), &snap.layout, caps())
        .unwrap();
    assert_eq!(next.len(), source.len());
    for i in [0, 99, 100, 9899, 9900, 9999] {
        let key =
            crate::format::page::FileKey::new((i * 10u64).to_be_bytes().to_vec(), i.to_string())
                .unwrap();
        assert_eq!(next.recovery_ordinal(&key, 9).unwrap(), i * 10 + 9);
        let pos = next.position(key.file_id()).unwrap();
        assert_eq!(
            next.stored(pos.shard).unwrap().shard.key(pos.row).unwrap(),
            key
        );
    }
}

impl Shard {
    pub(crate) async fn projected_statistics_fixture() -> (Layout, Arc<Shard>) {
        let dir = tempfile::tempdir().unwrap();
        let resources = crate::directory::bbtree::ExactResources::new(Default::default()).unwrap();
        let store = Arc::new(Store::default());
        let schema = Arc::new(Schema::new(vec![
            Field::new("min_1", DataType::Utf8, true),
            Field::new("max_1", DataType::Utf8, true),
            Field::new("nulls_1", DataType::UInt64, false),
            Field::new("max_bytes_1", DataType::UInt64, false),
            Field::new("dynamic_paths", DataType::Binary, true),
        ]));
        let layout = Layout::new("t", "h", schema.clone(), vec![]).unwrap();
        let entries = (0..4096)
            .map(|id| {
                let mut file = entry(id, id, id);
                let text = format!("{id:016x}").repeat(10);
                let bound = Arc::new(StringArray::from(vec![
                    (id % 3 != 0).then_some(text.as_str()),
                ]));
                let binary = (id % 5 != 0).then_some(text.as_bytes());
                file.statistics = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        bound.clone(),
                        bound,
                        Arc::new(UInt64Array::from(vec![0])),
                        Arc::new(UInt64Array::from(vec![160])),
                        Arc::new(BinaryArray::from(vec![binary])),
                    ],
                )
                .unwrap();
                file
            })
            .collect::<Vec<_>>();
        let shard = Arc::new(Shard::build(&layout, &entries).unwrap());
        let limits = ArtifactCaps {
            encoded: 16 << 20,
            ..caps()
        };
        let bytes = shard.encode(limits).unwrap();
        let stored = StoredShard {
            object: store.save("zonemap-shard-0", bytes.clone()),
            shard,
        };
        let files = store
            .publish(
                DirectoryKind::Files,
                vec![Mutation {
                    key: stored.shard.key(0).unwrap().directory_key(),
                    value: Some(stored.leaf().unwrap()),
                    expected: Default::default(),
                }],
                None,
            )
            .await;
        let mut projection =
            projection::Builder::new(&|| resources.projection_writer(dir.path())).unwrap();
        projection.append(&stored, &bytes, |_| Ok(None)).unwrap();
        let directory = projection
            .finish(
                Roots {
                    files,
                    ..Default::default()
                },
                &layout,
                limits,
            )
            .unwrap();
        (layout, directory.stored(0).unwrap().shard)
    }
}
