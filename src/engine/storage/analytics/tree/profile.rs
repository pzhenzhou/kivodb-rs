//! Opt-in F3 experiment. Synthetic immutable input pages use the real IPC codec.
//! Filters and the FIFO cache are experiment-only and do not change the format.
use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use page::{FileKey, PrimaryValue};
use scheduler::{PageRequest, PageSource, Scheduler};

use super::*;
use crate::api::{EngineError, LogIdentity};
use crate::common::config::{ArtifactCaps, FileWriteConfig, TreeBuildConfig};
use crate::object_store::{ObjectError, ObjectIdentity, ObjectKey};
use crate::resources::{Claim, Ledger};
use crate::storage::analytics::file_write::{DataObjects, FileWriter, UploadBytes};
use crate::storage::analytics::pack::PackProposal;
use crate::storage::analytics::read::ReadCancellation;

pub(crate) fn key(n: u64, width: usize) -> Vec<u8> {
    if width == 79 {
        return format!("op1_{n:016x}_00000000_{:032x}_{:016x}", 0, 1).into_bytes();
    }
    let mut bytes = vec![42; width];
    bytes[..8].copy_from_slice(&n.to_be_bytes());
    bytes
}
fn numeric(bytes: &[u8]) -> u64 {
    if bytes.len() == 79 {
        u64::from_str_radix(std::str::from_utf8(&bytes[4..20]).unwrap(), 16).unwrap()
    } else {
        u64::from_be_bytes(bytes[..8].try_into().unwrap())
    }
}
// SplitMix64 finalizer; provenance and MIT notice: test/bench/README.md.
fn mix(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58476d1ce4e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}
#[derive(Clone)]
struct Bloom(Vec<u64>);
impl Bloom {
    fn new(rows: usize) -> Self {
        Self(vec![0; (rows * 10).div_ceil(64).max(1)])
    }

    fn positions(&self, n: u64) -> impl Iterator<Item = (usize, u64)> {
        let bits = self.0.len() as u64 * 64;
        let a = mix(n);
        let b = mix(n ^ 0x123456789abcdef) | 1;
        (0..7).map(move |i| {
            let p = a.wrapping_add(b.wrapping_mul(i)) % bits;
            ((p / 64) as usize, 1 << (p % 64))
        })
    }

    fn insert(&mut self, n: u64) {
        let positions = self.positions(n).collect::<Vec<_>>();
        for (word, bit) in positions {
            self.0[word] |= bit;
        }
    }

    fn contains(&self, n: u64) -> bool {
        self.positions(n).all(|(word, bit)| self.0[word] & bit != 0)
    }

    fn bytes(&self) -> u64 {
        self.0.len() as u64 * 8
    }
}
struct Stored {
    reference: Arc<PageRef>,
    bytes: Vec<u8>,
    binding: PageSchema,
    shape: PageShape,
    filter: Option<Bloom>,
}
#[derive(Default, Clone, Copy)]
struct Counts {
    gets: u64,
    bytes: u64,
    hits: u64,
    hash_ns: u128,
    decode_ns: u128,
    filter_checks: u64,
    filter_positives: u64,
}
#[derive(Default)]
struct Cache {
    pages: HashMap<String, Option<Arc<Page>>>,
    order: VecDeque<String>,
    used: u64,
    peak: u64,
    limit: u64,
    decoded: bool,
    counts: Counts,
}
pub(crate) struct Source {
    pages: HashMap<String, Stored>,
    limits: AnalyticsFormatLimits,
    key_cap: usize,
    cache: Mutex<Cache>,
    global: Bloom,
    leaf_filter_bytes: u64,
    filter_build_ns: u128,
    rows: u64,
    per_leaf: u64,
    leaf_ids: Vec<String>,
}
impl Source {
    pub(crate) fn report(&self) -> (u64, u64) {
        let c = self.cache.lock().unwrap();
        (c.counts.gets, c.counts.bytes)
    }

    pub(crate) fn reset(&self, limit: u64, decoded: bool) {
        *self.cache.lock().unwrap() = Cache {
            limit,
            decoded,
            ..Cache::default()
        };
    }

    fn clear_counts(&self) {
        self.cache.lock().unwrap().counts = Counts::default();
    }

    fn fetch(&self, r: &Arc<PageRef>) -> Page {
        let id = r.pack().object().key();
        let mut cache = self.cache.lock().unwrap();
        if let Some(page) = cache.pages.get(id).cloned() {
            cache.counts.hits += 1;
            if cache.decoded {
                return (*page.unwrap()).clone();
            }
        } else {
            cache.counts.gets += 1;
            cache.counts.bytes += r.range().length();
        }
        let stored = &self.pages[id];
        let hash = Instant::now();
        assert_eq!(digest(&stored.bytes), *r.digest());
        cache.counts.hash_ns += hash.elapsed().as_nanos();
        let start = Instant::now();
        let page = Page::decode(
            &stored.bytes,
            *r.digest(),
            *r.schema(),
            stored.binding.clone(),
            stored.shape,
            self.key_cap,
            self.limits.directory_page,
        )
        .unwrap();
        cache.counts.decode_ns += start.elapsed().as_nanos();
        let charge = if cache.decoded {
            r.decoded_bytes()
        } else {
            r.range().length()
        };
        if charge <= cache.limit && !cache.pages.contains_key(id) {
            while cache.used + charge > cache.limit {
                let oldest = cache.order.pop_front().unwrap();
                let old = &self.pages[&oldest].reference;
                cache.used -= if cache.decoded {
                    old.decoded_bytes()
                } else {
                    old.range().length()
                };
                cache.pages.remove(&oldest);
            }
            let cached = cache.decoded.then(|| Arc::new(page.clone()));
            cache.pages.insert(id.into(), cached);
            cache.order.push_back(id.into());
            cache.used += charge;
            cache.peak = cache.peak.max(cache.used);
        }
        page
    }

    pub(crate) fn lookup(&self, tree: &Tree, k: &[u8], filter: &str) -> Option<LeafValue> {
        let n = numeric(k);
        if filter == "global" {
            let positive = self.global.contains(n);
            let mut cache = self.cache.lock().unwrap();
            cache.counts.filter_checks += 1;
            cache.counts.filter_positives += u64::from(positive);
            if !positive {
                return None;
            }
        }
        let mut pages = PageSet::default();
        loop {
            match tree.lookup(k, &pages) {
                Ok(value) => return value,
                Err(BuildError::NeedPages(needed)) => {
                    for r in needed {
                        let stored = &self.pages[r.pack().object().key()];
                        // The experiment attaches each leaf summary to its parent.
                        // The parent path has already been read before this decision.
                        if filter == "internal"
                            && let Some(f) = &stored.filter
                        {
                            let positive = f.contains(n);
                            let mut cache = self.cache.lock().unwrap();
                            cache.counts.filter_checks += 1;
                            cache.counts.filter_positives += u64::from(positive);
                            if !positive {
                                return None;
                            }
                        }
                        // fetch authenticates and decodes the fixed fixture identity.
                        // Avoid a second encode in this read-only lookup experiment.
                        pages.pages.push((r.clone(), Arc::new(self.fetch(&r))));
                    }
                }
                Err(e) => panic!("lookup: {e}"),
            }
        }
    }
}
impl PageSource for Source {
    fn load(
        &self,
        request: PageRequest,
    ) -> futures_util::future::BoxFuture<'_, Result<Vec<Page>, EngineError>> {
        Box::pin(async move { Ok(request.references.iter().map(|r| self.fetch(r)).collect()) })
    }
}
fn digest(bytes: &[u8]) -> [u8; 32] {
    crate::object_store::digest(bytes)
}
fn value(n: u64, files: u64, revision: u64) -> LeafValue {
    if files == 0 {
        return LeafValue::Operation {
            segment: Arc::new(
                ObjectRef::new(
                    "rust-analytics-1/f3/results".into(),
                    "fixed".into(),
                    100_000_000,
                    [1; 32],
                    ObjectKind::Results,
                )
                .unwrap(),
            ),
            record_index: n,
            revision,
        };
    }
    LeafValue::Primary(PrimaryValue {
        revision,
        mutation_ordinal: 0,
        location: (
            FileKey::new(vec![1], format!("file-{:08}", n % files)).unwrap(),
            n / files,
        ),
    })
}
fn save(source: &mut Source, page: Page, filter: Option<Bloom>) -> Arc<PageRef> {
    let frozen = page.encode().unwrap();
    assert!(frozen.bytes().len() as u64 <= page.bounds().encoded);
    let length = frozen.bytes().len() as u64;
    let object = Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/f3/{}", source.pages.len()),
            "fixture-v1".into(),
            length + 128,
            [0; 32],
            ObjectKind::DirectoryPack,
        )
        .unwrap(),
    );
    let pack = Arc::new(
        PackRef::new(
            object,
            ByteRange::new(length + 8, 100, length + 128).unwrap(),
            [0; 32],
        )
        .unwrap(),
    );
    let reference = Arc::new(
        PageRef::new(
            pack,
            ByteRange::new(8, length, length + 128).unwrap(),
            frozen.digest(),
            frozen.schema(),
            page.bounds().decoded,
            page.shape().rows,
            page.summary().clone(),
        )
        .unwrap(),
    );
    source.pages.insert(
        reference.pack().object().key().into(),
        Stored {
            reference: reference.clone(),
            bytes: frozen.bytes().to_vec(),
            binding: page.binding().clone(),
            shape: page.shape(),
            filter,
        },
    );
    reference
}
pub(crate) fn fixture(
    rows: u64,
    width: usize,
    files: u64,
    limits: AnalyticsFormatLimits,
) -> (Tree, Arc<Source>) {
    let start = Instant::now();
    let binding = PageSchema {
        directory: if files == 0 {
            DirectoryKind::Operation
        } else {
            DirectoryKind::Primary
        },
        level: 0,
        table: "f3".into(),
        history: "f3-history".into(),
        comparator: [3; 32],
    };
    let empty = Tree::empty(binding.clone(), limits.clone()).unwrap();
    let mut source = Source {
        pages: HashMap::new(),
        limits: limits.clone(),
        key_cap: empty.key_cap(),
        cache: Mutex::new(Cache::default()),
        global: Bloom::new(rows as usize),
        leaf_filter_bytes: 0,
        filter_build_ns: 0,
        rows,
        per_leaf: 0,
        leaf_ids: Vec::new(),
    };
    let make = |start: u64, count: u64| {
        Page::new(
            binding.clone(),
            Entries::Leaf(
                (start..start + count)
                    .map(|i| LeafEntry {
                        key: key(i * 2, width),
                        value: value(i, files, 1),
                    })
                    .collect(),
            ),
            empty.key_cap(),
            limits.directory_page,
        )
    };
    let mut lo = 1u64;
    let mut hi = 8192;
    while lo < hi {
        let mid = (lo + hi).div_ceil(2);
        if make(0, mid)
            .is_ok_and(|p| p.bounds().encoded <= limits.fill_target_bytes(false).unwrap())
        {
            lo = mid;
        } else {
            hi = mid - 1;
        }
    }
    let per_leaf = lo;
    source.per_leaf = per_leaf;
    let mut children = Vec::new();
    let mut encoded = 0;
    for first in (0..rows).step_by(per_leaf as usize) {
        let count = per_leaf.min(rows - first);
        let page = make(first, count).unwrap();
        let timer = Instant::now();
        let mut bloom = Bloom::new(count as usize);
        for i in first..first + count {
            bloom.insert(i * 2);
            source.global.insert(i * 2);
        }
        for i in first..first + count {
            assert!(bloom.contains(i * 2));
            assert!(source.global.contains(i * 2));
        }
        source.filter_build_ns += timer.elapsed().as_nanos();
        source.leaf_filter_bytes += bloom.bytes();
        let r = save(&mut source, page, Some(bloom));
        encoded += r.range().length();
        source.leaf_ids.push(r.pack().object().key().into());
        children.push(ChildEntry {
            lower: (first != 0).then(|| key(first * 2, width)),
            page: r,
        });
    }
    let leaves = children.len();
    let mut level = 0;
    while children.len() > 1 {
        level += 1;
        let mut b = binding.clone();
        b.level = level;
        let mut next = Vec::new();
        let mut offset = 0;
        while offset < children.len() {
            let mut count = 128.min(children.len() - offset);
            if children.len() - offset - count == 1 {
                count -= 1;
            }
            loop {
                if let Ok(page) = Page::new(
                    b.clone(),
                    Entries::Internal(children[offset..offset + count].to_vec()),
                    empty.key_cap(),
                    limits.directory_page,
                ) {
                    let lower = children[offset].lower.clone();
                    next.push(ChildEntry {
                        lower,
                        page: save(&mut source, page, None),
                    });
                    break;
                }
                count /= 2;
                if children.len() - offset - count == 1 {
                    count -= 1;
                }
                assert!(count >= 2);
            }
            offset += count;
        }
        children = next;
    }
    let mut binding = binding;
    binding.level = level;
    println!(
        "F3_BASE rows={rows} key_bytes={width} files={files} page_cap={} fill={} right={} pack_cap={} leaves={leaves} rows_per_leaf={per_leaf} level={level} leaf_bytes={encoded} build_ms={} filters_bytes={} filter_build_ms={}",
        limits.directory_page.encoded,
        limits.ordinary_fill_bps,
        limits.right_edge_fill_bps,
        limits.pack_bytes,
        start.elapsed().as_millis(),
        source.global.bytes() + source.leaf_filter_bytes,
        source.filter_build_ns / 1_000_000
    );
    (
        Tree::reopen(binding, children.remove(0).page, limits).unwrap(),
        Arc::new(source),
    )
}
#[derive(Default)]
struct Sink(Mutex<(u64, u64, u128)>);
impl crate::catalog::MetadataObjects for Sink {
    async fn read(
        &self,
        _: crate::object_store::ReadTarget,
        _: usize,
    ) -> Result<crate::object_store::Object, ObjectError> {
        Err(ObjectError::Unsupported(
            "F3 sink has no read authority".into(),
        ))
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: crate::object_store::ObjectBytes,
        _: crate::object_store::WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported(
            "F3 sink has no metadata authority".into(),
        ))
    }

    async fn close(&self) {}
}
impl DataObjects for Sink {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: UploadBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        let start = Instant::now();
        let hash = digest(bytes.bytes().as_slice());
        let mut stats = self.0.lock().unwrap();
        stats.0 += 1;
        stats.1 += bytes.bytes().len() as u64;
        stats.2 += start.elapsed().as_nanos();
        Ok(ObjectIdentity {
            key,
            version: crate::object_store::ObjectVersion("f3-upload".into()),
            length: bytes.bytes().len() as u64,
            sha256: hash,
        })
    }

    async fn verify_data(
        &self,
        _: ObjectKey,
        _: u64,
        _: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::NotFound)
    }
}
fn mutations(rows: u64, width: usize, files: u64, delta: u64, distribution: &str) -> Vec<Mutation> {
    let mut values = (0..delta)
        .map(|i| {
            let n = match distribution {
                "random" => (mix(i + 71) % rows) * 2,
                "hot" => (i % 1024.min(rows)) * 2,
                "ordered" => (rows + i) * 2,
                "unique" => ((i * 104729 + 71) % rows) * 2 + 1,
                "late" => {
                    if i % 10 == 0 {
                        (rows - 1 - i) * 2 + 1
                    } else {
                        (rows + i) * 2
                    }
                }
                _ => unreachable!(),
            };
            Mutation {
                key: key(n, width),
                value: Some(value(n, files, 2)),
            }
        })
        .collect::<Vec<_>>();
    values.sort_by(|a, b| a.key.cmp(&b.key));
    values
}
fn bloom_bytes(filter: &Bloom) -> Vec<u8> {
    filter
        .0
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect()
}
fn filter_experiment(source: &Source, width: usize, files: u64) {
    // Test-only schema extension. These batches never enter a production pack.
    let start = Instant::now();
    let mut before = 0u64;
    let mut after = 0u64;
    let mut over_cap = 0;
    let mut parents = 0;
    let mut max_page = 0;
    for stored in source.pages.values().filter(|p| p.binding.level == 1) {
        let batch =
            page::decode_batch(&stored.bytes, page_schema(&stored.binding).unwrap()).unwrap();
        let p = Page::decode(
            &stored.bytes,
            *stored.reference.digest(),
            *stored.reference.schema(),
            stored.binding.clone(),
            stored.shape,
            source.key_cap,
            source.limits.directory_page,
        )
        .unwrap();
        let Entries::Internal(children) = p.entries() else {
            unreachable!()
        };
        let payloads = children
            .iter()
            .map(|child| {
                bloom_bytes(
                    source.pages[child.page.pack().object().key()]
                        .filter
                        .as_ref()
                        .unwrap(),
                )
            })
            .collect::<Vec<_>>();
        let column = arrow_array::BinaryArray::from_iter_values(payloads.iter().map(Vec::as_slice));
        let mut fields = batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone())
            .collect::<Vec<_>>();
        fields.push(arrow_schema::Field::new(
            "experimental_child_bloom",
            arrow_schema::DataType::Binary,
            false,
        ));
        let mut columns = batch.columns().to_vec();
        columns.push(Arc::new(column));
        let batch =
            arrow_array::RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns)
                .unwrap();
        let bytes = page::encode_batch(&batch).unwrap();
        before += stored.bytes.len() as u64;
        after += bytes.len() as u64;
        parents += 1;
        max_page = max_page.max(bytes.len());
        over_cap += usize::from(bytes.len() as u64 > source.limits.directory_page.encoded);
    }
    println!(
        "F3_FILTER_PARENT rows={} parents={parents} baseline_bytes={before} experimental_bytes={after} max_page={max_page} over_cap={over_cap} encode_us={}",
        source.rows,
        start.elapsed().as_micros()
    );
    for delta in [1, 1000, 32000] {
        let changes = mutations(source.rows, width, files, delta, "unique");
        let start = Instant::now();
        let mut global = source.global.clone();
        for m in &changes {
            global.insert(numeric(&m.key));
        }
        let update_us = start.elapsed().as_micros();
        let start = Instant::now();
        let bytes = bloom_bytes(&global);
        let hash = digest(&bytes);
        let freeze_us = start.elapsed().as_micros();
        let start = Instant::now();
        let restored = Bloom(
            bytes
                .chunks_exact(8)
                .map(|v| u64::from_le_bytes(v.try_into().unwrap()))
                .collect(),
        );
        assert_eq!(digest(&bloom_bytes(&restored)), hash);
        for m in &changes {
            assert!(restored.contains(numeric(&m.key)));
        }
        let restore_us = start.elapsed().as_micros();
        let start = Instant::now();
        let mut rebuilt = Bloom::new(source.rows as usize);
        for n in 0..source.rows {
            rebuilt.insert(n * 2);
        }
        for m in &changes {
            rebuilt.insert(numeric(&m.key));
        }
        assert_eq!(rebuilt.0, global.0);
        let rebuild_us = start.elapsed().as_micros();
        let start = Instant::now();
        let mut touched = std::collections::BTreeMap::new();
        for m in &changes {
            let n = numeric(&m.key);
            let id = &source.leaf_ids[((n / 2) / source.per_leaf) as usize];
            let filter = touched
                .entry(id)
                .or_insert_with(|| source.pages[id].filter.as_ref().unwrap().clone());
            filter.insert(n);
            assert!(filter.contains(n));
        }
        let mut internal_bytes = 0;
        for filter in touched.values() {
            let bytes = bloom_bytes(filter);
            std::hint::black_box(digest(&bytes));
            internal_bytes += bytes.len();
        }
        println!(
            "F3_FILTER_MAINT rows={} delta={delta} global_bytes={} update_us={update_us} freeze_us={freeze_us} restore_us={restore_us} rebuild_us={rebuild_us} internal_leaves={} internal_payload_bytes={internal_bytes} internal_copy_update_hash_us={}",
            source.rows,
            bytes.len(),
            touched.len(),
            start.elapsed().as_micros()
        );
    }
}

fn usage() -> (u64, u64) {
    let mut value = std::mem::MaybeUninit::<libc::rusage>::uninit();
    // SAFETY: getrusage writes the entire rusage value on success. The pointer
    // is valid for that write and is read only after a successful return.
    let result = unsafe { libc::getrusage(libc::RUSAGE_SELF, value.as_mut_ptr()) };
    assert_eq!(result, 0);
    // SAFETY: the successful call above initialized this value.
    let value = unsafe { value.assume_init() };
    let cpu = (value.ru_utime.tv_sec + value.ru_stime.tv_sec) as u64 * 1_000_000
        + (value.ru_utime.tv_usec + value.ru_stime.tv_usec) as u64;
    let rss = value.ru_maxrss as u64;
    (
        cpu,
        if cfg!(target_os = "macos") {
            rss
        } else {
            rss * 1024
        },
    )
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "opt-in F3 cost experiment; see test/bench/README.md"]
async fn f3_directory_cost() {
    let rows = std::env::var("F3_ROWS")
        .unwrap_or_else(|_| "10000000".into())
        .parse::<u64>()
        .unwrap();
    let variant = std::env::var("F3_VARIANT").unwrap_or_else(|_| "short".into());
    let (width, files, page_cap, fill, right, pack) = match variant.as_str() {
        "short" => (16, 1, 256 << 10, 5000, 9500, 16 << 20),
        "long" => (256, 64, 256 << 10, 5000, 9500, 16 << 20),
        "small" => (16, 64, 128 << 10, 7000, 9000, 4 << 20),
        "operation" => (79, 0, 256 << 10, 5000, 9500, 16 << 20),
        "page128" => (16, 1, 128 << 10, 5000, 9500, 16 << 20),
        "fill70" => (16, 1, 256 << 10, 7000, 9500, 16 << 20),
        "right70" => (16, 1, 256 << 10, 5000, 7000, 16 << 20),
        "pack4" => (16, 1, 256 << 10, 5000, 9500, 4 << 20),
        "multi" => (16, 64, 256 << 10, 5000, 9500, 16 << 20),
        _ => panic!("unknown variant"),
    };
    let limits = AnalyticsFormatLimits {
        directory_page: ArtifactCaps {
            encoded: page_cap,
            decoded: 1 << 20,
        },
        ordinary_fill_bps: fill,
        right_edge_fill_bps: right,
        pack_bytes: pack,
        ..AnalyticsFormatLimits::correctness_profile()
    };
    let (tree, source) = fixture(rows, width, files, limits);
    if std::env::var("F3_FILTER_ONLY").is_ok() {
        filter_experiment(&source, width, files);
        return;
    }
    let ledger = Arc::new(Ledger::default());
    let sink = Arc::new(Sink::default());
    let dir = tempfile::tempdir().unwrap();
    let identity = LogIdentity {
        table_id: "f3".into(),
        history_epoch: "f3-history".into(),
    };
    let writer = FileWriter::new(
        sink.clone(),
        ledger.clone(),
        FileWriteConfig {
            max_files: 1024,
            footer_bytes: 4 << 30,
            ..Default::default()
        },
        dir.path().into(),
        identity.clone(),
    )
    .unwrap();
    for distribution in ["random", "hot", "ordered", "unique", "late"] {
        if distribution == "late" && files != 0 {
            continue;
        }
        if std::env::var("F3_DISTRIBUTION").is_ok_and(|v| v != distribution) {
            continue;
        }
        if files == 0 && distribution == "hot" {
            continue;
        }
        // Original operation results are immutable. Compare random new IDs,
        // rather than rewriting the result of an existing operation.
        let distribution = if files == 0 && distribution == "random" {
            "unique"
        } else {
            distribution
        };
        for delta in [1, 1000, 32000] {
            if std::env::var("F3_DELTA").is_ok_and(|v| v != delta.to_string()) {
                continue;
            }
            let changes = mutations(rows, width, files, delta, distribution);
            for filter in ["none", "internal", "global"] {
                for decoded in [false, true] {
                    if std::env::var("F3_LOOKUP").is_ok_and(|v| v == "skip") {
                        continue;
                    }
                    if distribution != "unique" && (filter != "none" || !decoded) {
                        continue;
                    }
                    let filter_bytes = match filter {
                        "internal" => source.leaf_filter_bytes,
                        "global" => source.global.bytes(),
                        _ => 0,
                    };
                    let budget = (64u64 << 20)
                        .checked_sub(filter_bytes)
                        .expect("filter exceeds common cache budget");
                    source.reset(budget, decoded);
                    for temperature in ["cold", "warm"] {
                        source.clear_counts();
                        let start = Instant::now();
                        for m in &changes {
                            let result = source.lookup(&tree, &m.key, filter);
                            let expected = matches!(distribution, "random" | "hot");
                            assert_eq!(result.is_some(), expected);
                        }
                        let cache = source.cache.lock().unwrap();
                        println!(
                            "F3_LOOKUP variant={variant} rows={rows} distribution={distribution} delta={delta} filter={filter} decoded={decoded} temperature={temperature} elapsed_us={} gets={} bytes={} hits={} cache_peak={} filter_bytes={filter_bytes} filter_checks={} filter_positives={} hash_us={} decode_us={}",
                            start.elapsed().as_micros(),
                            cache.counts.gets,
                            cache.counts.bytes,
                            cache.counts.hits,
                            cache.peak,
                            cache.counts.filter_checks,
                            cache.counts.filter_positives,
                            cache.counts.hash_ns / 1000,
                            cache.counts.decode_ns / 1000
                        );
                    }
                }
            }
            source.reset(64 << 20, true);
            let chunk = std::env::var("F3_CHUNK")
                .unwrap_or_else(|_| "32".into())
                .parse()
                .unwrap();
            let config = TreeBuildConfig {
                keys_per_chunk: chunk,
                ..Default::default()
            };
            let scheduler = Scheduler::new(ledger.clone(), config, source.clone()).unwrap();
            let lease = ledger
                .reserve(
                    &mut ledger.lock(),
                    vec![Claim::global("Q retained", 64 << 30, 64 << 30)],
                    "F3 nodes",
                )
                .unwrap();
            let reservation = NodeReservation::new(identity.clone(), 1 << 20, lease);
            let hash_capture = crate::object_store::hash_probe::Capture::start();
            let before = usage();
            let start = Instant::now();
            let candidate = scheduler
                .build(
                    tree.clone(),
                    changes,
                    reservation,
                    tokio::time::Instant::now() + Duration::from_secs(1800),
                    ReadCancellation::default(),
                )
                .unwrap()
                .wait()
                .await
                .unwrap();
            let build_us = start.elapsed().as_micros();
            let allocated_nodes = candidate.tree.next_id - tree.next_id;
            let old_leaves = candidate
                .replaced
                .iter()
                .filter(|r| source.pages[r.pack().object().key()].binding.level == 0)
                .count();
            let pages = candidate.pages.len();
            let leaves = candidate.pages.iter().filter(|n| n.level() == 0).count();
            let replaced = candidate.replaced.len();
            let workspace = candidate.workspace_charged;
            let retained = ledger.used("Q retained");
            let counts = source.cache.lock().unwrap().counts;
            let expected = rows
                + if matches!(distribution, "random" | "hot") {
                    0
                } else {
                    delta
                };
            assert_eq!(
                candidate.tree.summary(),
                Some(&SubtreeSummary::Count(expected))
            );
            assert_eq!(tree.summary(), Some(&SubtreeSummary::Count(rows)));
            *sink.0.lock().unwrap() = (0, 0, 0);
            let mut proposal = PackProposal::new(candidate).unwrap();
            let start = Instant::now();
            let packed = proposal.finish(&writer).await.unwrap();
            let pack_us = start.elapsed().as_micros();
            let stats = *sink.0.lock().unwrap();
            let leaf_splits = leaves - old_leaves;
            let mut leaf_binding = tree.binding().clone();
            leaf_binding.level = 0;
            let leaf_schema =
                schema_identity(page_schema(&leaf_binding).unwrap().as_ref()).unwrap();
            let leaf_refs = packed
                .new_pages
                .iter()
                .filter(|p| p.schema() == &leaf_schema)
                .collect::<Vec<_>>();
            let leaf_encoded_bytes: u64 = leaf_refs.iter().map(|p| p.range().length()).sum();
            let max_leaf_bytes = leaf_refs
                .iter()
                .map(|p| p.range().length())
                .max()
                .unwrap_or(0);
            let metadata_retained = ledger.used("file metadata");
            let after = usage();
            let cpu_us = after.0 - before.0;
            let process_peak_rss = after.1;
            let (hash_ns, hash_bytes, hash_calls) = hash_capture.totals();
            drop(hash_capture);
            println!(
                "F3_BUILD variant={variant} rows={rows} chunk={chunk} distribution={distribution} delta={delta} build_us={build_us} pack_us={pack_us} cpu_us={cpu_us} hash_ns={hash_ns} hash_bytes={hash_bytes} hash_calls={hash_calls} process_peak_rss={process_peak_rss} gets={} read_bytes={} cache_hits={} pages={pages} leaves={leaves} leaf_splits={leaf_splits} leaf_encoded_bytes={leaf_encoded_bytes} max_leaf_bytes={max_leaf_bytes} metadata_retained={metadata_retained} old_leaves={old_leaves} allocated_nodes={allocated_nodes} replaced={replaced} final_chunk_workspace={workspace} retained={retained} puts={} upload_bytes={} sink_hash_us={} root_entries={}",
                counts.gets,
                counts.bytes,
                counts.hits,
                stats.0,
                stats.1,
                stats.2 / 1000,
                packed.root.as_ref().unwrap().entries()
            );
            drop(packed);
            drop(proposal);
            scheduler.registry().close().await.unwrap();
            assert_eq!(ledger.used("Q retained"), 0);
        }
    }
    writer.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
}

#[test]
#[ignore = "opt-in F3 selection representation cost experiment"]
fn f3_selection_cost() {
    use crate::storage::analytics::row_selection::{
        Domain, DomainKind, Membership, RowSelection, SelectionPage,
    };
    for rows in [1_000_000, 10_000_000] {
        let base = (0..rows).step_by(100).collect::<roaring::RoaringTreemap>();
        for delta in [1, 1000, 32000] {
            let mut current = base.clone();
            let mut touched = BTreeSet::new();
            for i in 0..delta {
                let row = (i * 104729 + 71) % rows;
                current.insert(row);
                touched.insert(row / 65536);
            }
            let start = Instant::now();
            let mut whole = Vec::new();
            current.serialize_into(&mut whole).unwrap();
            let whole_us = start.elapsed().as_micros();
            let cardinality = current.len();
            let selection = RowSelection::new(
                Domain::new(
                    "f3".into(),
                    "h".into(),
                    DomainKind::File("file".into()),
                    rows,
                )
                .unwrap(),
                Membership::Bitmap(Arc::new(current)),
            )
            .unwrap();
            let start = Instant::now();
            let mut bytes = 0;
            for number in &touched {
                let page = SelectionPage::from_selection(
                    &selection,
                    *number,
                    AnalyticsFormatLimits::correctness_profile().selection_page,
                )
                .unwrap()
                .unwrap();
                bytes += page
                    .encode(AnalyticsFormatLimits::correctness_profile().selection_page)
                    .unwrap()
                    .0
                    .len();
            }
            println!(
                "F3_SELECTION rows={rows} delta={delta} cardinality={cardinality} touched_pages={} whole_roaring_payload_bytes={} whole_encode_us={whole_us} changed_ipc_page_bytes={bytes} paged_encode_us={}",
                touched.len(),
                whole.len(),
                start.elapsed().as_micros()
            );
        }
    }
}
