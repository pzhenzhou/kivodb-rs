//! End-to-end cost per completed Dynamic read. Only structural work gates correctness.
mod cardinality;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use serde_json::{Value, json};
use vortex::buffer::ByteBuffer;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::runtime::tokio::TokioRuntime;

use super::super::{Result, Table, checkpoint, config, create, oracle};
use crate::api::{
    EngineError, Put, QueryRequest, Reader, RecordCursor, Update, Visibility, Writer,
};
use crate::database::Database;
use crate::query::path_probe::Trace;
use crate::storage::{segment_checksum, variant_field};
use crate::write::WriteTable;
use crate::write::publication_tests::{Memory, clear_read_cache, compaction_charge};

type Documents = Vec<Option<Value>>;

// Use the same prefix for every width and avoid a repeated-string compression shortcut.
fn sibling(id: usize, width: usize) -> String {
    let mut state = id as u64 + 17;
    (0..32 * width)
        .map(|_| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            char::from(b'a' + ((state >> 32) % 26) as u8)
        })
        .collect()
}

fn document(id: usize, width: usize) -> Option<Value> {
    if id == 1 {
        return None;
    }
    let number = 100_000 + id;
    let mut v = json!({"dense":number, "mixed":number, "nested":{"child":number+1}, "payload":sibling(id,width)});
    if id.is_multiple_of(32) {
        v["sparse"] = json!(number + 7);
    }
    if id.is_multiple_of(5) {
        v["mixed"] = json!("invalid");
    }
    if id == 2 {
        v["state"] = Value::Null;
        v["nested"]["residual"] = json!(93);
        v["cold"] = json!(81);
    }
    Some(v)
}

fn records(ids: Vec<i64>, values: &[Option<Value>]) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        variant_field("value", true),
    ]);
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int64Array::from(ids)),
            oracle::encoded_json(values),
        ],
    )?)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Read {
    Number(&'static str),
    State,
    Untyped(&'static str),
    Pair,
    Whole,
}

impl Read {
    fn sql(self) -> String {
        let expression = match self {
            Self::Number(path) => format!("try_variant_get(value,'$.{path}','BIGINT')"),
            Self::State => "variant_get(value,'$.state'), value IS NULL".into(),
            Self::Untyped(path) => format!("variant_get(value,'$.{path}')"),
            Self::Pair => "try_variant_get(value,'$.dense','BIGINT'), try_variant_get(value,'$.introduced','BIGINT')".into(),
            Self::Whole => "value".into(),
        };
        format!("SELECT id,{expression} FROM dyn_types")
    }

    fn check(self, model: &[Option<Value>], rows: usize, batches: &[RecordBatch]) -> Result<()> {
        let mut seen = vec![false; model.len()];
        for batch in batches {
            let ids = batch.column(0).as_primitive::<Int64Type>();
            let values = batch.column(1);
            let docs = if matches!(self, Self::Whole | Self::State | Self::Untyped(_)) {
                Some(parquet_variant_compute::variant_to_json(values)?)
            } else {
                None
            };
            for row in 0..batch.num_rows() {
                let key = ids.value(row) as usize;
                let id = key / 2 + (key % 2) * rows;
                assert!(!std::mem::replace(&mut seen[id], true));
                let doc = model[id].as_ref();
                match self {
                    Self::Pair => {
                        for (i, path) in [(1, "dense"), (2, "introduced")] {
                            let expected =
                                doc.and_then(|root| root.get(path)).and_then(Value::as_i64);
                            let a = batch.column(i).as_primitive::<Int64Type>();
                            assert_eq!(
                                a.is_valid(row).then(|| a.value(row)),
                                expected,
                                "{path} id={id}"
                            );
                        }
                    }
                    Self::Number(path) => {
                        let expected = doc
                            .and_then(|root| path.split('.').try_fold(root, |v, key| v.get(key)))
                            .and_then(Value::as_i64);
                        let a = values.as_primitive::<Int64Type>();
                        assert_eq!(
                            a.is_valid(row).then(|| a.value(row)),
                            expected,
                            "{self:?} id={id}"
                        );
                    }
                    Self::State | Self::Whole | Self::Untyped(_) => {
                        let expected = if self == Self::State {
                            assert_eq!(batch.column(2).as_boolean().value(row), doc.is_none());
                            doc.and_then(|v| v.get("state"))
                        } else if let Self::Untyped(path) = self {
                            doc.and_then(|v| v.get(path))
                        } else {
                            doc
                        };
                        let a = docs.as_ref().unwrap();
                        let actual = a
                            .is_valid(row)
                            .then(|| serde_json::from_str::<Value>(a.value(row)))
                            .transpose()?;
                        assert_eq!(actual.as_ref(), expected, "{self:?} id={id}");
                    }
                }
            }
        }
        assert!(seen.iter().all(|v| *v));
        Ok(())
    }
}

const BASE: &[Read] = &[
    Read::Number("dense"),
    Read::Number("sparse"),
    Read::Number("mixed"),
    Read::Number("nested.child"),
    Read::Number("cold"),
    Read::Number("missing"),
    Read::State,
    Read::Whole,
];

const UPDATED: &[Read] = &[
    Read::Number("dense"),
    Read::Number("sparse"),
    Read::Number("introduced"),
    Read::Number("nested.child"),
    Read::State,
    Read::Whole,
];

// Only the ignored sweep uses process CPU for query comparisons. Run in isolation.
fn cpu_us() -> u64 {
    let mut clock = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: The output points to a live writable timespec.
    let result = unsafe { libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, &mut clock) };
    assert_eq!(result, 0);
    clock.tv_sec as u64 * 1_000_000 + clock.tv_nsec as u64 / 1_000
}

#[derive(Debug)]
struct Cost {
    read: Read,
    base: u64,
    patch: u64,
    segments: u64,
    decoded: u64,
}

fn isolation(costs: &[Vec<Cost>], rows: usize) {
    for wider in &costs[1..] {
        for (reference, current) in costs[0].iter().zip(wider) {
            assert_eq!(reference.read, current.read);
            if !matches!(reference.read, Read::Number(_) | Read::State) {
                continue;
            }
            assert!(
                current.segments * 10 <= reference.segments * 11,
                "{reference:?} {current:?}"
            );
            assert!(
                current.decoded * 10 <= reference.decoded * 11,
                "{reference:?} {current:?}"
            );
            if rows > 1024 {
                assert!(
                    current.base * 10 <= reference.base * 11,
                    "{reference:?} {current:?}"
                );
            }
            let patch_work = if rows == 1024 { 2616 } else { 12616 };
            assert!(current.patch <= 65535 + patch_work, "{current:?}");
        }
    }
}

struct File {
    patch: bool,
    shredded: bool,
    bytes: u64,
    footer: u64,
}

struct Fixture {
    db: Database<Memory>,
    table: WriteTable,
    memory: Arc<Memory>,
    docs: Documents,
    profile: &'static str,
    rows: usize,
    width: usize,
    _dir: tempfile::TempDir,
}

impl Fixture {
    async fn open(profile: &'static str, rows: usize, width: usize) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let mut c = config(&dir, profile);
        c.analytics_write.shred_max_fields = if profile == "shredded" { 8 } else { 0 };
        c.query.cache.disk_bytes = 0;
        c.dynamic.max_input_bytes = 64 << 20;
        c.dynamic.max_output_bytes = 64 << 20;
        c.checkpoint.rows_per_file = rows;
        c.checkpoint.max_rows = 32768;
        c.checkpoint.memory_bytes = 128 << 20;
        c.checkpoint.temp_bytes = 256 << 20;
        c.compaction.enabled = false;
        // The two files overlap but differ in byte size after a sparse update.
        // Use the fanout trigger so the ratio rule does not reject this pair.
        c.compaction.fan_in = 2;
        c.compaction.warn_fanout = 2;
        c.compaction.target_rows = 32768;
        c.write.maintenance_bytes = 1 << 30;
        let memory = Arc::new(Memory::default());
        let db = Database::initialize(memory.clone(), c, "dynamic_cost".into()).await?;
        let table = create(&db, Table::DynTypes).await?;
        eprintln!("DYN_BUDGET {:?}", db.capacity_profile());
        let mut f = Self {
            db,
            table,
            memory,
            profile,
            docs: Vec::new(),
            rows,
            width,
            _dir: dir,
        };
        f.append().await?;
        assert_eq!(f.table.checkpoint_sample().data_files, 1);
        assert_eq!(
            f.table.checkpoint_sample().shredded_data_files,
            u64::from(profile == "shredded")
        );
        Ok(f)
    }

    async fn append(&mut self) -> Result<()> {
        let start = self.docs.len();
        self.docs
            .extend((start..start + self.rows).map(|id| document(id, self.width)));
        for (i, part) in self.docs[start..].chunks(1024).enumerate() {
            // Even and odd keys overlap so that the real compaction picker selects both files.
            let first = i * 1024;
            let ids = (first..first + part.len())
                .map(|n| (2 * n + start / self.rows) as i64)
                .collect();
            let records = records(ids, part)?;
            self.table
                .put(Put {
                    records,
                    timeout: None,
                })
                .await?;
        }
        checkpoint(&self.table).await
    }

    async fn update(&mut self, width: usize) -> Result<()> {
        // Touch only block zero. Every 32nd Base row previously had a sparse value.
        let mut ids = Vec::new();
        let mut values = Vec::new();
        for id in (0..self.rows.min(8192)).step_by(32) {
            let v = match id {
                0 => Some(json!({"state":null})),
                32 => None,
                _ => Some(
                    json!({"dense":id+200000, "introduced":id, "payload":sibling(id+100000,width)}),
                ),
            };
            ids.push((2 * id) as i64);
            self.docs[id] = v.clone();
            values.push(v);
        }
        self.table
            .update(Update::new(records(ids, &values)?))
            .await?;
        checkpoint(&self.table).await?;
        assert_eq!(self.files()?.values().filter(|f| f.patch).count(), 1);
        Ok(())
    }

    // Inspect pinned data files outside the query. The footer interval includes
    // metadata segments between the last data segment and EOF.
    fn files(&self) -> Result<BTreeMap<String, File>> {
        let view = self.table.read_view()?;
        let files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()?;
        let session = segment_checksum::vortex_session(TokioRuntime::current());
        let objects = self.memory.objects.lock().unwrap();
        let mut out = BTreeMap::new();
        for file in &files {
            for (object, patch) in std::iter::once((file.data().data().key(), false))
                .chain(file.patches().objects().map(|o| (o.key(), true)))
            {
                let key = crate::object_store::ObjectKey::new(object)?;
                let data = &objects[&key].bytes;
                let bytes = data.len() as u64;
                let opened = session
                    .open_options()
                    .open_buffer(ByteBuffer::from(data.as_slice().to_vec()))?;
                let footer = opened
                    .footer()
                    .segment_map()
                    .iter()
                    .map(|s| s.offset + u64::from(s.length))
                    .max()
                    .unwrap();
                out.insert(
                    object.to_owned(),
                    File {
                        patch,
                        shredded: {
                            use vortex::arrow::ArrowSessionExt;
                            let schema = session.arrow().to_arrow_schema(opened.dtype())?;
                            matches!(schema.field(1).data_type(),DataType::Struct(parts) if parts.find("typed_value").is_some())
                        },
                        bytes,
                        footer,
                    },
                );
            }
        }
        Ok(out)
    }

    async fn measure(
        &self,
        stage: &str,
        reads: &[Read],
        visibility: Visibility,
        width: usize,
        samples: usize,
    ) -> Result<Vec<Cost>> {
        let mut costs = Vec::new();
        let files = self.files()?;
        // The raw writer emits the extension-free two-binary-field layout
        // of legacy Base and sparse objects. Confirm the wire shape.
        if stage != "compact" {
            for file in files.values() {
                assert_eq!(
                    file.shredded,
                    self.profile == "shredded",
                    "patch={}",
                    file.patch
                );
            }
        }
        eprintln!(
            "DYN_SIZE profile={} rows={} stage={stage} width={width} base={} patch={}",
            self.profile,
            self.rows,
            files
                .values()
                .filter(|f| !f.patch)
                .map(|f| f.bytes)
                .sum::<u64>(),
            files
                .values()
                .filter(|f| f.patch)
                .map(|f| f.bytes)
                .sum::<u64>()
        );
        let trace = Trace::new(self.table.identity());
        for &read in reads {
            let mut req = QueryRequest::new(read.sql());
            req.visibility = visibility;
            for sample in 0..samples {
                clear_read_cache(&self.table).await;
                for warm in [false, true] {
                    self.memory.ranges.lock().unwrap().requests.clear();
                    let before = self.db.cache_sample().work;
                    let scan = self.table.read_sample();
                    let start = cpu_us();
                    let mut cursor = self.table.query(req.clone()).await?;
                    let mut batches = Vec::new();
                    while let Some(batch) = cursor.next().await? {
                        batches.push(batch);
                    }
                    drop(cursor);
                    let cpu = cpu_us() - start;
                    let after = self.db.cache_sample().work;
                    let end = self.table.read_sample();
                    let requests = std::mem::take(&mut self.memory.ranges.lock().unwrap().requests);
                    let mut base = 0;
                    let mut patch = 0;
                    let mut metadata = 0;
                    let mut patch_gets = 0;
                    for r in &requests {
                        let n = r.range.end - r.range.start;
                        if let Some(file) = files.get(r.key.as_str()) {
                            assert!(r.range.end <= file.bytes);
                            if file.patch {
                                patch += n;
                                patch_gets += 1;
                            } else {
                                base += n;
                            }
                            metadata += r.range.end.saturating_sub(file.footer.max(r.range.start));
                        } else {
                            metadata += n;
                        }
                    }
                    let projections = trace.physical_projections();
                    let calls = trace.unshred_calls();
                    let fills = after.column_fills - before.column_fills;
                    let hits = after.column_hits - before.column_hits;
                    let decoded = after.decoded_payload_bytes - before.decoded_payload_bytes;
                    let extracted = after.path_extraction_rows - before.path_extraction_rows;
                    let rebuilt = after.conversion_rows.iter().sum::<u64>()
                        - before.conversion_rows.iter().sum::<u64>();
                    let segments = end.scan_bytes - scan.scan_bytes;
                    let streams = end.scan_segment_requests - scan.scan_segment_requests;
                    eprintln!(
                        "DYN_A profile={} rows={} width={width} stage={stage} visibility={visibility:?} read={read:?} sample={sample} warm={warm} base={base} patch={patch} gets={} patch_gets={patch_gets} metadata={metadata} segments={segments} requests={streams} decoded={decoded} backing={} fills={fills} hits={hits} extracted={extracted} rebuilt={rebuilt} unshred={calls} cpu_us={cpu} projections={projections:?}",
                        self.profile,
                        self.rows,
                        requests.len(),
                        after.decoded_charged_bytes
                    );
                    read.check(&self.docs, self.rows, &batches)?;
                    if stage == "base"
                        && self.profile == "shredded"
                        && matches!(read, Read::Number("dense" | "sparse"))
                    {
                        assert_eq!((calls, rebuilt, extracted), (0, 0, 0));
                        // id and a nullable BIGINT bound the two projected buffers.
                        // Each block may have one partial validity byte.
                        let bound = 16 * self.rows + self.rows.div_ceil(8);
                        assert!(decoded <= bound as u64, "{read:?} decoded={decoded}");
                    }
                    let narrow = read != Read::Whole;
                    if !warm && sample == 0 {
                        costs.push(Cost {
                            read,
                            base,
                            patch,
                            segments,
                            decoded,
                        });
                    }
                    if self.profile == "shredded" && stage == "base" {
                        if matches!(read, Read::Number("cold" | "missing")) {
                            assert!(base <= if self.rows == 1024 { 68994 } else { 101700 });
                            assert!(requests.len() <= 6);
                        }
                        if matches!(read, Read::Number("sparse" | "dense" | "nested.child")) {
                            assert!(requests.len() <= 3);
                        }
                    }
                    if stage == "updated"
                        && self.profile == "shredded"
                        && matches!(read, Read::Number(_) | Read::State)
                    {
                        assert!(patch_gets <= 6, "{read:?} {patch_gets}");
                    }
                    if narrow {
                        assert_eq!((rebuilt, calls), (0, 0), "{read:?}");
                        assert!(
                            projections.iter().all(|p| !p.contains("payload")),
                            "{projections:?}"
                        );
                        if warm {
                            assert_eq!(extracted, 0, "{read:?}");
                        }
                    }
                    if stage != "compact" && matches!(read, Read::Number(_)) {
                        let clean = if self.rows == 1024 { 14450 } else { 165476 };
                        let extra = if stage == "updated" {
                            (self.rows.min(8192) as u64 * 5) + 1024
                        } else {
                            0
                        };
                        assert!(
                            after.decoded_charged_bytes <= clean + extra,
                            "{read:?} backing={}",
                            after.decoded_charged_bytes
                        );
                    }
                    if !warm && stage == "updated" && narrow {
                        assert_eq!(
                            projections
                                .iter()
                                .filter(|p| p.starts_with("patch(pos_"))
                                .count(),
                            1,
                            "{projections:?}"
                        );
                    }
                    if warm {
                        assert_eq!(fills, 0);
                        assert!(hits > 0);
                        assert_eq!((base, patch, decoded), (0, 0, 0));
                    }
                    if !warm && stage == "updated" && read == Read::Number("dense") {
                        assert!(patch > 0);
                    }
                }
            }
        }
        Ok(costs)
    }

    async fn compact(&self) -> Result<()> {
        let start = cpu_us();
        self.table.set_compaction_enabled(true)?;
        let result = self.table.request_compaction()?.wait().await?;
        let charged = compaction_charge(&self.table);
        assert!(
            result.publication.is_some(),
            "{:?}",
            self.table.maintenance_sample().compaction
        );
        self.table.publish_checkpoint()?.wait().await?;
        self.table.discard_local_checkpoint().await?;
        let cpu = cpu_us() - start;
        let work = self.table.maintenance_sample().compaction.lifecycle;
        eprintln!(
            "DYN_C profile={} rows={} m_maint={} state_charge={charged} cpu_us={cpu} encoded={} io={}",
            self.profile,
            self.docs.len(),
            self.db.capacity_profile().m_maint,
            work.encoded_bytes,
            work.settled_io_bytes
        );
        assert!(self.files()?.values().all(|f| !f.patch));
        Ok(())
    }
}

// Keep lists above DataFusion's small-list rewrite so the scan sees InListExpr.
async fn check_in_list() -> Result<()> {
    let mut f = Fixture::open("shredded", 12288, 1).await?;
    let trace = Trace::new(f.table.identity());
    let dense = "try_variant_get(value,'$.dense','BIGINT')";
    let hits = "(100000,100002,100004,100006)";
    let mixed = "variant_get(value,'$.mixed','BIGINT')";
    let text = "try_variant_get(value,'$.payload','STRING')";
    let payload = sibling(4, 1);
    // Exceed the file pruner's small-list limit to exercise both Vortex zones.
    let misses = (0..32)
        .map(|n| (2 * n).to_string())
        .collect::<Vec<_>>()
        .join(",");
    for (case, predicate) in [
        ("hit", format!("{dense} IN {hits}")),
        ("miss", format!("{dense} IN ({misses})")),
        ("not", format!("{dense} NOT IN {hits}")),
        (
            "wide",
            format!("{dense} IN (100002,100004,100006,3000000000)"),
        ),
        (
            "nullable",
            format!("{dense} IN (100002,100004,100006,NULL)"),
        ),
        ("text", format!("{text} IN ('{payload}','a','b','c')")),
        ("null", format!("{dense} IN (100002,NULL)")),
        ("not-null", format!("{dense} NOT IN (100002,NULL)")),
        ("wrapped", format!("NOT ({dense} IN (100002,NULL))")),
        ("mixed", format!("try_{mixed} IN {hits}")),
        (
            "strict",
            format!("{mixed} IN {hits} AND {dense} IN (100002,100004,100006,100008)"),
        ),
        (
            "updated",
            format!("{dense} IN (100000,100032,100064,200096)"),
        ),
    ] {
        if case == "updated" {
            f.update(1).await?;
        }
        let sql = format!("SELECT id FROM dyn_types WHERE {predicate} ORDER BY id");
        let read = async |reference| {
            trace.reference(reference);
            clear_read_cache(&f.table).await;
            f.memory.ranges.lock().unwrap().requests.clear();
            let before = f.db.cache_sample().work;
            let scan = f.table.read_sample();
            let (out, error) = oracle::actual(&f.table, QueryRequest::new(sql.clone())).await;
            let pushed = trace.scans().iter().any(|s| s.2);
            let bytes: u64 = f
                .memory
                .ranges
                .lock()
                .unwrap()
                .requests
                .iter()
                .map(|r| r.range.end - r.range.start)
                .sum();
            let requests = f.table.read_sample().scan_segment_requests - scan.scan_segment_requests;
            let after = f.db.cache_sample().work;
            let skipped = after.skipped_blocks - before.skipped_blocks;
            eprintln!(
                "DYN_IN {case} reference={reference} path_filter={pushed} skipped_blocks={skipped} requests={requests} origin_range_bytes={bytes} rows={}",
                out.rows.len()
            );
            if case == "strict" {
                assert!(
                    matches!(error, Some(EngineError::InvalidInput { .. })),
                    "{error:?}"
                );
            } else {
                assert!(error.is_none(), "{case}: {error:?}");
            }
            if !reference {
                match case {
                    "hit" => assert!(pushed && skipped == 1),
                    "miss" => {
                        assert!(pushed);
                        assert_eq!(
                            (skipped, requests, after.column_fills - before.column_fills),
                            (2, 0, 0)
                        );
                    }
                    "wide" | "mixed" | "strict" | "updated" => assert!(!pushed, "{case}"),
                    "text" | "nullable" | "not" => assert!(pushed, "{case}"),
                    _ => {}
                }
            }
            (out.rows, requests, bytes)
        };
        let (expected, full_requests, full_bytes) = read(true).await;
        let (rows, requests, bytes) = read(false).await;
        assert_eq!(rows, expected, "{case}");
        if case == "hit" {
            assert!(requests < full_requests && bytes < full_bytes);
        }
        if case == "updated" {
            assert_eq!(rows, [vec![Some("192".to_owned())]]);
        }
    }
    f.db.close().await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_dynamic_read_cost() -> Result<()> {
    check_in_list().await?;
    for profile in ["raw", "shredded"] {
        let mut f = Fixture::open(profile, 1024, 1).await?;
        for visibility in [Visibility::Indexed, Visibility::RealTime] {
            f.measure("base", BASE, visibility, 1, 1).await?;
            f.measure(
                "base",
                &[
                    Read::Untyped("dense"),
                    Read::Untyped("nested"),
                    Read::Untyped("missing"),
                    Read::Number("nested.residual"),
                ],
                visibility,
                1,
                1,
            )
            .await?;
        }
        let strict = QueryRequest::new(
            "SELECT variant_get(value,'$.mixed','BIGINT') FROM dyn_types WHERE id=0",
        );
        let (_, failure) = oracle::actual(&f.table, strict).await;
        assert!(
            matches!(failure, Some(EngineError::InvalidInput { .. })),
            "{failure:?}"
        );
        f.update(1).await?;
        for visibility in [Visibility::Indexed, Visibility::RealTime] {
            f.measure("updated", UPDATED, visibility, 1, 1).await?;
            f.measure(
                "updated",
                &[Read::Pair, Read::Untyped("dense"), Read::Untyped("state")],
                visibility,
                1,
                1,
            )
            .await?;
        }
        f.append().await?;
        f.compact().await?;
        for visibility in [Visibility::Indexed, Visibility::RealTime] {
            f.measure("compact", BASE, visibility, 1, 1).await?;
            f.measure("compact", &[Read::Number("introduced")], visibility, 1, 1)
                .await?;
        }
        f.db.close().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_dynamic_patch_isolation() -> Result<()> {
    let mut costs = Vec::new();
    for width in [1, 4, 16] {
        let mut f = Fixture::open("shredded", 1024, 1).await?;
        f.update(width).await?;
        costs.push(
            f.measure(
                "updated",
                &[
                    Read::State,
                    Read::Number("dense"),
                    Read::Number("sparse"),
                    Read::Number("introduced"),
                    Read::Pair,
                ],
                Visibility::Indexed,
                width,
                1,
            )
            .await?,
        );
        f.db.close().await?;
    }
    isolation(&costs, 1024);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated sibling-width measurement"]
async fn sibling_width() -> Result<()> {
    for rows in [1024, 12288] {
        for profile in ["raw", "shredded"] {
            let mut base = Vec::new();
            let mut updated = Vec::new();
            for width in [1, 4, 16] {
                let f = Fixture::open(profile, rows, width).await?;
                base.push(
                    f.measure("base", BASE, Visibility::Indexed, width, 5)
                        .await?,
                );
                f.db.close().await?;
            }
            for width in [1, 4, 16] {
                let mut f = Fixture::open(profile, rows, 1).await?;
                f.update(width).await?;
                updated.push(
                    f.measure("updated", UPDATED, Visibility::Indexed, width, 5)
                        .await?,
                );
                f.db.close().await?;
            }
            if profile == "shredded" {
                isolation(&base, rows);
                isolation(&updated, rows);
            }
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated whole-document and compaction CPU guard"]
async fn maintenance_cost() -> Result<()> {
    for profile in ["raw", "shredded"] {
        for _ in 0..5 {
            let mut f = Fixture::open(profile, 1024, 1).await?;
            f.update(1).await?;
            f.append().await?;
            f.compact().await?;
            f.measure("compact", &[Read::Whole], Visibility::Indexed, 1, 1)
                .await?;
            f.db.close().await?;
        }
    }
    Ok(())
}
