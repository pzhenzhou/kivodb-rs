//! Local, immutable directory pages and their authenticated IPC message codec.
//! Pack ownership and remote reads are deliberately outside this module.
pub(crate) mod arrays;
mod columns;
pub mod gc_graph;
pub mod gc_graph_job;
pub mod gc_source;
pub mod gc_sweep;
pub mod gc_work;
pub(crate) mod values;
use std::sync::Arc;

use arrays::Cell;
use arrow_array::{Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};
use columns::Columns;

use super::*;
use crate::common::config::ArtifactCaps;
use crate::common::identity::CommitSeq;
pub use crate::domain::layout::FileKey;
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeafValue {
    FileShard {
        object: Arc<ObjectRef>,
        summary: FileSummary,
    },
    Deletion {
        rows: u64,
        deleted: u64,
        object: Option<Arc<ObjectRef>>,
    },
    /// An unfinished GC task. Completed tasks are removed from the tree.
    GcWork(Arc<gc_work::WorkRecord>),
    GcSource(Arc<gc_source::SourceRecord>),
    GcGraph(Arc<gc_graph::GraphRecord>),
    GcGraphJob(Arc<gc_graph_job::GraphJobRecord>),
    GcSweep(Arc<gc_sweep::SweepRecord>),
    Operation {
        segment: Arc<ObjectRef>,
        record_index: u64,
        csn: CommitSeq,
    },
    Revision {
        segment: Arc<ObjectRef>,
        record_index: u64,
        kind: ResultKind,
        schema: [u8; 32],
    },
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeafEntry {
    pub key: Vec<u8>,
    pub value: LeafValue,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildEntry {
    pub lower: Option<Vec<u8>>,
    pub page: Arc<PageRef>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Entries {
    Leaf(Vec<LeafEntry>),
    Internal(Vec<ChildEntry>),
}
/// Construction validates semantics. Published pages expose no mutable columns.
#[derive(Clone, Debug)]
pub struct Page {
    binding: PageSchema,
    entries: Entries,
    summary: SubtreeSummary,
    shape: PageShape,
    bound: IpcBounds,
}
impl Page {
    pub fn new(
        binding: PageSchema,
        entries: Entries,
        key_cap: usize,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        let schema = page_schema(&binding)?;
        let directory_key_cap = key_cap;
        let mut key_bytes = 0usize;
        let mut object_bytes = 0usize;
        let mut file_keys = 0usize;
        let mut summaries = Vec::new();
        let rows = match &entries {
            Entries::Leaf(rows) => {
                if binding.level != 0 || rows.is_empty() {
                    return Err(FormatError::Corruption("leaf level or empty page"));
                }
                let mut layout = LeafShape::default();
                for (i, e) in rows.iter().enumerate() {
                    if i > 0 && rows[i - 1].key >= e.key {
                        return Err(FormatError::Corruption("leaf key order or size"));
                    }
                    check_entry(&binding, e, key_cap)?;
                    layout.push(e);
                    summaries.push(entry_summary(&binding, e)?);
                }
                key_bytes = layout.key_bytes;
                object_bytes = layout.object_bytes;
                file_keys = 0;
                rows.len()
            }
            Entries::Internal(rows) => {
                if binding.level == 0 || !(2..=128).contains(&rows.len()) {
                    return Err(FormatError::Corruption("internal level or fanout"));
                }
                let mut child = binding.clone();
                child.level -= 1;
                let child_schema = schema_identity(page_schema(&child)?.as_ref())?;
                for (i, e) in rows.iter().enumerate() {
                    if let Some(k) = &e.lower {
                        if k.is_empty() || k.len() > directory_key_cap {
                            return Err(FormatError::Corruption("separator size"));
                        }
                        key_bytes = key_bytes.max(k.len());
                    }
                    if i > 0 && (e.lower.is_none() || rows[i - 1].lower >= e.lower) {
                        return Err(FormatError::Corruption("separator order"));
                    }
                    if rows[..i].iter().any(|p| p.page == e.page) {
                        return Err(FormatError::Corruption("repeated child"));
                    }
                    object_bytes = object_bytes.max(e.page.pack().object().object_bytes());
                    if e.page.schema() != &child_schema {
                        return Err(FormatError::Corruption("child schema binding"));
                    }
                    summaries.push(e.page.summary().clone());
                }
                rows.len()
            }
        };
        if key_bytes > directory_key_cap {
            return Err(FormatError::Corruption("page tuple cap"));
        }
        let summary = combine(binding.directory, &summaries)?;
        let shape = PageShape {
            rows: rows as u64,
            file_keys: file_keys as u64,
            key_bytes: key_bytes as u64,
            object_bytes: object_bytes as u64,
            selection_items: 0,
        };
        let bound = IpcBounds::for_schema(&schema, shape)?;
        if !bound.fits(caps.encoded, caps.decoded) {
            return Err(FormatError::ResourceExhausted("directory page"));
        }
        Ok(Self {
            binding,
            entries,
            summary,
            shape,
            bound,
        })
    }

    pub fn binding(&self) -> &PageSchema {
        &self.binding
    }

    pub fn entries(&self) -> &Entries {
        &self.entries
    }

    pub fn summary(&self) -> &SubtreeSummary {
        &self.summary
    }

    pub fn bounds(&self) -> IpcBounds {
        self.bound
    }

    pub fn shape(&self) -> PageShape {
        self.shape
    }

    /// The pack writer appends this batch to an IPC file without a second
    /// stream encoding of the same page.
    pub(crate) fn to_batch(&self) -> Result<RecordBatch, FormatError> {
        let schema = page_schema(&self.binding)?;
        let rows = self.cells()?;
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| arrays::array(f, &rows.iter().map(|r| r[i].clone()).collect::<Vec<_>>()))
            .collect::<Result<_, _>>()?;
        RecordBatch::try_new(schema, columns).map_err(|_| FormatError::Corruption("page batch"))
    }

    pub fn encode(&self) -> Result<FrozenPage, FormatError> {
        let batch = self.to_batch()?;
        let bytes = encode_batch(&batch)?;
        if bytes.len() as u64 > self.bound.encoded {
            return Err(FormatError::Corruption("IPC bound violated"));
        }
        // This also checks every variable-width field against the sizing model.
        super::preflight::preflight_layout(
            &bytes,
            batch.schema_ref(),
            self.shape,
            self.bound.encoded,
            self.bound.decoded,
        )?;
        Ok(FrozenPage {
            digest: crate::object_store::digest(&bytes),
            schema: schema_identity(batch.schema_ref())?,
            bytes: bytes.into(),
            shape: self.shape,
            bound: self.bound,
        })
    }

    /// Decode only a bounded, authenticated RecordBatch block. The caller pins
    /// the expected schema from the authenticated pack footer before this call.
    pub fn decode(
        bytes: &[u8],
        digest: [u8; 32],
        schema_id: [u8; 32],
        binding: PageSchema,
        expected: PageExpectation,
        key_cap: usize,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        let bytes = bytes::Bytes::copy_from_slice(bytes);
        let (columns, observed) = admit(&bytes, digest, schema_id, &binding, expected, caps)?;
        materialize(binding, &columns, observed, key_cap, caps)
    }

    /// Decode a block from an already authenticated pack. The pack reader
    /// checks the footer range and schema before calling this internal method.
    pub(super) fn from_pack(
        bytes: &[u8],
        binding: PageSchema,
        expected: PageExpectation,
        key_cap: usize,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        let schema = page_schema(&binding)?;
        let observed = super::preflight::authenticated_page(
            bytes,
            &schema,
            expected,
            caps.encoded,
            caps.decoded,
        )?;
        let batch = decode_batch(bytes::Bytes::copy_from_slice(bytes), schema)?;
        materialize(
            binding,
            &arrow_array::StructArray::from(batch),
            observed,
            key_cap,
            caps,
        )
    }

    fn cells(&self) -> Result<Vec<Vec<Cell>>, FormatError> {
        use Cell::{Bytes as B, U};
        match &self.entries {
            Entries::Internal(rows) => Ok(rows
                .iter()
                .map(|e| {
                    vec![
                        e.lower.clone().map(B).unwrap_or(Cell::Null),
                        values::page(&e.page),
                    ]
                })
                .collect()),
            Entries::Leaf(rows) => rows
                .iter()
                .map(|e| {
                    let mut row = vec![B(e.key.clone())];
                    row.extend(match &e.value {
                        LeafValue::FileShard { object, summary } => {
                            vec![values::object(object), values::file_stats(*summary)]
                        }
                        LeafValue::Deletion {
                            rows,
                            deleted,
                            object,
                        } => vec![
                            U(*rows),
                            U(*deleted),
                            object.as_deref().map_or(Cell::Null, values::object),
                        ],
                        LeafValue::GcWork(v) => v.cells(),
                        LeafValue::GcSource(v) => v.cells(),
                        LeafValue::GcGraph(v) => v.cells(),
                        LeafValue::GcGraphJob(v) => v.cells(),
                        LeafValue::GcSweep(v) => v.cells(),
                        LeafValue::Operation {
                            segment,
                            record_index,
                            csn,
                        } => vec![values::object(segment), U(*record_index), U(*csn)],
                        LeafValue::Revision {
                            segment,
                            record_index,
                            kind,
                            schema,
                        } => vec![
                            values::object(segment),
                            U(*record_index),
                            U(*kind as u64),
                            B(schema.to_vec()),
                        ],
                    });
                    Ok(row)
                })
                .collect(),
        }
    }
}
#[derive(Clone, Debug)]
pub struct FrozenPage {
    bytes: bytes::Bytes,
    digest: [u8; 32],
    schema: [u8; 32],
    shape: PageShape,
    bound: IpcBounds,
}
impl FrozenPage {
    pub fn bytes(&self) -> &bytes::Bytes {
        &self.bytes
    }

    pub fn digest(&self) -> [u8; 32] {
        self.digest
    }

    pub fn schema(&self) -> [u8; 32] {
        self.schema
    }

    pub fn shape(&self) -> PageShape {
        self.shape
    }

    pub fn bounds(&self) -> IpcBounds {
        self.bound
    }
}
/// A decoded page bound to the authenticated reference it was decoded from.
/// Only `decode` constructs it, so a holder never re-encodes to re-verify.
/// Construction authenticates the bytes, admits the IPC layout and checks
/// strict key order without allocating entries. Read-only routing reads single
/// rows from the typed columns; `page` materializes and fully validates the
/// owned page once, on first use.
#[derive(Clone, Debug)]
pub struct VerifiedPage {
    reference: Arc<PageRef>,
    inner: Arc<Decoded>,
}
#[derive(Debug)]
struct Decoded {
    binding: PageSchema,
    columns: arrow_array::StructArray,
    observed: PageShape,
    key_cap: usize,
    caps: ArtifactCaps,
    /// Schema identity that every child reference of an internal page must carry.
    child_schema: Option<[u8; 32]>,
    page: std::sync::OnceLock<Result<Arc<Page>, FormatError>>,
}
impl VerifiedPage {
    /// Authenticate `bytes` against `reference` and admit them. The Arrow
    /// columns share the `bytes` allocation; no entry is materialized here.
    pub fn decode(
        reference: Arc<PageRef>,
        bytes: bytes::Bytes,
        binding: PageSchema,
        key_cap: usize,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        if bytes.len() as u64 != reference.range().length() {
            return Err(FormatError::Corruption("page block length"));
        }
        let (columns, observed) = admit(
            &bytes,
            *reference.digest(),
            *reference.schema(),
            &binding,
            PageExpectation {
                rows: reference.entries(),
                decoded_bytes: reference.decoded_bytes(),
            },
            caps,
        )?;
        let child_schema = if binding.level > 0 {
            let mut child = binding.clone();
            child.level -= 1;
            Some(schema_identity(page_schema(&child)?.as_ref())?)
        } else {
            None
        };
        let inner = Decoded {
            binding,
            columns,
            observed,
            key_cap,
            caps,
            child_schema,
            page: std::sync::OnceLock::new(),
        };
        inner.check_order()?;
        Ok(Self {
            reference,
            inner: Arc::new(inner),
        })
    }

    pub fn reference(&self) -> &Arc<PageRef> {
        &self.reference
    }

    pub fn binding(&self) -> &PageSchema {
        &self.inner.binding
    }

    /// The owned page, materialized and validated once. Validation compares
    /// the page with every value that the parent reference records.
    pub fn page(&self) -> Result<Arc<Page>, FormatError> {
        self.inner
            .page
            .get_or_init(|| {
                let d = &self.inner;
                let page =
                    materialize(d.binding.clone(), &d.columns, d.observed, d.key_cap, d.caps)?;
                if self.reference.summary() != page.summary()
                    || self.reference.entries() != page.shape().rows
                    || self.reference.decoded_bytes() < page.bounds().decoded
                {
                    return Err(FormatError::Corruption("verified page reference"));
                }
                Ok(Arc::new(page))
            })
            .clone()
    }

    pub fn rows(&self) -> usize {
        self.inner.columns.len()
    }

    /// Leaf key at `row`, read in place.
    pub fn key(&self, row: usize) -> Option<&[u8]> {
        let keys = self.inner.first_column()?;
        (self.inner.binding.level == 0 && row < keys.len()).then(|| keys.value(row))
    }

    /// Internal lower bound at `row`, read in place. The first bound may be absent.
    pub fn lower(&self, row: usize) -> Option<&[u8]> {
        let lower = self.inner.first_column()?;
        (self.inner.binding.level > 0 && row < lower.len() && !lower.is_null(row))
            .then(|| lower.value(row))
    }

    /// Child reference at `row` of an internal page. Only this row is decoded.
    pub fn child(&self, row: usize) -> Result<Arc<PageRef>, FormatError> {
        let d = &self.inner;
        let Columns::Internal { children, .. } = Columns::new(&d.binding, &d.columns)? else {
            return Err(FormatError::Corruption("child of a leaf page"));
        };
        if row >= d.columns.len() {
            return Err(FormatError::Corruption("child index"));
        }
        let child = children.get(row)?;
        if Some(*child.schema()) != d.child_schema {
            return Err(FormatError::Corruption("child schema binding"));
        }
        Ok(child)
    }

    /// Binary search the leaf keys in place; decode and validate only the match.
    pub fn find(&self, key: &[u8]) -> Result<Option<LeafValue>, FormatError> {
        let d = &self.inner;
        let keys = d
            .first_column()
            .ok_or(FormatError::Corruption("typed page field"))?;
        let (mut lo, mut hi) = (0, keys.len());
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match keys.value(mid).cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => {
                    let entry = Columns::new(&d.binding, &d.columns)?.entry(mid, d.key_cap)?;
                    check_entry(&d.binding, &entry, d.key_cap)?;
                    return Ok(Some(entry.value));
                }
            }
        }
        Ok(None)
    }
}
impl Decoded {
    fn first_column(&self) -> Option<&arrow_array::BinaryArray> {
        self.columns
            .columns()
            .first()?
            .as_any()
            .downcast_ref::<arrow_array::BinaryArray>()
    }

    /// Strict key order without allocation. Leaf keys and internal separators
    /// after the first must be present and strictly increasing.
    fn check_order(&self) -> Result<(), FormatError> {
        let keys = self
            .first_column()
            .ok_or(FormatError::Corruption("typed page field"))?;
        let n = keys.len();
        if self.binding.level == 0 {
            if n == 0
                || keys.null_count() != 0
                || (1..n).any(|i| keys.value(i - 1) >= keys.value(i))
            {
                return Err(FormatError::Corruption("leaf key order or size"));
            }
        } else if !(2..=128).contains(&n)
            || (1..n).any(|i| {
                keys.is_null(i) || (!keys.is_null(i - 1) && keys.value(i - 1) >= keys.value(i))
            })
        {
            return Err(FormatError::Corruption("separator order"));
        }
        Ok(())
    }
}
pub(super) fn encode_batch(batch: &RecordBatch) -> Result<Vec<u8>, FormatError> {
    let options = IpcWriteOptions::default();
    let (dicts, data) = IpcDataGenerator::default()
        .encode(
            batch,
            &mut DictionaryTracker::new(true),
            &options,
            &mut Default::default(),
        )
        .map_err(|_| FormatError::Corruption("IPC encoding"))?;
    if !dicts.is_empty() {
        return Err(FormatError::Unsupported("directory dictionaries"));
    }
    let mut bytes = Vec::new();
    write_message(&mut bytes, data, &options)
        .map_err(|_| FormatError::Corruption("IPC framing"))?;
    Ok(bytes)
}
/// The returned arrays share `bytes`; nothing is copied.
pub(crate) fn decode_batch(
    bytes: bytes::Bytes,
    schema: arrow_schema::SchemaRef,
) -> Result<RecordBatch, FormatError> {
    let meta = i32::from_le_bytes(
        bytes[4..8]
            .try_into()
            .map_err(|_| FormatError::Corruption("IPC framing"))?,
    );
    let block = arrow_ipc::Block::new(0, meta + 8, (bytes.len() - meta as usize - 8) as i64);
    arrow_ipc::reader::FileDecoder::new(schema, arrow_ipc::MetadataVersion::V5)
        .read_record_batch(&block, &Buffer::from(bytes))
        .map_err(|_| FormatError::Corruption("IPC decoding"))?
        .ok_or(FormatError::Corruption("missing IPC batch"))
}
fn numeric(key: &[u8]) -> Result<u64, FormatError> {
    Ok(u64::from_be_bytes(key.try_into().map_err(|_| {
        FormatError::Corruption("numeric directory key")
    })?))
}
/// Validate one leaf entry independently of its neighbors. A builder checks
/// each new entry once; existing entries were checked when their page was built.
pub(crate) fn check_entry(
    binding: &PageSchema,
    e: &LeafEntry,
    key_cap: usize,
) -> Result<(), FormatError> {
    let directory_key_cap = key_cap;
    if e.key.is_empty() || e.key.len() > directory_key_cap {
        return Err(FormatError::Corruption("leaf key order or size"));
    }
    validate_value(binding, e)?;
    entry_summary(binding, e).map(|_| ())
}
fn validate_value(binding: &PageSchema, e: &LeafEntry) -> Result<(), FormatError> {
    let bad = || FormatError::Corruption("directory value binding");
    match (&binding.directory, &e.value) {
        (DirectoryKind::Files, LeafValue::FileShard { object, summary })
            if object.kind() == ObjectKind::FileMetadata =>
        {
            summary.validate(false)
        }
        (
            DirectoryKind::Deletions,
            LeafValue::Deletion {
                rows,
                deleted,
                object,
            },
        ) if *deleted > 0
            && deleted <= rows
            && match object {
                None => deleted == rows,
                Some(v) => deleted < rows && v.kind() == ObjectKind::Selection,
            } =>
        {
            Ok(())
        }
        (DirectoryKind::GcWork, LeafValue::GcWork(v)) => v.validate(&e.key),
        (DirectoryKind::GcSource, LeafValue::GcSource(v)) => v.validate(&e.key),
        (DirectoryKind::GcGraph, LeafValue::GcGraph(v)) => v.validate(&e.key),
        (DirectoryKind::GcGraphJob, LeafValue::GcGraphJob(v)) => v.validate(&e.key),
        (DirectoryKind::GcSweep, LeafValue::GcSweep(v)) => v.validate(&e.key),
        (DirectoryKind::Operation, LeafValue::Operation { segment, csn, .. }) => {
            if segment.kind() != ObjectKind::Results
                || *csn == 0
                || e.key.len() > 256
                || std::str::from_utf8(&e.key).is_err()
            {
                return Err(bad());
            }
            Ok(())
        }
        (DirectoryKind::Revision, LeafValue::Revision { segment, .. }) => {
            if segment.kind() != ObjectKind::Results {
                return Err(bad());
            }
            Ok(())
        }
        _ => Err(bad()),
    }
}
/// The subtree summary that one leaf entry contributes.
fn entry_summary(binding: &PageSchema, e: &LeafEntry) -> Result<SubtreeSummary, FormatError> {
    match (&binding.directory, &e.value) {
        (DirectoryKind::Files, LeafValue::FileShard { summary, .. }) => {
            Ok(SubtreeSummary::Files(*summary))
        }
        (DirectoryKind::Deletions, LeafValue::Deletion { rows, deleted, .. }) => {
            Ok(SubtreeSummary::Files(FileSummary {
                files: 1,
                rows: *rows,
                deleted: *deleted,
                empty: u64::from(rows == deleted),
                ..Default::default()
            }))
        }
        (DirectoryKind::GcWork, LeafValue::GcWork(_))
        | (DirectoryKind::GcSource, LeafValue::GcSource(_))
        | (DirectoryKind::GcGraph, LeafValue::GcGraph(_))
        | (DirectoryKind::GcGraphJob, LeafValue::GcGraphJob(_))
        | (DirectoryKind::GcSweep, LeafValue::GcSweep(_))
        | (DirectoryKind::Operation, LeafValue::Operation { .. }) => Ok(SubtreeSummary::Count(1)),
        (DirectoryKind::Revision, LeafValue::Revision { kind, .. }) => {
            let csn = numeric(&e.key)?;
            Ok(SubtreeSummary::Revisions(Coverage::new(
                csn,
                csn,
                1,
                u64::from(*kind == ResultKind::Data),
                u64::from(*kind == ResultKind::Schema),
            )?))
        }
        _ => Err(FormatError::Corruption("directory value binding")),
    }
}
/// Summary of leaf entries in key order, without per-entry validation.
pub(crate) fn leaf_summary(
    binding: &PageSchema,
    rows: &[LeafEntry],
) -> Result<SubtreeSummary, FormatError> {
    combine(
        binding.directory,
        &rows
            .iter()
            .map(|e| entry_summary(binding, e))
            .collect::<Result<Vec<_>, _>>()?,
    )
}
/// Longest object string that a value encodes (see `PageShape::object_bytes`).
fn value_object_bytes(e: &LeafEntry) -> usize {
    match &e.value {
        LeafValue::FileShard { object, .. } => object.object_bytes(),
        LeafValue::Deletion { object, .. } => object.as_deref().map_or(0, ObjectRef::object_bytes),
        LeafValue::GcWork(v) => v.object_bytes(),
        LeafValue::GcSource(v) => v.object_bytes(),
        LeafValue::GcGraph(v) => v.object_bytes(),
        LeafValue::GcGraphJob(v) => v.object_bytes(),
        LeafValue::GcSweep(v) => v.object_bytes(),
        LeafValue::Operation { segment, .. } | LeafValue::Revision { segment, .. } => {
            segment.object_bytes()
        }
    }
}
/// Incremental leaf shape in key order. Split planning extends one prefix at
/// a time instead of rebuilding and revalidating a page per boundary.
#[derive(Clone, Default)]
pub(crate) struct LeafShape {
    rows: u64,
    key_bytes: usize,
    object_bytes: usize,
}
impl LeafShape {
    pub(crate) fn push(&mut self, e: &LeafEntry) {
        self.rows += 1;
        self.key_bytes = self.key_bytes.max(e.key.len());
        self.object_bytes = self.object_bytes.max(value_object_bytes(e));
    }

    pub(crate) fn shape(&self) -> PageShape {
        PageShape {
            rows: self.rows,
            file_keys: 0,
            key_bytes: self.key_bytes as u64,
            object_bytes: self.object_bytes as u64,
            selection_items: 0,
        }
    }
}
/// Compose summaries in key order. Revision adjacency is not operation ordering.
pub fn combine(
    kind: DirectoryKind,
    values: &[SubtreeSummary],
) -> Result<SubtreeSummary, FormatError> {
    let mut iter = values.iter();
    let mut out = iter
        .next()
        .cloned()
        .ok_or(FormatError::Corruption("empty summary"))?;
    for v in std::iter::once(&out.clone()).chain(iter.clone()) {
        match (kind, v) {
            (DirectoryKind::Files | DirectoryKind::Deletions, SubtreeSummary::Files(s)) => {
                s.validate(kind == DirectoryKind::Deletions)?
            }
            (DirectoryKind::Revision, SubtreeSummary::Revisions(_)) => {}
            (
                DirectoryKind::Operation
                | DirectoryKind::GcWork
                | DirectoryKind::GcSource
                | DirectoryKind::GcGraph
                | DirectoryKind::GcGraphJob
                | DirectoryKind::GcSweep,
                SubtreeSummary::Count(_),
            ) => {}
            _ => return Err(FormatError::Corruption("summary kind")),
        }
    }
    for v in iter {
        out = match (out, v) {
            (SubtreeSummary::Files(a), SubtreeSummary::Files(b)) => {
                SubtreeSummary::Files(a.append(*b)?)
            }
            (SubtreeSummary::Count(a), SubtreeSummary::Count(b)) => {
                SubtreeSummary::Count(super::checked_sum(a, *b)?)
            }
            (SubtreeSummary::Revisions(a), SubtreeSummary::Revisions(b)) => {
                SubtreeSummary::Revisions(a.append(*b)?)
            }
            _ => return Err(FormatError::Corruption("summary kind")),
        };
    }
    Ok(out)
}
/// Authenticate and admit one IPC block, then decode its Arrow columns
/// without copying the bytes. No entry is materialized here.
fn admit(
    bytes: &bytes::Bytes,
    digest: [u8; 32],
    schema_id: [u8; 32],
    binding: &PageSchema,
    expected: PageExpectation,
    caps: ArtifactCaps,
) -> Result<(arrow_array::StructArray, PageShape), FormatError> {
    let schema = page_schema(binding)?;
    if schema_identity(&schema)? != schema_id {
        return Err(FormatError::Corruption("page schema identity"));
    }
    let observed = preflight_page(
        bytes,
        &digest,
        &schema,
        expected,
        caps.encoded,
        caps.decoded,
    )?;
    let batch = decode_batch(bytes.clone(), schema)?;
    Ok((arrow_array::StructArray::from(batch), observed))
}
/// Materialize all entries and validate the complete page.
fn materialize(
    binding: PageSchema,
    columns: &arrow_array::StructArray,
    observed: PageShape,
    key_cap: usize,
    caps: ArtifactCaps,
) -> Result<Page, FormatError> {
    let entries = Columns::new(&binding, columns)?.entries(key_cap)?;
    let page = Page::new(binding, entries, key_cap, caps)?;
    if page.shape.file_keys != observed.file_keys
        || page.shape.key_bytes > observed.key_bytes
        || page.shape.object_bytes > observed.object_bytes
        || observed.selection_items != 0
    {
        return Err(FormatError::Corruption("page shape mismatch"));
    }
    Ok(page)
}
#[cfg(test)]
mod tests;

mod footer;
pub(crate) use footer::VerifiedFooter;
