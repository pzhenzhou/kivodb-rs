//! Local, immutable directory pages and their authenticated IPC message codec.
//! Pack ownership and remote reads are deliberately outside this module.
pub(super) mod arrays;
pub mod gc_graph;
pub mod gc_graph_job;
pub mod gc_source;
pub mod gc_work;
pub(super) mod values;
use std::sync::Arc;

use arrays::Cell;
use arrow_array::{Array, RecordBatch};
use arrow_buffer::Buffer;
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};

use super::*;
use crate::common::config::ArtifactCaps;

/// File-directory identity without an object descriptor or deletion state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileKey {
    cluster_min: Vec<u8>,
    file_id: String,
}
impl FileKey {
    pub fn new(cluster_min: Vec<u8>, file_id: String) -> Result<Self, FormatError> {
        if cluster_min.is_empty() || file_id.is_empty() || file_id.len() > IDENTITY_CAP {
            return Err(FormatError::Corruption("file key"));
        }
        Ok(Self {
            cluster_min,
            file_id,
        })
    }

    pub fn from_file(file: &DataFileRef) -> Self {
        Self {
            cluster_min: file.cluster_bounds().0.to_vec(),
            file_id: file.file_id().into(),
        }
    }

    pub fn cluster_min(&self) -> &[u8] {
        &self.cluster_min
    }

    pub fn file_id(&self) -> &str {
        &self.file_id
    }

    pub fn encoded(&self) -> Vec<u8> {
        let mut key = self.cluster_min.clone();
        key.extend_from_slice(self.file_id.as_bytes());
        key
    }
}
/// Persisted PK leaves contain live entries only. Delete removes the key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryValue {
    pub revision: u64,
    pub mutation_ordinal: u64,
    pub location: (FileKey, u64),
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeafValue {
    /// An unfinished GC task. Completed tasks are removed from the tree.
    GcWork(Arc<gc_work::WorkRecord>),
    GcSource(Arc<gc_source::SourceRecord>),
    GcGraph(Arc<gc_graph::GraphRecord>),
    GcGraphJob(Arc<gc_graph_job::GraphJobRecord>),
    Primary(PrimaryValue),
    File(FileState),
    Operation {
        segment: Arc<ObjectRef>,
        record_index: u64,
        revision: u64,
    },
    Revision {
        segment: Arc<ObjectRef>,
        record_index: u64,
        kind: ResultKind,
        schema: [u8; 32],
    },
    Selection {
        page: Arc<ObjectRef>,
        span_start: u64,
        span_end: u64,
        cardinality: u64,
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
        let directory_key_cap = directory_key_cap(&binding, key_cap)?;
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
                file_keys = layout.files.len();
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
                    if let SubtreeSummary::Files {
                        cluster_min,
                        cluster_max,
                        ..
                    } = e.page.summary()
                    {
                        key_bytes = key_bytes.max(cluster_min.len()).max(cluster_max.len());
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
    pub(super) fn to_batch(&self) -> Result<RecordBatch, FormatError> {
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

    fn cells(&self) -> Result<Vec<Vec<Cell>>, FormatError> {
        use Cell::{Bytes as B, Fields as F, List as L, U};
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
            Entries::Leaf(rows) => {
                let mut files: Vec<FileKey> = Vec::new();
                for row in rows {
                    if let LeafValue::Primary(PrimaryValue {
                        location: (f, _), ..
                    }) = &row.value
                        && !files.contains(f)
                    {
                        files.push(f.clone());
                    }
                }
                rows.iter()
                    .enumerate()
                    .map(|(i, e)| {
                        let mut row = vec![B(e.key.clone())];
                        row.extend(match &e.value {
                            LeafValue::GcWork(v) => v.cells(),
                            LeafValue::GcSource(v) => v.cells(),
                            LeafValue::GcGraph(v) => v.cells(),
                            LeafValue::GcGraphJob(v) => v.cells(),
                            LeafValue::Primary(v) => vec![
                                F(vec![U(v.revision), U(v.mutation_ordinal)]),
                                F(vec![
                                    U(files
                                        .iter()
                                        .position(|x| x == &v.location.0)
                                        .ok_or(FormatError::Corruption("file key table"))?
                                        as u64),
                                    U(v.location.1),
                                ]),
                                if i == 0 {
                                    L(files
                                        .iter()
                                        .map(|f| {
                                            F(vec![
                                                B(f.cluster_min.clone()),
                                                Cell::Text(f.file_id.clone()),
                                            ])
                                        })
                                        .collect())
                                } else {
                                    Cell::Null
                                },
                            ],
                            LeafValue::File(v) => {
                                vec![values::file(v.data()), values::selection(v.deleted())]
                            }
                            LeafValue::Operation {
                                segment,
                                record_index,
                                revision,
                            } => vec![values::object(segment), U(*record_index), U(*revision)],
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
                            LeafValue::Selection {
                                page,
                                span_start,
                                span_end,
                                cardinality,
                            } => vec![
                                values::object(page),
                                U(*span_start),
                                U(*span_end),
                                U(*cardinality),
                            ],
                        });
                        Ok(row)
                    })
                    .collect()
            }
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
                    let entry =
                        Columns::new(&d.binding, &d.columns)?.entry(mid, d.key_cap, None)?;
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
pub(super) fn decode_batch(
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
/// Leaf tuples may exceed the PK key cap only by a File directory identity.
fn directory_key_cap(binding: &PageSchema, key_cap: usize) -> Result<usize, FormatError> {
    key_cap
        .checked_add(if binding.directory == DirectoryKind::File {
            IDENTITY_CAP
        } else {
            0
        })
        .ok_or(FormatError::ResourceExhausted("directory key cap"))
}
/// Validate one leaf entry independently of its neighbors. A builder checks
/// each new entry once; existing entries were checked when their page was built.
pub(crate) fn check_entry(
    binding: &PageSchema,
    e: &LeafEntry,
    key_cap: usize,
) -> Result<(), FormatError> {
    let directory_key_cap = directory_key_cap(binding, key_cap)?;
    if e.key.is_empty() || e.key.len() > directory_key_cap {
        return Err(FormatError::Corruption("leaf key order or size"));
    }
    if let LeafValue::File(state) = &e.value {
        let (lo, hi) = state.data().cluster_bounds();
        if lo.len() > key_cap || hi.len() > key_cap {
            return Err(FormatError::Corruption("file tuple cap"));
        }
    }
    if value_key_bytes(e) > directory_key_cap {
        return Err(FormatError::Corruption("page tuple cap"));
    }
    validate_value(binding, e)?;
    entry_summary(binding, e).map(|_| ())
}
fn validate_value(binding: &PageSchema, e: &LeafEntry) -> Result<(), FormatError> {
    let bad = || FormatError::Corruption("directory value binding");
    match (&binding.directory, &e.value) {
        (DirectoryKind::GcWork, LeafValue::GcWork(v)) => v.validate(&e.key),
        (DirectoryKind::GcSource, LeafValue::GcSource(v)) => v.validate(&e.key),
        (DirectoryKind::GcGraph, LeafValue::GcGraph(v)) => v.validate(&e.key),
        (DirectoryKind::GcGraphJob, LeafValue::GcGraphJob(v)) => v.validate(&e.key),
        (DirectoryKind::Primary, LeafValue::Primary(v)) => {
            if v.revision == 0 {
                return Err(bad());
            }
            Ok(())
        }
        (DirectoryKind::File, LeafValue::File(v)) => {
            FileState::new(
                &binding.table,
                &binding.history,
                v.data().clone(),
                v.deleted().clone(),
            )?;
            if e.key != file_key(v.data()) {
                return Err(FormatError::Corruption("file directory key"));
            }
            Ok(())
        }
        (
            DirectoryKind::Operation,
            LeafValue::Operation {
                segment, revision, ..
            },
        ) => {
            if segment.kind() != ObjectKind::Results
                || *revision == 0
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
        (
            DirectoryKind::Selection,
            LeafValue::Selection {
                page,
                span_start,
                span_end,
                cardinality,
            },
        ) => {
            let start = numeric(&e.key)?.checked_mul(65536).ok_or_else(bad)?;
            if page.kind() != ObjectKind::Selection
                || *span_start != start
                || span_end <= span_start
                || span_end - span_start > 65536
                || *cardinality == 0
                || *cardinality > span_end - span_start
            {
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
        (DirectoryKind::GcWork, LeafValue::GcWork(_))
        | (DirectoryKind::GcSource, LeafValue::GcSource(_))
        | (DirectoryKind::GcGraph, LeafValue::GcGraph(_))
        | (DirectoryKind::GcGraphJob, LeafValue::GcGraphJob(_))
        | (DirectoryKind::Primary, LeafValue::Primary(_))
        | (DirectoryKind::Operation, LeafValue::Operation { .. }) => Ok(SubtreeSummary::Count(1)),
        (DirectoryKind::File, LeafValue::File(v)) => {
            let (lo, hi) = v.data().cluster_bounds();
            Ok(SubtreeSummary::Files {
                count: 1,
                cluster_min: lo.to_vec(),
                cluster_max: hi.to_vec(),
            })
        }
        (DirectoryKind::Revision, LeafValue::Revision { kind, .. }) => {
            let revision = numeric(&e.key)?;
            Ok(SubtreeSummary::Revisions(Coverage::new(
                revision,
                revision,
                1,
                u64::from(*kind == ResultKind::Data),
                u64::from(*kind == ResultKind::Schema),
            )?))
        }
        (DirectoryKind::Selection, LeafValue::Selection { cardinality, .. }) => {
            Ok(SubtreeSummary::Count(*cardinality))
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
/// Variable-width tuple bytes that a value adds to its page shape.
fn value_key_bytes(e: &LeafEntry) -> usize {
    match &e.value {
        LeafValue::Primary(v) => v.location.0.cluster_min.len(),
        LeafValue::File(v) => {
            let (lo, hi) = v.data().cluster_bounds();
            lo.len().max(hi.len())
        }
        _ => 0,
    }
}
/// Longest object string that a value encodes (see `PageShape::object_bytes`).
fn value_object_bytes(e: &LeafEntry) -> usize {
    match &e.value {
        LeafValue::GcWork(v) => v.object_bytes(),
        LeafValue::GcSource(v) => v.object_bytes(),
        LeafValue::GcGraph(v) => v.object_bytes(),
        LeafValue::GcGraphJob(v) => v.object_bytes(),
        LeafValue::Primary(_) => 0,
        LeafValue::File(v) => {
            let data = v.data();
            let pages = match v.deleted().mode() {
                SelectionMode::Paged(p) => p.pack().object().object_bytes(),
                SelectionMode::All | SelectionMode::None => 0,
            };
            data.data()
                .object_bytes()
                .max(data.integrity().object_bytes())
                .max(data.metadata().object_bytes())
                .max(pages)
        }
        LeafValue::Operation { segment, .. } | LeafValue::Revision { segment, .. } => {
            segment.object_bytes()
        }
        LeafValue::Selection { page, .. } => page.object_bytes(),
    }
}
/// Incremental leaf shape in key order. Split planning extends one prefix at
/// a time instead of rebuilding and revalidating a page per boundary.
#[derive(Clone, Default)]
pub(crate) struct LeafShape<'a> {
    rows: u64,
    key_bytes: usize,
    object_bytes: usize,
    files: std::collections::BTreeSet<&'a FileKey>,
}
impl<'a> LeafShape<'a> {
    pub(crate) fn push(&mut self, e: &'a LeafEntry) {
        self.rows += 1;
        self.key_bytes = self.key_bytes.max(e.key.len()).max(value_key_bytes(e));
        self.object_bytes = self.object_bytes.max(value_object_bytes(e));
        if let LeafValue::Primary(v) = &e.value {
            self.files.insert(&v.location.0);
        }
    }

    pub(crate) fn shape(&self) -> PageShape {
        PageShape {
            rows: self.rows,
            file_keys: self.files.len() as u64,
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
            (DirectoryKind::Revision, SubtreeSummary::Revisions(_))
            | (DirectoryKind::File, SubtreeSummary::Files { .. }) => {}
            (
                DirectoryKind::Primary
                | DirectoryKind::Operation
                | DirectoryKind::Selection
                | DirectoryKind::GcWork
                | DirectoryKind::GcSource
                | DirectoryKind::GcGraph
                | DirectoryKind::GcGraphJob,
                SubtreeSummary::Count(_),
            ) => {}
            _ => return Err(FormatError::Corruption("summary kind")),
        }
    }
    for v in iter {
        out = match (out, v) {
            (SubtreeSummary::Count(a), SubtreeSummary::Count(b)) => {
                SubtreeSummary::Count(super::checked_sum(a, *b)?)
            }
            (SubtreeSummary::Revisions(a), SubtreeSummary::Revisions(b)) => {
                SubtreeSummary::Revisions(a.append(*b)?)
            }
            (
                SubtreeSummary::Files {
                    count,
                    cluster_min,
                    cluster_max,
                },
                SubtreeSummary::Files {
                    count: b,
                    cluster_min: lo,
                    cluster_max: hi,
                },
            ) => SubtreeSummary::Files {
                count: super::checked_sum(count, *b)?,
                cluster_min: cluster_min.min(lo.clone()),
                cluster_max: cluster_max.max(hi.clone()),
            },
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
/// Typed columns of one decoded page. `entry` and `child` decode a single
/// row; full materialization uses the same row decoders.
// Short-lived borrowed views built per read; boxing would allocate per lookup.
#[allow(clippy::large_enum_variant)]
enum Columns<'a> {
    Internal {
        lower: &'a arrow_array::BinaryArray,
        children: values::PageRefs<'a>,
    },
    Leaf {
        binding: &'a PageSchema,
        keys: &'a arrow_array::BinaryArray,
        values: LeafColumns<'a>,
    },
}
#[allow(clippy::large_enum_variant)]
enum LeafColumns<'a> {
    GcWork(gc_work::Columns<'a>),
    GcSource(gc_source::Columns<'a>),
    GcGraph(gc_graph::Columns<'a>),
    GcGraphJob(gc_graph_job::Columns<'a>),
    Primary(values::Primaries<'a>),
    File {
        data: values::DataFiles<'a>,
        deleted: values::Selections<'a>,
    },
    Operation {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        revision: &'a arrow_array::UInt64Array,
    },
    Revision {
        segment: values::Objects<'a>,
        record: &'a arrow_array::UInt64Array,
        kind: &'a arrow_array::UInt8Array,
        schema: &'a arrow_array::FixedSizeBinaryArray,
    },
    Selection {
        page: values::Objects<'a>,
        start: &'a arrow_array::UInt64Array,
        end: &'a arrow_array::UInt64Array,
        cardinality: &'a arrow_array::UInt64Array,
    },
}
impl<'a> Columns<'a> {
    fn new(binding: &'a PageSchema, s: &'a arrow_array::StructArray) -> Result<Self, FormatError> {
        use values::{column, structure};
        let nested = |i: usize| -> Result<&'a arrow_array::StructArray, FormatError> {
            structure(
                s.columns()
                    .get(i)
                    .ok_or(FormatError::Corruption("typed page field"))?
                    .as_ref(),
                true,
            )
        };
        if binding.level > 0 {
            return Ok(Self::Internal {
                lower: column(s, 0, false)?,
                children: values::PageRefs::new(nested(1)?)?,
            });
        }
        let values = match binding.directory {
            DirectoryKind::GcWork => LeafColumns::GcWork(gc_work::Columns::new(s)?),
            DirectoryKind::GcSource => LeafColumns::GcSource(gc_source::Columns::new(s)?),
            DirectoryKind::GcGraph => LeafColumns::GcGraph(gc_graph::Columns::new(s)?),
            DirectoryKind::GcGraphJob => LeafColumns::GcGraphJob(gc_graph_job::Columns::new(s)?),
            DirectoryKind::Primary => LeafColumns::Primary(values::Primaries::new(
                nested(1)?,
                nested(2)?,
                column(s, 3, false)?,
            )?),
            DirectoryKind::File => LeafColumns::File {
                data: values::DataFiles::new(nested(1)?)?,
                deleted: values::Selections::new(nested(2)?)?,
            },
            DirectoryKind::Operation => LeafColumns::Operation {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                revision: column(s, 3, true)?,
            },
            DirectoryKind::Revision => LeafColumns::Revision {
                segment: values::Objects::new(nested(1)?)?,
                record: column(s, 2, true)?,
                kind: column(s, 3, true)?,
                schema: column(s, 4, true)?,
            },
            DirectoryKind::Selection => LeafColumns::Selection {
                page: values::Objects::new(nested(1)?)?,
                start: column(s, 2, true)?,
                end: column(s, 3, true)?,
                cardinality: column(s, 4, true)?,
            },
        };
        Ok(Self::Leaf {
            binding,
            keys: column(s, 0, true)?,
            values,
        })
    }

    /// Decode every row. Primary leaves parse and check their file-key table
    /// once and require every table entry to be used.
    fn entries(&self, key_cap: usize) -> Result<Entries, FormatError> {
        match self {
            Self::Internal { lower, children } => (0..lower.len())
                .map(|r| {
                    Ok(ChildEntry {
                        lower: (!lower.is_null(r)).then(|| lower.value(r).to_vec()),
                        page: children.get(r)?,
                    })
                })
                .collect::<Result<_, FormatError>>()
                .map(Entries::Internal),
            Self::Leaf { keys, values, .. } => {
                let files = match values {
                    LeafColumns::Primary(p) => Some(p.table()?),
                    _ => None,
                };
                let mut used = vec![false; files.as_ref().map_or(0, Vec::len)];
                let entries = (0..keys.len())
                    .map(|r| {
                        if let LeafColumns::Primary(p) = values
                            && let Some(slot) = used.get_mut(p.location(r).0 as usize)
                        {
                            *slot = true;
                        }
                        self.entry(r, key_cap, files.as_deref())
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                if used.contains(&false) {
                    return Err(FormatError::Corruption("unused file reference"));
                }
                Ok(Entries::Leaf(entries))
            }
        }
    }

    /// Decode one leaf row. `files` is the parsed PK file-key table when the
    /// whole page is materialized; a single-row read resolves only its key.
    fn entry(
        &self,
        r: usize,
        key_cap: usize,
        files: Option<&[FileKey]>,
    ) -> Result<LeafEntry, FormatError> {
        let Self::Leaf {
            binding,
            keys,
            values,
        } = self
        else {
            return Err(FormatError::Corruption("entry of an internal page"));
        };
        let value = match values {
            LeafColumns::GcWork(v) => LeafValue::GcWork(Arc::new(v.get(r)?)),
            LeafColumns::GcSource(v) => LeafValue::GcSource(Arc::new(v.get(r)?)),
            LeafColumns::GcGraph(v) => LeafValue::GcGraph(Arc::new(v.get(r)?)),
            LeafColumns::GcGraphJob(v) => LeafValue::GcGraphJob(Arc::new(v.get(r)?)),
            LeafColumns::Primary(p) => {
                let (revision, mutation_ordinal) = p.stamp(r);
                let (index, ordinal) = p.location(r);
                let file = match files {
                    Some(files) => files
                        .get(index as usize)
                        .cloned()
                        .ok_or(FormatError::Corruption("file index"))?,
                    None => p.file(index as usize)?,
                };
                LeafValue::Primary(PrimaryValue {
                    revision,
                    mutation_ordinal,
                    location: (file, ordinal),
                })
            }
            LeafColumns::File { data, deleted } => LeafValue::File(FileState::new(
                &binding.table,
                &binding.history,
                data.get(r, key_cap)?,
                deleted.get(r)?,
            )?),
            LeafColumns::Operation {
                segment,
                record,
                revision,
            } => LeafValue::Operation {
                segment: segment.get(r)?,
                record_index: record.value(r),
                revision: revision.value(r),
            },
            LeafColumns::Revision {
                segment,
                record,
                kind,
                schema,
            } => LeafValue::Revision {
                segment: segment.get(r)?,
                record_index: record.value(r),
                kind: match kind.value(r) {
                    1 => ResultKind::Schema,
                    2 => ResultKind::Data,
                    _ => return Err(FormatError::Corruption("result kind")),
                },
                schema: values::hash_at(schema, r)?,
            },
            LeafColumns::Selection {
                page,
                start,
                end,
                cardinality,
            } => LeafValue::Selection {
                page: page.get(r)?,
                span_start: start.value(r),
                span_end: end.value(r),
                cardinality: cardinality.value(r),
            },
        };
        Ok(LeafEntry {
            key: keys.value(r).to_vec(),
            value,
        })
    }
}
#[cfg(test)]
mod tests;

/// The typed cluster tuple is self-delimiting. FileID breaks equal minima.
pub fn file_key(file: &DataFileRef) -> Vec<u8> {
    let mut key = file.cluster_bounds().0.to_vec();
    key.extend_from_slice(file.file_id().as_bytes());
    key
}
