//! Local, immutable directory pages and their authenticated IPC message codec.
//! Pack ownership and remote reads are deliberately outside this module.
pub(super) mod arrays;
mod values;
use std::sync::Arc;

use arrays::Cell;
use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::writer::{DictionaryTracker, IpcDataGenerator, IpcWriteOptions, write_message};

use super::*;
use crate::common::config::ArtifactCaps;

/// Exact PK state. A tombstone has no location and remains a directory entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryValue {
    pub revision: u64,
    pub mutation_ordinal: u64,
    pub location: Option<(Arc<DataFileRef>, u64)>,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LeafValue {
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
        let directory_key_cap = key_cap
            .checked_add(if binding.directory == DirectoryKind::File {
                IDENTITY_CAP
            } else {
                0
            })
            .ok_or(FormatError::ResourceExhausted("directory key cap"))?;
        let mut key_bytes = 0usize;
        let mut files: Vec<Arc<DataFileRef>> = Vec::new();
        let mut summaries = Vec::new();
        let rows = match &entries {
            Entries::Leaf(rows) => {
                if binding.level != 0 || rows.is_empty() {
                    return Err(FormatError::Corruption("leaf level or empty page"));
                }
                for (i, e) in rows.iter().enumerate() {
                    if e.key.is_empty()
                        || e.key.len() > directory_key_cap
                        || (i > 0 && rows[i - 1].key >= e.key)
                    {
                        return Err(FormatError::Corruption("leaf key order or size"));
                    }
                    key_bytes = key_bytes.max(e.key.len());
                    let file = match &e.value {
                        LeafValue::Primary(PrimaryValue {
                            location: Some((file, _)),
                            ..
                        }) => Some(file),
                        LeafValue::File(state) => Some(state.data()),
                        _ => None,
                    };
                    if file.is_some_and(|f| {
                        f.cluster_bounds().0.len() > key_cap || f.cluster_bounds().1.len() > key_cap
                    }) {
                        return Err(FormatError::Corruption("file tuple cap"));
                    }
                    summaries.push(validate_value(&binding, e, &mut files, &mut key_bytes)?);
                }
                rows.len()
            }
            Entries::Internal(rows) => {
                if binding.level == 0 || !(2..=128).contains(&rows.len()) {
                    return Err(FormatError::Corruption("internal level or fanout"));
                }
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
                    let mut child = binding.clone();
                    child.level -= 1;
                    if e.page.schema() != &schema_identity(page_schema(&child)?.as_ref())? {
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
            file_refs: files.len() as u64,
            key_bytes: key_bytes as u64,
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

    pub fn encode(&self) -> Result<FrozenPage, FormatError> {
        let schema = page_schema(&self.binding)?;
        let rows = self.cells()?;
        let columns = schema
            .fields()
            .iter()
            .enumerate()
            .map(|(i, f)| arrays::array(f, &rows.iter().map(|r| r[i].clone()).collect::<Vec<_>>()))
            .collect::<Result<_, _>>()?;
        let batch = RecordBatch::try_new(schema.clone(), columns)
            .map_err(|_| FormatError::Corruption("page batch"))?;
        let bytes = encode_batch(&batch)?;
        if bytes.len() as u64 > self.bound.encoded {
            return Err(FormatError::Corruption("IPC bound violated"));
        }
        // This also checks every variable-width field against the sizing model.
        preflight_page(
            &bytes,
            &crate::object_store::digest(&bytes),
            &schema,
            self.shape,
            self.bound.encoded,
            self.bound.decoded,
        )?;
        Ok(FrozenPage {
            digest: crate::object_store::digest(&bytes),
            schema: schema_identity(&schema)?,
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
        shape: PageShape,
        key_cap: usize,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        let schema = page_schema(&binding)?;
        if schema_identity(&schema)? != schema_id {
            return Err(FormatError::Corruption("page schema identity"));
        }
        preflight_page(bytes, &digest, &schema, shape, caps.encoded, caps.decoded)?;
        let batch = decode_batch(bytes, schema)?;
        let rows = (0..batch.num_rows())
            .map(|r| {
                batch
                    .columns()
                    .iter()
                    .map(|c| arrays::cell(c.as_ref(), r))
                    .collect::<Result<Vec<_>, _>>()
            })
            .collect::<Result<Vec<_>, _>>()?;
        let entries = from_cells(&binding, &rows, key_cap)?;
        let page = Self::new(binding, entries, key_cap, caps)?;
        if page.shape.file_refs != shape.file_refs
            || page.shape.key_bytes > shape.key_bytes
            || shape.selection_items != 0
        {
            return Err(FormatError::Corruption("page shape mismatch"));
        }
        Ok(page)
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
                let mut files: Vec<Arc<DataFileRef>> = Vec::new();
                for row in rows {
                    if let LeafValue::Primary(PrimaryValue {
                        location: Some((f, _)),
                        ..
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
                            LeafValue::Primary(v) => vec![
                                F(vec![U(v.revision), U(v.mutation_ordinal)]),
                                U(if v.location.is_some() { 1 } else { 2 }),
                                match &v.location {
                                    Some((f, n)) => F(vec![
                                        U(files.iter().position(|x| x == f).ok_or(
                                            FormatError::Corruption("file reference table"),
                                        )? as u64),
                                        U(*n),
                                    ]),
                                    None => Cell::Null,
                                },
                                if i == 0 {
                                    L(files.iter().map(|f| values::file(f)).collect())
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
pub(super) fn decode_batch(
    bytes: &[u8],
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
fn validate_value(
    binding: &PageSchema,
    e: &LeafEntry,
    files: &mut Vec<Arc<DataFileRef>>,
    key_bytes: &mut usize,
) -> Result<SubtreeSummary, FormatError> {
    let bad = || FormatError::Corruption("directory value binding");
    match (&binding.directory, &e.value) {
        (DirectoryKind::Primary, LeafValue::Primary(v)) => {
            if v.revision == 0 {
                return Err(bad());
            }
            if let Some((f, n)) = &v.location {
                if *n >= f.row_count() {
                    return Err(bad());
                }
                if files.iter().any(|x| x.file_id() == f.file_id() && x != f) {
                    return Err(bad());
                }
                if !files.contains(f) {
                    files.push(f.clone());
                }
                let (lo, hi) = f.cluster_bounds();
                *key_bytes = (*key_bytes).max(lo.len()).max(hi.len());
            }
            Ok(SubtreeSummary::Count(1))
        }
        (DirectoryKind::File, LeafValue::File(v)) => {
            FileState::new(
                &binding.table,
                &binding.history,
                v.data().clone(),
                v.deleted().clone(),
            )?;
            let (lo, hi) = v.data().cluster_bounds();
            if e.key != file_key(v.data()) {
                return Err(FormatError::Corruption("file directory key"));
            }
            *key_bytes = (*key_bytes).max(lo.len()).max(hi.len());
            Ok(SubtreeSummary::Files {
                count: 1,
                cluster_min: lo.to_vec(),
                cluster_max: hi.to_vec(),
            })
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
            Ok(SubtreeSummary::Count(1))
        }
        (DirectoryKind::Revision, LeafValue::Revision { segment, kind, .. }) => {
            if segment.kind() != ObjectKind::Results {
                return Err(bad());
            }
            let revision = numeric(&e.key)?;
            Ok(SubtreeSummary::Revisions(Coverage::new(
                revision,
                revision,
                1,
                u64::from(*kind == ResultKind::Data),
                u64::from(*kind == ResultKind::Schema),
            )?))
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
            Ok(SubtreeSummary::Count(*cardinality))
        }
        _ => Err(bad()),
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
                DirectoryKind::Primary | DirectoryKind::Operation | DirectoryKind::Selection,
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
fn from_cells(
    binding: &PageSchema,
    rows: &[Vec<Cell>],
    key_cap: usize,
) -> Result<Entries, FormatError> {
    if binding.level > 0 {
        return Ok(Entries::Internal(
            rows.iter()
                .map(|r| {
                    Ok(ChildEntry {
                        lower: if matches!(r[0], Cell::Null) {
                            None
                        } else {
                            Some(r[0].bytes()?.to_vec())
                        },
                        page: values::read_page(&r[1])?,
                    })
                })
                .collect::<Result<_, FormatError>>()?,
        ));
    }
    let files = if binding.directory == DirectoryKind::Primary {
        let first = rows
            .first()
            .ok_or(FormatError::Corruption("empty PK page"))?;
        let fs = first[4]
            .list()?
            .iter()
            .map(|c| values::read_file(c, key_cap))
            .collect::<Result<Vec<_>, _>>()?;
        for (i, f) in fs.iter().enumerate() {
            if fs[..i].iter().any(|p| p.file_id() == f.file_id()) {
                return Err(FormatError::Corruption("duplicate file reference"));
            }
        }
        fs
    } else {
        vec![]
    };
    let mut used = vec![false; files.len()];
    let entries = rows
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let value = match binding.directory {
                DirectoryKind::Primary => {
                    if i > 0 && !matches!(r[4], Cell::Null) {
                        return Err(FormatError::Corruption("file table placement"));
                    }
                    let stamp = r[1].fields()?;
                    let location = match r[2].u()? {
                        1 => {
                            let l = r[3].fields()?;
                            let index = usize::try_from(l[0].u()?)
                                .map_err(|_| FormatError::Corruption("file index"))?;
                            let f = files
                                .get(index)
                                .ok_or(FormatError::Corruption("file index"))?;
                            used[index] = true;
                            Some((f.clone(), l[1].u()?))
                        }
                        2 if matches!(r[3], Cell::Null) => None,
                        _ => return Err(FormatError::Corruption("PK kind or location")),
                    };
                    LeafValue::Primary(PrimaryValue {
                        revision: stamp[0].u()?,
                        mutation_ordinal: stamp[1].u()?,
                        location,
                    })
                }
                DirectoryKind::File => LeafValue::File(FileState::new(
                    &binding.table,
                    &binding.history,
                    values::read_file(&r[1], key_cap)?,
                    values::read_selection(&r[2])?,
                )?),
                DirectoryKind::Operation => LeafValue::Operation {
                    segment: values::read_object(&r[1])?,
                    record_index: r[2].u()?,
                    revision: r[3].u()?,
                },
                DirectoryKind::Revision => LeafValue::Revision {
                    segment: values::read_object(&r[1])?,
                    record_index: r[2].u()?,
                    kind: match r[3].u()? {
                        1 => ResultKind::Schema,
                        2 => ResultKind::Data,
                        _ => return Err(FormatError::Corruption("result kind")),
                    },
                    schema: values::read_hash(&r[4])?,
                },
                DirectoryKind::Selection => LeafValue::Selection {
                    page: values::read_object(&r[1])?,
                    span_start: r[2].u()?,
                    span_end: r[3].u()?,
                    cardinality: r[4].u()?,
                },
            };
            Ok(LeafEntry {
                key: r[0].bytes()?.to_vec(),
                value,
            })
        })
        .collect::<Result<_, FormatError>>()?;
    if used.contains(&false) {
        return Err(FormatError::Corruption("unused file reference"));
    }
    Ok(Entries::Leaf(entries))
}
#[cfg(test)]
mod tests;

/// The typed cluster tuple is self-delimiting. FileID breaks equal minima.
pub fn file_key(file: &DataFileRef) -> Vec<u8> {
    let mut key = file.cluster_bounds().0.to_vec();
    key.extend_from_slice(file.file_id().as_bytes());
    key
}
