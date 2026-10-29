//! Typed reference columns. Local proposal IDs cannot be encoded as PageRefs.
//! Encoding builds cells; decoding reads typed Arrow columns directly, so a
//! decoded page allocates only its owned entries.
use std::sync::Arc;

use Cell::{Bytes as B, Fields as F, Text as T, U};
use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, ListArray, StringArray, StructArray, UInt8Array,
    UInt32Array, UInt64Array,
};

use super::super::*;
use super::FileKey;
use super::arrays::Cell;
pub(crate) fn object(v: &ObjectRef) -> Cell {
    F(vec![
        T(v.key().into()),
        T(v.version().into()),
        U(v.length()),
        B(v.digest().to_vec()),
        U(v.kind() as u64),
        U(1),
    ])
}
fn summary(v: &SubtreeSummary) -> Cell {
    match v {
        SubtreeSummary::Count(n) => F(vec![U(*n), Cell::Null, Cell::Null, Cell::Null]),
        SubtreeSummary::Revisions(c) => F(vec![
            U(c.fields()[2]),
            F(c.fields().into_iter().map(U).collect()),
            Cell::Null,
            Cell::Null,
        ]),
        SubtreeSummary::Files {
            count,
            cluster_min,
            cluster_max,
        } => F(vec![
            U(*count),
            Cell::Null,
            B(cluster_min.clone()),
            B(cluster_max.clone()),
        ]),
    }
}
pub(super) fn page(v: &PageRef) -> Cell {
    let p = v.pack();
    F(vec![
        object(p.object()),
        U(p.footer().offset()),
        U(p.footer().length()),
        B(p.footer_digest().to_vec()),
        U(v.range().offset()),
        U(v.range().length()),
        B(v.digest().to_vec()),
        B(v.schema().to_vec()),
        U(v.decoded_bytes()),
        U(v.entries()),
        summary(v.summary()),
    ])
}
pub(in crate::storage::analytics) fn file(v: &DataFileRef) -> Cell {
    let (lo, hi) = v.cluster_bounds();
    F(vec![
        T(v.file_id().into()),
        object(v.data()),
        U(v.row_count()),
        B(v.schema().to_vec()),
        U(v.layout_version()),
        B(v.comparator().to_vec()),
        B(lo.to_vec()),
        B(hi.to_vec()),
        object(v.integrity()),
        object(v.metadata()),
    ])
}
pub(in crate::storage::analytics) fn selection(v: &SelectionRoot) -> Cell {
    let (t, h, id, rows) = v.domain();
    let (mode, p, flat) = match v.mode() {
        SelectionMode::All => (1, Cell::Null, Cell::Null),
        SelectionMode::None => (2, Cell::Null, Cell::Null),
        SelectionMode::Paged(p) => (3, page(p), Cell::Null),
        SelectionMode::Flat(o) => (4, Cell::Null, object(o)),
    };
    F(vec![
        T(t.into()),
        T(h.into()),
        T(id.into()),
        U(rows),
        U(v.cardinality()),
        U(mode),
        p,
        flat,
    ])
}

fn bad() -> FormatError {
    FormatError::Corruption("typed page field")
}
/// A typed child column. Required columns must not contain nulls.
pub(super) fn column<T: Array + 'static>(
    s: &StructArray,
    i: usize,
    required: bool,
) -> Result<&T, FormatError> {
    let a = s.columns().get(i).ok_or_else(bad)?;
    if required && a.null_count() != 0 {
        return Err(bad());
    }
    a.as_any().downcast_ref::<T>().ok_or_else(bad)
}
pub(super) fn structure(a: &dyn Array, required: bool) -> Result<&StructArray, FormatError> {
    if required && a.null_count() != 0 {
        return Err(bad());
    }
    a.as_any().downcast_ref::<StructArray>().ok_or_else(bad)
}
pub(super) fn hash_at(a: &FixedSizeBinaryArray, row: usize) -> Result<[u8; 32], FormatError> {
    a.value(row).try_into().map_err(|_| bad())
}
/// Typed view of an `object()` struct column.
pub(in crate::storage::analytics) struct Objects<'a> {
    key: &'a StringArray,
    version: &'a StringArray,
    length: &'a UInt64Array,
    sha256: &'a FixedSizeBinaryArray,
    kind: &'a UInt8Array,
    format: &'a UInt64Array,
}
impl<'a> Objects<'a> {
    pub(in crate::storage::analytics) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
        Ok(Self {
            key: column(a, 0, true)?,
            version: column(a, 1, true)?,
            length: column(a, 2, true)?,
            sha256: column(a, 3, true)?,
            kind: column(a, 4, true)?,
            format: column(a, 5, true)?,
        })
    }

    pub(in crate::storage::analytics) fn get(
        &self,
        row: usize,
    ) -> Result<Arc<ObjectRef>, FormatError> {
        if self.format.value(row) != 1 {
            return Err(FormatError::Unsupported("object version"));
        }
        let kind = match self.kind.value(row) {
            1 => ObjectKind::Data,
            2 => ObjectKind::DirectoryPack,
            3 => ObjectKind::Integrity,
            4 => ObjectKind::FileMetadata,
            5 => ObjectKind::Selection,
            6 => ObjectKind::Results,
            7 => ObjectKind::Schema,
            8 => ObjectKind::Bloom,
            9 => ObjectKind::Sparse,
            10 => ObjectKind::Manifest,
            11 => ObjectKind::PkDelta,
            12 => ObjectKind::PkShard,
            13 => ObjectKind::PkIndex,
            _ => return Err(FormatError::Corruption("object kind")),
        };
        Ok(Arc::new(ObjectRef::new(
            self.key.value(row).into(),
            self.version.value(row).into(),
            self.length.value(row),
            hash_at(self.sha256, row)?,
            kind,
        )?))
    }
}
/// Typed view of a `page_ref()` struct column.
pub(super) struct PageRefs<'a> {
    object: Objects<'a>,
    footer_offset: &'a UInt64Array,
    footer_length: &'a UInt64Array,
    footer_sha256: &'a FixedSizeBinaryArray,
    offset: &'a UInt64Array,
    length: &'a UInt64Array,
    sha256: &'a FixedSizeBinaryArray,
    schema: &'a FixedSizeBinaryArray,
    decoded: &'a UInt64Array,
    entries: &'a UInt64Array,
    count: &'a UInt64Array,
    coverage: &'a StructArray,
    cluster_min: &'a BinaryArray,
    cluster_max: &'a BinaryArray,
}
impl<'a> PageRefs<'a> {
    pub(super) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
        let summary = structure(a.columns().get(10).ok_or_else(bad)?.as_ref(), true)?;
        Ok(Self {
            object: Objects::new(structure(
                a.columns().first().ok_or_else(bad)?.as_ref(),
                true,
            )?)?,
            footer_offset: column(a, 1, true)?,
            footer_length: column(a, 2, true)?,
            footer_sha256: column(a, 3, true)?,
            offset: column(a, 4, true)?,
            length: column(a, 5, true)?,
            sha256: column(a, 6, true)?,
            schema: column(a, 7, true)?,
            decoded: column(a, 8, true)?,
            entries: column(a, 9, true)?,
            count: column(summary, 0, true)?,
            coverage: column(summary, 1, false)?,
            cluster_min: column(summary, 2, false)?,
            cluster_max: column(summary, 3, false)?,
        })
    }

    fn summary(&self, row: usize) -> Result<SubtreeSummary, FormatError> {
        let n = self.count.value(row);
        if !self.coverage.is_null(row) {
            let field = |i| column::<UInt64Array>(self.coverage, i, true).map(|c| c.value(row));
            let c = Coverage::new(field(0)?, field(1)?, field(2)?, field(3)?, field(4)?)?;
            if n != c.fields()[2]
                || !self.cluster_min.is_null(row)
                || !self.cluster_max.is_null(row)
            {
                return Err(FormatError::Corruption("coverage summary"));
            }
            Ok(SubtreeSummary::Revisions(c))
        } else if self.cluster_min.is_null(row) && self.cluster_max.is_null(row) {
            Ok(SubtreeSummary::Count(n))
        } else if self.cluster_min.is_null(row) || self.cluster_max.is_null(row) {
            Err(bad())
        } else {
            Ok(SubtreeSummary::Files {
                count: n,
                cluster_min: self.cluster_min.value(row).to_vec(),
                cluster_max: self.cluster_max.value(row).to_vec(),
            })
        }
    }

    pub(super) fn get(&self, row: usize) -> Result<Arc<PageRef>, FormatError> {
        let o = self.object.get(row)?;
        let length = o.length();
        let pack = Arc::new(PackRef::new(
            o,
            ByteRange::new(
                self.footer_offset.value(row),
                self.footer_length.value(row),
                length,
            )?,
            hash_at(self.footer_sha256, row)?,
        )?);
        Ok(Arc::new(PageRef::new(
            pack,
            ByteRange::new(self.offset.value(row), self.length.value(row), length)?,
            hash_at(self.sha256, row)?,
            hash_at(self.schema, row)?,
            self.decoded.value(row),
            self.entries.value(row),
            self.summary(row)?,
        )?))
    }
}
/// Typed view of a `data_file()` struct column.
pub(in crate::storage::analytics) struct DataFiles<'a> {
    file_id: &'a StringArray,
    data: Objects<'a>,
    row_count: &'a UInt64Array,
    schema: &'a FixedSizeBinaryArray,
    layout_version: &'a UInt64Array,
    comparator: &'a FixedSizeBinaryArray,
    cluster_min: &'a BinaryArray,
    cluster_max: &'a BinaryArray,
    integrity: Objects<'a>,
    metadata: Objects<'a>,
}
impl<'a> DataFiles<'a> {
    pub(in crate::storage::analytics) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
        let object = |i: usize| -> Result<Objects<'a>, FormatError> {
            Objects::new(structure(
                a.columns().get(i).ok_or_else(bad)?.as_ref(),
                true,
            )?)
        };
        Ok(Self {
            file_id: column(a, 0, true)?,
            data: object(1)?,
            row_count: column(a, 2, true)?,
            schema: column(a, 3, true)?,
            layout_version: column(a, 4, true)?,
            comparator: column(a, 5, true)?,
            cluster_min: column(a, 6, true)?,
            cluster_max: column(a, 7, true)?,
            integrity: object(8)?,
            metadata: object(9)?,
        })
    }

    pub(in crate::storage::analytics) fn get(
        &self,
        row: usize,
        key_cap: usize,
    ) -> Result<Arc<DataFileRef>, FormatError> {
        Ok(Arc::new(DataFileRef::new(
            self.file_id.value(row).into(),
            self.data.get(row)?,
            self.row_count.value(row),
            hash_at(self.schema, row)?,
            self.layout_version.value(row),
            hash_at(self.comparator, row)?,
            self.cluster_min.value(row).to_vec(),
            self.cluster_max.value(row).to_vec(),
            self.integrity.get(row)?,
            self.metadata.get(row)?,
            key_cap,
        )?))
    }
}
/// Typed view of a `selection_root()` struct column.
pub(in crate::storage::analytics) struct Selections<'a> {
    table: &'a StringArray,
    history: &'a StringArray,
    file_id: &'a StringArray,
    row_count: &'a UInt64Array,
    cardinality: &'a UInt64Array,
    mode: &'a UInt8Array,
    pages_valid: &'a StructArray,
    pages: PageRefs<'a>,
    flat_valid: &'a StructArray,
    flat: Objects<'a>,
}
impl<'a> Selections<'a> {
    pub(in crate::storage::analytics) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
        let pages = structure(a.columns().get(6).ok_or_else(bad)?.as_ref(), false)?;
        let flat = structure(a.columns().get(7).ok_or_else(bad)?.as_ref(), false)?;
        Ok(Self {
            table: column(a, 0, true)?,
            history: column(a, 1, true)?,
            file_id: column(a, 2, true)?,
            row_count: column(a, 3, true)?,
            cardinality: column(a, 4, true)?,
            mode: column(a, 5, true)?,
            pages_valid: pages,
            pages: PageRefs::new(pages)?,
            flat_valid: flat,
            flat: Objects::new(flat)?,
        })
    }

    pub(in crate::storage::analytics) fn get(
        &self,
        row: usize,
    ) -> Result<Arc<SelectionRoot>, FormatError> {
        let paged = !self.pages_valid.is_null(row);
        let flat = !self.flat_valid.is_null(row);
        let mode = match self.mode.value(row) {
            1 if !paged && !flat => SelectionMode::All,
            2 if !paged && !flat => SelectionMode::None,
            3 if paged && !flat => SelectionMode::Paged(self.pages.get(row)?),
            4 if !paged && flat => SelectionMode::Flat(self.flat.get(row)?),
            _ => return Err(FormatError::Corruption("selection root mode")),
        };
        Ok(Arc::new(SelectionRoot::new(
            self.table.value(row).into(),
            self.history.value(row).into(),
            self.file_id.value(row).into(),
            self.row_count.value(row),
            self.cardinality.value(row),
            mode,
        )?))
    }
}
/// Typed primary-leaf columns: stamp, location, and the first-row file-key table.
pub(super) struct Primaries<'a> {
    revision: &'a UInt64Array,
    ordinal: &'a UInt64Array,
    file_key: &'a UInt32Array,
    position: &'a UInt64Array,
    file_keys: &'a ListArray,
}
impl<'a> Primaries<'a> {
    pub(super) fn new(
        stamp: &'a StructArray,
        location: &'a StructArray,
        file_keys: &'a ListArray,
    ) -> Result<Self, FormatError> {
        Ok(Self {
            revision: column(stamp, 0, true)?,
            ordinal: column(stamp, 1, true)?,
            file_key: column(location, 0, true)?,
            position: column(location, 1, true)?,
            file_keys,
        })
    }

    /// The complete page-local table from the first row; later rows are null.
    pub(super) fn table(&self) -> Result<Vec<FileKey>, FormatError> {
        if self.file_keys.is_empty()
            || self.file_keys.is_null(0)
            || (1..self.file_keys.len()).any(|r| !self.file_keys.is_null(r))
        {
            return Err(if self.file_keys.is_empty() {
                FormatError::Corruption("empty PK page")
            } else {
                FormatError::Corruption("file table placement")
            });
        }
        let first = self.file_keys.value(0);
        let entries = structure(first.as_ref(), true)?;
        let lows = column::<BinaryArray>(entries, 0, true)?;
        let ids = column::<StringArray>(entries, 1, true)?;
        let mut files = Vec::with_capacity(entries.len());
        for i in 0..entries.len() {
            let f = FileKey::new(lows.value(i).to_vec(), ids.value(i).into())?;
            if files.contains(&f) {
                return Err(FormatError::Corruption("duplicate file reference"));
            }
            files.push(f);
        }
        Ok(files)
    }

    /// One entry of the first-row table, without parsing the whole table.
    pub(in crate::storage::analytics) fn file(&self, index: usize) -> Result<FileKey, FormatError> {
        if self.file_keys.is_empty() || self.file_keys.is_null(0) {
            return Err(FormatError::Corruption("file table placement"));
        }
        let first = self.file_keys.value(0);
        let entries = structure(first.as_ref(), true)?;
        if index >= entries.len() {
            return Err(FormatError::Corruption("file index"));
        }
        let lows = column::<BinaryArray>(entries, 0, true)?;
        let ids = column::<StringArray>(entries, 1, true)?;
        FileKey::new(lows.value(index).to_vec(), ids.value(index).into())
    }

    pub(super) fn stamp(&self, row: usize) -> (u64, u64) {
        (self.revision.value(row), self.ordinal.value(row))
    }

    pub(super) fn location(&self, row: usize) -> (u32, u64) {
        (self.file_key.value(row), self.position.value(row))
    }
}
