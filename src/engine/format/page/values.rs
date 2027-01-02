//! Typed reference columns. Local proposal IDs cannot be encoded as PageRefs.
//! Encoding builds cells; decoding reads typed Arrow columns directly, so a
//! decoded page allocates only its owned entries.
use std::sync::Arc;

use Cell::{Bytes as B, Fields as F, Text as T, U};
use arrow_array::{
    Array, BinaryArray, FixedSizeBinaryArray, StringArray, StructArray, UInt8Array, UInt64Array,
};

use super::super::*;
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
pub(super) fn file_stats(s: FileSummary) -> Cell {
    F(vec![
        U(s.files),
        U(s.rows),
        U(s.covered),
        U(s.deleted),
        U(s.empty),
        U(s.lower),
        U(s.upper),
    ])
}
pub(super) fn read_stats(a: &StructArray, row: usize) -> Result<FileSummary, FormatError> {
    let field = |i| column::<UInt64Array>(a, i, true).map(|c| c.value(row));
    Ok(FileSummary {
        files: field(0)?,
        rows: field(1)?,
        covered: field(2)?,
        deleted: field(3)?,
        empty: field(4)?,
        lower: field(5)?,
        upper: field(6)?,
    })
}
fn summary(v: &SubtreeSummary) -> Cell {
    match v {
        SubtreeSummary::Files(s) => file_stats(*s),
        SubtreeSummary::Count(n) => F(vec![U(*n), Cell::Null, Cell::Null, Cell::Null]),
        SubtreeSummary::Revisions(c) => F(vec![
            U(c.fields()[2]),
            F(c.fields().into_iter().map(U).collect()),
            Cell::Null,
            Cell::Null,
        ]),
    }
}
pub(crate) fn page(v: &PageRef) -> Cell {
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
pub(crate) fn file(v: &DataFileRef) -> Cell {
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
        object(v.metadata()),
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
pub(crate) struct Objects<'a> {
    key: &'a StringArray,
    version: &'a StringArray,
    length: &'a UInt64Array,
    sha256: &'a FixedSizeBinaryArray,
    kind: &'a UInt8Array,
    format: &'a UInt64Array,
}
impl<'a> Objects<'a> {
    pub(crate) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
        Ok(Self {
            key: column(a, 0, true)?,
            version: column(a, 1, true)?,
            length: column(a, 2, true)?,
            sha256: column(a, 3, true)?,
            kind: column(a, 4, true)?,
            format: column(a, 5, true)?,
        })
    }

    pub(crate) fn get(&self, row: usize) -> Result<Arc<ObjectRef>, FormatError> {
        if self.format.value(row) != 1 {
            return Err(FormatError::Unsupported("object version"));
        }
        let kind = match self.kind.value(row) {
            1 => ObjectKind::Data,
            2 => ObjectKind::DirectoryPack,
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
pub(crate) struct PageRefs<'a> {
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
    stats: &'a StructArray,
}
impl<'a> PageRefs<'a> {
    pub(crate) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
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
            stats: summary,
        })
    }

    fn summary(&self, row: usize) -> Result<SubtreeSummary, FormatError> {
        if self.stats.num_columns() == 7 {
            return read_stats(self.stats, row).map(SubtreeSummary::Files);
        }
        let n = column::<UInt64Array>(self.stats, 0, true)?.value(row);
        let coverage = column::<StructArray>(self.stats, 1, false)?;
        let cluster_min = column::<BinaryArray>(self.stats, 2, false)?;
        let cluster_max = column::<BinaryArray>(self.stats, 3, false)?;
        if !coverage.is_null(row) {
            let field = |i| column::<UInt64Array>(coverage, i, true).map(|c| c.value(row));
            let c = Coverage::new(field(0)?, field(1)?, field(2)?, field(3)?, field(4)?)?;
            if n != c.fields()[2] || !cluster_min.is_null(row) || !cluster_max.is_null(row) {
                return Err(FormatError::Corruption("coverage summary"));
            }
            Ok(SubtreeSummary::Revisions(c))
        } else if cluster_min.is_null(row) && cluster_max.is_null(row) {
            Ok(SubtreeSummary::Count(n))
        } else {
            Err(bad())
        }
    }

    pub(crate) fn get(&self, row: usize) -> Result<Arc<PageRef>, FormatError> {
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
pub(crate) struct DataFiles<'a> {
    file_id: &'a StringArray,
    data: Objects<'a>,
    row_count: &'a UInt64Array,
    schema: &'a FixedSizeBinaryArray,
    layout_version: &'a UInt64Array,
    comparator: &'a FixedSizeBinaryArray,
    cluster_min: &'a BinaryArray,
    cluster_max: &'a BinaryArray,
    metadata: Objects<'a>,
}
impl<'a> DataFiles<'a> {
    pub(crate) fn new(a: &'a StructArray) -> Result<Self, FormatError> {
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
            metadata: object(8)?,
        })
    }

    pub(crate) fn get(&self, row: usize, key_cap: usize) -> Result<Arc<DataFileRef>, FormatError> {
        Ok(Arc::new(DataFileRef::new(
            self.file_id.value(row).into(),
            self.data.get(row)?,
            self.row_count.value(row),
            hash_at(self.schema, row)?,
            self.layout_version.value(row),
            hash_at(self.comparator, row)?,
            self.cluster_min.value(row).to_vec(),
            self.cluster_max.value(row).to_vec(),
            self.metadata.get(row)?,
            key_cap,
        )?))
    }
}
