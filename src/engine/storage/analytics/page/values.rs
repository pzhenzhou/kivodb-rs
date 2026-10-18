//! Typed reference columns. Local proposal IDs cannot be encoded as PageRefs.
use std::sync::Arc;

use Cell::{Bytes as B, Fields as F, Text as T, U};

use super::super::*;
use super::arrays::Cell;
fn hash(c: &Cell) -> Result<[u8; 32], FormatError> {
    c.bytes()?
        .try_into()
        .map_err(|_| FormatError::Corruption("hash width"))
}
pub(super) fn object(v: &ObjectRef) -> Cell {
    F(vec![
        T(v.key().into()),
        T(v.version().into()),
        U(v.length()),
        B(v.digest().to_vec()),
        U(v.kind() as u64),
        U(1),
    ])
}
pub(super) fn read_object(c: &Cell) -> Result<Arc<ObjectRef>, FormatError> {
    let f = c.fields()?;
    if f[5].u()? != 1 {
        return Err(FormatError::Unsupported("object version"));
    }
    let kind = match f[4].u()? {
        1 => ObjectKind::Data,
        2 => ObjectKind::DirectoryPack,
        3 => ObjectKind::Integrity,
        4 => ObjectKind::FileMetadata,
        5 => ObjectKind::Selection,
        6 => ObjectKind::Results,
        7 => ObjectKind::Schema,
        8 => ObjectKind::Bloom,
        9 => ObjectKind::Sparse,
        _ => return Err(FormatError::Corruption("object kind")),
    };
    Ok(Arc::new(ObjectRef::new(
        f[0].text()?.into(),
        f[1].text()?.into(),
        f[2].u()?,
        hash(&f[3])?,
        kind,
    )?))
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
fn read_summary(c: &Cell) -> Result<SubtreeSummary, FormatError> {
    let f = c.fields()?;
    let n = f[0].u()?;
    if !matches!(f[1], Cell::Null) {
        let a = f[1].fields()?;
        let c = Coverage::new(a[0].u()?, a[1].u()?, a[2].u()?, a[3].u()?, a[4].u()?)?;
        if n != c.fields()[2] || !matches!(f[2], Cell::Null) || !matches!(f[3], Cell::Null) {
            return Err(FormatError::Corruption("coverage summary"));
        }
        Ok(SubtreeSummary::Revisions(c))
    } else if matches!(f[2], Cell::Null) && matches!(f[3], Cell::Null) {
        Ok(SubtreeSummary::Count(n))
    } else {
        Ok(SubtreeSummary::Files {
            count: n,
            cluster_min: f[2].bytes()?.to_vec(),
            cluster_max: f[3].bytes()?.to_vec(),
        })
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
pub(super) fn read_page(c: &Cell) -> Result<Arc<PageRef>, FormatError> {
    let f = c.fields()?;
    let o = read_object(&f[0])?;
    let length = o.length();
    let pack = Arc::new(PackRef::new(
        o,
        ByteRange::new(f[1].u()?, f[2].u()?, length)?,
        hash(&f[3])?,
    )?);
    Ok(Arc::new(PageRef::new(
        pack,
        ByteRange::new(f[4].u()?, f[5].u()?, length)?,
        hash(&f[6])?,
        hash(&f[7])?,
        f[8].u()?,
        f[9].u()?,
        read_summary(&f[10])?,
    )?))
}
pub(super) fn file(v: &DataFileRef) -> Cell {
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
pub(super) fn read_file(c: &Cell, key_cap: usize) -> Result<Arc<DataFileRef>, FormatError> {
    let f = c.fields()?;
    Ok(Arc::new(DataFileRef::new(
        f[0].text()?.into(),
        read_object(&f[1])?,
        f[2].u()?,
        hash(&f[3])?,
        f[4].u()?,
        hash(&f[5])?,
        f[6].bytes()?.to_vec(),
        f[7].bytes()?.to_vec(),
        read_object(&f[8])?,
        read_object(&f[9])?,
        key_cap,
    )?))
}
pub(super) fn selection(v: &SelectionRoot) -> Cell {
    let (t, h, id, rows) = v.domain();
    let (mode, p) = match v.mode() {
        SelectionMode::All => (1, Cell::Null),
        SelectionMode::None => (2, Cell::Null),
        SelectionMode::Paged(p) => (3, page(p)),
    };
    F(vec![
        T(t.into()),
        T(h.into()),
        T(id.into()),
        U(rows),
        U(v.cardinality()),
        U(mode),
        p,
    ])
}
pub(super) fn read_selection(c: &Cell) -> Result<Arc<SelectionRoot>, FormatError> {
    let f = c.fields()?;
    let mode = match f[5].u()? {
        1 if matches!(f[6], Cell::Null) => SelectionMode::All,
        2 if matches!(f[6], Cell::Null) => SelectionMode::None,
        3 => SelectionMode::Paged(read_page(&f[6])?),
        _ => return Err(FormatError::Corruption("selection root mode")),
    };
    Ok(Arc::new(SelectionRoot::new(
        f[0].text()?.into(),
        f[1].text()?.into(),
        f[2].text()?.into(),
        f[3].u()?,
        f[4].u()?,
        mode,
    )?))
}
pub(super) fn read_hash(c: &Cell) -> Result<[u8; 32], FormatError> {
    hash(c)
}
