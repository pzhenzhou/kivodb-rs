//! KPB5 binds immutable stream slices and path admission summaries to one Base file.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, ListArray, RecordBatch, StructArray};
use bytes::{Buf, BufMut};

use super::{Entry, FormatError, Layout, arrays, bad, values};
use crate::domain::path::{CanonicalPath, Shape};
use crate::format::{
    FieldShape, FilePatches, MAX_PATCH_OBJECTS, PatchPack, PatchProof, Selector, Stream,
};

const HEADER: usize = 32;
const SPAN: usize = 48;
const CAP: usize = 256 * 1024;
const NONE: u16 = u16::MAX;

fn put_shape(out: &mut Vec<u8>, shape: Shape) {
    for v in shape.0 {
        out.put_u64_le(v);
    }
}

fn get_shape(input: &mut &[u8]) -> Result<Shape, FormatError> {
    let shape = Shape(std::array::from_fn(|_| input.get_u64_le()));
    let [n, d, _, _, l, s] = shape.0;
    if (n == 0 && shape != Shape::default()) || (n > 0 && d >= n) || d > 64 || l > s {
        return Err(bad());
    }
    Ok(shape)
}

impl FilePatches {
    fn encode_index(&self) -> Result<Vec<u8>, FormatError> {
        let proof = self.proof();
        let dict = proof
            .members
            .keys()
            .map(|(_, path)| 60 + path.encoded().len())
            .sum::<usize>();
        let count = self.packs().map(|p| p.spans().count()).sum::<usize>();
        let len = HEADER
            + 168 * proof.fields.len()
            + 32 * usize::from(proof.filter.is_some())
            + dict
            + SPAN * count;
        if len > CAP || proof.members.len() > 16 {
            return Err(FormatError::ResourceExhausted("patch directory"));
        }
        if self.objects().count() != self.groups().count()
            || proof.filter.is_some()
                != self
                    .packs()
                    .any(|p| p.stream().selector == Selector::Residual)
        {
            return Err(bad());
        }
        let mut out = Vec::with_capacity(len);
        out.extend_from_slice(b"KPB5");
        out.put_u16_le(HEADER as u16);
        out.put_u16_le(SPAN as u16);
        out.put_u32_le(len as u32);
        out.put_u32_le(count as u32);
        out.put_u16_le(proof.members.len() as u16);
        out.put_u16_le(proof.fields.len() as u16);
        out.put_u32_le(dict as u32);
        out.put_u16_le(self.groups().count() as u16);
        out.put_u16_le(u16::from(proof.filter.is_some()));
        out.put_u32_le(0);
        for (&field, shape) in &proof.fields {
            out.put_u64_le(field);
            for (s, w) in [shape.base, shape.root] {
                put_shape(&mut out, s);
                out.put_u64_le(w);
            }
            put_shape(&mut out, shape.residual);
        }
        if let Some(words) = proof.filter {
            for word in words {
                out.put_u64_le(word);
            }
        }
        for ((field, path), shape) in &proof.members {
            out.put_u64_le(*field);
            out.put_u32_le(path.encoded().len() as u32);
            out.extend_from_slice(path.encoded());
            put_shape(&mut out, *shape);
        }
        for (object, group) in self.groups().enumerate() {
            for p in group {
                let stream = p.stream();
                let (kind, path) = match &stream.selector {
                    Selector::Fixed => (u8::from(p.dense()), NONE),
                    Selector::Root => (2, NONE),
                    Selector::Member(key) => (
                        3,
                        proof
                            .members
                            .keys()
                            .position(|(id, k)| *id == p.field() && k == key)
                            .ok_or_else(bad)? as u16,
                    ),
                    Selector::Residual => (4, NONE),
                };
                for (block, start, len) in p.spans() {
                    out.put_u64_le(p.field());
                    out.put_u16_le(path);
                    out.put_u8(kind);
                    out.put_u8(stream.codec);
                    out.put_u16_le(object as u16);
                    out.put_u16_le(stream.slot);
                    out.put_u32_le(block);
                    out.put_u32_le(start);
                    out.put_u16_le(len);
                    out.put_u16_le(stream.flags);
                    out.put_u32_le(p.rows() as u32);
                    out.put_u32_le(p.original_blocks());
                    out.put_u32_le(p.source().1 as u32);
                    out.put_u32_le(p.object_blocks());
                    out.put_u32_le(stream.total);
                }
            }
        }
        Ok(out)
    }
}
pub(super) fn append(
    columns: &mut Vec<ArrayRef>,
    layout: &Layout,
    entries: &[Entry],
) -> Result<(), FormatError> {
    let mut objects = Vec::new();
    let mut indices = Vec::new();
    for entry in entries {
        let list: Vec<_> = entry.patches.objects().map(|o| values::object(o)).collect();
        objects.push(if list.is_empty() {
            arrays::Cell::Null
        } else {
            arrays::Cell::List(list)
        });
        indices.push(entry.patches.encode_index()?);
    }
    columns.push(arrays::array(layout.shard.field(columns.len()), &objects)?);
    columns.push(Arc::new(BinaryArray::from_iter_values(indices)));
    Ok(())
}

fn index(batch: &RecordBatch, row: usize) -> Result<&[u8], FormatError> {
    batch
        .column_by_name("patch_index")
        .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
        .filter(|a| row < a.len() && a.is_valid(row))
        .map(|a| a.value(row))
        .ok_or_else(bad)
}

fn header(mut input: &[u8], objects: usize) -> Result<(PatchProof, &[u8]), FormatError> {
    let len = input.len();
    if !(HEADER..=CAP).contains(&len)
        || input.get_u32_le() != u32::from_le_bytes(*b"KPB5")
        || input.get_u16_le() != HEADER as u16
        || input.get_u16_le() != SPAN as u16
        || input.get_u32_le() as usize != len
    {
        return Err(bad());
    }
    let spans = input.get_u32_le() as usize;
    let paths = input.get_u16_le() as usize;
    let fields = input.get_u16_le() as usize;
    let dict = input.get_u32_le() as usize;
    let count = input.get_u16_le() as usize;
    let flags = input.get_u16_le();
    if input.get_u32_le() != 0
        || flags > 1
        || objects != count
        || count > MAX_PATCH_OBJECTS
        || paths > 16
        || spans > CAP / SPAN
        || dict > CAP
        || input.len() != fields * 168 + 32 * flags as usize + dict + spans * SPAN
    {
        return Err(bad());
    }
    let mut proof = PatchProof::default();
    for _ in 0..fields {
        let id = input.get_u64_le();
        let base = (get_shape(&mut input)?, input.get_u64_le());
        let root = (get_shape(&mut input)?, input.get_u64_le());
        let residual = get_shape(&mut input)?;
        if base.0.0[0] == 0
            || proof
                .fields
                .last_key_value()
                .is_some_and(|(&last, _)| last >= id)
        {
            return Err(bad());
        }
        proof.fields.insert(
            id,
            FieldShape {
                base,
                root,
                residual,
            },
        );
    }
    if flags == 1 {
        let words = std::array::from_fn(|_| input.get_u64_le());
        if words == [0; 4] {
            return Err(bad());
        }
        proof.filter = Some(words);
    }
    let (mut table, records) = input.split_at(dict);
    for _ in 0..paths {
        if table.len() < 60 {
            return Err(bad());
        }
        let id = table.get_u64_le();
        let len = table.get_u32_le() as usize;
        if len > table.len() - 48 || !proof.fields.contains_key(&id) {
            return Err(bad());
        }
        let key = (id, CanonicalPath::decode(&table[..len]).map_err(|_| bad())?);
        table.advance(len);
        if proof
            .members
            .last_key_value()
            .is_some_and(|(last, _)| *last >= key)
        {
            return Err(bad());
        }
        proof.members.insert(key, get_shape(&mut table)?);
    }
    if !table.is_empty() {
        return Err(bad());
    }
    Ok((proof, records))
}

pub(super) fn touches(batch: &RecordBatch, row: usize, field: u64) -> bool {
    let Ok(input) = index(batch, row) else {
        return true;
    };
    if input.len() < HEADER {
        return true;
    }
    let count = (&input[12..]).get_u32_le() as usize;
    count > input.len() / SPAN
        || input
            .rchunks_exact(SPAN)
            .take(count)
            .any(|r| r[..8] == field.to_le_bytes())
}

impl FilePatches {
    /// Bind the dictionary and Bloom evidence to the file. The stream
    /// decoder only supplies the field and path it actually encountered.
    pub(crate) fn residual_validator(&self) -> impl Fn(u64, &CanonicalPath) -> bool + '_ {
        let proof = self.proof();
        move |field, path| {
            !proof.members.contains_key(&(field, path.clone()))
                && proof
                    .filter
                    .is_some_and(|w| super::bloom::overlaps(w, field, path))
        }
    }

    pub(crate) fn depends(&self, pack: &PatchPack, path: Option<&CanonicalPath>) -> bool {
        let Some(path) = path else { return true };
        if let Some(member) = pack.member_path() {
            return member.overlaps(path);
        }
        pack.stream().selector != Selector::Residual
            || self
                .proof()
                .filter
                .is_none_or(|w| super::bloom::overlaps(w, pack.field(), path))
    }

    pub(super) fn matches_fields(&self, fields: &[crate::common::schema::Field]) -> bool {
        let dynamic = |f: &crate::common::schema::Field| {
            matches!(f.logical_type, crate::common::schema::LogicalType::Dynamic)
        };
        let shapes = &self.proof().fields;
        shapes.len() == fields.iter().filter(|f| dynamic(f)).count()
            && fields
                .iter()
                .all(|f| dynamic(f) == shapes.contains_key(&f.id))
    }
}

impl super::Shard {
    /// Publication already verified the directory. Admission needs only its shape header.
    pub(crate) fn path_proof(&self, row: usize) -> Result<PatchProof, FormatError> {
        let bytes = index(&self.batch, row)?;
        let list = self
            .batch
            .column_by_name("patch_objects")
            .and_then(|a| a.as_any().downcast_ref::<ListArray>())
            .ok_or_else(bad)?;
        Ok(header(bytes, list.value_length(row) as usize)?.0)
    }

    /// Recovery and GC both verify all live object and stream identities.
    pub(crate) fn patch_bindings(&self, row: usize, rows: u64) -> Result<FilePatches, FormatError> {
        let list = self
            .batch
            .column_by_name("patch_objects")
            .and_then(|a| a.as_any().downcast_ref::<ListArray>())
            .ok_or_else(bad)?;
        let cells = list.value(row);
        if list.is_null(row) != cells.is_empty() || cells.null_count() != 0 {
            return Err(bad());
        }
        let (proof, bytes) = header(index(&self.batch, row)?, cells.len())?;
        let objects = values::Objects::new(
            cells
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(bad)?,
        )?;
        let mut packs = Vec::new();
        let mut residual = false;
        let mut records = bytes.chunks_exact(SPAN).peekable();
        for slot in 0..cells.len() {
            let object = objects.get(slot)?;
            if records
                .peek()
                .is_none_or(|r| (&r[12..]).get_u16_le() as usize != slot)
                || packs
                    .last()
                    .is_some_and(|p: &PatchPack| p.source().0 == &object)
            {
                return Err(bad());
            }
            while let Some(&h) = records
                .peek()
                .filter(|r| (&r[12..]).get_u16_le() as usize == slot)
            {
                let mut input = h;
                let field = input.get_u64_le();
                let path = input.get_u16_le();
                let kind = input.get_u8();
                let codec = input.get_u8();
                let stream = (&h[14..]).get_u16_le();
                let mut tail = &h[26..];
                let flags = tail.get_u16_le();
                let rows = tail.get_u32_le();
                let blocks = tail.get_u32_le();
                let extent = (tail.get_u32_le(), tail.get_u32_le());
                let total = tail.get_u32_le();
                if total == 0
                    || (kind != 3 && (path != NONE || flags != 0))
                    || (kind >= 2) != proof.fields.contains_key(&field)
                {
                    return Err(bad());
                }
                let selector = match (kind, codec) {
                    (0 | 1, 0) => Selector::Fixed,
                    (2, 1) => Selector::Root,
                    (3, 1..=5) if flags <= 2 && !(flags == 1 && codec == 5) => {
                        let (id, p) = proof.members.keys().nth(path as usize).ok_or_else(bad)?;
                        if *id != field {
                            return Err(bad());
                        }
                        Selector::Member(p.clone())
                    }
                    (4, 6) => {
                        residual = true;
                        Selector::Residual
                    }
                    _ => return Err(bad()),
                };
                let mut spans = Vec::new();
                while let Some(r) = records.next_if(|r| r[..16] == h[..16] && r[26..] == h[26..]) {
                    let mut data = &r[16..];
                    spans.push((data.get_u32_le(), data.get_u32_le(), data.get_u16_le()));
                }
                let pack = PatchPack::new(
                    object.clone(),
                    field,
                    kind == 1,
                    rows,
                    blocks,
                    extent,
                    spans,
                )
                .with_stream(Stream {
                    selector,
                    codec,
                    flags,
                    slot: stream,
                    total,
                });
                packs.push(pack);
            }
        }
        if records.next().is_some() || residual != proof.filter.is_some() {
            return Err(bad());
        }
        FilePatches::default()
            .with_proof(Arc::new(proof))
            .bind(packs, rows)
    }
}
