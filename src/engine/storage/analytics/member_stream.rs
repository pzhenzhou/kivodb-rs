//! Shared Dynamic stream codec for checkpoint, compaction and query projection.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Int64Array, ListArray, RecordBatch, StringArray,
    StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBufferBuilder, OffsetBuffer};
use arrow_schema::{DataType, Field, Schema};
use parquet_variant::Variant;

use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::domain::path::{CanonicalPath, Cell, Stamp};
use crate::format::{PATCH_ROWS, PatchPack, Selector, Stream};
use crate::storage::members::{self, Edits, Value};

type Row = (Option<Cell<Value>>, Edits);
#[derive(Default)]
pub(crate) struct Rows(pub BTreeMap<u64, Row>);

impl Rows {
    pub(crate) fn apply(&self, base: ArrayRef, ordinals: &[u64]) -> Result<ArrayRef, EngineError> {
        let mut edits = BTreeMap::new();
        let mut sources = vec![base.as_ref()];
        let mut indices = Vec::with_capacity(ordinals.len());
        for (i, ord) in ordinals.iter().enumerate() {
            let mut index = (0, i);
            if let Some((root, paths)) = self.0.get(ord) {
                if let Some((array, row)) = root.as_ref().and_then(|c| c.value.as_ref()) {
                    index = (sources.len(), *row as usize);
                    sources.push(array.as_ref());
                }
                if !paths.is_empty() {
                    edits.insert(
                        i,
                        (
                            root.as_ref().map_or(Stamp::default(), |r| r.stamp),
                            paths.clone(),
                        ),
                    );
                }
            }
            indices.push(index);
        }
        let base = if sources.len() == 1 {
            base
        } else {
            arrow_select::interleave::interleave(&sources, &indices).map_err(corrupt)?
        };
        members::apply(base, &edits)
    }
}

pub(crate) fn schema(stream: &Stream) -> Schema {
    let slot = stream.slot;
    let mut fields = vec![Field::new(format!("pos_{slot}"), DataType::UInt16, false)];
    let residual = stream.selector == Selector::Residual;
    let mut children = Vec::new();
    let name = |n: &str| {
        if residual {
            n.to_owned()
        } else {
            format!("{n}_{slot}")
        }
    };
    if residual {
        children.push(Field::new("path", DataType::Binary, false));
    }
    let root = stream.selector == Selector::Root;
    if root {
        // A root is always a replacement. Keep the value next to its position
        // so projected reads can omit both precedence columns.
        children.push(crate::storage::variant_field(&name("val"), true));
    } else if stream.flags != 1 {
        children.push(Field::new(name("op"), DataType::UInt8, false));
    }
    children.push(Field::new(name("csn"), DataType::UInt64, false));
    children.push(Field::new(name("ord"), DataType::UInt32, false));
    if stream.flags == 2 || residual {
        children.push(Field::new(name("set_csn"), DataType::UInt64, false));
        children.push(Field::new(name("set_ord"), DataType::UInt32, false));
    }
    let val = name("val");
    if !root && stream.codec != 5 {
        children.push(match stream.codec {
            2 => Field::new(val, DataType::Utf8, true),
            3 => Field::new(val, DataType::Boolean, true),
            4 => Field::new(val, DataType::Int64, true),
            6 => crate::storage::variant_field(&val, true)
                .with_metadata(arrow_schema::Metadata::default()),
            _ => crate::storage::variant_field(&val, true),
        });
    }
    if residual {
        let item = Arc::new(Field::new("item", DataType::Struct(children.into()), false));
        fields.push(Field::new(
            format!("edits_{slot}"),
            DataType::List(item),
            false,
        ));
    } else {
        fields.extend(children);
    }
    Schema::new(fields)
}

fn scalar(v: &Value) -> Result<Variant<'_, '_>, EngineError> {
    let (m, d) = members::parts(&v.0, v.1 as usize)?;
    Variant::try_new(m, d).map_err(corrupt)
}

fn classify(rows: &[&Cell<Value>]) -> Result<(u8, u16), EngineError> {
    let mut codec = 5;
    let mut flags = 1;
    for cell in rows {
        if let Some(v) = &cell.value {
            let tag = match scalar(v)? {
                Variant::String(_) | Variant::ShortString(_) => 2,
                Variant::BooleanTrue | Variant::BooleanFalse => 3,
                Variant::Int64(_) => 4,
                _ => 1,
            };
            codec = if codec == 5 || codec == tag { tag } else { 1 };
        } else if cell.last_set != Stamp::default() {
            flags = 2;
        } else if flags != 2 {
            flags = 0;
        }
    }
    Ok((codec, flags))
}

fn values(rows: &[&Cell<Value>], codec: u8) -> Result<ArrayRef, EngineError> {
    if matches!(codec, 2..=4) {
        let values = rows
            .iter()
            .map(|c| c.value.as_ref().map(scalar).transpose())
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(match codec {
            2 => Arc::new(StringArray::from_iter(values.iter().map(|v| match v {
                Some(Variant::String(s)) => Some(*s),
                Some(Variant::ShortString(s)) => Some(s.as_str()),
                _ => None,
            }))),
            3 => Arc::new(BooleanArray::from_iter(
                values
                    .iter()
                    .map(|v| v.as_ref().map(|v| matches!(v, Variant::BooleanTrue))),
            )),
            _ => Arc::new(Int64Array::from_iter(values.iter().map(|v| match v {
                Some(Variant::Int64(n)) => Some(*n),
                _ => None,
            }))),
        });
    }
    let mut meta = Vec::new();
    let mut data = Vec::new();
    let mut valid = NullBufferBuilder::new(rows.len());
    for cell in rows {
        let bytes = cell
            .value
            .as_ref()
            .filter(|(a, i)| a.is_valid(*i as usize))
            .map(|(a, i)| members::parts(a, *i as usize))
            .transpose()?;
        valid.append(bytes.is_some());
        let (m, v) = bytes.unwrap_or_default();
        meta.push(m);
        data.push(v);
    }
    let DataType::Struct(fields) = crate::storage::variant_field("val", true)
        .data_type()
        .clone()
    else {
        unreachable!()
    };
    Ok(Arc::new(
        StructArray::try_new(
            fields,
            vec![
                Arc::new(BinaryArray::from_vec(meta)),
                Arc::new(BinaryArray::from_vec(data)),
            ],
            valid.finish(),
        )
        .map_err(corrupt)?,
    ))
}

pub(crate) fn encode(
    selector: Selector,
    slot: u16,
    rows: &Rows,
) -> Result<(Stream, RecordBatch), EngineError> {
    let mut cells = Vec::new();
    let mut paths = Vec::new();
    let mut lengths = Vec::new();
    for (root, edits) in rows.0.values() {
        match &selector {
            Selector::Root => cells.push(root.as_ref().ok_or_else(|| corrupt("missing root"))?),
            Selector::Member(p) => {
                cells.push(edits.get(p).ok_or_else(|| corrupt("missing member"))?)
            }
            Selector::Residual => {
                lengths.push(edits.len());
                for (p, c) in edits {
                    paths.push(p.encoded());
                    cells.push(c);
                }
            }
            Selector::Fixed => return Err(corrupt("Fixed stream in Dynamic pack")),
        }
    }
    let (codec, flags) = match &selector {
        Selector::Root => (1, 0),
        Selector::Residual => (6, 0),
        _ => classify(&cells)?,
    };
    let stream = Stream {
        selector,
        codec,
        flags,
        slot,
        total: 0,
    };
    let schema = Arc::new(schema(&stream));
    let mut columns: Vec<ArrayRef> = vec![Arc::new(UInt16Array::from_iter_values(
        rows.0.keys().map(|i| (i % PATCH_ROWS) as u16),
    ))];
    let mut children: Vec<ArrayRef> = Vec::new();
    if codec == 6 {
        children.push(Arc::new(BinaryArray::from_vec(paths)));
    }
    let root = stream.selector == Selector::Root;
    if root {
        children.push(values(&cells, codec)?);
    } else if flags != 1 {
        children.push(Arc::new(UInt8Array::from_iter_values(
            cells.iter().map(|c| if c.value.is_some() { 1 } else { 2 }),
        )));
    }
    children.push(Arc::new(UInt64Array::from_iter_values(
        cells.iter().map(|c| c.stamp.0),
    )));
    children.push(Arc::new(UInt32Array::from_iter_values(
        cells.iter().map(|c| c.stamp.1),
    )));
    if flags == 2 || codec == 6 {
        children.push(Arc::new(UInt64Array::from_iter_values(
            cells.iter().map(|c| c.last_set.0),
        )));
        children.push(Arc::new(UInt32Array::from_iter_values(
            cells.iter().map(|c| c.last_set.1),
        )));
    }
    if !root && codec != 5 {
        children.push(values(&cells, codec)?);
    }
    if codec == 6 {
        let DataType::List(child) = schema.field(1).data_type() else {
            unreachable!()
        };
        let DataType::Struct(fields) = child.data_type() else {
            unreachable!()
        };
        let entries = StructArray::try_new(fields.clone(), children, None).map_err(corrupt)?;
        columns.push(Arc::new(
            ListArray::try_new(
                child.clone(),
                OffsetBuffer::from_lengths(lengths),
                Arc::new(entries),
                None,
            )
            .map_err(corrupt)?,
        ));
    } else {
        columns.extend(children);
    }
    Ok((
        stream,
        RecordBatch::try_new(schema, columns).map_err(corrupt)?,
    ))
}

fn typed<T: 'static>(a: &ArrayRef) -> Result<&T, EngineError> {
    a.as_any()
        .downcast_ref()
        .ok_or_else(|| corrupt("Dynamic stream type"))
}
/// Validate the same action and stamp columns for root reconstruction and
/// direct leaf reads. A null leaf value represents Unset only after validation.
struct Actions<'a> {
    paths: Option<&'a BinaryArray>,
    op: Option<&'a UInt8Array>,
    csn: &'a UInt64Array,
    ord: &'a UInt32Array,
    witness: Option<(&'a UInt64Array, &'a UInt32Array)>,
    root: bool,
    values: Option<&'a ArrayRef>,
}

impl<'a> Actions<'a> {
    fn parse(stream: &Stream, children: &'a [ArrayRef]) -> Result<Self, EngineError> {
        let residual = stream.selector == Selector::Residual;
        let mut columns = children.iter();
        let mut next = || {
            columns
                .next()
                .ok_or_else(|| corrupt("Dynamic stream schema"))
        };
        let paths = residual
            .then(|| typed::<BinaryArray>(next()?))
            .transpose()?;
        let root = stream.selector == Selector::Root;
        let replacement = root.then(&mut next).transpose()?;
        let op = (!root && stream.flags != 1)
            .then(|| typed::<UInt8Array>(next()?))
            .transpose()?;
        let csn = typed::<UInt64Array>(next()?)?;
        let ord = typed::<UInt32Array>(next()?)?;
        let witness = if stream.flags == 2 || residual {
            Some((
                typed::<UInt64Array>(next()?)?,
                typed::<UInt32Array>(next()?)?,
            ))
        } else {
            None
        };

        let values = if root || stream.codec == 5 {
            replacement
        } else {
            Some(next()?)
        };
        Ok(Self {
            paths,
            op,
            csn,
            ord,
            witness,
            root,
            values,
        })
    }

    fn variant_column(&self) -> Result<Option<ArrayRef>, EngineError> {
        self.values.map(variant_values).transpose()
    }

    fn leaf_values(&self, len: usize, checkpoint: u64) -> Result<ArrayRef, EngineError> {
        for i in 0..len {
            self.at(i, checkpoint)?;
        }
        Ok(self
            .values
            .cloned()
            .unwrap_or_else(|| arrow_array::new_null_array(&DataType::Null, len)))
    }

    fn at(&self, j: usize, checkpoint: u64) -> Result<(u8, Stamp, Stamp), EngineError> {
        let op = self.op.map_or(u8::from(!self.root), |a| a.value(j));
        let stamp = Stamp(self.csn.value(j), self.ord.value(j));
        let last_set = self.witness.map_or_else(
            || if op == 1 { stamp } else { Stamp::default() },
            |(c, o)| Stamp(c.value(j), o.value(j)),
        );
        let valid = self.values.is_some_and(|a| a.is_valid(j));
        if stamp.0 == 0
            || stamp.0 > checkpoint
            || (last_set.0 == 0 && last_set.1 != 0)
            || !match op {
                0 => self.root && last_set == Stamp::default(),
                1 => !self.root && valid && last_set == stamp,
                2 => !self.root && !valid && last_set < stamp,
                _ => false,
            }
        {
            return Err(corrupt("Dynamic stream stamps"));
        }

        Ok((op, stamp, last_set))
    }
}

pub(crate) fn variant_values(a: &ArrayRef) -> Result<ArrayRef, EngineError> {
    if matches!(a.data_type(), DataType::Struct(_)) {
        return Ok(a.clone());
    }
    let field = Field::new("member", a.data_type().clone(), true);
    Ok(
        crate::storage::convert_dynamic(&field, a, &Default::default())
            .map_err(corrupt)?
            .1,
    )
}

impl PatchPack {
    pub(crate) fn member_schema(&self) -> Schema {
        schema(self.stream())
    }

    /// An exact leaf needs neither sibling values nor the creation witness after
    /// validation. Keep typed streams native until the SQL target is known.
    pub(crate) fn decode_leaf(
        &self,
        batch: &RecordBatch,
        block: u64,
        rows: u64,
        checkpoint: u64,
    ) -> Result<super::columns::SparseValues, EngineError> {
        if self.member_path().is_none() {
            return Err(corrupt("expected member stream"));
        }
        let actions = Actions::parse(self.stream(), &batch.columns()[1..])?;
        let values = actions.leaf_values(batch.num_rows(), checkpoint)?;
        super::columns::sparse_column(batch, block, rows, values)
    }

    pub(crate) fn decode_members(
        &self,
        out: &mut Rows,
        batch: &RecordBatch,
        block: u64,
        rows: u64,
        checkpoint: u64,
        permits_residual: impl Fn(u64, &CanonicalPath) -> bool,
    ) -> Result<(), EngineError> {
        let stream = self.stream();
        let start = block * PATCH_ROWS;
        let positions =
            super::columns::sparse_positions(batch, rows.saturating_sub(start).min(PATCH_ROWS))?;
        let residual = stream.selector == Selector::Residual;
        let lists = residual
            .then(|| typed::<ListArray>(batch.column(1)))
            .transpose()?;
        let children = if let Some(l) = lists {
            typed::<StructArray>(l.values())?.columns()
        } else {
            &batch.columns()[1..]
        };
        let actions = Actions::parse(stream, children)?;
        let root = actions.root;
        let paths = actions.paths;
        let values = actions.variant_column()?;
        for (i, &pos) in positions.iter().enumerate() {
            let row = out.0.entry(start + u64::from(pos)).or_default();
            let range = if let Some(l) = lists {
                let offsets = l.value_offsets();
                let r = offsets[i] as usize..offsets[i + 1] as usize;
                if l.is_null(i) || !(1..=64).contains(&r.len()) {
                    return Err(corrupt("residual list bound"));
                }
                r
            } else {
                i..i + 1
            };
            let mut previous = None;
            for j in range {
                let (op, stamp, last_set) = actions.at(j, checkpoint)?;
                let value = values
                    .as_ref()
                    .filter(|_| op != 2)
                    .map(|v| (v.clone(), j as u32));
                let cell = Cell {
                    stamp,
                    last_set,
                    value,
                };
                if root {
                    if row
                        .1
                        .values()
                        .any(|c| c.stamp == stamp || c.last_set == stamp)
                        || row.0.replace(cell).is_some()
                    {
                        return Err(corrupt("duplicate root"));
                    }
                } else {
                    let p = match &stream.selector {
                        Selector::Member(p) => p.clone(),
                        Selector::Residual => CanonicalPath::decode(
                            paths.ok_or_else(|| corrupt("residual path"))?.value(j),
                        )?,
                        _ => return Err(corrupt("invalid member selector")),
                    };
                    if residual && !permits_residual(self.field(), &p) {
                        return Err(corrupt("residual path binding"));
                    }
                    if row
                        .0
                        .as_ref()
                        .is_some_and(|root| root.stamp == stamp || root.stamp == last_set)
                        || row.1.iter().any(|(k, c)| {
                            (c.stamp == stamp
                                || c.last_set == stamp
                                || c.stamp == last_set
                                || (last_set.0 != 0 && c.last_set == last_set))
                                && k.overlaps(&p)
                        })
                    {
                        return Err(corrupt("conflicting member stamps"));
                    }
                    if previous.as_ref().is_some_and(|v| v >= &p)
                        || row.1.insert(p.clone(), cell).is_some()
                    {
                        return Err(corrupt("duplicate member"));
                    }
                    previous = Some(p);
                }
            }
        }
        Ok(())
    }
}
