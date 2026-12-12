//! Bounded file statistics for scalar Dynamic paths. One table has one Dynamic root.

use arrow_array::cast::AsArray;
use arrow_array::types::{Float64Type, Int32Type, Int64Type, TimestampMicrosecondType};
use arrow_array::{Array, ArrayRef, BinaryArray};
use arrow_schema::{DataType, TimeUnit};
use parquet_variant::{Variant, VariantPath};
use parquet_variant_compute::VariantArray;

use super::{Error, invalid, part, structure};
use crate::common::config::ArtifactCaps;

pub(crate) const COLUMN: &str = "dynamic_paths";
pub(crate) const LIMIT: usize = 16 * 1024;
const SIGN: u64 = 1 << 63;

pub(crate) fn tag(kind: &DataType) -> Option<u8> {
    Some(match kind {
        DataType::Boolean => 1,
        DataType::Int32 => 2,
        DataType::Int64 => 3,
        DataType::Float64 => 4,
        DataType::Utf8 => 5,
        DataType::Binary => 6,
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC" => 7,
        _ => return None,
    })
}

/// Kinds that prove complete typed coverage of one path in one file.
/// A superset of `tag`; only `tag` kinds carry SQL pruning bounds.
pub(crate) fn physical_tag(kind: &DataType) -> Option<u8> {
    tag(kind).or(match kind {
        DataType::Int8 => Some(8),
        DataType::Int16 => Some(9),
        DataType::Decimal128(9, _) => Some(10),
        DataType::Decimal128(18, _) => Some(11),
        DataType::Decimal128(38, _) => Some(12),
        _ => None,
    })
}

/// Exact inverse of `pack()`'s residual predicate for physical types whose
/// packed Arrow representation widens `Decimal32`/`Decimal64` to `Decimal128`.
fn matches_packed_physical(value: &Variant<'_, '_>, physical: &DataType) -> bool {
    let Some(scalar) = super::select::scalar(value) else {
        return false;
    };
    match (scalar.data_type(), physical) {
        (DataType::Decimal32(9, s), DataType::Decimal128(9, ps)) => s == *ps,
        (DataType::Decimal64(18, s), DataType::Decimal128(18, ps)) => s == *ps,
        (scalar, physical) => &scalar == physical,
    }
}

/// Length prefixes distinguish a literal dot from a path separator.
pub(crate) fn key<'a>(names: impl IntoIterator<Item = &'a str>) -> Option<Vec<u8>> {
    let mut key = Vec::new();
    for name in names {
        if key.len() + name.len() + 2 > LIMIT {
            return None;
        }
        key.extend_from_slice(&u16::try_from(name.len()).ok()?.to_le_bytes());
        key.extend_from_slice(name.as_bytes());
    }
    Some(key)
}

enum Ordered<'a> {
    Word([u8; 8]),
    Bytes(&'a [u8]),
}
impl Ordered<'_> {
    fn bytes(&self) -> &[u8] {
        match self {
            Self::Word(n) => n,
            Self::Bytes(b) => b,
        }
    }
}

fn ordered<'a>(value: &'a Variant<'_, '_>, kind: u8) -> Option<Ordered<'a>> {
    let number = match (kind, value) {
        (1, Variant::BooleanTrue) => 1,
        (1, Variant::BooleanFalse) => 0,
        (2, Variant::Int32(v)) => i64::from(*v) as u64 ^ SIGN,
        (3, Variant::Int64(v)) => *v as u64 ^ SIGN,
        (4, Variant::Double(v)) => float_key(*v)?,
        (5, value) => return Some(Ordered::Bytes(value.as_string()?.as_bytes())),
        (6, Variant::Binary(v)) => return Some(Ordered::Bytes(v)),
        (7, Variant::TimestampMicros(v)) => v.timestamp_micros() as u64 ^ SIGN,
        _ => return None,
    };
    Some(Ordered::Word(number.to_be_bytes()))
}

fn float_key(value: f64) -> Option<u64> {
    value.is_finite().then(|| {
        if value.is_sign_negative() {
            !value.to_bits()
        } else {
            value.to_bits() ^ SIGN
        }
    })
}

pub(crate) fn capacity(caps: ArtifactCaps) -> usize {
    LIMIT.min((caps.decoded.min(caps.encoded) / 8) as usize)
}

enum Input<'a> {
    Raw(&'a VariantArray),
    Packed {
        metadata: &'a BinaryArray,
        column: &'a ArrayRef,
    },
}

pub(crate) fn collect(layout: &DataType, column: &ArrayRef, cap: usize) -> Result<Vec<u8>, Error> {
    let array = VariantArray::try_new(column.as_ref()).map_err(invalid)?;
    let mut bytes = Vec::new();
    visit(
        layout,
        &mut Vec::new(),
        Input::Raw(&array),
        cap.min(LIMIT),
        &mut bytes,
    )?;
    Ok(bytes)
}

pub(crate) fn packed(column: &ArrayRef, cap: usize) -> Result<Vec<u8>, Error> {
    let metadata = part(structure(column)?, "metadata")?.as_binary::<i32>();
    let mut bytes = Vec::new();
    visit(
        column.data_type(),
        &mut Vec::new(),
        Input::Packed { metadata, column },
        cap.min(LIMIT),
        &mut bytes,
    )?;
    Ok(bytes)
}

fn visit(
    layout: &DataType,
    names: &mut Vec<String>,
    input: Input<'_>,
    cap: usize,
    out: &mut Vec<u8>,
) -> Result<(), Error> {
    let DataType::Struct(parts) = layout else {
        return Ok(());
    };
    let Some((_, typed)) = parts.find("typed_value") else {
        return Ok(());
    };
    if let DataType::Struct(children) = typed.data_type() {
        for (index, child) in children.iter().enumerate() {
            names.push(child.name().clone());
            let next = match input {
                Input::Raw(array) => Input::Raw(array),
                Input::Packed { metadata, column } => Input::Packed {
                    metadata,
                    column: structure(part(structure(column)?, "typed_value")?)?.column(index),
                },
            };
            visit(child.data_type(), names, next, cap, out)?;
            names.pop();
        }
        return Ok(());
    }
    let physical = typed.data_type();
    let Some(kind) = physical_tag(physical) else {
        return Ok(());
    };
    let Some(key) = key(names.iter().map(String::as_str)) else {
        return Ok(());
    };
    let Some(left) = cap.saturating_sub(out.len()).checked_sub(key.len() + 16) else {
        return Ok(());
    };
    let mut summary = Summary {
        limit: left / 2,
        nulls: 0,
        bounds: None,
    };
    let complete = match input {
        Input::Raw(array) => {
            let path = VariantPath::from_iter(names.iter().map(|s| s.as_str().into()));
            summary.raw(array, &path, physical, kind)?
        }
        Input::Packed { metadata, column } => {
            let leaf = structure(column)?;
            summary.typed(
                part(leaf, "typed_value")?,
                part(leaf, "value")?.as_binary::<i32>(),
                metadata,
                kind,
            )?
        }
    };
    summary.append(out, &key, kind, complete);
    Ok(())
}

/// Incomplete paths still encode the exact prefix preceding the first failure.
struct Summary {
    limit: usize,
    nulls: u64,
    bounds: Option<(Vec<u8>, Vec<u8>)>,
}

impl Summary {
    fn add(&mut self, value: Ordered<'_>) -> bool {
        let value = value.bytes();
        if value.len() > self.limit {
            return false;
        }
        if let Some((lo, hi)) = &mut self.bounds {
            if value < lo.as_slice() {
                lo.clear();
                lo.extend_from_slice(value);
            }
            if value > hi.as_slice() {
                hi.clear();
                hi.extend_from_slice(value);
            }
        } else {
            self.bounds = Some((value.to_vec(), value.to_vec()));
        }
        true
    }

    fn variant(&mut self, value: &Variant<'_, '_>, physical: &DataType, kind: u8) -> bool {
        if matches!(value, Variant::Null) {
            self.nulls += 1;
            true
        } else if tag(physical).is_none() {
            matches_packed_physical(value, physical)
        } else {
            ordered(value, kind).is_some_and(|v| self.add(v))
        }
    }

    fn raw(
        &mut self,
        array: &VariantArray,
        path: &VariantPath<'_>,
        physical: &DataType,
        kind: u8,
    ) -> Result<bool, Error> {
        for row in 0..array.len() {
            if array.is_null(row) {
                self.nulls += 1;
                continue;
            }
            let root = array.try_value(row).map_err(invalid)?;
            if let Some(value) = root.get_path(path) {
                if !self.variant(&value, physical, kind) {
                    return Ok(false);
                }
            } else {
                self.nulls += 1;
            }
        }
        Ok(true)
    }

    // Bind the Arrow type once. Residual validity and typed validity are disjoint.
    fn typed(
        &mut self,
        typed: &ArrayRef,
        residual: &BinaryArray,
        metadata: &BinaryArray,
        kind: u8,
    ) -> Result<bool, Error> {
        let leaf = Leaf {
            typed,
            residual,
            metadata,
            kind,
        };
        let word = |v: u64| Some(Ordered::Word(v.to_be_bytes()));
        match typed.data_type() {
            DataType::Boolean => {
                let a = typed.as_boolean();
                leaf.scan(self, |i| word(u64::from(a.value(i))))
            }
            DataType::Int32 => {
                let a = typed.as_primitive::<Int32Type>();
                leaf.scan(self, |i| word(i64::from(a.value(i)) as u64 ^ SIGN))
            }
            DataType::Int64 => {
                let a = typed.as_primitive::<Int64Type>();
                leaf.scan(self, |i| word(a.value(i) as u64 ^ SIGN))
            }
            DataType::Timestamp(..) => {
                let a = typed.as_primitive::<TimestampMicrosecondType>();
                leaf.scan(self, |i| word(a.value(i) as u64 ^ SIGN))
            }
            DataType::Float64 => {
                let a = typed.as_primitive::<Float64Type>();
                leaf.scan(self, |i| float_key(a.value(i)).and_then(word))
            }
            DataType::Utf8 => {
                let a = typed.as_string::<i32>();
                leaf.scan(self, |i| Some(Ordered::Bytes(a.value(i).as_bytes())))
            }
            DataType::Binary => {
                let a = typed.as_binary::<i32>();
                leaf.scan(self, |i| Some(Ordered::Bytes(a.value(i))))
            }
            _ if residual.null_count() == residual.len() => {
                self.nulls = typed.null_count() as u64;
                Ok(true)
            }
            _ => leaf.scan(self, |_| None),
        }
    }

    fn append(self, out: &mut Vec<u8>, key: &[u8], kind: u8, complete: bool) {
        fn part(out: &mut Vec<u8>, bytes: &[u8]) {
            out.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
            out.extend_from_slice(bytes);
        }
        part(out, key);
        out.push(kind);
        out.push(if !complete {
            0
        } else if self.bounds.is_some() {
            2
        } else {
            1
        });
        out.extend_from_slice(&self.nulls.to_le_bytes());
        let (lo, hi) = self.bounds.unwrap_or_default();
        part(out, &lo);
        part(out, &hi);
    }
}

struct Leaf<'a> {
    typed: &'a ArrayRef,
    residual: &'a BinaryArray,
    metadata: &'a BinaryArray,
    kind: u8,
}

impl Leaf<'_> {
    fn scan<'a>(
        &self,
        summary: &mut Summary,
        read: impl Fn(usize) -> Option<Ordered<'a>>,
    ) -> Result<bool, Error> {
        let has_residual = self.residual.null_count() != self.residual.len();
        let record_bounds = tag(self.typed.data_type()).is_some();
        for row in 0..self.typed.len() {
            if self.typed.is_valid(row) {
                if record_bounds && !read(row).is_some_and(|value| summary.add(value)) {
                    return Ok(false);
                }
            } else if has_residual && self.residual.is_valid(row) {
                let value = Variant::try_new(self.metadata.value(row), self.residual.value(row))
                    .map_err(invalid)?;
                if !summary.variant(&value, self.typed.data_type(), self.kind) {
                    return Ok(false);
                }
            } else {
                summary.nulls += 1;
            }
        }
        Ok(true)
    }
}

pub(crate) struct Bounds<'a> {
    pub(crate) nulls: u64,
    pub(crate) values: Option<(&'a [u8], &'a [u8])>,
}

pub(crate) fn lookup<'a>(mut data: &'a [u8], key: &[u8], kind: u8) -> Option<Bounds<'a>> {
    fn part<'a>(data: &mut &'a [u8]) -> Option<&'a [u8]> {
        let len = u16::from_le_bytes(*data.split_off(..2)?.as_array()?) as usize;
        data.split_off(..len)
    }
    if data.len() > LIMIT {
        return None;
    }
    while !data.is_empty() {
        let path = part(&mut data)?;
        let (&ty, rest) = data.split_first()?;
        let (&flags, rest) = rest.split_first()?;
        data = rest;
        let nulls = u64::from_le_bytes(*data.split_off(..8)?.as_array()?);
        let lo = part(&mut data)?;
        let hi = part(&mut data)?;
        if path == key && ty == kind {
            return match flags {
                1 | 2 => Some(Bounds {
                    nulls,
                    values: (flags == 2).then_some((lo, hi)),
                }),
                _ => None,
            };
        }
    }
    None
}
