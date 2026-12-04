//! Bounded file statistics for scalar Dynamic paths. One table has one Dynamic root.

use arrow_array::ArrayRef;
use arrow_schema::{DataType, TimeUnit};
use parquet_variant::{Variant, VariantPath};
use parquet_variant_compute::VariantArray;

use super::{Error, invalid};

pub(crate) const COLUMN: &str = "dynamic_paths";
const LIMIT: usize = 16 * 1024;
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
    match (scalar, physical) {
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
        (4, Variant::Double(v)) if v.is_finite() => {
            if v.is_sign_negative() {
                !v.to_bits()
            } else {
                v.to_bits() ^ SIGN
            }
        }
        (5, value) => return Some(Ordered::Bytes(value.as_string()?.as_bytes())),
        (6, Variant::Binary(v)) => return Some(Ordered::Bytes(v)),
        (7, Variant::TimestampMicros(v)) => v.timestamp_micros() as u64 ^ SIGN,
        _ => return None,
    };
    Some(Ordered::Word(number.to_be_bytes()))
}

pub(crate) fn collect(layout: &DataType, column: &ArrayRef, cap: usize) -> Result<Vec<u8>, Error> {
    let array = VariantArray::try_new(column.as_ref()).map_err(invalid)?;
    let mut bytes = Vec::new();
    visit(layout, &mut Vec::new(), &array, cap.min(LIMIT), &mut bytes)?;
    Ok(bytes)
}

fn visit(
    layout: &DataType,
    names: &mut Vec<String>,
    array: &VariantArray,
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
        for f in children {
            names.push(f.name().clone());
            visit(f.data_type(), names, array, cap, out)?;
            names.pop();
        }
        return Ok(());
    }
    let physical_type = typed.data_type();
    let Some(kind) = physical_tag(physical_type) else {
        return Ok(());
    };
    let record_bounds = tag(physical_type).is_some();
    let Some(key) = key(names.iter().map(String::as_str)) else {
        return Ok(());
    };
    let left = cap.saturating_sub(out.len());
    if key.len() + 16 > left {
        return Ok(());
    }
    let path = VariantPath::from_iter(names.iter().map(|s| s.as_str().into()));
    let mut nulls = 0u64;
    let mut bounds: Option<(Vec<u8>, Vec<u8>)> = None;
    let mut complete = true;
    for row in 0..array.len() {
        if array.is_null(row) {
            nulls += 1;
            continue;
        }
        let root = array.try_value(row).map_err(invalid)?;
        let Some(value) = root.get_path(&path) else {
            nulls += 1;
            continue;
        };
        if matches!(value, Variant::Null) {
            nulls += 1;
            continue;
        }
        if !record_bounds {
            if !matches_packed_physical(&value, physical_type) {
                complete = false;
                break;
            }
            continue;
        }
        let Some(value) = ordered(&value, kind) else {
            complete = false;
            break;
        };
        let value = value.bytes();
        if value.len() > (left - key.len() - 16) / 2 {
            complete = false;
            break;
        }
        if let Some((lo, hi)) = &mut bounds {
            if value < lo.as_slice() {
                lo.clear();
                lo.extend_from_slice(value);
            }
            if value > hi.as_slice() {
                hi.clear();
                hi.extend_from_slice(value);
            }
        } else {
            bounds = Some((value.to_vec(), value.to_vec()));
        }
    }
    fn part(out: &mut Vec<u8>, bytes: &[u8]) {
        out.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
        out.extend_from_slice(bytes);
    }
    part(out, &key);
    out.push(kind);
    out.push(if !complete {
        0
    } else if bounds.is_some() {
        2
    } else {
        1
    });
    out.extend_from_slice(&nulls.to_le_bytes());
    let (lo, hi) = bounds.unwrap_or_default();
    part(out, &lo);
    part(out, &hi);
    Ok(())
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
