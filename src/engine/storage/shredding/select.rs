//! Choose a bounded set of scalar paths from the rows of one encoding attempt.
use std::cmp::Reverse;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::{DataType, TimeUnit};
use parquet_variant::{Variant, VariantPath, VariantPathElement};
use parquet_variant_compute::{ShreddedSchemaBuilder, VariantArray};

use super::{Error, invalid};
use crate::common::config::FileWriteConfig;

/// Only the scale varies within each admitted decimal width.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Scalar {
    Boolean,
    Int8,
    Int16,
    Int32,
    Int64,
    Float32,
    Float64,
    Utf8,
    Binary,
    Decimal4(i8),
    Decimal8(i8),
    Decimal16(i8),
    Timestamp(TimeUnit, bool),
}

impl Scalar {
    pub(super) fn matches(self, target: &DataType) -> bool {
        match self {
            Self::Timestamp(unit, utc) => matches!(target, DataType::Timestamp(t, zone)
                if *t == unit && zone.as_deref() == utc.then_some("UTC")),
            _ => self.data_type() == *target,
        }
    }

    pub(super) fn data_type(self) -> DataType {
        match self {
            Self::Boolean => DataType::Boolean,
            Self::Int8 => DataType::Int8,
            Self::Int16 => DataType::Int16,
            Self::Int32 => DataType::Int32,
            Self::Int64 => DataType::Int64,
            Self::Float32 => DataType::Float32,
            Self::Float64 => DataType::Float64,
            Self::Utf8 => DataType::Utf8,
            Self::Binary => DataType::Binary,
            Self::Decimal4(scale) => DataType::Decimal32(9, scale),
            Self::Decimal8(scale) => DataType::Decimal64(18, scale),
            Self::Decimal16(scale) => DataType::Decimal128(38, scale),
            Self::Timestamp(unit, utc) => DataType::Timestamp(unit, utc.then(|| "UTC".into())),
        }
    }
}

pub(super) fn scalar(value: &Variant<'_, '_>) -> Option<Scalar> {
    use Variant::*;
    Some(match value {
        BooleanTrue | BooleanFalse => Scalar::Boolean,
        Int8(_) => Scalar::Int8,
        Int16(_) => Scalar::Int16,
        Int32(_) => Scalar::Int32,
        Int64(_) => Scalar::Int64,
        Float(_) => Scalar::Float32,
        Double(_) => Scalar::Float64,
        Decimal4(d) => Scalar::Decimal4(d.scale() as i8),
        Decimal8(d) => Scalar::Decimal8(d.scale() as i8),
        Decimal16(d) => Scalar::Decimal16(d.scale() as i8),
        String(_) | ShortString(_) => Scalar::Utf8,
        Binary(_) => Scalar::Binary,
        TimestampMicros(_) => Scalar::Timestamp(TimeUnit::Microsecond, true),
        TimestampNtzMicros(_) => Scalar::Timestamp(TimeUnit::Microsecond, false),
        TimestampNanos(t) if t.timestamp_subsec_nanos() % 1000 != 0 => {
            Scalar::Timestamp(TimeUnit::Nanosecond, true)
        }
        TimestampNtzNanos(t) if t.and_utc().timestamp_subsec_nanos() % 1000 != 0 => {
            Scalar::Timestamp(TimeUnit::Nanosecond, false)
        }
        _ => return None,
    })
}

#[derive(Default)]
struct Frequency<'a> {
    rows: usize,
    types: Vec<(Scalar, usize)>,
    children: BTreeMap<&'a str, Frequency<'a>>,
}

struct Survey {
    remaining: usize,
    depth: usize,
}

impl Survey {
    // The tree borrows dictionary strings for this attempt. Charge the old
    // full path cost even when several paths share their prefix in memory.
    fn visit<'a>(
        &mut self,
        parent: &mut Frequency<'a>,
        value: Variant<'a, '_>,
        depth: usize,
        prefix: usize,
    ) -> bool {
        let Variant::Object(object) = value else {
            return true;
        };
        if depth == self.depth {
            return true;
        }
        for (name, child) in object.iter() {
            if 256 + name.len() > self.remaining {
                return false;
            }
            let path_cost = prefix + name.len() + 64;
            let stats = match parent.children.entry(name) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let Some(left) = self.remaining.checked_sub(path_cost + 256) else {
                        return false;
                    };
                    self.remaining = left;
                    entry.insert(Frequency::default())
                }
            };
            stats.rows += 1;
            if let Some(kind) = scalar(&child) {
                if let Some((_, count)) = stats.types.iter_mut().find(|(k, _)| *k == kind) {
                    *count += 1;
                } else {
                    let Some(left) = self.remaining.checked_sub(192) else {
                        return false;
                    };
                    self.remaining = left;
                    stats.types.push((kind, 1));
                }
            } else if !self.visit(stats, child, depth + 1, path_cost) {
                return false;
            }
        }
        true
    }
}

type Candidate<'a> = (Reverse<usize>, Vec<&'a str>, DataType);

impl<'a> Frequency<'a> {
    fn candidates(self, threshold: usize, path: &mut Vec<&'a str>, out: &mut Vec<Candidate<'a>>) {
        for (name, child) in self.children {
            if child.rows < threshold {
                continue;
            }
            path.push(name);
            // The original reverse traversal chose the smallest Arrow type on ties.
            if let Some((_, kind)) = child
                .types
                .iter()
                .map(|(k, n)| (Reverse(*n), k.data_type()))
                .min()
            {
                out.push((Reverse(child.rows), path.clone(), kind));
            }
            child.candidates(threshold, path, out);
            path.pop();
        }
    }
}

pub(super) enum Selection {
    Schema(DataType),
    NoCandidatePaths,
    BudgetExceeded,
}

pub(super) fn select(
    array: &VariantArray,
    config: &FileWriteConfig,
    budget: usize,
) -> Result<Selection, Error> {
    let mut survey = Survey {
        depth: config.shred_max_depth,
        remaining: budget,
    };
    let mut root = Frequency::default();
    for row in 0..array.len() {
        if !array.is_null(row)
            && !survey.visit(&mut root, array.try_value(row).map_err(invalid)?, 0, 0)
        {
            return Ok(Selection::BudgetExceeded);
        }
    }
    let threshold = array
        .len()
        .saturating_mul(usize::from(config.shred_min_percent))
        .div_ceil(100);
    let mut candidates = Vec::new();
    root.candidates(threshold, &mut Vec::new(), &mut candidates);
    candidates.sort_unstable();
    let mut nodes = BTreeSet::new();
    let mut leaves = BTreeSet::new();
    // Arrow counts each FieldRef, its Field (including the inline DataType)
    // and the name allocation. Count common object ancestors only once.
    let field = |name: &str| {
        size_of::<arrow_schema::FieldRef>() + size_of::<arrow_schema::Field>() + name.len()
    };
    let scalar = field("value") + field("typed_value");
    let object = scalar + field("object_present");
    let mut layout = size_of::<DataType>() + field("metadata") + object;
    let mut schema = ShreddedSchemaBuilder::new();
    for (_, path, kind) in candidates {
        if nodes.contains(&path) || (1..path.len()).any(|n| leaves.contains(&path[..n])) {
            continue;
        }
        let new = (1..=path.len())
            .filter(|&n| !nodes.contains(&path[..n]))
            .count();
        if nodes.len() + new > config.shred_max_fields {
            continue;
        }
        let added = path[path.len() - new..]
            .iter()
            .map(|name| field(name))
            .sum::<usize>()
            + (new - 1) * object
            + scalar;
        if layout + added > crate::storage::FILE_METADATA_BYTES as usize / 2 {
            break;
        }
        layout += added;
        for n in 1..=path.len() {
            nodes.insert(path[..n].to_vec());
        }
        let parts = VariantPath::from_iter(path.iter().map(|s| VariantPathElement::field(*s)));
        schema = schema.with_path(parts, &kind).map_err(invalid)?;
        leaves.insert(path);
    }
    if leaves.is_empty() {
        Ok(Selection::NoCandidatePaths)
    } else {
        Ok(Selection::Schema(schema.build()))
    }
}
