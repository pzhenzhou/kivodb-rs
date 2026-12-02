//! Choose a bounded set of scalar paths from the rows of one encoding attempt.
use std::collections::{BTreeMap, BTreeSet};

use arrow_schema::{DataType, TimeUnit};
use parquet_variant::{Variant, VariantPath, VariantPathElement};
use parquet_variant_compute::{ShreddedSchemaBuilder, VariantArray};

use super::{Error, invalid};
use crate::common::config::FileWriteConfig;

pub(super) fn scalar(value: &Variant<'_, '_>) -> Option<DataType> {
    use Variant::*;
    Some(match value {
        BooleanTrue | BooleanFalse => DataType::Boolean,
        Int8(_) => DataType::Int8,
        Int16(_) => DataType::Int16,
        Int32(_) => DataType::Int32,
        Int64(_) => DataType::Int64,
        Float(_) => DataType::Float32,
        Double(_) => DataType::Float64,
        Decimal4(d) => DataType::Decimal32(9, d.scale() as i8),
        Decimal8(d) => DataType::Decimal64(18, d.scale() as i8),
        Decimal16(d) => DataType::Decimal128(38, d.scale() as i8),
        String(_) | ShortString(_) => DataType::Utf8,
        Binary(_) => DataType::Binary,
        TimestampMicros(_) => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        TimestampNtzMicros(_) => DataType::Timestamp(TimeUnit::Microsecond, None),
        TimestampNanos(t) if t.timestamp_subsec_nanos() % 1000 != 0 => {
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
        }
        TimestampNtzNanos(t) if t.and_utc().timestamp_subsec_nanos() % 1000 != 0 => {
            DataType::Timestamp(TimeUnit::Nanosecond, None)
        }
        _ => return None,
    })
}

#[derive(Default)]
struct Frequency {
    rows: usize,
    types: BTreeMap<DataType, usize>,
}

struct Survey {
    paths: BTreeMap<Vec<String>, Frequency>,
    remaining: usize,
    depth: usize,
}

impl Survey {
    fn visit(&mut self, parent: &mut Vec<String>, value: Variant<'_, '_>) -> bool {
        let Variant::Object(object) = value else {
            return true;
        };
        if parent.len() == self.depth {
            return true;
        }
        for (name, child) in object.iter() {
            let cost = 256 + name.len();
            if cost > self.remaining {
                return false;
            }
            parent.push(name.to_owned());
            if !self.paths.contains_key(parent) {
                let cost = parent.iter().map(|s| s.len() + 64).sum::<usize>() + 256;
                let Some(left) = self.remaining.checked_sub(cost) else {
                    return false;
                };
                self.remaining = left;
                self.paths.insert(parent.clone(), Frequency::default());
            }
            let stats = self.paths.get_mut(parent).expect("path inserted");
            stats.rows += 1;
            if let Some(kind) = scalar(&child) {
                if !stats.types.contains_key(&kind) {
                    let Some(left) = self.remaining.checked_sub(192) else {
                        return false;
                    };
                    self.remaining = left;
                }
                *stats.types.entry(kind).or_default() += 1;
            }
            if !self.visit(parent, child) {
                return false;
            }
            parent.pop();
        }
        true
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
        paths: BTreeMap::new(),
        depth: config.shred_max_depth,
        remaining: budget,
    };
    let mut path = Vec::new();
    for row in 0..array.len() {
        if !array.is_null(row) && !survey.visit(&mut path, array.try_value(row).map_err(invalid)?) {
            return Ok(Selection::BudgetExceeded);
        }
    }
    let threshold = array
        .len()
        .saturating_mul(usize::from(config.shred_min_percent))
        .div_ceil(100);
    let mut candidates: Vec<_> = survey
        .paths
        .into_iter()
        .filter_map(|(path, freq)| {
            if freq.rows < threshold {
                return None;
            }
            let (kind, _) = freq.types.into_iter().rev().max_by_key(|(_, n)| *n)?;
            Some((std::cmp::Reverse(freq.rows), path, kind))
        })
        .collect();
    candidates.sort_unstable();
    let mut nodes = BTreeSet::new();
    let mut leaves = BTreeSet::new();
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
        for n in 1..=path.len() {
            nodes.insert(path[..n].to_vec());
        }
        let parts =
            VariantPath::from_iter(path.iter().map(|s| VariantPathElement::field(s.as_str())));
        schema = schema.with_path(parts, &kind).map_err(invalid)?;
        leaves.insert(path);
    }
    if leaves.is_empty() {
        Ok(Selection::NoCandidatePaths)
    } else {
        Ok(Selection::Schema(schema.build()))
    }
}
