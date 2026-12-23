//! Lower bounds on the compact physical input inspected by the analytics writer.
//! These are hints about immutable sources, never part of file identity.
use std::ops::Range;

use arrow_array::{Array, BinaryArray, ListArray, RecordBatch, StringArray, StructArray};

use crate::common::schema::{LogicalType, TableDef};
use crate::storage::analytics::FileState;

// DataInput charges the root and every Arrow element. Do not count capacity,
// alignment, validity or shared slice backing. Two UInt64 stamps are mandatory.
const ELEMENT: u64 = 16;
const ROOT_AND_STAMPS: u64 = ELEMENT + 2 * (ELEMENT + 8);

fn width(ty: &LogicalType) -> u64 {
    ELEMENT
        + match ty {
            LogicalType::Bool => 0,
            LogicalType::Int32 => 4,
            LogicalType::Int64
            | LogicalType::Uint64
            | LogicalType::Float64
            | LogicalType::Timestamp => 8,
            LogicalType::Decimal { .. } => 16,
            LogicalType::Utf8
            | LogicalType::Binary
            | LogicalType::Json
            | LogicalType::List { .. } => 4,
            LogicalType::Struct { fields } => fields.iter().map(|f| width(&f.logical_type)).sum(),
            LogicalType::Dynamic => 2 * (ELEMENT + 4),
        }
}

pub(super) fn minimum(schema: &TableDef) -> u64 {
    ROOT_AND_STAMPS
        + schema
            .fields()
            .iter()
            .map(|f| width(&f.logical_type))
            .sum::<u64>()
}

// A floor ignores a nullable payload if take could remove any bytes.
// A debit must cover every byte previously counted. Use the entire offset
// span even across nulls because earlier observations can have other cuts.
fn payload(array: &dyn Array, ty: &LogicalType, debit: Option<&Range<usize>>) -> u64 {
    if debit.is_none() && array.null_count() != 0 {
        return 0;
    }
    let span = |offsets: &[i32]| {
        let range = debit.cloned().unwrap_or(0..array.len());
        (offsets[range.end] - offsets[range.start]) as u64
    };
    let any = array.as_any();
    if let Some(a) = any.downcast_ref::<StringArray>() {
        return span(a.value_offsets());
    }
    if let Some(a) = any.downcast_ref::<BinaryArray>() {
        return span(a.value_offsets());
    }
    if let Some(a) = any.downcast_ref::<ListArray>()
        && let LogicalType::List { element, .. } = ty
    {
        return span(a.value_offsets()).saturating_mul(width(element));
    }
    if let Some(a) = any.downcast_ref::<StructArray>()
        && let LogicalType::Struct { fields } = ty
    {
        return a
            .columns()
            .iter()
            .zip(fields)
            .map(|(v, f)| payload(v.as_ref(), &f.logical_type, debit))
            .sum();
    }
    0
}

/// Keep the common case inline, charged as part of each catalog entry. Excess
/// beyond the inline columns shares a conservative invalidation group.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct CanonicalFloor {
    minimum: u64,
    fixed: [(u64, u64); 8],
    overflow: u64,
    dynamic_meta: u64,
    dynamic_value: u64,
    row_bound: u64,
    removed: u64,
}

impl CanonicalFloor {
    pub(super) fn schema(schema: &TableDef) -> Self {
        Self {
            minimum: minimum(schema),
            ..Self::default()
        }
    }

    pub(crate) fn batch(def: &TableDef, batch: &RecordBatch, shredded: bool) -> Self {
        Self::measure(def, batch, shredded, None)
    }

    fn measure(
        def: &TableDef,
        batch: &RecordBatch,
        shredded: bool,
        debit: Option<&Range<usize>>,
    ) -> Self {
        let mut floor = Self::schema(def);
        let mut slots = floor.fixed.iter_mut();
        for (field, array) in def.fields().iter().zip(batch.columns()) {
            if matches!(field.logical_type, LogicalType::Dynamic) {
                // Shredding preserves the dictionary but can shorten the value.
                if let Some(a) = array.as_any().downcast_ref::<StructArray>()
                    && (debit.is_some() || a.null_count() == 0)
                {
                    let size = |i| payload(a.column(i).as_ref(), &LogicalType::Binary, debit);
                    floor.dynamic_meta += size(0);
                    if !shredded {
                        floor.dynamic_value += size(1);
                    }
                }
            } else if matches!(
                field.logical_type,
                LogicalType::Utf8
                    | LogicalType::Binary
                    | LogicalType::Json
                    | LogicalType::List { .. }
                    | LogicalType::Struct { .. }
            ) {
                let bytes = payload(array.as_ref(), &field.logical_type, debit);
                if let Some(slot) = slots.next() {
                    *slot = (field.id, bytes);
                } else {
                    floor.overflow += bytes;
                }
            }
        }
        // An upper bound on one row, obtained from the batch without a row scan.
        floor.row_bound = floor.excess();
        floor
    }

    fn excess(&self) -> u64 {
        self.fixed
            .iter()
            .fold(
                self.dynamic_meta
                    .saturating_add(self.dynamic_value)
                    .saturating_add(self.overflow),
                |total, (_, bytes)| total.saturating_add(*bytes),
            )
            .saturating_sub(self.removed)
    }

    pub(super) fn append(&mut self, part: Self) {
        self.minimum = part.minimum;
        for ((id, bytes), (field, extra)) in self.fixed.iter_mut().zip(part.fixed) {
            *id = field;
            *bytes = bytes.saturating_add(extra);
        }
        self.overflow = self.overflow.saturating_add(part.overflow);
        self.dynamic_meta = self.dynamic_meta.saturating_add(part.dynamic_meta);
        self.dynamic_value = self.dynamic_value.saturating_add(part.dynamic_value);
        self.row_bound = self.row_bound.max(part.row_bound);
    }

    /// Debit a contiguous live prefix of one cursor head. Do not shrink
    /// the upper bound on a surviving row or refund any deletion penalty.
    pub(super) fn consume(&mut self, def: &TableDef, batch: &RecordBatch, range: Range<usize>) {
        let used = Self::measure(def, batch, false, Some(&range));
        for ((id, bytes), (field, extra)) in self.fixed.iter_mut().zip(used.fixed) {
            *bytes = if *id == field {
                bytes.saturating_sub(extra)
            } else {
                0
            };
        }
        self.overflow = self.overflow.saturating_sub(used.overflow);
        self.dynamic_meta = self.dynamic_meta.saturating_sub(used.dynamic_meta);
        self.dynamic_value = self.dynamic_value.saturating_sub(used.dynamic_value);
    }

    pub(super) fn bytes(&self, live: u64, target: u64) -> u64 {
        let base = self.minimum.min(target);
        let mut extra = self.excess();
        // Scaling all excess by the same fraction bounds every single row
        // even if the one-row file cap exceeds the normal target.
        let slack = target - base;
        if self.row_bound > slack {
            extra = (u128::from(extra) * u128::from(slack) / u128::from(self.row_bound)) as u64;
        }
        base.saturating_mul(live)
            .saturating_add(extra)
            .min(live.saturating_mul(target))
    }

    pub(super) fn rebase(mut self, old: &FileState, new: &FileState) -> Self {
        // Within one Base, advancing cuts only add deletion bits.
        if old.data() != new.data() || new.deleted().cardinality() < old.deleted().cardinality() {
            return Self::default();
        }
        let delta = new.deleted().cardinality() - old.deleted().cardinality();
        self.removed = self
            .removed
            .saturating_add(delta.saturating_mul(self.row_bound));
        let (before, after) = (old.patches(), new.patches());
        if !before.packs().eq(after.packs()) {
            self.dynamic_meta = 0;
            self.dynamic_value = 0;
            self.overflow = 0;
            for (id, size) in &mut self.fixed {
                if before.has_blocks(*id) || after.has_blocks(*id) {
                    *size = 0;
                }
            }
        }
        if before
            .legacy(crate::format::LegacyPatch::Dynamic)
            .map(|o| o.digest())
            != after
                .legacy(crate::format::LegacyPatch::Dynamic)
                .map(|o| o.digest())
        {
            self.dynamic_meta = 0;
            self.dynamic_value = 0;
        }
        if before.legacy(crate::format::LegacyPatch::Fixed)
            != after.legacy(crate::format::LegacyPatch::Fixed)
            || before.fields() != after.fields()
        {
            self.overflow = 0;
            for (field, bytes) in &mut self.fixed {
                let source = |refs: &crate::format::FilePatches| {
                    refs.legacy(crate::format::LegacyPatch::Fixed)
                        .filter(|_| refs.fields().binary_search(field).is_ok())
                        .map(|o| *o.digest())
                };
                if source(before) != source(after) {
                    *bytes = 0;
                }
            }
        }
        self
    }
}

#[cfg(test)]
mod tests;
