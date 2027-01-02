//! Proposal-independent suffix counters and proposal-local execution limits.
use std::alloc::Layout;

use arrow_array::ArrayRef;

use crate::common::schema::LogicalType;
use crate::domain::error::EngineError;
use crate::domain::path::CanonicalPath;
use crate::domain::record::{CommitBody, CommitRecord, RemapDemand};
use crate::storage::analytics::ceiling::{self, contribution};

pub(super) fn path_exhausted() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "path tile reservation",
    }
}

pub(super) fn path_bytes(path: &CanonicalPath) -> Result<u64, EngineError> {
    allocation::<u8>(path.encoded().len())
}

pub(super) fn allocation<T>(n: usize) -> Result<u64, EngineError> {
    let data = Layout::array::<T>(n).map_err(|_| path_exhausted())?;
    Ok(Layout::new::<[usize; 2]>()
        .extend(data)
        .map_err(|_| path_exhausted())?
        .0
        .pad_to_align()
        .size() as u64)
}
// imbl 7.0.0 OrdMap: at most 16 entries per leaf. A non-root leaf
// has >=5 entries, a non-root branch >=8 children and a branch root
// >=2 children. At height h >=2 this requires 10 * 8^(h-2) keys.
// The larger allocation is a leaf (16 pairs + bookkeeping + Arc).
pub(super) const NODE_BYTES: u64 = 512;

#[derive(Clone, Copy)]
pub(super) struct MapCost {
    pub(super) replace: u64,
    pub(super) insert: u64,
    pub(super) peak: u64,
    pub(super) remove: u64,
}

impl MapCost {
    pub(super) fn at(n: usize) -> Self {
        let h = if n < 10 {
            1
        } else {
            2 + u64::from((n / 10).ilog(8))
        };
        // A split can copy a path, split each node, install a new root
        // and briefly hold an empty leaf during mem::take. Deletion can
        // also rebalance a sibling at every level.
        let peak = (2 * h + 2) * NODE_BYTES;
        Self {
            replace: h * NODE_BYTES,
            insert: (2 * h + 1) * NODE_BYTES,
            peak,
            remove: 2 * peak,
        }
    }
}

pub(super) const POSITION: u64 = 24;
pub(super) const LOCATION: u64 = 4096;
pub(super) const DELETION: u64 = 256;

// A split can give every cell its own tile. Repeat all array headers,
// including empty List children. Value spans and child counts are additive.
// Allow for interleave scratch, compact values and the retained tile.
pub(super) fn column_bytes(values: &ArrayRef) -> u128 {
    let n = values.len();
    if n == 0 {
        return 0;
    }
    let split =
        contribution(values, 0, n) as u128 + (n - 1) as u128 * contribution(values, 0, 0) as u128;
    n as u128 * (1024 + POSITION as u128) + 3 * split
}

pub(super) fn mask_bytes(rows: u64) -> u64 {
    rows.div_ceil(512) * 64
}

pub(super) fn file_bytes(pages: u64) -> u128 {
    4096 + 24576 * u128::from(pages)
}

impl RemapDemand {
    pub(crate) fn checked_add(self, b: Self) -> Option<Self> {
        Some(Self {
            replacements: self.replacements.checked_add(b.replacements)?,
            fixed: self.fixed.checked_add(b.fixed)?,
            member_cells: self.member_cells.checked_add(b.member_cells)?,
            member_path_bytes: self.member_path_bytes.checked_add(b.member_path_bytes)?,
        })
    }

    pub(crate) fn checked_sub(self, b: Self) -> Option<Self> {
        Some(Self {
            replacements: self.replacements.checked_sub(b.replacements)?,
            fixed: self.fixed.checked_sub(b.fixed)?,
            member_cells: self.member_cells.checked_sub(b.member_cells)?,
            member_path_bytes: self.member_path_bytes.checked_sub(b.member_path_bytes)?,
        })
    }

    pub(crate) fn replacements(rows: u64) -> Self {
        Self {
            replacements: rows.into(),
            fixed: rows as u128 * DELETION as u128,
            ..Self::default()
        }
    }

    fn patch(rows: u64, keys: u128) -> Self {
        Self {
            fixed: rows as u128 * (LOCATION + POSITION) as u128 + keys,
            ..Self::default()
        }
    }

    pub(crate) fn update<'a>(
        rows: u64,
        keys: u64,
        bytes: u64,
        cells: u64,
        types: impl Iterator<Item = &'a LogicalType>,
    ) -> Self {
        let mut d = Self::patch(rows, keys as u128);
        // Update can resolve to a full-row replacement.
        d.replacements = rows.into();
        // Input shape includes PK columns. Normalization may introduce
        // Variant children even for a single logical input cell.
        for ty in types {
            d.fixed += rows as u128 * (1024 + POSITION as u128 + 3 * ceiling::normalized_row(ty));
        }
        d.fixed += 3 * ceiling::normalized_payload(cells, bytes);
        d
    }

    pub(crate) fn paths<'a>(
        rows: u64,
        keys: u128,
        bytes: u64,
        paths: impl Iterator<Item = &'a CanonicalPath>,
    ) -> Result<Self, EngineError> {
        let mut d = Self::patch(rows, keys);
        d.fixed += bytes as u128;
        for p in paths {
            d.member_cells += rows as u128;
            d.member_path_bytes += rows as u128 * path_bytes(p)? as u128;
        }
        Ok(d)
    }

    pub(crate) fn committed(record: &CommitRecord) -> Result<Self, EngineError> {
        let CommitBody::Data {
            mutations,
            path_effect,
            payload,
            ..
        } = &record.body
        else {
            return Ok(Self::default());
        };
        let rows = mutations.len() as u64;
        if rows == 0 || !record.is_patch() {
            return Ok(Self::replacements(rows));
        }
        let keys = mutations.iter().map(|m| m.primary_key.len() as u128).sum();
        if let Some(effect) = path_effect {
            let bytes = payload.as_ref().map_or(0, |b| {
                crate::resources::arrow_memory::retained_bytes(b.columns()) as u64
            });
            return Self::paths(rows, keys, bytes, effect.edits.iter().map(|(p, _)| p));
        }
        let mut d = Self::patch(rows, keys);
        if let Some(batch) = payload {
            d.fixed += batch.columns().iter().map(column_bytes).sum::<u128>();
        }
        Ok(d)
    }
}

#[derive(Clone, Copy)]
pub(crate) enum RemapPricing {
    Physical { member_unit: u64 },
    Advancing,
}

impl RemapPricing {
    pub(crate) fn quote(self, d: RemapDemand) -> Option<u64> {
        let Self::Physical { member_unit } = self else {
            return d.replacements.try_into().ok();
        };
        let cells = d.member_cells.checked_mul(member_unit as u128)?;
        d.fixed
            .checked_add(cells)?
            .checked_add(d.member_path_bytes)?
            .try_into()
            .ok()
    }
}

pub(super) fn exhausted() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "compaction overlay work",
    }
}

/// Cumulative charges and retained output for one completed remap.
#[cfg(test)]
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct Sample {
    pub charged: u64,
    pub reserved: u64,
    pub limit: u64,
    pub retained: u64,
}

pub(super) struct RemapBudget {
    limit: u64,
    pub(super) map: MapCost,
    pub(super) charged: u64,
}
impl RemapBudget {
    pub(super) fn new(limit: u64, map: MapCost) -> Self {
        Self {
            limit,
            map,
            charged: 0,
        }
    }

    pub(super) fn charge(&mut self, n: u64) -> Result<(), EngineError> {
        self.charged = self
            .charged
            .checked_add(n)
            .filter(|&v| v <= self.limit)
            .ok_or_else(exhausted)?;
        Ok(())
    }
}

#[test]
fn physical_completion_wide_prefix_and_schema() {
    let schema = CommitRecord {
        csn: 1,
        schema_version: 1,
        body: CommitBody::Schema {
            definition: crate::domain::record::SchemaDefinition {
                format_version: 1,
                definition: serde_json::json!({}),
            },
        },
    };
    assert_eq!(
        RemapDemand::committed(&schema).unwrap(),
        RemapDemand::default()
    );
    let a = RemapDemand {
        replacements: 1,
        fixed: u64::MAX as u128,
        member_cells: u64::MAX as u128,
        member_path_bytes: u64::MAX as u128,
    };
    let b = a.checked_add(a).unwrap();
    assert_eq!(b.checked_sub(a), Some(a));
    assert_eq!(a.checked_sub(b), None);
    assert_eq!(RemapPricing::Physical { member_unit: 1 }.quote(b), None);
    assert!(
        RemapDemand {
            fixed: u128::MAX,
            ..a
        }
        .checked_add(a)
        .is_none()
    );
}
