//! Column placement debt is local to a patch descriptor. It never changes
//! the physical layout epoch or the set of exhausted relocation plans.
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::ArrayRef;
use arrow_schema::DataType;

use crate::common::schema::{LogicalType, TableDef};
use crate::format::{FileState, MAX_PATCH_OBJECTS, PATCH_ROWS, PatchPack};

fn crossover(d: usize, n: usize, nullable: bool, payload: impl Fn(usize) -> usize) -> bool {
    let bytes =
        |rows: usize| payload(rows).saturating_add(if nullable { rows.div_ceil(8) } else { 0 });
    bytes(d).saturating_add(2 * d) >= bytes(n)
}

fn fixed(dtype: &DataType, d: usize, n: usize, nullable: bool) -> Option<bool> {
    if matches!(dtype, DataType::Boolean) {
        return Some(crossover(d, n, nullable, |count| count.div_ceil(8)));
    }
    dtype
        .primitive_width()
        .map(|width| crossover(d, n, nullable, |count| count * width))
}

pub(crate) fn prefer_dense(a: &ArrayRef, n: usize, nullable: bool) -> bool {
    let d = a.len();
    fixed(a.data_type(), d, n, nullable).unwrap_or_else(|| {
        crossover(d, n, nullable, |count| {
            a.get_buffer_memory_size().saturating_mul(count).div_ceil(d)
        })
    })
}

// Removing the final span retires the binding or object. Repacking a
// pristine binding cannot improve its headroom, even with a short EOF.
pub(crate) fn at_risk(group: &[PatchPack]) -> bool {
    let count = group.iter().map(|p| p.spans().count()).sum::<usize>();
    if count > 1
        && count < group[0].object_blocks() as usize
        && (count - 1) * 2 < group[0].object_blocks() as usize
    {
        return true;
    }
    group.iter().any(|p| {
        let count = p.spans().count() as u64;
        let blocks = u64::from(p.original_blocks());
        if count <= 1 || count == blocks {
            return false;
        }
        let (rows, largest) = p.spans().fold((0, 0), |(sum, max), (_, _, len)| {
            (sum + u64::from(len), max.max(u64::from(len)))
        });
        (count - 1) * 2 < blocks || (rows - largest) * 2 < p.rows()
    })
}

#[derive(Debug)]
pub(crate) struct Promotion {
    pub field: u64,
    pub block: u32,
    pub dense: OnceLock<bool>,
}

#[derive(Default, Debug)]
pub(crate) struct Debt {
    pub repack: bool,
    spans: Vec<Promotion>,
    blocked: AtomicBool,
}

impl Debt {
    pub fn promotions(&self) -> impl Iterator<Item = &Promotion> {
        self.spans.iter().filter(|s| s.dense.get() != Some(&false))
    }

    pub(super) fn decision(&self, field: u64, block: u32) -> Option<bool> {
        match self
            .spans
            .iter()
            .find(|s| s.field == field && s.block == block)
        {
            Some(span) => span.dense.get().copied(),
            None => Some(false),
        }
    }

    pub fn due(&self) -> bool {
        !self.blocked.load(Ordering::Relaxed) && (self.repack || self.promotions().next().is_some())
    }

    pub fn block(&self) {
        self.blocked.store(true, Ordering::Relaxed);
    }

    pub(crate) fn urgent(file: &FileState) -> bool {
        file.patches().objects().count() + 2 > MAX_PATCH_OBJECTS
    }

    pub fn classify(
        file: &FileState,
        schema: &TableDef,
        known: impl Fn(u64, u32) -> Option<bool>,
    ) -> Self {
        let patches = file.patches();
        let mut debt = Self {
            repack: Self::urgent(file) || patches.groups().any(at_risk),
            ..Self::default()
        };
        for pack in patches.packs().filter(|p| !p.dense()) {
            let Some(field) = schema.fields().iter().find(|f| f.id == pack.field()) else {
                continue;
            };
            if matches!(field.logical_type, LogicalType::Dynamic) {
                continue;
            }
            let arrow = crate::storage::relation::arrow_field(field);
            for (block, _, len) in pack.spans() {
                let n = (file.data().row_count() - u64::from(block) * PATCH_ROWS).min(PATCH_ROWS)
                    as usize;
                let decision = fixed(arrow.data_type(), usize::from(len), n, field.nullable)
                    .or_else(|| known(field.id, block));
                if decision == Some(false) {
                    continue;
                }
                let dense = OnceLock::new();
                if decision == Some(true) {
                    let _ = dense.set(true);
                }
                debt.spans.push(Promotion {
                    field: field.id,
                    block,
                    dense,
                });
            }
        }
        debt
    }
}
