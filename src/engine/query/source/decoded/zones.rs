//! Optional rejection proofs over the original file ordinals.
//! A missing segment, unsupported layout or failed proof never excludes rows.
use std::ops::Range;
use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryReservation;
use vortex::expr::{BoundExpression, Expression};
use vortex::layout::{LayoutReaderRef, LayoutRef};
use vortex::mask::Mask;

use super::{BaseScan, FileScan, ScanFilter, ScanOptions, WINDOW};
use crate::query::cache::ResidentSegments;

/// The physical predicate and layout are fixed for the lifetime of a
/// FileScan. Only masks and evaluations belong to an individual range.
pub(in crate::query::source) struct Zones {
    predicates: Vec<(LayoutReaderRef, BoundExpression)>,
    _charge: MemoryReservation,
}

impl BaseScan {
    fn zones(
        &self,
        file: &FileScan,
        filter: &ScanFilter,
        options: &ScanOptions<'_>,
        plan: &MemoryReservation,
    ) -> Option<Zones> {
        let cached = file.footers.base.cached.get()?;
        let footer = &cached.footer;
        let n = file.visibility.file().data().row_count();
        let root = footer.layout();
        if root.row_count() != n {
            return None;
        }
        // The checksum wrapper has one transparent data child.
        let Ok(Some(table)) = root.slot(0) else {
            return None;
        };
        table.as_opt::<vortex::layout::layouts::struct_::Struct>()?;
        let vortex::dtype::DType::Struct(fields, _) = table.dtype() else {
            return None;
        };
        let session = &self.schemas.metadata;
        let filters = filter.zone_filters(session);
        let path = options.pushdown.path_filter(&file.visibility);
        if filters.is_empty() && path.is_none() {
            return None;
        }
        let source = Arc::new(ResidentSegments {
            cache: self.cache.clone(),
            object: file.visibility.file().data().data().clone(),
            reads: self.reads.clone(),
            footer: footer.clone(),
        });
        let charge = plan.new_empty();
        let mut predicates = Vec::new();
        let mut bind = |layout: &LayoutRef, expressions: &[Expression]| {
            if layout.row_count() != n
                || charge
                    .try_grow(
                        4096 + expressions.len() * size_of::<(LayoutReaderRef, BoundExpression)>(),
                    )
                    .is_err()
            {
                return;
            }
            let Ok(reader) =
                layout.new_reader("zones".into(), source.clone(), session, &Default::default())
            else {
                return;
            };
            for expr in expressions {
                if let Ok(bound) = expr.bind(layout.dtype()) {
                    predicates.push((reader.clone(), bound));
                }
            }
        };
        for (index, expr) in filters {
            let Some(field) = file.visibility.schema.fields().get(*index) else {
                continue;
            };
            if file.visibility.field_patched(field.id) {
                continue;
            }
            let Some(stored) = options.stored.fields().get(*index) else {
                continue;
            };
            let Some(idx) = fields.names().find(stored.name()) else {
                continue;
            };
            let Ok(Some(column)) = table.slot(idx + 1) else {
                continue;
            };
            if column
                .as_opt::<vortex::layout::layouts::zoned::Zoned>()
                .is_none()
            {
                continue;
            }
            bind(&column, std::slice::from_ref(expr));
        }
        if let Some(expr) = path {
            bind(&table, &vortex::expr::forms::conjuncts(&expr));
        }
        Some(Zones {
            predicates,
            _charge: charge,
        })
    }
}

impl BaseScan {
    pub(super) async fn excluded_blocks(
        &self,
        file: &FileScan,
        filter: &ScanFilter,
        options: &ScanOptions<'_>,
        plan: &MemoryReservation,
        range: &Range<u64>,
    ) -> Vec<bool> {
        let Some(zones) = file
            .footers
            .zones
            .get_or_init(|| self.zones(file, filter, options, plan))
        else {
            return Vec::new();
        };
        if zones.predicates.is_empty() || !range.start.is_multiple_of(WINDOW as u64) {
            return Vec::new();
        }
        let rows = (range.end - range.start) as usize;
        let work = plan.new_empty();
        let blocks = rows.div_ceil(WINDOW);
        if work
            .try_grow(
                rows.div_ceil(8)
                    .saturating_mul(4)
                    .saturating_add(blocks.saturating_mul(64))
                    .saturating_add(4096),
            )
            .is_err()
            || plan.try_grow(blocks).is_err()
        {
            return Vec::new();
        }
        let mut excluded = vec![false; blocks];
        for (reader, bound) in &zones.predicates {
            exclude(reader, bound, range, &mut excluded).await;
        }
        excluded
    }
}

async fn exclude(
    reader: &LayoutReaderRef,
    bound: &BoundExpression,
    range: &Range<u64>,
    excluded: &mut [bool],
) {
    let rows = (range.end - range.start) as usize;
    let Ok(proof) = reader.pruning_evaluation(range, bound, Mask::new_true(rows)) else {
        return;
    };
    let Ok(mask) = proof.await else { return };
    if mask.len() != rows || mask.all_true() {
        return;
    }
    for (i, skip) in excluded.iter_mut().enumerate() {
        let start = i * WINDOW;
        *skip |= mask.slice(start..(start + WINDOW).min(rows)).all_false();
    }
}
