//! Optional rejection proofs over the original file ordinals.
//! A missing segment, unsupported layout or failed proof never excludes rows.
use std::ops::Range;
use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryReservation;
use vortex::expr::Expression;
use vortex::layout::LayoutRef;
use vortex::mask::Mask;

use super::{BaseScan, FileScan, ScanFilter, ScanOptions, WINDOW};
use crate::query::cache::ResidentSegments;

impl BaseScan {
    pub(super) async fn excluded_blocks(
        &self,
        file: &FileScan,
        filter: &ScanFilter,
        options: &ScanOptions<'_>,
        plan: &MemoryReservation,
        range: &Range<u64>,
    ) -> Vec<bool> {
        let Some(cached) = file.footers.base.cached.get() else {
            return Vec::new();
        };
        let footer = &cached.footer;
        let n = file.visibility.file().data().row_count();
        let Ok(rows) = usize::try_from(range.end - range.start) else {
            return Vec::new();
        };
        let root = footer.layout();
        if root.row_count() != n {
            return Vec::new();
        }
        // The checksum wrapper has one transparent data child.
        let Ok(Some(table)) = root.slot(0) else {
            return Vec::new();
        };
        if table
            .as_opt::<vortex::layout::layouts::struct_::Struct>()
            .is_none()
        {
            return Vec::new();
        }
        let vortex::dtype::DType::Struct(fields, _) = table.dtype() else {
            return Vec::new();
        };
        let session = &self.schemas.metadata;
        let filters = filter.zone_filters(session);
        let path = options.pushdown.path_filter(&file.visibility);
        if filters.is_empty() && path.is_none() {
            return Vec::new();
        }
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
        let source = Arc::new(ResidentSegments {
            cache: self.cache.clone(),
            object: file.visibility.file().data().data().clone(),
            reads: self.reads.clone(),
            footer: footer.clone(),
        });
        let mut excluded = vec![false; blocks];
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
            self.exclude(&column, expr, range, &source, &mut excluded)
                .await;
        }
        if let Some(expr) = path {
            // StructReader only delegates single-field expressions.
            for part in vortex::expr::forms::conjuncts(&expr) {
                self.exclude(&table, &part, range, &source, &mut excluded)
                    .await;
            }
        }
        excluded
    }

    async fn exclude(
        &self,
        layout: &LayoutRef,
        expr: &Expression,
        range: &Range<u64>,
        source: &Arc<ResidentSegments>,
        excluded: &mut [bool],
    ) {
        let rows = (range.end - range.start) as usize;
        if layout.row_count() < range.end || !range.start.is_multiple_of(WINDOW as u64) {
            return;
        }
        let Ok(bound) = expr.clone().bind(layout.dtype()) else {
            return;
        };
        let Ok(reader) = layout.new_reader(
            "zones".into(),
            source.clone(),
            &self.schemas.metadata,
            &Default::default(),
        ) else {
            return;
        };
        let Ok(proof) = reader.pruning_evaluation(range, &bound, Mask::new_true(rows)) else {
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
}
