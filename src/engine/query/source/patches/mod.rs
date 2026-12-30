//! Overlay projected columns at their original physical ordinals.
pub(super) mod columns;
mod overlay;

use super::{FileVisibility, ProjectionSlot};
use crate::format::{PATCH_ROWS, Selector};

impl FileVisibility {
    pub(in crate::query::source) fn slot_field(
        &self,
        slot: &ProjectionSlot,
    ) -> crate::common::schema::FieldId {
        let i = match slot {
            ProjectionSlot::Real(i) => *i,
            ProjectionSlot::Virtual(v) => v.source_index,
        };
        self.schema.fields()[i].id
    }

    pub(in crate::query::source) fn patched(&self, slot: &ProjectionSlot) -> bool {
        match slot {
            ProjectionSlot::Virtual(v) if !v.declared_path => {
                self.path_patched(self.slot_field(slot), &v.field_names)
            }
            _ => self.field_patched(self.slot_field(slot)),
        }
    }
}

// Choose the input format once per field and window. A full root consumer
// and its virtual siblings must agree on the sparse input for that window.
pub(super) fn needs_members(
    visibility: &FileVisibility,
    field: u64,
    blocks: &std::ops::Range<u64>,
) -> bool {
    visibility.file().patches().packs().any(|p| {
        p.field() == field
            && matches!(
                p.stream().selector,
                Selector::Member(_) | Selector::Residual
            )
            && if blocks.end == blocks.start + 1 {
                p.span(blocks.start).is_some()
            } else {
                p.spans()
                    .any(|(block, _, _)| blocks.contains(&u64::from(block)))
            }
    })
}

/// Test dependencies in the physical windows covered by this projection.
/// Negative residual Bloom evidence is sufficient. A possible hit is not.
pub(super) fn needs_document(
    visibility: &FileVisibility,
    slot: &ProjectionSlot,
    rows: &std::ops::Range<u64>,
) -> bool {
    let field = visibility.slot_field(slot);
    let blocks = rows.start / PATCH_ROWS..rows.end.div_ceil(PATCH_ROWS);
    if !needs_members(visibility, field, &blocks)
        && !visibility.updates.has_members(&visibility.container, field)
    {
        return false;
    }
    let Some(path) = slot.member_path() else {
        return true;
    };
    let patches = visibility.file().patches();
    visibility
        .updates
        .needs_root(&visibility.container, field, &path, &blocks)
        || patches.packs().any(|p| {
            p.field() == field
                && p.member_path() != Some(&path)
                && patches.depends(p, Some(&path))
                && p.spans()
                    .any(|(block, _, _)| blocks.contains(&u64::from(block)))
        })
}
