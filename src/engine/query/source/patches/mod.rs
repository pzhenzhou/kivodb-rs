//! Overlay projected columns at their original physical ordinals.
pub(super) mod columns;
mod overlay;

use super::{FileVisibility, ProjectionSlot};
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
}
