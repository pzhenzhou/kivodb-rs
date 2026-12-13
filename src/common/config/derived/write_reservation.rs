//! Input-dependent memory bounds for the Arrow/IPC write and indexing pipeline.

impl crate::common::config::WriteConfig {
    /// ExactPkSource splits the output loan between covered and fallback
    /// results when the directory covers only part of the snapshot.
    pub(in crate::common::config) fn lookup_result_capacity(&self, result_bytes: u64) -> usize {
        (self.index_workspace_bytes / 2 / result_bytes) as usize
    }
}

// A full live page has 65,536 bits (8,192 B) plus 256 B of dirty-page metadata.
const LIVE_PAGE_WORK_BYTES: u64 = 8192 + 256;
// Fixed per-page metadata plus minimum 8-byte bitmap word for any touched LivePage.
const LIVE_PAGE_FIXED_OVERHEAD_BYTES: u64 = 256 + 8;
// Every uncheckpointed row pays at least 64 B in raw retained (`RunStore`), while
// occupying 1/8 B in a `LivePage` bitmap (64 * 8 = 512).
const RAW_TO_LIVE_BITMAP_RATIO: u64 = 512;
// Amortized node allocation for 16-entry `imbl::OrdMap` nodes (keys, pointers, metadata).
const ORDMAP_NODE_BYTES: u64 = 512;
// Per-row overhead in `TailVersion` and `Mutation` structures.
const ROW_VERSION_OVERHEAD_BYTES: u64 = 128;
const MUTATION_ROW_OVERHEAD_BYTES: u64 = 192;

/// Retained bytes count shared backing allocations. Logical costs include
/// every selected value each time the output materializes it.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteShape {
    pub rows: u64,
    pub retained: u64,
    pub expanded: u64,
    pub cells: u64,
    pub names: u64,
    pub dynamic_expanded: u64,
    pub dynamic_cells: u64,
    pub dynamic_names: u64,
    pub schema: u64,
}
impl WriteShape {
    /// Bound live memory across detached input arrays, optional Variant conversion,
    /// IPC payload encoding, WAL framing, and primary-key mutation extraction.
    /// Counts saturate so overflow causes admission failure rather than under-reserving.
    pub fn reservation(self, dynamic: bool, key_fields: u64, record_limit: u64) -> u64 {
        let rows = self.rows.max(u64::from(self.cells > 0));
        let variant = if dynamic {
            self.dynamic_expanded
                .saturating_mul(2)
                .saturating_add(self.dynamic_cells.saturating_mul(24))
                .saturating_add(self.dynamic_names.saturating_mul(2))
                .saturating_mul(2)
        } else {
            0
        };
        let values = self.expanded.saturating_add(variant);
        // Arrow IPC `Vec<u8>` capacity can double during serialization.
        let ipc = values
            .saturating_mul(2)
            .saturating_add(self.schema.saturating_mul(4))
            .saturating_add(rows.saturating_mul(64))
            .saturating_add(8192);
        let mutations = rows
            .saturating_mul(MUTATION_ROW_OVERHEAD_BYTES)
            .saturating_add(
                self.expanded
                    .saturating_mul(key_fields.clamp(1, 4))
                    .min(values.saturating_mul(2)),
            );
        self.retained
            .saturating_add(variant)
            .saturating_add(ipc)
            .saturating_add(ipc.min(record_limit).saturating_mul(2))
            .saturating_add(mutations)
            .saturating_add(8192)
    }
}

/// Bound `IndexSnapshot` state growth and temporary indexing workspace for one revision.
///
/// `IndexSnapshot` maintains three `imbl::OrdMap`s (`primary`, `live`, `overlay`)
/// with 16-entry nodes and >= 8 branch children.
///
/// For dirty `LivePage` copies, each uncheckpointed row pays at least 64 bytes in
/// `raw retained` (`RunStore`) and occupies 1/8 byte in a `LivePage` bitmap, so
/// total bitmap bytes across all live pages in the history cannot exceed
/// `raw_retained_limit / 512`. Combined with the per-page fixed overhead (264 B)
/// and the trivial per-row single-page cap (8,448 B), dirty-page workspace is
/// tightly bounded without racing concurrent submissions.
///
/// Payload-free Delete records pass their mutation count and PK bytes with zero
/// fields, paths, and path depth. Callers add raw record bytes to the returned
/// workspace.
pub(crate) fn index_revision_cost(
    rows: u64,
    key_bytes: u64,
    fields: u64,
    paths: u64,
    path_depth: u64,
    retained: u64,
    raw_retained_limit: u64,
) -> (u64, u64) {
    let mut entries = retained / 256 + 1;
    let mut levels = 1_u64;
    while entries > 1 {
        entries = entries.div_ceil(8);
        levels += 1;
        if entries <= 1 {
            break;
        }
    }
    let has_payload = fields > 0 || paths > 0;
    let maps = if has_payload { 3_u64 } else { 2_u64 };
    let new_pages = if has_payload {
        rows.div_ceil(65_536)
    } else {
        0
    };
    let new_page_bytes = if has_payload {
        rows.div_ceil(64)
            .saturating_mul(8)
            .saturating_add(new_pages.saturating_mul(256))
    } else {
        0
    };
    let dirty_page_bytes = rows.saturating_mul(LIVE_PAGE_WORK_BYTES).min(
        rows.saturating_mul(LIVE_PAGE_FIXED_OVERHEAD_BYTES)
            .saturating_add(raw_retained_limit / RAW_TO_LIVE_BITMAP_RATIO),
    );
    let path_nodes = rows.div_ceil(4).saturating_add(levels);
    let row_keys = paths
        .saturating_mul(48)
        .saturating_add(fields.saturating_mul(48_u64.saturating_add(path_depth.saturating_mul(8))));
    let state = maps
        .saturating_mul(path_nodes)
        .saturating_mul(ORDMAP_NODE_BYTES)
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(rows.saturating_mul(ROW_VERSION_OVERHEAD_BYTES))
        .saturating_add(key_bytes.saturating_mul(2))
        .saturating_add(new_page_bytes)
        .saturating_add(if has_payload { dirty_page_bytes } else { 0 })
        .saturating_add(4096);
    let scratch = key_bytes
        .saturating_mul(4)
        .saturating_add(new_page_bytes)
        .saturating_add(dirty_page_bytes)
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(rows.saturating_mul(MUTATION_ROW_OVERHEAD_BYTES))
        .saturating_add(4096);
    (state, scratch)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_shape_and_index_cost_stay_tight_and_monotonic() {
        let ten_k = WriteShape {
            rows: 10_000,
            retained: 160_000,
            expanded: 160_000,
            cells: 20_000,
            schema: 512,
            ..Default::default()
        };
        let reserved = ten_k.reservation(false, 1, 8 << 20);
        // Tighter than legacy >25 MiB cell-penalty inflation, still covering IPC + WAL copies.
        assert!(
            reserved > ten_k.retained * 3 && reserved < 10 << 20,
            "unexpected reservation: {reserved}"
        );

        let (q_state, q_work) = index_revision_cost(10_000, 320_000, 2, 2, 1, 1 << 30, 512 << 20);
        assert!(
            q_work < 16 << 20,
            "10k narrow batch must fit well under default 64 MiB workspace: {q_work}"
        );
        assert!(
            q_state < 16 << 20,
            "10k narrow batch state bound must stay tight: {q_state}"
        );

        // Monotonicity with row count and key bytes (required by update subset checks).
        let (small_state, small_work) = index_revision_cost(1, 32, 2, 2, 1, 1 << 30, 512 << 20);
        let (two_state, two_work) = index_revision_cost(2, 64, 2, 2, 1, 1 << 30, 512 << 20);
        assert!(small_state <= two_state && two_state <= q_state);
        assert!(small_work <= two_work && two_work <= q_work);
    }
}
