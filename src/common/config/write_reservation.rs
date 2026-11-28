//! Conservative input-dependent costs for the current Arrow/IPC write pipeline.

// A full live page has 65,536 bits. The index builder also charges 256 bytes
// for its dirty-page entry. Keep the page-copy bound in this cost model.
const LIVE_PAGE_WORK_BYTES: u64 = 8192 + 256;
// Each 16-entry imbl OrdMap node uses a 2 KiB conservative bound for keys, child pointers, and metadata.
const NODE_BYTES: u64 = 2048;

/// Retained bytes count shared backing allocations. Logical costs include
/// every selected value each time the output materializes it.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteShape {
    pub retained: u64,
    pub expanded: u64,
    pub cells: u64,
    pub names: u64,
    pub schema: u64,
}
impl WriteShape {
    /// Input owners, Variant builder/output, key copies, IPC writer scratch,
    /// retained IPC and the decided envelope can coexist. Counts saturate so
    /// overflow causes admission failure rather than a smaller reservation.
    pub fn reservation(self, dynamic: bool, key_fields: u64, record_limit: u64) -> u64 {
        let variant = if dynamic {
            self.expanded
                .saturating_add(self.cells.saturating_mul(32))
                .saturating_add(self.names)
                .saturating_mul(8)
        } else {
            0
        };
        let values = self.expanded.saturating_add(variant);
        let ipc = values
            .saturating_mul(4)
            .saturating_add(self.cells.saturating_mul(128))
            .saturating_add(self.schema.saturating_mul(8))
            .saturating_add(4096);
        self.retained
            .saturating_add(variant)
            .saturating_add(ipc.saturating_mul(2))
            .saturating_add(ipc.min(record_limit).saturating_mul(4))
            .saturating_add(
                self.expanded
                    .saturating_mul(key_fields.saturating_add(1))
                    .saturating_mul(4),
            )
            .saturating_add(self.cells.saturating_mul(256))
            .saturating_add(4096)
    }
}

/// `IndexSnapshot` maintains `primary`, `live`, and `overlay` (`FileOverlay.pages`) `OrdMap`s
/// with 16-entry nodes and >=8 branch children.
/// Each revision copies at most 4 `OrdMap` edit paths for payload mutations (`primary`, new
/// `live`, and either old `live` or `overlay` plus `overlay.pages`), plus at most 2 page bitmaps
/// and `RowKeys` (`named` and `fields` vectors including `FieldPath` depth).
/// Generation leases conservatively retain each revision's path allocation.
/// Payload-free Delete records pass their mutation count and PK bytes with zero fields, paths,
/// and path depth, bounding 2 `OrdMap` edits and 1 scratch page copy per mutation.
/// Callers add the raw record cost to the returned workspace.
pub(crate) fn index_revision_cost(
    rows: u64,
    key_bytes: u64,
    fields: u64,
    paths: u64,
    path_depth: u64,
    retained: u64,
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
    let maps = if has_payload { 4_u64 } else { 2_u64 };
    let pages = if has_payload { 2_u64 } else { 0_u64 };
    let scratch_pages = if has_payload { 2_u64 } else { 1_u64 };
    let row_keys = paths.saturating_mul(256).saturating_add(
        fields.saturating_mul(256_u64.saturating_add(path_depth.saturating_mul(8))),
    );
    let state = rows
        .saturating_mul(maps)
        .saturating_mul(levels + 2)
        .saturating_mul(NODE_BYTES)
        .saturating_mul(3)
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(key_bytes.saturating_mul(32))
        .saturating_add(
            rows.saturating_mul(pages)
                .saturating_mul(LIVE_PAGE_WORK_BYTES),
        )
        .saturating_add(4096);
    let scratch = key_bytes
        .saturating_mul(16)
        .saturating_add(
            rows.saturating_mul(scratch_pages)
                .saturating_mul(LIVE_PAGE_WORK_BYTES),
        )
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(rows.saturating_mul(512))
        .saturating_add(4096);
    (state, scratch)
}
