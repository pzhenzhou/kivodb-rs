//! Conservative input-dependent costs for the current Arrow/IPC write pipeline.

// A full live page has 65,536 bits. The index builder also charges 256 bytes
// for its dirty-page entry. Keep the page-copy bound in this cost model.
const LIVE_PAGE_WORK_BYTES: u64 = 8192 + 256;
// Each 16-entry imbl OrdMap node uses a 1 KiB bound for keys, child pointers, and metadata.
const NODE_BYTES: u64 = 1024;

/// Retained bytes count shared backing allocations. Logical costs include
/// every selected value each time the output materializes it.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct WriteShape {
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
    /// Input owners, Variant builder/output, key copies, IPC writer scratch,
    /// retained IPC and the decided envelope can coexist. Counts saturate so
    /// overflow causes admission failure rather than a smaller reservation.
    pub fn reservation(self, dynamic: bool, key_fields: u64, record_limit: u64) -> u64 {
        let variant = if dynamic {
            self.dynamic_expanded
                .saturating_add(self.dynamic_cells.saturating_mul(32))
                .saturating_add(self.dynamic_names)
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
/// Within one revision, `imbl::OrdMap` clones each touched node at most once, so distinct
/// touched nodes per map are bounded by `rows * 2 + levels`, plus newly created `LivePage`
/// bitmaps, at most one dirty prior/overlay page per mutation, and `RowKeys` (`named` and
/// `fields` vectors including `FieldPath` depth).
/// Generation leases retain each revision's conservative pre-index bound until `Q`
/// publication shrinks them to the measured post-index footprint.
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
    let new_pages = if has_payload { rows.div_ceil(65536) } else { 0 };
    let new_page_bytes = new_pages.saturating_mul(
        rows.div_ceil(8)
            .saturating_add(256)
            .min(LIVE_PAGE_WORK_BYTES),
    );
    let dirty_pages = if has_payload { rows } else { 0 };
    let path_nodes = rows.saturating_mul(2).saturating_add(levels);
    let row_keys = paths.saturating_mul(256).saturating_add(
        fields.saturating_mul(256_u64.saturating_add(path_depth.saturating_mul(8))),
    );
    let state = maps
        .saturating_mul(path_nodes)
        .saturating_mul(NODE_BYTES)
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(key_bytes.saturating_mul(8))
        .saturating_add(new_page_bytes)
        .saturating_add(dirty_pages.saturating_mul(LIVE_PAGE_WORK_BYTES))
        .saturating_add(4096);
    let scratch = key_bytes
        .saturating_mul(16)
        .saturating_add(
            rows.saturating_add(new_pages)
                .saturating_mul(LIVE_PAGE_WORK_BYTES),
        )
        .saturating_add(rows.saturating_mul(row_keys))
        .saturating_add(rows.saturating_mul(512))
        .saturating_add(4096);
    (state, scratch)
}
