# Code anchors for the practices

This file maps each practice in [SKILL.md](../SKILL.md) to concrete code in
`src/`. The practices in `SKILL.md` define the rules; these anchors serve as
examples. Confirm each anchor in `src/` before citing it, and update this table
when modules move.

| Practice | Anchor | Location |
| --- | --- | --- |
| 1 Scale with delta and touched units | `indexing::resolve_base`: resolves `O(delta)` newly inserted keys against the base directory instead of rescanning all primary keys | `src/engine/write/foreground/indexing.rs` |
| 1 Scale with delta and touched units | `QuerySnapshot`: resolves `Visibility::RealTime` `(Q, I]` deltas against `ExactDirectory` instead of scanning base primary-key columns | `src/engine/query/snapshot/mod.rs` |
| 1 Scale with delta and touched units | `BbtreeDirectory`: batches primary-key lookups and range-shard rewrites | `src/engine/directory/bbtree/directory.rs` |
| 2 Verify once | `VerifiedPage`: page wrapper that only the verifying constructor creates | `src/engine/format/page/mod.rs` |
| 2 Verify once | `VerifiedBytes`: object-store bytes carrying a verified digest proof | `src/object_store/mod.rs` |
| 2 Verify once | Segment CRC32C verification on read-cache admission | `src/engine/storage/segment_checksum.rs` |
| 3 Prune and project early | `Candidates`, `ZonemapStatistics`, and `BloomReader`: clustering-range, ZoneMap, and Bloom pruning before segment reads | `src/engine/query/access/mod.rs`; `src/engine/query/access/prune.rs` |
| 3 Prune and project early | `ColumnExtraction::CompleteShredded`: reads shredded `Dynamic` typed columns directly without `unshred_variant` | `src/engine/query/dynamic/extract.rs`; `src/engine/query/source/mod.rs` |
| 3 Prune and project early | `Tail` page-bound pruning and two-phase filter-before-project `Dynamic` extraction | `src/engine/query/exec/tail.rs` |
| 4 Columnar batches and lazy materialization | Vectorized `RecordBatch` micro-batch materialization during checkpoint builds | `src/engine/checkpoint/analytics/data.rs` |
| 4 Columnar batches and lazy materialization | Borrowed column routing with lazy `OnceLock` page materialization on `VerifiedPage` | `src/engine/format/page/mod.rs` |
| 5 Size by actual values | `PageShape::object_bytes` and `PageShape::key_bytes`: actual byte maxima recorded in persisted page metadata | `src/engine/format/bounds.rs` |
| 5 Size by actual values | `OBJECT_STRING_CAP` (admission-only cap) and `ReferenceBound` (pre-freeze planning bound) | `src/engine/domain/layout/refs.rs` |
| 6 Reservations match live resources | `Database::capacity_profile` and static resource partitions (`M_maint`, `M_write`, `W_wait`, `M_query`, `M_cache`) | `src/engine/database.rs`; `src/common/config/resources.rs` |
| 6 Reservations match live resources | Per-table floor and shared floating write credits under `M_write` and `W_wait` | `src/engine/resources/write_credit.rs` |
| 6 Reservations match live resources | `shredding::workspace_bytes`: single scratch formula shared by preflight estimation and `FileWriter::encode` | `src/engine/storage/shredding/mod.rs`; `src/engine/storage/analytics/file_write/encode.rs` |
| 6 Reservations match live resources | `DECODED_COPIES`: single constant for simultaneously live decoded copies | `src/engine/format/bounds.rs` |
| 7 Keep completed work | `Scheduler` and `PathPages`: adaptive chunk length and retained path pages across workspace retries | `src/engine/storage/analytics/tree/scheduler.rs` |
| 7 Keep completed work | Concurrent `Update` and `Delete` base prefetch outside `worker::run` with `(I0, I1]` conflict revalidation | `src/engine/write/foreground/mutation.rs` |
| 8 Structures fit access and lock scope | `RunStore` and `RunPin`: `imbl::Vector` for `O(log n)` slice and pin inside the `publication` lock | `src/engine/write/foreground/runs.rs`; `src/engine/storage/runs.rs` |
| 9 Group outputs and isolate permits | `S3Store::new` (zero client transport retries), `S3Store::sibling` (separate connection pools sharing `ObjectLimits`), and response-body bounds | `src/object_store/s3.rs`; `src/common/config/objects.rs` |
| 9 Group outputs and isolate permits | `ServiceCore::exact_lookups`: foreground exact-lookup semaphore isolated from background `exact_work` | `src/engine/write/state/table_core.rs`; `src/engine/write/foreground/service.rs` |
| 10 Port the cost model | `BbtreeDirectory` shard adaptation and copy-on-write operation-directory tree with structural cost guards | `src/engine/directory/bbtree/directory.rs`; `src/engine/storage/analytics/tree/operations.rs` |
