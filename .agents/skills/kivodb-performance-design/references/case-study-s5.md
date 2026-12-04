# Case study: the S5/F3 directory performance fix

Use this file for historical component evidence behind the copy-on-write (COW)
tree and algorithm-porting practices (`1`, `2`, `4`–`10`) and method step `M1`
in [SKILL.md](../SKILL.md).
Numbers come from release runs on one 10-core, 32 GiB macOS laptop, one sample
per row, 10M-row synthetic base unless noted. They are component measurements,
not Query latency. Code: commit `c9dc847` (fix) against `d8051e1` (S5 baseline).

## Headline result

The fix made random 32K directory updates about 28x faster and hot updates
about 370x faster, without a change to persisted page bytes. On the same
laptop, one software SHA-256 pass cost about 3 ms per MiB.

## Findings, causes and fixes

| Practice or method | S5 symptom | Root cause in code | Fix | S5 → fixed |
| --- | --- | --- | --- | --- |
| 1 Scale with delta and touched units | Hot 32K updates on one leaf took 109 s | `apply` walked from the root once per mutation and cloned the leaf about four times per mutation | Batched `update` per node; one-pass `merge_leaf` | 109.26 s → 0.29 s; ordered 32K 257.51 s → 0.35 s |
| 2 Verify once | 27.6 GiB hashed for a 514 MiB upload | `PageSet::insert` re-encoded pages; `encode` hashed twice; pack wrote encode→decode→encode; S3 rehashed upload bytes | `VerifiedPage`, `VerifiedBytes`, direct batch writes, whole-only digests for directory artifacts | 29.65 GB → 2.15 GB hashed (random 32K) |
| 5 Size by actual values | Internal fanout about 16; operation leaves split into 1,067 pages of 7 KiB | Object key/version sized at the 4 KiB cap in every row | `PageShape::object_bytes`, observed shapes in preflight, `ReferenceBound` for local children | Height 4 → 3 (short), 6 → 4 (operation); operation splits 1,066 → 27 |
| 6 Reservations match live resources | Random 1K needed 1.13 GiB Q retained (default 1 GiB) | Node charge rounded to a page-cap unit; 4x decoded charge per visit on top of a 4-copy decoded bound | Charge each node its own bound; one decoded copy per touched node; `DECODED_COPIES = 3` | 1,152 MiB → 418 MiB |
| 7 Keep completed work | chunk=32 was 8x slower than chunk=1 | Workspace failure halved the chunk and cleared all verified pages; the next chunk restarted at 32 | Adaptive chunk length; `shrink` keeps present path pages | Page loads 17,075 → 922 (random 1K) |
| 4 Borrow and materialize lazily | 32K cold lookups took 16 s (75 s with encoded cache) | `load` cloned each node on every lookup level; pages were materialized in full | Borrowed `view`, batched `lookup_batch`, lazy `VerifiedPage::page`, single-row `find` | 16.25 s → 1.81 s; encoded 75.73 s → 2.34 s |
| 4 Remove intermediate forms | Allocation about 30%, Cell conversion about 16% of samples | IPC decode built generic `Cell` rows, then entries | Typed column readers decode straight to entries | Lookup 2.77 s → 1.81 s together with lazy pages |
| 8 Structures fit access | O(n²) split search; linear page and replaced-page lookups | `Page::new` per candidate boundary; `Vec` find and contains | Prefix shapes; `HashMap`/`HashSet` keyed by `PageRef` | Part of the totals above |
| 9 Group outputs to fill budgets | 513 PUTs for 1,152 pages | Packs were cut at every level change in DFS post-order | Stable sort candidate pages by level | 513 → 19 PUTs (random 1K); 527 → 70 (random 32K) |
| M1 Model first | Random 32K rewrote 99.9% of leaves | COW page rewrite: L·(1 − e^(−k/L)) predicted 888 of 4,126 leaves for k = 1,000; measured 888 | None in this fix (structural; owned by checkpoint cadence) | Upload 514 MiB → 513 MiB |
| 10 Port the cost model | Every symptom in practices 1, 5 and 7 grew from one porting gap | The tree followed bbolt v1.4.3 rules but not its cost structure: bbolt materializes a page once per transaction (`Bucket.node` caches in `b.nodes`), mutates it in place (`node.put`), flags deletes (`node.del`), and runs `rebalance` then `spill` once at `Tx.Commit` with a one-pass `splitIndex` over actual `node.size()`. The port copied the path per mutation, split eagerly, and sized by format caps | Batch per touched node, one-pass split, actual-length shapes, borrowed reads | Node constructions per 32K hot batch 4,096 → 3,001 (per chunk); bbolt-equivalent is about one per touched node per transaction, so a gap remains |

## Regressions recorded with the fix

| Change | Gain | Regression |
| --- | --- | --- |
| Actual-length operation leaves | operation-random-1k PUTs 3,043 → 26; build 36.0 s → 2.3 s | Upload 32.9 MiB → 119.6 MiB: each random new ID rewrites a larger leaf |
| Lazy page materialization | Scattered 32K lookups 2.77 s → 1.81 s | Hot/ordered 32K lookups 0.04 s → 0.10 s: a column view and one entry decode per lookup |

## Remaining porting gap

At the measured revision, Kivo copied a touched node once per scheduler chunk (32 keys by default),
not once per transaction as bbolt does. A hot batch therefore constructs about
one path per chunk. Reusing uniquely owned local nodes across chunks
(`Arc::get_mut`) was a proposed follow-up at that revision.

## Remaining cost after the fix

SHA-256 accounted for about 48% of random 32K CPU in this run. Its remaining
passes covered read verification, the block digest, the pack digest, and the
upload reread check. The experiment did not compare digest implementations.

## Porting checklist from this case (practice 10)

Apply these four steps before and after porting an external tree or storage
algorithm:

1. Write a per-operation cost table (lookup, put, delete, split, merge, commit)
   with the upstream cost, upstream source location, and KivoDB port cost. Name
   each upstream amortizing mechanism (for example, bbolt `Bucket.node()`
   caching in `b.nodes`, `node.put` in place, `rebalance`/`spill` at `Tx.Commit`,
   and one-pass `splitIndex` over `node.size()`).
2. State how each KivoDB adaptation (immutable published roots, async `NeedPages`
   replay, bounded workspaces, authenticated remote pages, proved IPC bounds)
   changes a row of that table and how the port restores the amortization.
3. Guard the cost invariants with `M9` tests: node constructions per batch
   bounded by touched nodes, one split pass per node, and zero full-page copies
   on read-only paths.
4. Measure both a hot workload (one page, many updates) and a scattered workload
   before declaring the port complete, and record any remaining gap explicitly.

## Design references

- bbolt v1.4.3, commit `68e6b96e6b74ebc396ac1aa7186c92e616960bd1`: `node.go`
  (`put`, `del`, `size`, `split`, `splitTwo`, `splitIndex`, `spill`,
  `rebalance`), `bucket.go` (`node`, `Put`, `DefaultFillPercent = 0.5`),
  `tx.go` (`Commit` calls `rebalance` then `spill`). MIT license.

- Müller, Benson, Leis, "B-Trees Are Back: Engineering Fast and Pageable Node
  Layouts", SIGMOD 2025 (variable-size records, node layouts).
- Alhomssi, Leis, "Contention and Space Management in B-Trees", CIDR 2021
  (space utilization, merging).
- Durner, Leis, Neumann, "Exploiting Cloud Object Storage for High-Performance
  Analytics", PVLDB 16(11) 2023 (request sizes and counts).
- Afroozeh, Boncz, "The FastLanes Compression Layout", PVLDB 16(9) 2023
  (decode from columnar layouts).
- Hao, Chandramouli, "Bf-Tree", PVLDB 17(11) 2024; Zhou et al., "Two is Better
  Than One: The Case for 2-Tree", CIDR 2023 (directions for write amplification).
- PostgreSQL `nbtsplitloc.c` and `BTMaxItemSize`; InnoDB record-size limits and
  change buffer (implementation references).
