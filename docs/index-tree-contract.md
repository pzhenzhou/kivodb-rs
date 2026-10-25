# Directory tree ownership and algorithm reference

This is the design boundary for the [six adaptations](../index-read-write-design.md#d0521-bbolt-树算法的六处适配).
It does not implement a tree or authorize publication. The
[persistence format](index-persistence-format.md) owns IPC schemas and identities.

## Reference and maintenance

The primary algorithm reference is bbolt v1.4.3, commit
`68e6b96e6b74ebc396ac1aa7186c92e616960bd1`.
The local Go module download record `go.etcd.io/bbolt/@v/v1.4.3.info` records
that tag and commit. Reference sources are
[node.go](https://github.com/etcd-io/bbolt/blob/68e6b96e6b74ebc396ac1aa7186c92e616960bd1/node.go),
[cursor.go](https://github.com/etcd-io/bbolt/blob/68e6b96e6b74ebc396ac1aa7186c92e616960bd1/cursor.go),
[node_test.go](https://github.com/etcd-io/bbolt/blob/68e6b96e6b74ebc396ac1aa7186c92e616960bd1/node_test.go), and
[bucket_test.go](https://github.com/etcd-io/bbolt/blob/68e6b96e6b74ebc396ac1aa7186c92e616960bd1/bucket_test.go).
The upstream [MIT license](https://github.com/etcd-io/bbolt/blob/68e6b96e6b74ebc396ac1aa7186c92e616960bd1/LICENSE)
credits Copyright (c) 2013 Ben Johnson. These sources were inspected from the
local module cache. No upstream source is copied by this design.
Kivo must implement its own tree. Use bbolt to study algorithms and edge cases;
do not copy source verbatim or translate its object model. Rebuild the logical
tests at Kivo boundaries. No source adaptation is planned. A later proposal to
copy source would need a separate decision and attribution review.

Maintenance belongs to the Kivo Engine directory-module maintainer, not bbolt.
The implementation author of IR-P2-05/06/07 must own the adaptation record and
its regression tests. No individual maintainer is assigned by this document.
Before changing the reference revision, compare search, split, rebalance, and
spill fixes against the table below. Re-run affected Kivo tests. Upstream fixes
do not automatically apply to Kivo publication or resource semantics.

redb is an optional Rust style reference only. No redb source or algorithm is
adopted here; there is no redb version dependency or frozen reference claim.
Do not mix redb separator conventions into the bbolt algorithm family.

## Responsibilities and ownership

```mermaid
flowchart LR
    O[Q or checkpoint owner] --> P[Pinned input root and ordered mutations]
    P --> A[Async page prefetch]
    A --> V[Verified pages with leases]
    V --> S[Bounded synchronous private build]
    S --> N[NeedPages without partial mutation]
    N --> A
    S --> D[Candidate root and dependency sequence]
    D --> C[IPC codec and child pack writer]
    C --> R[Confirmed remote identities]
    R --> O
    S --> G[Replaced page candidates]
    G --> M[Protected graph GC owner]
```

The following signatures describe contracts, not compiled interfaces:

```text
prefetch(root_pin, comparator, ordered_key_window, read_budget)
    -> VerifiedPageSet with object pins and decoded leases
build(private_candidate, ordered_mutations, verified_pages, workspace)
    -> Applied(candidate, dependency_cursor, replaced_cursor)
     | NeedPages(bounded_page_requests)
     | Error
encode(logical_page_with_remote_children, history_limits)
    -> FrozenPage(bytes, digest, schema_identity, summary, lease)
write_pack(compatible_frozen_pages, upload_owner)
    -> ConfirmedPackIdentity and bounded PageRefs
```

Only the async scheduler requests I/O. It deduplicates paths by level and loads
siblings needed for deletion and rebalance. It reserves CPU and workspace
before dispatch. A synchronous build never awaits, calls block_on, or fetches
remote data. NeedPages rolls back the current sub-batch; replay cannot apply a
mutation twice. Earlier private sub-batches remain private. Leases stay alive
until actual completion, including canceled observers.

A build applies each sub-batch as one key-ordered batch. An internal node
partitions the batch by child interval and descends once into each touched
child. The build copies and rebuilds each touched node once per sub-batch, not
once per mutation. A leaf applies its part of the batch in one merge. Equal keys
apply in input order, so the last mutation of a key decides its final state.
Sizing uses incremental page shapes; it does not copy or revalidate existing
entries. The build validates each new value once, before it changes a node. A
byte split evaluates every boundary with prefix shapes in one pass (compare
PostgreSQL `_bt_findsplitloc`).

A verified page keeps its authenticated Arrow columns. Construction checks
the digest, the IPC layout, the row count and strict key order. Read-only
routing and lookup read single rows from the columns and validate the entry
that they return. The builder materializes a page that it rewrites, once, with
full page validation.

The scheduler halves a sub-batch that exceeds its workspace. It keeps the
verified pages that the smaller sub-batch still uses. After a successful
sub-batch, the next length doubles, up to the configured maximum.

The tree receives one pinned history/comparator. Private nodes have no pointers
into mutable published state. A stable LocalRef identifies each reachable new
page. The candidate returns a bounded dependency cursor in child-before-parent
order. It excludes superseded private pages. Replaced PageRefs are deduplicated
GC candidates only. The tree cannot advance I/Q/C, CAS CURRENT, install roots,
reclaim WAL, delete packs, or release another owner's pins.

The pack writer groups only the same directory, schema, role, level, and
comparator. It orders new pages by level, children first, so each level fills
packs up to the pack budget. It confirms child remote versions before freezing parent bytes.
An unchanged child keeps its original PageRef. A failure leaves authority intact.
A pack remains protected while any protected root references any page in it.

## Separator convention

bbolt stores one minimum key per child. Kivo stores complete lower bounds,
with the first bound inherited from its parent interval. At the root it is
null (negative infinity). Later lower bounds are child minima. The next lower
bound is the previous child's exclusive upper bound. The final upper bound is
inherited, or positive infinity at the root. For separators null, B, D, F,
the four root intervals are `[-inf,B)`, `[B,D)`, `[D,F)`, `[F,+inf)`.
Equality with B selects the second child. No shortened key prefixes are used.
Changing the first live key need not shrink the inherited search interval.
File cluster envelopes may overlap even though directory intervals do not.

## Six adaptation responsibilities

| Adaptation | Upstream basis | Kivo difference and owner |
| --- | --- | --- |
| Page loading | `childAt`, sibling access and cursor descent materialize local pages. | IR-P2-05 owns async path/sibling prefetch and bounded retry of a sub-batch. IR-P2-06 consumes verified pages only. |
| Byte splits | `size`, `splitTwo`, `splitIndex` use native page sizes; few keys can bypass splitting. | IR-P2-01 owns IPC upper bounds; IR-P0-03 owns input representability. IR-P2-06 splits within hard caps, including maximal references and four-child pages. Never copy overflow-page or small-node bypass behavior. |
| Merge then split | `rebalance` merges siblings; `spill` splits later. | IR-P2-06 charges temporary merged nodes, then enforces legal final pages and minimum children. A failed reservation preserves the input root. |
| Fill targets | Bucket FillPercent guides split positions. | `common::config` owns ordinary/right-edge targets. IR-P2-06 proves right-edge append under the comparator. F3 chooses production values. |
| Candidate outputs | `spill` writes children first and updates parents; `free` returns native pages. | IR-P2-06 returns LocalRefs and replaced candidates; IR-P2-07 freezes packs; publication and GC remain outside the tree. |
| Reference tests | Node and randomized bucket tests. | IR-P2-06 rebuilds logical tests against an independent BTreeMap; IR-P2-07 verifies remote freeze ordering. P6 combines failures and old pins. |

Fill targets use integer basis points in `1..=10000`. Both ordinary and
right-edge targets must be explicit for a production history; right-edge must
be at least ordinary. A correctness fixture may use 5000 and 9500. Those are
not production defaults or measured optima. Target bytes use checked integer
arithmetic and round down. Hard encoded/decoded caps and minimum two children
always override the fill target. F3 records both targets and page/pack limits
in the history. Reopen cannot silently substitute process defaults.

## Upstream scenarios to rebuild

| Upstream scenario | Kivo acceptance owner and additions |
| --- | --- |
| `TestNode_put` | IR-P2-06: sorted insertion and replacement, independent BTreeMap oracle. |
| `TestNode_read_LeafPage`, `TestNode_write_LeafPage` | IR-P2-01: IPC roundtrip and authenticated schema/page rejection, not native bytes. |
| `TestNode_split`, `TestNode_split_SinglePage` | IR-P2-06: legal byte split, parent chain split, root growth, exact encoded bound. |
| `TestNode_split_MinKeys` | IR-P0-03/IR-P2-06: reject unrepresentable keys; never preserve an oversized page because it has few entries. |
| `TestBucket_Put_Repeat`, `TestBucket_Put_Multiple` | IR-P2-06: random insert/overwrite windows, retained roots and ordered iteration. |
| `TestBucket_Delete_Quick`, `TestBucket_Delete_Large`, `TestBucket_Delete_NonExisting` | IR-P2-06: deletion, sibling merge/re-split, root collapse and absence. Deleting a PK removes its entry; persisted PK leaves hold no tombstones. |

Every new root and failed build must leave old roots readable, including a cold
fixture reopen. Every frozen page must satisfy actual bytes <= proved upper
bound <= history cap. Every parent freezes after all child identities. Missing
pages are errors, never absence. These future scenarios are not reported as
already ported or passing. They do not replace Unknown, cancellation, recovery,
or publication fault tests.
