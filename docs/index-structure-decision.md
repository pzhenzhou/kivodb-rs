# Index structure decision

Decision: retain the COW B+tree for the next index-refactor stage.
Date: 2026-10-18.

This is a structure decision under an unconfirmed target profile. It is not
production performance acceptance. The measured CPU and metadata costs remain
open production-readiness issues.

## Scope

This decision concerns the immutable COW B+tree used by the index refactor.
The tree stores exact directory entries. It does not execute SQL or establish
Query performance. The production read path and cache are not complete.

The target environment profile is not confirmed. The applicable S5 rule is
therefore exclusion: retain the structure unless correctness failures or
clearly uncontrolled costs exclude it. A retain decision does not mean that
the system meets a production latency or throughput budget.

## Evidence

The experiment uses production Arrow IPC pages, tree construction, bounded
page scheduling, and pack writing. The base reader and upload sink are
controlled fixtures. The Q experiment uses the production Put/Q owner with
a controlled fixed-base adapter. No experiment publishes a new checkpoint.

The 10-million-entry short-key matrix shows strong workload dependence.
Random 32K updates rewrite 4,123 of 4,126 base leaves and upload 514.281 MiB.
Ordered 32K inserts replace one base leaf, split it into eight leaves, and
upload 1.736 MiB. Hot updates keep one leaf but still incur substantial CPU
work. Small output size alone does not imply low CPU cost.

SHA-256 spans account for about 48% of process CPU time in the random 1K
sample and about 23% in the random 32K sample. These are elapsed-span ratios,
not sampling-profiler attribution. Repeated page validation and fixture
verification contribute to the cumulative hashed bytes. The evidence does
not justify replacing the integrity algorithm.

S5 replaces a linear duplicate search in reachable-page collection with a
bounded visited set. The traversal preserves child-before-parent order and
reserves cursor bytes before allocation. This changes construction work, not
the persisted format, publication authority, or visibility rules.

The measurement report is [F3 measurements](../tmp/f3-measurement.md).
It contains the environment, versions, raw-log references, parameter cases,
cache and filter accounting, resource limits, and measurement limitations.

All 16 final experiment groups completed, including nine controlled Q cases
and the optional 100-million-entry single-update case. The latter uses five
page-block reads and uploads 184,378 bytes. It does not validate large-delta
costs at that scale. An initial Q experiment rejected an input that exceeded
its unit-test conversion limit; the final run uses an explicit experiment
limit and preserves the original failure log.

The operation directory also exposes conservative sizing costs: 32K ordered
inserts touch one old leaf but split it into 1,067 leaves. A 10% late-insert
sample touches 2,134 old leaves. Exact historical resolution remains necessary.

The evidence does not exclude the tree structure. Updates preserve bounded
workspaces, immutable old roots, and exact entry semantics in the tested
paths. Output tracks the affected page set. The costly random case touches
nearly all base leaves, while local cases keep their output local. CPU work
and conservative reference bounds require implementation investigation; these
results do not prove that another directory structure would remove the cost.
No target budget or comparative LSM result justifies a structure replacement.

## Consequences

The current CPU samples are not acceptable evidence of production readiness.
High construction time remains an implementation cost to investigate, even
for local updates with little output. The observed locality benefit concerns
changed pages and directory bytes. It is not a latency guarantee.

Page byte limits, ordinary and right-edge fill percentages, and pack byte
limits remain explicit per-history configuration. This experiment does not
select production defaults. An enabled history must not silently change them.

The production format gains no Bloom column or global filter. Experimental
filters prove absence only. Positive results still use exact directory lookup.
Any future persisted filter requires a separate format decision, publication
and recovery rules, byte bounds, and filter-aware split tests.

Ordered upsert semantics, exact historical PK resolution, original operation
results, immutable reader pins, and SHA-256 integrity remain required.
Neither append-only assumptions nor sampling can replace those contracts.

Production acceptance still requires a target workload and resource budget,
real reader/cache integration, and measurements with checkpoint progress and
maintenance debt. S6 owns incremental checkpoint publication and installation.
F3 component measurements cannot substitute for these later checks.
