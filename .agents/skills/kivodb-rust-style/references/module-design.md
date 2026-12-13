# Module and interface design

Project rules refer to the [engineering contracts](../../../engineering-contracts.md).

The other reference files set rules for syntax and signatures. This file sets
rules for the level above them: what a module hides, how wide its interface
is, where a module boundary goes, and how many entities represent one
concept. Use it when you add a module, a trait, a public or `pub(crate)`
function, a configuration key, or a field that holds state, and when you
review a change that does.

## Contents

- Source and precedence
- Terms
- 1 Rules: 1.1 hide each design decision in one module; 1.2 split by
  knowledge; 1.3 every interface item has a caller; 1.4 no pass-through
  methods; 1.5 adjacent layers differ; 1.6 pull configuration into the module;
  1.7 only as general as callers need; 1.8 split files by responsibility;
  1.9 remove an error case by its semantics
- 2 One concept, one entity: 2.1 one fact in one place; 2.2 compute derived
  values; 2.3 one meaning, one representation; 2.4 one invariant, one lock;
  2.5 constants defined once; 2.6 one name per concept; 2.7 several
  representations need a named authority
- 3 Review procedure

## Source and precedence

The rules in §1 adapt ideas from John Ousterhout, *A Philosophy of Software Design*,
2nd edition (Yaknyam Press, 2021, ISBN 978-1-7321022-1-7). The names below
(deep module, information leakage, temporal decomposition, pass-through
method) are the book's concepts. They are not chapter titles, except
"General-Purpose Modules are Deeper" (chapter 6).

`engineering-contracts.md` takes precedence over the book. Where they conflict, follow the
`engineering-contracts.md` error contracts (matchable errors, unknown outcomes), the owner rules
(commit, visibility and publication policy stay with their business owner),
and the simplicity rule in AGENTS.md.

The book's rules are heuristics. A finding under this file names the
knowledge that leaks or the cost that the caller pays; "the module is shallow"
alone is not a finding.

The rules in §2 are KivoDB rules. They do not come from the book.

## Terms

- **Interface**: everything a caller must know to use a module correctly:
  signatures, configuration keys, ordering requirements, error cases, and
  side effects. Documentation that a caller must read is part of it.
- **Design decision**: a choice that could change without changing what the
  module provides, for example a byte layout, an encoding, a sort order, a
  retry policy or a file naming scheme.
- **Deep module**: a module whose interface is small compared with the work
  and the decisions that it hides.
- **Concept**: one thing in the domain or the protocol that has one meaning,
  for example "the queryable watermark of a history", "the pause state of
  compaction", or "the dead-row wait limit".
- **Entity**: a thing in the code that represents a concept: a type, a
  field, a variable, a constant, an atomic, a name, or a configuration key.
- **Authority**: the one entity whose value defines the concept. Every other
  entity for the same concept is derived from it.

## 1 Rules

### 1.1 Hide each design decision in one module

Review question: which modules must change if this decision changes?

The answer must be one module. When two modules both depend on a byte layout,
an encoding or an ordering rule, the decision has leaked: a change in one
module breaks the other, and no compiler error shows it. Move the decision into
one module and give the other an operation or a type instead of the knowledge.

Examples in the code: `object_store::VerifiedBytes` keeps "these bytes were
checked" inside one type; only the verifying constructor can make it.
`object_store` holds no publication policy (its module comment says so); the
Catalog and the checkpoint owner hold it.

The engineering contracts assign specific decisions.
Configuration lives in `common::config`, Vortex encoding and row-domain logic
live under engine storage, and object I/O adapters do not own publication
protocols. This rule extends it to every design decision.

### 1.2 Split modules by knowledge, not by execution order

Review question: do two modules share the same knowledge because they are
consecutive steps?

Temporal decomposition splits code into "read", "transform", "write" because
the steps run in that order. When the steps share a format or a rule, each
module must know it, and the decision leaks (1.1). Put the steps that share
knowledge in one module. Split where the knowledge changes, not where the time
changes.

Consequence when violated: a change in one decision touches several modules,
and the design reads as pieces put together, each with part of one rule.

### 1.3 Every interface item has a current caller that needs it

Review question: which existing caller needs this method, parameter, flag or
configuration key, and what does it do without it?

Each item enlarges what every caller must learn. Add an item only for a caller
that exists in the change. Remove an item when its last caller goes. Prefer an
operation that does the whole job ("apply this batch") over several steps the
caller must order correctly ("open", "add" for each item, "seal").

AGENTS.md requires concrete needs. The engineering contracts also restrict premature SDK commitments.

### 1.4 No pass-through methods or pass-through variables

Review question: does this method add an abstraction, or does it only forward
its arguments to another method with the same meaning?

A pass-through method makes the interface wider and hides nothing. A
pass-through variable is a parameter that passes through several layers that do
not use it, only to reach a lower layer. Remove the forwarding method, or give
it a real job. Give a pass-through variable to the lower layer directly: put it
in the object that the lower layer already owns, or in a context struct that
the layers already share.

A forwarding method is acceptable when it exists to make a boundary, for
example a trait that the consumer defines, and an adapter that implements it.

The engineering contracts prohibit forwarding traits.

### 1.5 Adjacent layers have different abstractions

Review question: is this layer's interface almost the same as the layer below
it?

If the method names, parameters and errors of two adjacent layers match one to
one, one of the layers adds nothing. Merge them, or give the upper layer a
higher-level operation. A layer that translates (for example a backend error
into `ObjectError`) is not a duplicate; the translation is its job.

### 1.6 Pull configuration and complexity into the module

Review question: can the module choose this value itself from what it already
knows?

A configuration key moves a decision to every operator. Make a value
configurable only when operators have a measured reason to choose it
differently. When the module can derive a value (for example a bound from a
budget), derive it.

Limit: do not pull a decision down past its owner. Commit, visibility,
publication and retry policy stay with their business owners; a codec or an
object-store adapter does not decide them (`engineering-contracts.md` "Keep commit, visibility,
operation resolution, and maintenance policies with their business owners").

### 1.7 Make an interface only as general as its callers need

Review question: does the interface describe what the module does, or what the
first caller wanted?

Name and shape the operation after the module's own job, so that the second
caller does not need a special case. Do not add generality that no caller uses.
The book's chapter "General-Purpose Modules are Deeper" argues for a somewhat
general interface; in KivoDB the limit is the current callers. For
`pub(crate)` code, simple and direct code comes before speculative reuse (the
class table in `SKILL.md`).

### 1.8 Split files by responsibility, not functions into fragments

Review question: does a reader need to read the new small function together
with its caller to understand either?

The 1,000-line file limit (style-rules §1) is a limit on files. Meet it by
moving a responsibility into its own module. Do not meet it by splitting one
function into several shallow functions that only make sense together. A long
function with one clear job is acceptable.

### 1.9 Remove an error case by its semantics, never by hiding it

Review question: does this error case exist because of the operation's
definition, or because the definition is narrower than callers need?

Define an operation so that a case is not an error when every caller would
treat it as success. Example: `MaintenanceObjects::delete` in
`src/object_store/s3.rs` returns `Ok(())` when the object is already absent,
because the operation means "after the call, this object version does not
exist". The same method still returns `Conflict` for a different object
identity and `OutcomeUnknown` when the deadline ends after the request went
out.

This is the only form of the book's "define errors out of existence" that
KivoDB uses. Never hide a failure to make an interface simpler: an I/O or
decoding error does not become an empty result, a default value or a
successful end of stream, and an uncertain outcome does not become success or
failure (`engineering-contracts.md` correctness contracts; style-rules §5).

## 2 One concept, one entity

A concept has exactly one authoritative entity. Two entities for one concept
can disagree, and when they do, no code says which one is right. The risk is
highest for state: state changes over time, so two copies drift apart after
some interleaving, retry or failure path that the tests did not cover.

The rule also works in the other direction: two different concepts never share
one entity. A memory row identity and a persisted row identity are different
concepts and need different types, even if both are integers (`engineering-contracts.md`;
style-rules §6 newtypes).

The problem has several forms. Each form has its own correction.

### 2.1 One fact is stored in one place

Review question: who else stores this fact, and who updates that copy?

When two components keep their own copy of the same state (a phase, a
watermark, a "running" flag), each update must reach both, in the same order,
on every path including errors. Give the state one owner. Other components
hold a reference to the owner, ask it, or receive its changes through a
`watch` channel or an event. They do not keep a private mirror that they
update themselves.

Relation to other rules: concurrency P11 (one owner for a complex state
machine) and `engineering-contracts.md` "Give logical retries one owner".

### 2.2 Compute derived values; cache them only inside the owner type

Review question: can this field be computed from other fields?

A count, a sum, a maximum, an "is empty" flag or an index that is stored next
to its source is a second entity for the same fact. Compute it when it is
read. If a measurement shows that the computation costs too much, keep the
source and the cached value in one type whose methods are the only mutators,
and check the relation in a test or a `debug_assert!`.

```rust
// Bad: `bytes` is the sum of `records[..].bytes`, and every site that changes
// `records` must also remember to change `bytes`.
struct State {
    records: Vec<Record>,
    bytes: u64,
}

// Good: only `push`, `retain` and `bytes` can see the fields, so the sum
// cannot drift.
struct Records {
    entries: Vec<Record>,
    bytes: u64,
}
impl Records {
    fn push(&mut self, record: Record) {
        self.bytes += record.bytes;
        self.entries.push(record);
    }
    fn retain(&mut self, keep: impl FnMut(&Record) -> bool) {
        self.entries.retain(keep);
        self.bytes = self.entries.iter().map(|record| record.bytes).sum();
    }
    fn bytes(&self) -> u64 {
        self.bytes
    }
}
```

### 2.3 One meaning, one representation

Review question: for each meaning that this state or result can have, how many
representations does the type allow?

The answer must be exactly one, in both directions: each valid meaning has one
representation, and each representation has one meaning. This rule has no
exceptions. Data redundancy (a digest next to bytes, an index next to data
files) can be a deliberate design; two representations of one meaning in one
state or result never are. Every reader must check both, every writer must
update both, and the first path that updates only one makes them disagree.

The rule has three parts.

**2.3.1 No meaningless combinations.** When one state is spread across several
fields (`Option` next to `Option`, `bool` next to `Option`, `Option<bool>`),
the type allows combinations that the protocol forbids, and every reader must
know which combinations to ignore. Use one enum. Each variant carries exactly
the data that is valid in that state.

```rust
// Bad: `paused_at` without `pause`, or `catalog` together with
// `catalog_failure`, compile and mean nothing.
struct State {
    pause: Option<PauseReason>,
    paused_at: Option<Instant>,
    catalog: Option<Arc<Catalog>>,
    catalog_failure: Option<EngineError>,
}

// Good: each variant holds only what that state needs.
enum Pause {
    Running,
    Paused { reason: PauseReason, since: Instant },
}
enum CatalogState {
    Unloaded,
    Loaded(Arc<Catalog>),
    Failed(EngineError),
}
```

A `bool` field is acceptable for a fact that is independent of every other
field. An `Option<bool>` is almost always a three-state enum with names
(style-rules §4).

**2.3.2 No synonymous representations.** Two fields, two variants or two
values must not mean the same thing.

| Form | Example | Correction |
|---|---|---|
| Two flags with one meaning | The `failed` fields of `Gate` and of `Resources` in `src/engine/wal/history.rs` both mean "this WAL failed"; readers check both and `Operation::drop` copies one into the other | Keep one authoritative field. If the state must travel with an owned resource, move it with the resource; do not copy it. |
| A flag that repeats an enum variant | `state == Closed` and `closed: bool` | Remove the flag and use the enum. |
| Two variants with one meaning | `Done` and `Completed` | Merge them into one variant. |
| Two values that mean "nothing" | `None` and `Some(Vec::new())` | Use one of them, or give them different documented meanings. |
| Two error variants for one cause | `Timeout` and `DeadlineExceeded` for the same deadline | Merge them. Keep separate variants only for causes that `engineering-contracts.md` requires callers to distinguish. |

Signals in code: a condition written as `a || b` where `a` and `b` mean the
same, a write such as `a |= b` that keeps two fields in step, or a comment
that says "also set X".

**2.3.3 One outcome, one channel.** Each outcome of an operation goes through
exactly one channel: the `Ok` value, the `Err` value, or a panic for an
internal bug (style-rules §5). Do not report one outcome both ways.

```rust
// Bad: a rejection can arrive as `Err(EngineError::Rejected)` or as
// `Ok(Outcome::Rejected)`, and absence as `Ok(None)` or `Err(NotFound)`.
fn submit(batch: Batch) -> Result<Outcome, EngineError>;
fn find(key: &Key) -> Result<Option<Row>, EngineError>; // can also return NotFound

// Good: `Outcome` has no rejection variant, and `find` never returns NotFound.
enum Outcome {
    Applied { revision: Revision },
}
fn submit(batch: Batch) -> Result<Outcome, EngineError>; // rejection is only Err
fn find(key: &Key) -> Result<Option<Row>, EngineError>; // absence is only Ok(None)
```

Choose the channel by the outcome category: a normal result is in `Ok`,
including absence that is a normal answer (style-rules §5 `Option`); a failure
that `engineering-contracts.md` defines (invalid input, resource exhaustion, conflict,
corruption, unknown outcome and the others) is in `Err`, including absence of
something that the operation requires. Document the choice on the function
when a caller could expect the other channel.

### 2.4 One invariant is protected by one lock or one atomic

Review question: do these fields have to change together?

Fields that must change together share one lock, and the value behind it is
one named struct (concurrency §2 and P4). Never build one invariant from
several atomics, or from two locks that a reader takes one after the other
(concurrency §1). A reader that sees a new value of one entity and an old value
of the other sees a state that never existed.

### 2.5 Constants and rules are defined once, also for tests

Review question: is this value or rule written down somewhere else?

A limit, a threshold, a default or a format constant has one definition.
Other code, including tests and test models, imports it. A comment such as
"mirrors `X`" next to a copied value is a sign of a second entity: the copy
stays unchanged when `X` changes, and the test still passes.

A test model or oracle may implement an algorithm a second time on purpose, so
that it can check the production code. It still takes constants and
configuration from the production definitions, and a test compares the two
implementations step by step (`kivodb-performance-design`, method M7).

### 2.6 One name per concept, one concept per name

Review question: does this name already mean something else, or does this
concept already have a name?

Use one identifier for one concept across types, fields, configuration keys,
metric names, log fields and documentation. Do not name the same watermark
`queryable`, `indexed` and `visible` in three modules. Do not reuse one name
for two concepts, for example `generation` for both an index generation and a
file ordinal. AGENTS.md requires the same for prose ("Use one term for one
concept").

### 2.7 Several representations are allowed only with a named authority

This section applies to data and state copies (2.1, 2.2). It never permits
two representations of one meaning inside one state or result (2.3).

Some concepts need more than one representation. These cases are allowed when
the code documents which entity is the authority, how the other one is
derived, and when it can be stale:

| Case | Authority | The other representation |
|---|---|---|
| Snapshot | The owner's current state | An immutable copy labeled with its version or watermark, for example a `ReadView` pinned at `Q` or a published `Arc` root. It is never updated; a new snapshot replaces it. |
| Durable and installed state | The record that the protocol names, for example the remote manifest behind CURRENT for `C` | The in-memory installed state. Recovery rebuilds it from the authority. |
| Cache | Its named source | A copy with a version or invalidation check. Losing the cache costs time, never correctness. |
| Boundary representation | The domain type | A wire, serde, Arrow schema or IPC form. Conversion happens in one place in each direction (§1.1). |

Without the three facts (authority, derivation, staleness), a second
representation is a violation of §2, not one of these cases.

## 3 Review procedure

For a change that adds or changes a module boundary:

1. Run the repository `deslop-please` gate (see
   [tooling.md](tooling.md)) to detect new cycles, tangles, field leaks,
   shallow modules, wide directories, or long files. Evaluate every diagnostic
   against `engineering-contracts.md` and the semantic rules below before
   fixing from first principles or proposing a reviewed allowlist entry.
2. List the design decisions the change touches. For each, name the one module
   that owns it (1.1). Two names mean a leak.
3. List the new interface items. For each, name the caller that needs it
   (1.3). No caller means remove it.
4. Read each new method. Mark the ones that only forward (1.4) or that repeat
   the layer below (1.5).
5. List the new configuration keys. For each, give the reason that an operator
   must choose it (1.6).
6. List the new or changed state fields. For each, name its concept and that
   concept's authority (§2). Mark a field that a second component also stores
   (2.1), that other fields can compute (2.2), that forms invalid combinations
   with other fields (2.3.1), or that means the same as another field, variant
   or value (2.3.2).
7. For each new or changed function result, list its outcomes and the one
   channel of each (2.3.3).
8. Search for a second definition of each new constant and name (2.5, 2.6).
9. Report each finding with the file and line, the rule, the knowledge that
   leaks or the cost the caller pays, and the corrected form, as `SKILL.md`
   "When you review code" requires. For structural fixes flagged by
   `deslop-please`, include a before/after diagram.
