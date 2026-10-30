# WAL Development Tasks

The M1-M3 tasks below record the original component scope. The current
[WAL design](wal-log-design.md) supersedes its shared-backend layout and reserved
concurrency settings. Independent history backends now use bounded physical
parallelism and owned maintenance. Reclaim and retirement are implemented.
Historical test counts below do not describe the current suite.


Status: M1, M2, and M3 are complete for the independent synchronous WAL scope.

## 1. Scope and working rules

Implement WAL as an independent, synchronous storage component. Use [the WAL design](wal-log-design.md) for record formats and persistence rules.

The scope decisions in this task plan define an independent synchronous component. The design now uses synchronous WAL methods. WAL has no request queue, worker pool, async runtime, or cancellation protocol. Internal state protection and directory exclusion remain WAL responsibilities.

Implement only these capabilities:

- Explicit store initialization, open, and close.
- Persistent database identity and table/history mapping.
- Data, Schema, and result-only record encoding and decoding.
- Synchronous append with a durable receipt.
- Sequential recovery after a caller-supplied checkpoint baseline.
- Typed errors and limits for records, groups, and recovery decoding.

Do not implement Inventory, S3 checkpoint operations, Engine state publication, or database request scheduling. Do not implement a global memory budget or a hard disk quota. Keep necessary reclamation and retirement interfaces, but return `Unsupported` until their implementation is in scope.

Use raft-engine 0.4.2 and the minimal protobuf entry wrapper. Keep Arrow payloads in Arrow IPC format. Keep `C <= Q <= I` as the business watermark model. The WAL durable position is internal state, not a fourth business watermark.

Put implementation code under `src/engine/wal/`. Keep `src/` free of source files at its root. Keep configuration in `src/common/config/kivo_config.rs`.

Record development progress and test evidence in `tmp/wal/wal-log-progress.md`. Do not use design documents as progress logs. Mark a stage complete only after its acceptance criteria pass.

## 2. Milestone overview

| Milestone | Deliverable | Completion evidence |
| --- | --- | --- |
| M1: Define interfaces | Core types, errors, and synchronous API contracts | Types compile. Contract review covers inputs, outputs, ownership, states, and failures. |
| M2: Implement core flows | Independent WAL component with real storage | Create, append, close, reopen, recover, and append again with a local fixture. |
| M3: Verify basic behavior | Focused tests and final component checks | Basic workflows and representative failures pass. Build, format, and clippy checks pass. |

Complete stages in order: M1 -> M2 -> M3. Dependency integration belongs to the stage that needs it. It is not a separate milestone.

## 3. M1: Define interfaces and core types

### Tasks

- [x] M1.1 Define `LogIdentity`, `RevisionToken`, `DecidedRecord`, `AppendGroup`, and `DurableReceipt`.
- [x] M1.2 Define Data, Schema, mutation, and original operation result types. Preserve Arrow payload ownership and schema identity.
- [x] M1.3 Define the `WalStorage` trait with synchronous `initialize`, `open`, `create_history`, `append_group`, `recover`, `finish_recovery`, and `close` contracts.
- [x] M1.4 Define `RecoveryBaseline`, the `RecoveryReader` trait, and `RecoverySummary`. Specify successful EOF and failed recovery separately.
- [x] M1.5 Define `WalError` and `AppendError` with `thiserror`. Separate definite rejection from an unknown write outcome.
- [x] M1.6 Define ownership, valid state transitions, and behavior after failure or close. State how concurrent calls protect history order and store state.
- [x] M1.7 Define the necessary `reclaim`, `retire_history`, and `purge` contracts. Specify `Unsupported` for this implementation.

### Required contracts

- The caller assigns operation identities and revisions. WAL checks continuity and rejects overwrite or gaps.
- `append_group` blocks until synchronization completes or an error occurs. Success means WAL durability only.
- A failure before backend write can return Rejected. A returned backend write error reports OutcomeUnknown when persistence is uncertain. Backend fsync failure retains the upstream panic and requires service shutdown and recovery.
- Recovery takes checkpoint metadata from the caller. WAL does not load S3 or install Engine state.
- Recovery returns records in revision order. An error must not become successful EOF.
- EOF does not enable append. The caller must complete replay and call `finish_recovery`.
- WAL owns no background request tasks. The caller owns scheduling, backpressure, and request cancellation.
- `close` releases WAL resources and the directory lock. The contract must define its interaction with active synchronous calls and recovery readers.

### Deliverables

Compilable core types, errors, and storage/reader traits, plus complete API contracts. Provide caller flow descriptions for initial creation and restart. Do not add successful placeholder implementations or an extra interface layer only to satisfy compilation.

### Acceptance criteria

- [x] Core types, errors, and the WalStorage/RecoveryReader traits compile with the selected minimal dependencies.
- [x] Every public operation specifies its inputs, outputs, ownership, preconditions, and error behavior.
- [x] The creation and restart flows require no queue, worker pool, async runtime, S3 service, or complete Engine.
- [x] No contract claims that a durable receipt proves ingestion publication or authorizes reclamation.
- [x] Reserved maintenance methods explicitly report unsupported behavior.

M1 validates the contract. It does not claim that persistence or recovery already works. Do not add tests for placeholder methods or simple field access.

### Completion evidence

- [Core types](../src/engine/wal/mod.rs) compile and expose records, results, recovery baselines, receipts, and maintenance values.
- [Errors](../src/engine/wal/error.rs) use thiserror and preserve underlying sources. Append outcome classification requires an explicit choice.
- [The design](wal-log-design.md) defines synchronous method signatures, operation contracts, reader ownership, concurrency, and close transitions.
- [Storage contracts](../src/engine/wal/storage.rs) define WalStorage and RecoveryReader in code. Generic caller flows compile against the real traits without a mock backend. Reserved methods default to Unsupported.
- Two documentation examples compile. The three existing configuration tests pass. No placeholder-method tests were added.
- Build, format, clippy, and API documentation checks pass. Dependency and feature review is recorded in `tmp/wal/wal-log-progress.md`.

M1 established the traits and compilable caller flows. M2 now provides the concrete storage and reader implementations described below.

## 4. M2: Implement core flows

Prerequisite: M1 acceptance criteria pass.

### Tasks and local verification

| Task | Implementation | Verification before the next task |
| --- | --- | --- |
| M2.1: Record codec | Implement the protobuf wrapper, envelope, metadata, CRC32C, and Arrow IPC codec. Enforce length and row-reference rules. | Encode and decode Data, Schema, and result-only fixtures. Preserve values and metadata. |
| M2.2: Storage lifecycle | Integrate raft-engine. Implement initialization, open, database identity, group allocation, history metadata, directory exclusion, and basic close. | Create histories, close the store, and reopen it. Verify stable identities and mappings. |
| M2.3: Durable append | Implement history checks, revision continuity, schema references, size limits, and synchronous LogBatch writes. Write entries and `last_revision` together. | Append a group and verify its records after reopening the backend. Confirm rejection before write for invalid input. |
| M2.4: Recovery | Implement the reader for `(C, L]`, schema tracking, record validation, summary, and recovery states. | Recover from a supplied baseline. Verify skipped records, complete EOF, explicit confirmation, and the next writable revision. |
| M2.5: Component lifecycle | Complete failure states, internal synchronization, resource release, and close behavior. Add the reserved maintenance methods. | Verify closed/failed-state rejection, lock release, and explicit `Unsupported` results. |

Add dependencies when these tasks need them. Lock versions and features in Cargo.lock. Use public raft-engine 0.4.2 APIs. Do not require a new global toolchain or a global protoc installation without an established need.

Do not map queue or scheduler settings into the standalone WAL component. Clearly identify configuration fields reserved for future database integration. Do not claim that unused limits are enforced.

Reuse fixtures and checks as the implementation grows. M3 consolidates these checks; it does not postpone all verification until the end.

### Deliverables

A functional synchronous `WalStore`, record codec, and recovery reader. Include one runnable local workflow that uses actual raft-engine storage. The workflow must not require S3 or an Engine implementation.

### Acceptance criteria

- [x] The complete workflow succeeds: initialize -> create history -> append -> close -> open -> recover -> finish_recovery -> append again.
- [x] Data values, schema information, identities, revisions, and original operation results survive restart.
- [x] Successful append returns only after synchronization. Write failures use the correct error category.
- [x] Recovery delivers only revisions greater than C, in continuous order. It does not run Inventory.
- [x] An unconfirmed recovery does not enable writes to that history, including after EOF. Successful `finish_recovery` establishes the next writable revision.
- [x] Close releases resources and permits a later open of the directory.
- [x] Reserved maintenance methods return `Unsupported` and perform no destructive work.
- [x] The component introduces no request queue, worker pool, or async scheduling layer.

### Completion evidence

- [WalStore and recovery](../src/engine/wal/store.rs) implement real synchronous storage, metadata, recovery gating, and resource release.
- [The codec](../src/engine/wal/codec.rs) validates the envelope, CRC32C, strict JSON, independent IPC, row references, and component limits.
- [Workflow fixtures](../src/engine/wal/tests.rs) preserve sliced Arrow values, dictionaries, NULLs, metadata, revisions, and original results after restart.
- Storage tests cover unknown write completion, logical corruption, competing revisions, and concurrent close. The unknown-completion hook runs after a real synchronized write. It does not simulate physical fsync failure.
- Backend fsync retains the upstream panic policy. Kivo does not catch it or convert it to a returned success or OutcomeUnknown.
- Build, format, tests, clippy, API documentation, and dependency-feature review pass. Detailed evidence and remaining M3 cases are in `tmp/wal/wal-log-progress.md`.

Run the local workflow without S3 or an Engine implementation:

```sh
cargo test --locked wal::tests::local_workflow_restart_recover_and_append -- --exact
```

## 5. M3: Verify basic functionality

Prerequisite: M2 acceptance criteria pass.

### Tasks

- [x] M3.1 Consolidate codec and restart fixtures into a small set of workflow tests.
- [x] M3.2 Add checkpoint-range and continued-write coverage.
- [x] M3.3 Add representative validation, corruption, and backend failure cases.
- [x] M3.4 Verify store identity, directory exclusion, and close behavior.
- [x] M3.5 Run final repository checks and record actual results.

### Minimum test scenarios

| Scenario | Required assertions |
| --- | --- |
| Record persistence | Write Data, Schema, and result-only records. Close and reopen. Compare decoded Arrow values, metadata, revisions, and original results. |
| Checkpoint recovery | Supply C directly. Verify that records at or below C are absent from reader output. Recover through L, confirm replay, and append the next revision. Include an empty tail. EOF alone must not enable append. |
| Invalid input and failure | Reject representative oversized input, invalid revisions, unknown formats, and corrupt records. Report a returned backend write error as unknown when appropriate. Stop writes after backend failure. Preserve the fatal backend fsync panic policy. |
| Lifecycle | Reject an incorrect database/history identity. Check repeated history creation and conflicting content. Reject a second writer for the directory. Verify close and reopen. |

Use a focused tail-recovery case with actual backend framing or a narrow fault-injection hook. Verify that incomplete trailing writes follow backend recovery rules. Verify that Kivo reports logical corruption in a complete returned entry. Arbitrary payload deletion is not a valid simulation of an incomplete physical write.

Keep tests small and deterministic. Reuse one fixture across related assertions where practical. Do not build a general fault-injection framework or add a separate benchmark milestone. Normal reopen tests do not prove power-loss durability or recovery from arbitrary media damage.

### Final acceptance criteria

- [x] All basic scenarios pass against the real storage backend where persistence is relevant.
- [x] Tests check observable results and error categories, not only internal implementation steps.
- [x] Failure is never reported as successful EOF or successful persistence.
- [x] Maintenance interfaces clearly remain unsupported.
- [x] The following checks pass after the final code changes:

```sh
cargo fmt --check
cargo build --locked
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

- [x] `tmp/wal/wal-log-progress.md` records the tested dependency versions, commands, results, and remaining limitations.

### Completion evidence

- Shared fixtures cover persistence, checkpoint ranges, empty tails, explicit recovery confirmation, and continued writes.
- `incomplete_physical_tail_recovers_only_complete_batches` shortens a real final backend batch at three positions. A complete-batch control case preserves both records. Incomplete cases preserve the earlier prefix and discard both the entries and their metadata update. Recovery permits continued writes after confirmation.
- Recovery tests reject invalid baseline schemas, missing schema versions, conflicting schema definitions, and a missing next revision. Failed readers provide no successful EOF or summary. Missing-revision errors include the history and revision.
- Limit tests independently trigger group-byte, mutation, and history limits. Rejected appends preserve the next writable revision across restart.
- Lifecycle tests preserve partial initialization data, release locks after failed open, and recover distinct table/history mappings. Existing tests cover directory exclusion, concurrent close, and retained Arrow values.
- Final checks pass: format, locked build, 27 unit tests, two documentation tests, and clippy with warnings denied. Of the unit tests, 24 exercise WAL and three exercise configuration.

The tail fixture tests backend recovery from a constructed short-write image. It does not interrupt a running process or simulate an actual fsync failure. The missing-revision case removes backend entries after the reader captures its range. This is a logical read fault, not a physical tail test. The upstream fatal fsync policy remains unchanged.

The component is complete for this task when M1, M2, and M3 pass. Completion does not imply database integration, S3 checkpoint support, Inventory, automatic reclamation, or a global resource scheduler.
