# KivoDB Rust WAL Design

Status: Each table/history owns one raft-engine instance and its segment files.
WalExecutor runs bounded physical writes in parallel across histories. Reclaim,
purge, and retirement follow the [maintenance contract](recovery-maintenance.md).
The [write path](write-path-design.md) preserves commit order within each history.
New appends use envelope v2. Recovery accepts v1 and v2 records in the new local
layout. Old shared-backend directories are unsupported; no migration is provided.
Put success still requires ingestion publication at I after WAL durability.

The types, errors, WalStorage trait, RecoveryReader trait, WalStore, and WalRecoveryReader are available in `kivodb::wal`. Do not update design documents merely because a build or test succeeds.

This design follows [the development tasks](wal-dev-tasks.md) and treats WAL as an independent synchronous component. It replaces the broader plan requirements for Inventory and an additional recovery protection protocol in this phase.

## 1. Purpose and scope

The write-ahead log (WAL) stores decided operations within a table, their original results, and complete Arrow data. It supports local durability and recovery after a restart.

Use `raft-engine = "=0.4.2"`. This component does not use Raft consensus, network replication, or cluster management. Its storage format does not support Go WAL files.

| Basic component to implement | Operation reserved for later integration |
| --- | --- |
| Explicit initialization, open, exclusive access, and close | Catalog initialization and Create/Drop publication |
| Persistent history directories and retirement markers | Catalog DDL publication |
| Data/Schema record codecs and Arrow IPC storage | Complete business schema management, Dynamic conversion, and KeyCodec |
| Size-limited append groups, synchronous persistence, and typed errors | Request scheduling, backpressure, Put, operation lookup, and I/Q publication |
| Sequential recovery reads from a checkpoint baseline | S3 checkpoint loading and reconstruction of Engine state and indexes |
| Basic limits for write buffers and recovery reads | Complete process memory accounting, hard disk quotas, and maintenance scheduling |
| Logical compaction, physical purge, and retirement | Engine retention and checkpoint authorization |

Do not implement Inventory in this phase. Recovery does not require an Inventory scan. Do not add a separate confirmation file, a second WAL, a Header/Seal/STATE protocol, or another full scan. Methods without an implementation must return `Unsupported`. They must not return success without performing the operation.

The original component release did not reclaim entries. The current WalStore implements caller-authorized logical reclaim and per-history physical purge. Engine installation and consumer retention authorize reclaim. WalExecutor enforces buffer reservations. Disk quota settings remain reserved.

## 2. Authority and invariants

### 2.1 Component responsibilities

- The Engine commit owner assigns operation identity, digest, revision, schema version, mutations, and the original result. WAL does not evaluate conditions, call Put, or assign business revisions.
- WalStorage owns encoding, backend groups and indexes, synchronous writes, recovery reads, resources, and lifecycle. It does not access S3 directly.
- The checkpoint owner loads, validates, publishes, and installs remote checkpoints. It supplies WAL inputs through `RecoveryBaseline` or `ReclaimBoundary`.
- raft-engine owns physical log files, frames, its memory index, and backend recovery. Kivo does not infer business revisions from file names.

### 2.2 Watermarks

A business watermark identifies the end of a complete prefix in one history. Engine exposes three business watermarks.

| Name | Meaning |
| --- | --- |
| `C` | Checkpoint revision with confirmed remote publication and installation in the current Engine |
| `Q` | End of the continuous prefix with complete Engine index publication |
| `I` | End of the continuous prefix with durable WAL and published Engine ingestion state |

During normal operation, `C <= Q <= I`. A successful `append_group` proves WAL durability only. Engine must publish ingestion state before it advances I and reports Put success.

WalStorage tracks a durable position internally. This position can advance before Engine publishes ingestion state. It is not a fourth business watermark. DurableReceipt reports completion of the submitted WAL group. It does not report ingestion publication or authorize checkpoint reclamation.

The Go implementation separates `AppendGroup` from `SyncThrough`. The Rust `append_group` includes the synchronization wait. Both implementations require WAL durability before ingestion publication.

Compare revisions only within the same `(table_id, history_epoch)`. Revision 0 is the empty watermark. Log entries start at revision 1. Never reuse a history identity. Schema and Data records share one continuous revision sequence in each history.

Recovery reads `(C, L]`. L is the last revision that the backend can read for the history after open. It is a recovery boundary, not a business watermark. It does not prove that no later suffix existed before the failure. The first release relies on normal backend crash recovery. It does not guarantee detection of arbitrary file deletion, replacement with an old snapshot, or permanent local-volume loss.

## 3. Modules and core abstractions

Put the implementation in `src/engine/wal/`. Declare the module in `src/engine/lib.rs`. Do not add source files directly under `src/`. Keep configuration in `src/common/config/kivo_config.rs`.

Expose one `WalStorage` trait. The raft-engine implementation implements this trait directly. Do not add a forwarding facade or a `WalLog` with a second write interface. Organize the internal codec, raft-engine adapter, and errors as needed. Do not create one file per structure or a framework for multiple providers.

The traits define the implementation boundary. WalStore implements WalStorage directly. WalRecoveryReader implements RecoveryReader. Core persistence methods have no default implementation. Transport types carry business schema definitions until the complete schema module exists.

```rust
pub struct LogIdentity {
    pub table_id: String,
    pub history_epoch: String,
}

pub struct RevisionToken {
    pub identity: LogIdentity,
    pub revision: u64,
}

pub struct AppendGroup {
    pub identity: LogIdentity,
    pub records: Vec<DecidedRecord>,
}

pub struct DecidedRecord {
    pub revision: u64,
    pub schema_version: u64,
    pub body: RecordBody,
}

pub enum RecordBody {
    Data {
        operation_id: String,
        request_digest: [u8; 32],
        result: OperationResult,
        mutations: Vec<Mutation>,
        payload: Option<arrow_array::RecordBatch>,
    },
    Schema { definition: SchemaDefinition },
}

pub struct OperationResult {
    pub status: OperationStatus, // Succeeded | ConditionNotMet
    pub revision: u64,
    pub observed_checkpoint: u64,
    pub affected_rows: u64,
}

pub struct Mutation {
    pub primary_key: Vec<u8>, // Encoded full key. UTF-8 is not required.
    pub kind: MutationKind,  // Put | Delete
    pub payload_row: Option<u64>,
}

pub struct SchemaDefinition {
    pub format_version: u32,
    pub definition: serde_json::Value,
}

pub struct DurableReceipt {
    pub identity: LogIdentity,
    pub first_revision: u64,
    pub last_revision: u64,
    pub record_count: usize,
    pub encoded_bytes: u64,
}
```

`SchemaDefinition` carries the complete business schema supplied by the caller. WAL checks its object shape, version, and size. It preserves the definition during encoding and decoding. WAL does not implement all TableSchema rules.

The future business schema module validates field identities, keys, and version changes. A stored schema definition must not contain only a reference to a mutable catalog.

`RecordBatch` keeps the complete columnar representation. WAL does not convert rows to JSON. The synchronous append call owns its input metadata and Arrow references until return. WAL does not keep a background task that borrows caller data.

`encoded_bytes` is the sum of the logical envelope sizes in the group. It excludes backend framing, rewrite costs, and preallocated space. It is not the physical disk growth.

`append_group` takes ownership of its input for the synchronous call. The receipt does not contain the original payload. Engine retains its own immutable batch references and operation metadata for ingestion publication. Cloning Arrow references does not require a copy of the complete batch. WAL completion must not release resources that Engine still owns.

### 3.1 WalStorage interface

```rust
pub trait WalStorage: Send + Sync {
    type Reader: RecoveryReader;

    fn initialize(config: WalConfig, database_id: String) -> Result<Self, WalError>
    where
        Self: Sized;

    fn open(config: WalConfig, expected_database_id: String) -> Result<Self, WalError>
    where
        Self: Sized;

    fn create_history(
        &self, identity: LogIdentity, initial_schema: SchemaDefinition,
    ) -> Result<(), WalError>;

    fn append_group(&self, group: AppendGroup) -> Result<DurableReceipt, AppendError>;
    fn recover(&self, baseline: RecoveryBaseline) -> Result<Self::Reader, WalError>;
    fn finish_recovery(&self, reader: Self::Reader) -> Result<RecoverySummary, WalError>;
    fn close(&self) -> Result<(), WalError>;

    fn reclaim(&self, boundary: ReclaimBoundary) -> Result<ReclaimReport, WalError>;
    fn retire_history(&self, identity: LogIdentity) -> Result<(), WalError>;
    fn purge(&self, identity: &LogIdentity) -> Result<PurgeReport, WalError>;
}
```

The last three methods have defaults in the source trait. Each default returns `WalError::Unsupported` without changing storage. Constructors require `Self: Sized`; consumers can use the other methods through a generic storage type. The associated Reader type avoids a second storage abstraction or a required boxed reader.

- `initialize` accepts only an absent or empty directory. It must not overwrite a nonempty directory left by a failed initialization. It creates the database identity and persists it with synchronization.
- `open` accepts only an initialized directory. It fails for an absent directory, an empty directory, or an identity mismatch. It does not initialize storage implicitly. It obtains exclusive directory protection before access. This protection is a local lock, not a distributed lease.
- `create_history` creates a new identity with schema version 1 and revision 0. A retry with the same identity and initial schema succeeds. Different content returns Conflict. It must not overwrite existing logs or reuse a group.
- After open, each existing history starts in `NeedsRecovery`. EOF completes WAL reading only. The caller must apply all delivered records, finish replay, and call `finish_recovery(reader)` before append becomes available. A new history starts in Ready. Engine owns state publication and service admission.
- A history permits at most one recovery reader. Recovery and writes do not run concurrently for that history. Dropping an unconfirmed reader returns its active session to NeedsRecovery, including after EOF. The caller can restart recovery from the same baseline. A failed reader leaves its history in RecoveryFailed.

### 3.2 Operation contracts

WalStorage methods block the calling thread. WalExecutor supplies the bounded
runtime queue. Each backend has an isolated read/purge lane; no method creates a
Tokio runtime.

| Operation | Inputs and ownership | Success and preconditions | Failure behavior |
| --- | --- | --- | --- |
| initialize | Owns WalConfig and a nonempty database ID. | Creates synchronized store metadata in an absent or empty directory. Returns an open store with the directory lock. | InvalidInput for invalid configuration or ID; AlreadyInitialized for existing content; Locked for another owner; Io/Backend for storage failure. Never overwrite a partial initialization. |
| open | Owns WalConfig and the expected database ID. | Opens an initialized store under exclusive directory protection. Existing histories require recovery. | NotInitialized for absent or empty storage; DatabaseIdentityMismatch for another database; UnsupportedVersion or Corruption for invalid metadata; Locked, Io, or Backend as applicable. |
| create_history | Owns an identity and complete initial schema. | Requires an open store. Persists a new group with revision 0 and schema version 1. Same identity and schema are idempotent. | InvalidInput for invalid values; Conflict for different existing content; ResourceExhausted for enforced limits; Failed/Closed for store state. Storage errors can leave the creation outcome uncertain. Close and reopen before resolving such errors. |
| append_group | Owns a nonempty group and its Arrow references for the call. | Requires a Ready history and consecutive revisions. Returns a receipt only after synchronization. | Rejected before write; OutcomeUnknown after a returned backend write error. A backend fsync failure panics and requires service shutdown. Preserve the source. An uncertain backend mutation fails the store. |
| recover | Owns the caller-validated baseline and schema snapshots. | Requires an existing history in NeedsRecovery. Captures a fixed end and returns one reader. | HistoryNotFound, IdentityMismatch, InvalidInput, RevisionMismatch, or Corruption for an invalid baseline. Conflict for an active reader or a history already Ready. RecoveryFailed for an already failed history. Failed/Closed for store state. |
| finish_recovery | Consumes the reader on success or failure. | Requires the same store instance, its active recovery session, and successful EOF. The caller confirms completed replay. Installs schema references, enters Ready, and returns read statistics without a persistent write. | Conflict for a foreign instance, inactive session, or missing EOF; RecoveryFailed for a failed reader; Failed/Closed for store state. Dropping a rejected reader abandons only its own active session. |
| close | Borrows the store and controls shared lifecycle state. | Rejects new calls, waits for active synchronous calls, releases the backend and directory lock. | Report directory-lock release errors. Backend Drop logs truncation errors and panics on fsync failure. Never reopen admission after close. Close remains available after a returned store failure. |
| reclaim | Owns ReclaimBoundary with one safe revision token. | Engine authorizes installed coverage and consumer permission. WAL validates identity, coverage, and Ready state. One sync batch persists compaction and monotonic metadata. | InvalidInput, HistoryNotFound, Conflict, storage error, or failed/closed state. A possibly applied write error fails the store until reopen. |
| retire_history | Owns the history identity. | Caller authorizes DROP completion and retention. Persist compaction and a permanent retirement marker atomically. | Conflict for invalid lifecycle, storage error, or failed/closed state. An uncertain write fails the store. |
| purge | Borrows the store. | The selected history backend preserves its live entries and metadata. Suggested compaction IDs do not authorize further logical reclaim. | Storage error or failed/closed state. Byte observations are not quota refunds. |

A failed open or initialize must release resources acquired by that call. Do not remove partial data automatically. Initialization errors can require explicit inspection before a retry.

### 3.3 Recovery input and output

```rust
pub struct RecoveryBaseline {
    pub checkpoint: RevisionToken,
    pub manifest_generation: u64,
    pub schemas: Vec<SchemaSnapshot>,
}

pub struct SchemaSnapshot {
    pub version: u64,
    pub definition: SchemaDefinition,
}

pub trait RecoveryReader: Send {
    fn next(&mut self) -> Result<Option<DecidedRecord>, WalError>;
    fn summary(&self) -> Option<&RecoverySummary>;
}

pub struct RecoverySummary {
    pub identity: LogIdentity,
    pub checkpoint_revision: u64,
    pub recovered_revision: u64,
    pub replayed_records: u64,
}
```

`next()` returns `Ok(None)` only after it validates the complete fixed recovery range. An error is not EOF. After an error, the reader enters a failed state. The caller discards the private state from that replay attempt.

`summary()` becomes available only after successful EOF. An empty tail gives `recovered_revision=C`. The summary reports WAL reading statistics. It does not confirm Engine replay or enable append.

Each output owns its metadata and Arrow references. The caller can retain an output across later `next()` calls. The reader must not keep an unbounded cache of delivered records. Do not invent discarded-byte or segment statistics when the backend does not supply reliable values.

`next()` requires exclusive access to its reader through `&mut self`. It returns one owned record or the original validation/storage error. After a failure, later calls return RecoveryFailed. After successful EOF, later calls return `Ok(None)` while the store remains open. Calls after store close return Closed.

`summary()` borrows immutable local reader state. It performs no I/O and returns None before successful EOF. A completed summary remains available after close. Dropping a reader releases its current resources. An unconfirmed reader returns its active session to NeedsRecovery, including after EOF. A failed reader leaves its history in RecoveryFailed.

`finish_recovery(reader)` consumes the cursor. It verifies the store instance, the active recovery session, and successful EOF. The implementation uses private in-memory session identities. A cursor from a prior open cannot confirm a new instance, even when database and history identities match. An old session cannot reset a replacement session on Drop.

The caller must apply every delivered record and finish replay before confirmation. WAL cannot verify these external facts. Confirmation is not an atomic transaction with Engine state publication. Engine must still install a usable state and control service admission. If confirmation rejects a healthy cursor before EOF, its Drop abandons that attempt. The caller must replay again with a new cursor. Failed histories require reopen.

### 3.4 State and concurrency contracts

| State | Allowed operations | Transition |
| --- | --- | --- |
| Store Open | Normal operations subject to history state | Uncertain mutation or backend failure -> Failed; close -> Closing |
| Store Failed | close and local reader summary | close -> Closing; reopen requires a new store instance |
| Store Closing | Wait for the same close operation | Backend and lock release -> Closed |
| Store Closed | Repeated close and local reader summary | No transition back to Open |
| History NeedsRecovery | Start one recovery reader | recover -> Recovering |
| History Recovering | Read through its reader; confirm after EOF | EOF retains Recovering; finish_recovery -> Ready; unconfirmed reader drop -> NeedsRecovery; validation failure -> RecoveryFailed |
| History Ready | Append consecutive groups | Remains Ready after successful append or definite rejection |
| History RecoveryFailed | Diagnostic error reporting and store close | A new open is required before another recovery attempt |

New histories start in Ready. Repeating create_history does not bypass recovery or change the existing history state. A new open restores existing histories to NeedsRecovery.

Each HistoryLog has an exclusive operation lease. The lease covers revision checks,
backend writes, and durable-position updates for that history. WalStore holds its
registry mutex only to admit calls and copy handles. No registry guard spans
encoding, I/O, lease waits, or backend destruction. Concurrent callers receive no
revision reordering service. Out-of-order revisions can fail RevisionMismatch.

Close changes the store state before it waits for active synchronous calls.
Append enters before encoding and holds a counted guard until the call ends.
An entered append can acquire the write lease while Closing, but must still
reject a failed store or invalid history state. New calls return Closed.
Close does not wait for an idle reader object to be dropped. Reader handles must
not retain the backend lock after close. Repeated close calls observe the same
completion outcome. WAL owns no detached request queue.

## 4. History directories and local metadata

### Layout and publication

WalStore owns the database root lock and routes calls to HistoryLog instances.
Each HistoryLog owns one raft-engine instance. An instance rotates multiple
append and rewrite segment files. There is no engine per segment file.

```text
wal/
  KIVO.LOCK
  STORE.json
  histories/
    <history-key>/
      KIVO.LOCK
      LOCK
      <raft-engine segment files>
    .creating-<unique-id>/
```

STORE.json records `format_version=2` and the database identity. The history key
is SHA-256 over the table ID and history epoch. Each UTF-8 string has a preceding
little-endian u64 byte length. Open validates the stored identity against the
key. Hashing does not replace identity validation.

CREATE reserves an open-history slot, then releases the registry guard. It
initializes a temporary directory and syncs the initial metadata. It closes that
backend, renames the directory to its final key, and syncs the histories parent.
Only final directories are authoritative. Open ignores `.creating-*` remnants;
it does not infer successful creation from them or automatically delete them.
A repeated CREATE compares the original identity and schema. Partial root
initialization is never overwritten. Each backend also holds its native lock.

Group 0 contains backend format and database identity metadata. Group 1 contains
the only history and its entries. No global group allocator or next-group counter
is needed. History metadata includes identity, initial schema, last_revision,
reclaimed_through, and retirement state. Append updates entries and last_revision
in the same synchronized batch. Compaction preserves control metadata.

Root metadata uses JSON version 2. Backend control values retain JSON version 1.
Decoders reject unknown versions, unknown fields, and duplicate fields. Each
control value is subject to max_record_bytes. Metadata is not proof that a whole
physical suffix has survived local volume loss.

### Resource and lifecycle ownership

max_open_logs limits active backend instances, including dropped histories that
still await retirement. Retirement persists its marker and compaction, purges the
history, publishes immutable retired metadata, and closes the backend. Permanent
metadata prevents identity reuse. Retired entries no longer consume an open slot.
Startup finishes purge for durable retirement markers left by an interrupted
cleanup. Database Close drains entered calls and closes every remaining backend once.

Each raft-engine 0.4.2 instance owns a metrics thread. Kivo also owns one bounded
read/purge thread per instance. The dependency's thread-local block cache keys
FileBlockHandle without Engine identity. Both reads and purge rewrites use that
cache, so they must stay on their instance's isolated thread. Shared blocking
workers perform appends. Backend indexes, buffers, file descriptors, threads, and
baseline append/rewrite files scale with active histories. Queue byte accounting
does not cover all these costs.

### Changes from the previous implementation

The previous shared Engine, global operation lease, and single physical dispatch
slot could overlap encoding with sync but could not persist B while A's sync was
blocked. Separate raft-engine groups did not remove that serialization.

- store.rs now owns root locking, directory publication, routing, and global failure.
- history.rs holds the existing codec/backend protocol for one history.
- executor.rs replaces the global turn with bounded history dispatch and one
  reserved maintenance lane. Runtime CREATE, reclaim/purge, and retirement use it.
- backend.rs isolates both reads and purge on the history cache lane.
- Lifecycle, retirement, and maintenance callers submit owned executor commands.
- Config derives physical capacity; backlog samples each history separately.
- Obsolete global-turn tests are replaced by WAL and Put-to-I concurrency tests.
  Existing codec, recovery, uncertain-result, and retention tests remain.

Directory helpers stay in store.rs. This change adds no directory.rs module,
new storage trait, dependency, index format, or checkpoint format.

## 5. WAL record format

### 5.1 Three storage layers

```text
raft-engine physical files and LogBatch framing
  +-- protobuf KivoWalEntry
       +-- index: revision within the history
       +-- record: Kivo envelope
            +-- header
            +-- metadata JSON
            +-- Arrow IPC stream (can be absent for some record types)
            +-- CRC32C
```

In version 0.4.2, `LogBatch::add_entries` takes protobuf entries through `MessageExt`. Use this minimal wrapper:

```protobuf
syntax = "proto3";

message KivoWalEntry {
  uint64 index = 1;
  bytes record = 2;
}
```

The adapter implements `MessageExt::index` to return `entry.index`. Generated code must match the rust-protobuf 2.x interface required by the backend. Do not substitute prost types for `protobuf::Message`. Only the adapter exposes protobuf internally. The business payload remains Arrow IPC. See the [upstream entry interface](https://docs.rs/raft-engine/0.4.2/raft_engine/struct.LogBatch.html#method.add_entries).

### 5.2 Kivo envelope v1

This subsection records the historical v1 format. The current writer emits v2
with the same magic and field layout. Section 14 defines its changed semantics.

Use little-endian encoding for all fixed-width integers. Measure lengths in bytes. Do not serialize the memory layout of a Rust structure directly.

| Offset | Length | Field |
| --- | --- | --- |
| 0 | 8 | magic: ASCII `KIVOWAL1` |
| 8 | 2 | format_version: 1 |
| 10 | 2 | kind: Data=1, Schema=2 |
| 12 | 4 | total_len: complete envelope, including CRC |
| 16 | 4 | metadata_len |
| 20 | 4 | payload_len |
| 24 | metadata_len | UTF-8 metadata JSON |
| 24 + metadata_len | payload_len | Arrow IPC stream bytes |
| total_len - 4 | 4 | CRC32C of all preceding envelope bytes |

Check `total_len = 28 + metadata_len + payload_len` with checked arithmetic. Reject trailing bytes, truncated fields, unknown kinds or versions, and lengths that exceed resource limits. The protobuf index, metadata revision, and requested read index must match.

Serialize metadata through explicit structures. Version 1 rejects unknown and duplicate fields. Encode u64 values as unsigned JSON integers. Parse them directly as Rust u64 values, without conversion through f64.

Encode binary digests and primary keys as lowercase hexadecimal strings. A digest has exactly 64 characters. Preserve the supplied request digest. Do not replace it with a hash of the metadata JSON. JSON field order does not define business identity.

Common metadata fields are `table_id`, `history_epoch`, `revision`, and `schema_version`. Identities are nonempty UTF-8 strings. The revision and schema version must be nonzero.

Data metadata also contains `operation_id`, `request_digest`, `result`, `mutations`, and `payload_rows`.

- `result` contains `status`, `revision`, `observed_checkpoint`, and `affected_rows`. Status is `succeeded` or `condition_not_met`. The result revision equals the record revision. The observed checkpoint cannot exceed that revision. The result uses the identity from the common metadata.
- Each mutation contains `primary_key`, `kind`, and `payload_row`. Kind is `put` or `delete`. A Delete row is null. A Put row is a zero-based ordinal. Row 0 does not mean an absent payload.
- `payload_rows` gives the original Arrow batch row count. Check it against the decoded batch. Do not trust it as a memory preallocation instruction.
- Schema metadata adds `schema_definition`, which contains the complete versioned definition. A Schema record has no operation, result, or mutations. Its payload length must be 0.

### 5.3 Arrow and record validation

A Data payload is an independent, uncompressed Arrow IPC stream. It contains the schema, required dictionaries, exactly one RecordBatch, and the end marker. It must not depend on a previous entry's schema or dictionaries.

A record without data has `payload_len=0` and `payload_rows=0`. Do not write an empty IPC stream for that record.

Each Put mutation must refer to a valid, distinct payload row. Each payload row must have exactly one reference. A Delete mutation has no payload row. Envelope v1 requires distinct full primary keys within each Data record. Envelope v2 permits repeated full primary keys in mutation order.

A result-only Data record has no mutations or payload. It still has an operation identity, digest, original result, and its own revision.

A `condition_not_met` result must have no mutations or payload. Its affected_rows value must be 0. For Succeeded, preserve the affected_rows value supplied by the caller. Engine validates the complete business meaning. WAL does not evaluate conditions again or recalculate the original result.

WAL checks IPC completeness, row counts, basic array validity, and metadata relationships. The caller validates business key types, primary-key encoding, Dynamic semantics, and valid schema changes. These checks apply before acceptance of a decided record and during replay. The complete schema module is not implemented yet. WAL structural validation does not establish full business validity.

Preserve Arrow field metadata, extension identity, dictionaries, and original values. This includes `kivodb.variant_encoding=parquet.variant/1`. Preserve the differences between missing values, Variant logical NULL, and container NULL. WAL does not convert ordinary columns to Variant. It does not convert unsupported values to JSON or strings.

Do not store MemRef, RowRef, process addresses, or SQL. Use Schema records for business schema version changes. Changes to physical fields in a Dynamic batch do not create a business schema version.

## 6. Synchronous writes and failure handling

### 6.1 Successful write sequence

1. The caller validates and decides the operations. It assigns continuous revisions and supplies a nonempty AppendGroup for one history.
2. WalStorage checks store and history state, group size, and record limits. It validates metadata and encodes Arrow IPC and envelopes.
3. WalStorage checks revision order under internal synchronization. The first revision must follow the last durable revision by exactly 1. Reject duplicates, gaps, and overwrites.
4. WalStorage puts the entries and the last_revision update in one LogBatch. A logical record must not span multiple entries.
5. WalStorage calls `Engine::write(&mut batch, true)` on the calling thread. Only after synchronization succeeds does it update the durable position and return DurableReceipt.
6. The caller can then publish Engine ingestion state. This operation is outside the WAL component.

Check schema references in group order. Data can use an existing version or a version introduced by an earlier Schema record in that group. Definitions for the same version must not conflict. Validate the complete group with temporary state. Update the history's schema state only after successful synchronization.

The upstream `write(..., true)` synchronizes the log after writing. Do not return append success before synchronization. See the [synchronous write interface](https://docs.rs/raft-engine/0.4.2/raft_engine/struct.Engine.html#method.write).

### 6.2 Ownership and limits

Encoding runs before the history operation lease. The lease covers final state
checks, backend framing, write, and sync. The [executor](wal-execution.md) bounds
CPU work and physical writes. Foreground capacity is
`min(write.wal_workers, wal.sync_concurrency - 1)`. One additional slot is reserved
for maintenance. A busy history cannot occupy another history's dispatch turn.
Once an executor claims a store, direct runtime mutations fail Conflict.

Close drains entered operations and accepted executor commands. Dropping a
ticket cannot cancel accepted work. These limits are not a process RSS budget.
Parallel history backends do not provide a cross-table transaction.

Submitting a group in one backend LogBatch does not create a business transaction across its separate operations. Each Data record retains its original result.

### 6.3 Rejection and unknown outcomes

An encoding or structural validation failure before backend write returns Rejected. A closed, failed, or unrecovered history can also reject a call before write.

A returned backend write error with uncertain persistence returns OutcomeUnknown. The store enters Failed and stops further writes. A concurrent call that has not started backend write receives a definite rejection. Do not retry a group automatically or continue advancing revisions.

raft-engine 0.4.2 panics when a backend fsync fails. Kivo preserves this behavior. It does not catch the panic or turn it into OutcomeUnknown. The executor supervises the blocking task failure, fails the shared service, and reports WorkerFailed. Local durability is no longer trustworthy, so the service must stop accepting requests and restart through recovery. This rule also applies to backend fsync during open or close. A panic is not a returned error or a failed business condition.

A process can stop after synchronization but before its caller observes the receipt. Such a record can appear after restart. WAL does not implement ResolveOperation. The caller uses operation identities, digests, and original results when integrating business retries.

A recovery decode failure puts that history in RecoveryFailed. If the failure makes backend I/O unavailable, the complete store enters Failed.

## 7. Checkpoints and restart recovery

### 7.1 Checkpoint storage and ownership

S3 or another object store holds checkpoint data, indexes, manifests, and CURRENT. The manifest contains identity, checkpoint revision, schemas, original operation results, and immutable file references. WAL does not upload or parse S3 objects.

The future checkpoint owner uses this sequence:

1. Pin a ReadView at target `T <= Q`.
2. Build the data and indexes.
3. Upload immutable files and the manifest.
4. Update CURRENT conditionally and confirm publication.
5. Install the local base and advance C.
6. Authorize WAL reclamation.

Upload success alone does not authorize reclamation. An unknown publication outcome does not authorize reclamation either.

The observed_checkpoint in an operation result is the original value observed for that operation. It is not proof of a new checkpoint publication.

### 7.2 Single startup path

```text
The caller reads CURRENT and the manifest, then validates checkpoint metadata.
  -> WalStorage::open runs backend recovery and handles incomplete trailing writes.
  -> The caller calls recover(baseline) for each active history.
  -> The reader reads and validates records with revision > C in sequence.
  -> The caller replays each record into private state.
  -> Successful WAL EOF leaves the history in Recovering.
  -> The caller finishes replay and calls finish_recovery(reader).
  -> Confirmation enables WAL append for the history.
  -> Engine installs its usable state and admits requests under its own lifecycle rules.
```

`open()` performs backend physical recovery. `recover()` reads logical records after the checkpoint; it does not repeat the physical file scan. There is no Inventory step. Backend open still performs the physical scan needed to build its index. Removing the additional Inventory scan does not let the backend skip all files that contain old entries.

The caller supplies a baseline from validated remote publication. It can load metadata first and load base data according to Engine policy. Before service starts, Engine must establish a complete usable base and read view. A checkpoint number alone is insufficient.

WAL fixes L for the history and checks control metadata. It reads every revision from `C+1` through L, one bounded entry at a time. Before delivery, it validates the envelope, CRC, identity, index, structure, and Arrow payload.

Schema records update the set of available schema versions during recovery. Data must refer to a version from the baseline or an earlier Schema record. Definitions for the same version must not conflict.

For `C=0`, recovery starts with the initial schema stored by create_history. A nonzero baseline must supply its schema snapshots. Skipping business records at `<=C` does not bypass backend physical validation.

| Startup condition | Required behavior |
| --- | --- |
| C=100 and WAL retains complete revisions 1..120 | Deliver only 101..120. |
| Remote CURRENT publishes C=120 before local installation or reclamation | Use validated remote revision 120. Skip <=120, regardless of an older local hint. |
| A crash interrupts the write of 121; backend recovery ends at 120 | Replay through 120 and confirm recovery. The next writable revision is 121. |
| 121 is complete on disk, but its response was not delivered | Replay 121 if backend recovery includes it. Do not discard it because the caller lacked a success response. |
| C=100 and revision 110 is absent, but 111..120 exist | Return Corruption or RevisionMismatch. Do not skip the gap. |
| The backend returns a complete entry with invalid envelope CRC or IPC | Return an error, even for the last entry. Kivo does not truncate it. |
| In the first release, C exceeds stored last_revision, or an active history/directory is absent | Fail startup because the baseline or directory is inconsistent. Do not create the history implicitly. |
| An existing empty history is reopened with C=0 | Read successful empty EOF and confirm recovery. Start writes at revision 1. |

Recovery after reclamation uses last_revision, reclaimed_through, and C when `last_index=None`. Entry absence alone cannot establish a valid empty tail.

Engine starts with `Q=C` after recovery. It privately replays the tail through I. Background index work then advances Q. Engine owns these operations, not the WAL reader. A failure must not publish partial recovery state.

### 7.3 Limits of tail handling

Use the raft-engine `TolerateTailCorruption` recovery mode. Kivo validates logical records from the complete prefix returned by backend recovery. Kivo does not add a second physical truncation rule. It does not continue to another record after a decode error.

Use focused crash tests to check incomplete trailing writes and short writes. These tests do not prove that recovery distinguishes every incomplete suffix from every suffix damaged after confirmation.

This phase does not add a separate durable confirmation boundary for physical tail recovery. It does not guarantee detection of all missing suffixes. A CRC alone does not prove that the history is complete.

## 8. Reclamation, resource release, and close

### 8.1 Reserved reclamation contract

```rust
pub struct ReclaimBoundary {
    pub safe_through: RevisionToken,
}

pub struct ReclaimReport {
    pub reclaimed_through: RevisionToken,
}

pub struct PurgeReport {
    pub observed_bytes_before: u64,
    pub observed_bytes_after: u64,
}
```

Engine computes a safe revision from the confirmed, locally installed checkpoint and all required consumer retention floors. It supplies that history-bound revision as `safe_through`. WAL does not recompute the external retention policy or maintain a separate checkpoint publication state machine.

The caller guarantees checkpoint publication, local installation, and consumer permission. Every later recovery must have access to a valid checkpoint that covers the reclaimed prefix. WAL cannot verify S3 or Engine state from the token.

Reclamation must validate the history identity and ensure the requested revision does not exceed local durable coverage. It must exclude conflicting recovery sessions. The persisted reclaimed prefix must never decrease. Repeating the same or an older authorized boundary is an idempotent no-op.

For `R=safe_through.revision`, a raft-engine Compact command uses index `R+1`. This removes entries with indexes below `R+1`. Use checked addition to prevent overflow.

Write reclaimed_through and the Compact command in the same synchronized LogBatch. Report logical reclamation only after success. Do not use the 0.4.2 `compact_to()` convenience method for this durability contract: it writes without synchronization and logs write errors instead of returning them.

Physical purge is separate from logical compaction. It acts only on the selected
history backend. The backend can rewrite live entries before removing a file.
Never delete files to meet a byte watermark or file-count limit. Logical reclaim
is not an immediate disk-space refund. A purge failure does not roll back a
confirmed checkpoint.

The original component release returned Unsupported for maintenance. WalStore now implements reclaim and purge. History retirement persists a permanent marker and compacts its entries.

Engine lifecycle calls retire_history only after active writes complete and the retired identity is durable. Retention and consumer conditions must also permit retirement. The old identity remains permanently unavailable for reuse. A DROP request alone does not authorize cleanup.

### 8.2 Memory and close

- The synchronous call owns temporary encoding buffers until return. There is no detached task that can retain them after completion.
- RecoveryReader keeps current read state. The caller owns delivered RecordBatch values and their final release. Closing WAL does not invalidate delivered Arrow buffers.
- `max_decode_bytes` bounds a per-record decode charge. The charge includes the envelope bytes and eight bytes for each IPC field-node element. WAL checks this charge before Arrow decoding and before append. This check bounds encoded input and logical array work. It does not measure allocator overhead, retained outputs, the complete Engine tail, or process RSS. Backend physical recovery and protobuf read buffers remain backend-owned.
- Close rejects new operations and waits for active synchronous calls. It then releases the backend and directory lock. Idle reader objects do not delay close.
- Concurrent close calls observe the same completion outcome. Explicit close reports directory-lock release errors. raft-engine has no fallible close API. Its Drop logs preallocation-truncation errors and panics on fsync failure. Drop also releases local resources when the caller omits explicit close.

## 9. Error model

Use `thiserror` and preserve the backend source. Do not classify errors by their message text. AppendError boxes its WalError source to keep the returned error value small.

```rust
#[derive(Debug, thiserror::Error)]
pub enum AppendError {
    #[error("WAL append rejected: {source}")]
    Rejected { #[source] source: Box<WalError> },
    #[error("WAL append outcome unknown for revisions {first_revision}..={last_revision}")]
    OutcomeUnknown {
        identity: LogIdentity,
        first_revision: u64,
        last_revision: u64,
        #[source] source: Box<WalError>,
    },
}
```

WalError must include these variants:

- InvalidInput, NotInitialized, AlreadyInitialized, and Locked.
- DatabaseIdentityMismatch, IdentityMismatch, HistoryNotFound, Conflict, and RevisionMismatch.
- ResourceExhausted, UnsupportedVersion, and Unsupported.
- Corruption, RecoveryRequired, RecoveryFailed, Failed, and Closed.
- Io and Backend.

Io and Backend retain their source errors. Corruption errors include the history and revision when known, plus a diagnostic reason. Do not include complete user payloads in errors.

Do not use `#[from]` to convert every Backend error into Rejected. The failure stage determines whether the write outcome is known. Returned backend write errors default to OutcomeUnknown. Backend fsync panics follow the fatal failure policy in section 6.3. A concurrent call can receive a definite rejection if it has not started backend write.

## 10. Configuration and dependencies

Keep the precedence `defaults < TOML < KIVODB_ environment variables`. Keep configuration types and derived limits under common::config.

| Existing setting | Default | Current meaning |
| --- | --- | --- |
| dir | ./data/wal | Local persistent directory |
| segment_bytes | 256 MiB | Backend target file size, not an absolute file-size limit |
| max_record_bytes | 8 MiB | Maximum size of one Kivo envelope |
| max_group_bytes | 16 MiB | Maximum total envelope size per group. Also check backend encoding limits. |
| max_group_records | 128 | Maximum records per group |
| max_mutations | 65536 | Maximum mutations per Data record |
| max_buffer_bytes | 256 MiB | Conservative accepted-work charge limit in WalExecutor. The direct synchronous API does not enforce this aggregate budget. |
| max_decode_bytes | 64 MiB | Per-record decode charge: envelope bytes plus eight bytes per IPC field-node element |
| max_open_logs | 32 | Maximum open history backends, not a segment or file-descriptor limit. |
| sync_concurrency | 4 | Global physical capacity; one slot is reserved for maintenance. |
| max_disk_bytes / high_watermark_percent | 8 GiB / 80 | Reserved for disk admission and maintenance. The first release does not enforce a hard disk quota. |
| recycle_files_per_log | 2 | Retained configuration. No custom file recycling pool in this phase. |

Document maintenance settings that have no effect yet. Do not map them to backend parameters with different meanings. In particular, `purge_threshold` is not a hard disk quota. The backend memory_limit does not replace all memory budgets.

Limit new direct dependencies to these components:

- raft-engine 0.4.2 and matching rust-protobuf/codegen.
- thiserror. WAL does not add a Tokio dependency.
- Arrow array/schema/ipc crates from one release.
- serde_json and CRC32C.

The implementation uses Arrow array/schema/ipc 59.3.0, raft-engine 0.4.2, protobuf/codegen 2.28.0, and CRC32C 0.6.8. Lock dependencies in Cargo.lock and record build results. Do not report an unverified latest version as an established dependency. The caller supplies identities. Basic identity types do not introduce a UUID generation policy.

Disable unnecessary raft-engine default features where possible. Use only public 0.4.2 APIs. Do not use the custom ValueCodec from master or internals. Match protobuf codegen to 2.x. Prefer a Rust parser so users do not need a global protoc installation.

## 11. Caller flows

Generic callers can compile against `WalStorage` and `RecoveryReader` without a concrete backend. The source trait includes a checked documentation example for creation and recovery. Use WalStore as the concrete storage type. Run the local fixture with `cargo test --locked wal::tests::local_workflow_restart_recover_and_append -- --exact`. The fixture uses a temporary directory and actual raft-engine storage.

### 11.1 Initial creation and write

```rust,ignore
fn create_and_write<S: WalStorage>(
    config: WalConfig,
    database_id: String,
    schema: SchemaDefinition,
    group: AppendGroup,
) -> Result<DurableReceipt, Box<dyn std::error::Error>> {
    let store = S::initialize(config, database_id)?;
    let outcome = (|| {
        store.create_history(group.identity.clone(), schema)?;
        Ok::<_, Box<dyn std::error::Error>>(store.append_group(group)?)
    })();
    let closed = store.close();
    let receipt = outcome?;
    closed?;
    Ok(receipt)
}
```

The receipt proves WAL synchronization only. The caller owns later ingestion publication. Explicit close also runs after an operation error.

### 11.2 Recovery from a supplied baseline

```rust,ignore
fn recover<S: WalStorage>(
    store: &S,
    baseline: RecoveryBaseline,
) -> Result<RecoverySummary, Box<dyn std::error::Error>> {
    let mut reader = store.recover(baseline)?;
    while let Some(record) = reader.next()? {
        consume_decided_record(record)?;
    }
    finish_replay()?;
    Ok(store.finish_recovery(reader)?)
}
```

The caller first opens a concrete storage type through `S::open(config, database_id)`. It supplies validated baseline metadata directly. No S3 client, Engine, or async runtime is required by this interface. A database integration validates checkpoint publication before it supplies that baseline.

If caller-side replay fails, drop the unconfirmed reader and discard private replay state. A fresh recovery attempt can then read the same history, including when the prior attempt reached EOF. A WAL validation failure leaves the history in RecoveryFailed and requires reopen. Do not publish a partial recovery result or evaluate business operations again.

### 11.3 Reserved maintenance call

```rust,ignore
let boundary = ReclaimBoundary {
    safe_through: engine_authorized_boundary,
};
let result = store.reclaim(boundary);
// The default returns Unsupported without changing storage.
```

Unsupported does not mean that checkpoint publication failed. It also does not mean that reclamation succeeded. The caller owns checkpoint and maintenance policy.

## 12. Implementation order and focused acceptance tests

Follow [wal-dev-tasks.md](wal-dev-tasks.md) in three stages:

1. M1 defines compilable core types, errors, WalStorage and RecoveryReader traits, ownership, and state transitions. It does not provide storage implementations.
2. M2 implements codecs, store/history management, synchronous writes, recovery reads, close, and explicit Unsupported maintenance methods.
3. M3 verifies basic workflows and representative failures with a small set of tests.

Add dependencies when an implemented type or flow needs them. Do not create a separate dependency-only milestone.

| Scenario | Minimum checks |
| --- | --- |
| Persistence | Write Data, Schema, and result-only records. Close and reopen. Preserve values, identities, metadata, and original results. |
| Recovery | Skip records through C. Recover the complete range through L, including an empty tail. EOF must still reject append. Confirm recovery, then append the next revision. |
| Failures | Reject representative oversized, invalid, or corrupt input. Preserve backend error sources. Report uncertain writes as OutcomeUnknown and stop writes. |
| Lifecycle | Check identity conflict, repeated history creation, directory exclusion, explicit close, and reopen. |

Use real backend framing or a narrow fault hook for incomplete-tail recovery. Do not treat arbitrary payload deletion as an incomplete physical write. Normal restart tests do not prove arbitrary power-loss or storage-media guarantees.

M1 checks types and contracts without placeholder tests. M2 and M3 use actual storage for persistence claims. Final checks include focused tests, `cargo fmt --check`, `cargo build --locked`, and clippy.

Acceptance excludes Inventory, S3 operations, Engine publication, request scheduling, automatic reclamation, hard global quotas, and performance guarantees.

## 13. References

- [raft-engine 0.4.2 Engine](https://docs.rs/raft-engine/0.4.2/raft_engine/struct.Engine.html), [Config](https://docs.rs/raft-engine/0.4.2/raft_engine/struct.Config.html), and [LogBatch](https://docs.rs/raft-engine/0.4.2/raft_engine/struct.LogBatch.html): public backend interfaces. Kivo resource rules, state transitions, and formats are project requirements. They are not automatic backend guarantees.
- [GreptimeDB entry definition](https://github.com/GreptimeTeam/greptimedb/blob/main/src/log-store/proto/logstore.proto): a reference for the minimal protobuf wrapper. Do not copy its commit or recovery protocol directly.

## 14. Proposed ordered-mutation extension for Engine Put

Status: The WAL codec and synchronous append support this extension. Engine Q
and checkpoint winner selection remain pending. This section defines the
[user-selected ordered Put](write-path-design.md#4-put-admission-and-preparation).
Sections 3-7 describe the original component and v1 format. Its completed M1-M3
checks are not evidence for v2. Keep the synchronous trait and durability/recovery gates.

Use envelope version 2 for new appends. Keep the existing
metadata field layout, CRC, independent IPC payload, and revision sequence.
The semantic change is that a Data record's mutation vector is ordered and may
contain repeated full PKs. Version 1 retains its distinct-PK rule. A v2 reader
accepts both versions and applies each version's validation. New append emits
v2 for Data and Schema records. An older reader
must reject v2 as UnsupportedVersion, not misread it as v1.

Each vector position defines `mutation_ordinal`, starting at zero. It is implicit
in WAL bytes and must survive decoding without reordering. Within one history,
Engine compares `(revision, mutation_ordinal)` for row winners. Revisions still
identify whole operations, not individual rows. Never allocate a separate public
revision for each mutation. Result-only and Schema records still advance the
same continuous revision sequence without a row stamp.

Keep these checks:

- Every Put mutation references a valid distinct payload row.
- Every payload row has exactly one Put reference.
- Delete has no payload row. ConditionNotMet has no mutations or payload.
- Every key is nonempty; Engine checks business key equality and types.
- Original result revision equals the containing record revision.
- Record, group, mutation-count, decode, and schema-reference limits still apply.

Remove only PK uniqueness from v2 record validation. Repeated references to the
same payload row remain invalid. Ordered records can express Put/Delete/Put for
one PK without changing their relative order. Native Put emits only Put and uses
input row order; no SQL or public Delete API is added by this extension.

Engine binds schema and performs necessary constraints/conversion checks before
append, integrated with key or value encoding where possible. WAL keeps all rows,
including rows overwritten later in the batch. It does not select winners or
perform an Arrow gather. `affected_rows` is supplied by Engine as the input Put
mutation count. Recovery preserves it, even if the final relation has fewer PKs.

Index builders apply ordered upserts privately and publish a complete revision
prefix. A microbatch can include several whole revisions.
Checkpoint chooses the greatest full stamp per PK and persists the winner's
mutation ordinal with its revision. Old v1 records also have a defined vector
ordinal; their unique PKs mean this does not change their visible semantics.
WAL recovery yields the original vector and payload. It never collapses them.

Required verification before this extension is usable:

1. Round-trip repeated-PK Put and Put/Delete/Put records in real storage.
2. Replay mixed v1/v2 histories in continuous revision order.
3. Confirm that v1 duplicate PKs remain rejected and v2 duplicate payload-row
   references remain rejected.
4. Reject unknown envelope versions and malformed mutation/payload relationships.
5. Preserve original results, ordered digests, one-batch atomicity, and unknown
   append outcomes through restart.
6. Verify Engine Q and checkpoint winner selection with equal revisions and
   different mutation ordinals.

These tasks belong to the new write path implementation sequence. They do not
reopen or overwrite the historical component verification record.

## 15. Proposed WAL preparation and serialization boundary

Status: Synchronous append now uses private checked group preparation before
the exclusive lease. Entered-call ownership makes Close drain preparation and
append. The final lease rechecks mutable history, schema, and revision state.
Private Data preparation now owns IPC before revision assignment. Finalization
binds the original result and enforces the combined record/decode limits without
encoding IPC again. WalExecutor now provides bounded CPU lanes, fair dispatch,
and owned completion. See [execution contracts](wal-execution.md) for the
implemented boundary and measurement limits. Engine owns Put/I publication
and checkpoint authorization.

### Physical layout and private preparation

Use the independent history backends in section 4. Bounded physical capacity
permits parallel sync across histories. Per-table prepared queues and one commit
owner retain ordering through I. Cross-history group commit is outside this design.

Use sealed preparation values inside the WAL codec/adapter boundary. Constructors
are private. They bind codec version, validated limits, payload/schema identity,
and content. Do not accept caller-supplied unchecked bytes as a prepared record.
Interface sketches below describe ownership, not a replacement public trait:

```rust
struct PreparedWalPayload {
    schema: SchemaIdentity,
    ipc: Arc<[u8]>,
    rows: u64,
    // Private codec version and validation context.
}
struct EncodedAppendGroup {
    identity: LogIdentity,
    expected_last_revision: u64,
    records: Vec<EncodedRecord>,
    encoded_bytes: u64,
    // Private schema transitions and exact original results.
}
```

Preparation may encode IPC without a revision. Engine computes its logical input
digest during the same bounded preparation stage. After the table owner decides
revisions/results, a bounded CPU turn finalizes metadata/envelopes and validates
exact group sizes. Preserve both ordered mutations and original results. Use
checked envelope bytes once; sizing must not encode the payload twice.
Backend framing can move outside the lease only if its mapping/schema assumptions
are captured and rechecked. Metadata that depends on mutable WAL state remains
inside the exclusive operation unless an equivalent checked snapshot is used.

The current codec uses owned DataInput and sealed PreparedData values. DataInput
has no revision or result. PreparedData retains the exact identity, schema version,
ordered mutations, Arrow input, IPC bytes, format version, and fixed limits.
Finalization consumes it and binds one original OperationResult. It adds the
exact envelope size to the cached IPC decode-work bound. The prepared group keeps
encoded entries and schema-transition bindings for the final exclusive check.
It releases raw row references before fsync. Engine must separately retain the
raw rows that it will publish at I; a WAL receipt alone does not own those rows.

The existing synchronous append_group remains a checked path for ordinary callers.
It can use the same internal prepare/finalize/append helpers. Engine integration
may use a concrete sealed prepared path to avoid repeating IPC work. Both paths
must have identical byte limits, rejection/unknown errors, and durability gates.
No new general trait, runtime per request, or dependency-owned executor is needed.

### State checks, Close, and failure ownership

| Phase | Owner and execution | Required checks and result |
| --- | --- | --- |
| Prepare payload | Accepted task on bounded CPU capacity | Immutable schema/input checks; owns IPC and Arrow until handoff. No revision or backend mutation. |
| Finalize group | Table commit owner delegates CPU work | Decide one tentative consecutive group, bind results, validate exact sizes, construct sealed bytes. No global WAL lease. |
| Enter write turn | Managed blocking worker owns encoded group and permit | Recheck store Ready/open state, history identity/mapping, expected last revision, and all schema transitions under exclusive authority. Any failure here is Rejected. |
| Append and synchronize | Same exclusive operation | Entries and history metadata share one synchronized backend batch. Returned write error means OutcomeUnknown; fsync panic fails service. |
| Record receipt | Same owner before releasing lease | Update in-memory durable positions only after sync; release dispatch ownership before Engine I publication. |

Moving encoding outside the lease introduces a Close race. A synchronous call
that has entered before Close must own a counted active-call guard throughout
encoding and append. Close seals new entry, then waits for all entered calls,
including calls not yet holding the write lease. The guard retains required
backend lifetime without holding a mutex over CPU or I/O. Already entered calls
may finish while Closing, but must still reject a failed store. New calls fail
Closed. Close and failure transitions must not deadlock with lease acquisition.

An independently prepared value is only bytes, not an entered WAL operation or a
promise to write. Submitting it after Close fails before backend access. At the
Engine level, Close first joins accepted preparation/finalization and I work,
then invokes WAL Close. Neither dropped CPU handles nor dropped tickets prove
completion. Prepared data holds no state lock across its lifetime.

Final validation cannot be omitted because earlier encoding succeeded. Reject
stale schema/mapping, recovery state, retirement, and revision mismatches before
write. If state changed during CPU work, discard the private output or return a
matchable rejection; never repair its identity silently. A backend error after
write starts remains unknown and fails the shared store exactly as today.

### Allocation and format gates

The current encoder borrows mutation metadata and streams hexadecimal text through
serde into bounded JSON output. It does not build a second mutation vector or one
temporary string per key. IPC output and the contiguous envelope still allocate,
and the envelope copies IPC bytes. Measure remaining allocations and copies
without changing the wire format. Reuse
bounded buffers where ownership permits. The existing backend may still copy
entries into its own framing; count that cost rather than assuming scatter/gather
or zero-copy APIs. Do not retain an unbounded buffer pool across histories.

Section 14's v2 changes ordered-PK semantics only. A compact binary mutation
format is a separate envelope version if measurements justify it. Add explicit
mixed-version recovery, decode limits, ordered mutation, and original-result
fixtures before enabling that version. It must not be bundled silently with a
scheduler change or rewrite historical v1 semantics.

Required verification before enabling the prepared path:

1. Block one fsync and observe another history's IPC/envelope work completing.
2. Preserve same-history decision, durable, and I order with one pending group.
3. Race preparation and lease acquisition with Close, store failure, recovery,
   schema changes, and retirement. Join actual entered calls and preserve errors.
4. Compare ordinary and sealed append paths for format bytes and limit boundaries.
5. Measure encoding, allocation/copy volume, dispatch/lease wait, write/sync, and
   group fill for mixed small/large tables, long PKs, and high-row-count batches.
6. Re-run real-storage crash, post-write error, fsync panic, and recovery gates.

Physical parallelism uses the explicit global limit in section 6.2. Cross-history
batching is not part of this implementation.

## 16. Segment sizing and WAL growth

`wal.segment_bytes` maps to raft-engine target_file_size for each history. The
backend checks rotation before an append, so this target is not an absolute file
size. purge_threshold is twice the target. Recycling and prefill remain disabled.
No max-file-count setting is added: deleting a required segment would lose decided
operations, and stopping solely on file count would ignore segment size and lag.

Optional `backlog.wal_high_bytes` and `wal_low_bytes` apply to each history when
backlog is enabled. High usage pauses new Put admission and requests maintenance.
Low usage resumes admission after retained consumers permit reclaim. Accepted
work must still finish. The observation is raft-engine's segment-span estimate,
including append and rewrite files, not allocated filesystem blocks. Observation
retains an entered-call guard but does not wait for the append lease. Sampling,
pending writes, rewrites, and consumer retention can exceed the high watermark.
Keep thresholds above mandatory backend files. These are soft admission limits,
not a disk quota. Existing max_disk_bytes and high_watermark_percent stay reserved.

MySQL uses redo capacity to drive checkpoint flushing and log-space pressure;
see [MySQL redo logs](https://dev.mysql.com/doc/refman/8.4/en/innodb-redo-log.html).
PostgreSQL treats max_wal_size as a soft checkpoint threshold; slots and archive
lag can retain more WAL; see [PostgreSQL WAL configuration](https://www.postgresql.org/docs/18/wal-configuration.html).
Both use shared logging. Kivo chooses independent backends to meet its explicit
cross-table persistence requirement. That choice is not a general claim that
separate logs outperform shared group commit. Throughput depends on sync latency,
I/O capacity, workload size, CPU work, and the active-history resource cost.

## Native keyed mutations and WAL version 3

The table commit owner resolves a keyed Delete or Update against the committed
revision immediately before it. It records the original request digest, the
ordered effects, the effect digest, and the original result in one Data record.
An Update stores complete replacement rows. A Delete stores only the matched
keys. A request with zero matches stores its result and advances the revision.
Recovery verifies the effect digest and the affected-row count before installing
the revision. It reads the decided rows from WAL and performs zero old-row lookups.

The writer uses envelope version 3 for these records. Regular Put and Schema
records continue to use version 2. The current reader accepts versions 1, 2,
and 3 and requires the separate effect digest for version 3. Older binaries
reject version 3. A deployment that needs rollback must account for this
boundary before accepting its first keyed mutation.
