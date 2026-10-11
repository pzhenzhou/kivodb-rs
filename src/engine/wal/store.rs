//! Exclusive synchronous operations move resources out of the lifecycle lock.
//! No state guard spans encoding, filesystem I/O, or backend destruction.
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex, Weak};

use raft_engine::{Config, LogBatch, ReadableSize, RecoveryMode};
use serde::{Deserialize, Serialize};

use super::backend::{self, Backend, Entries, KivoWalEntry};
use super::codec::{self, corrupt, invalid, limit};
use super::*;
use crate::common::config::WalConfig;

const LOCK: &str = "KIVO.LOCK";
const STORE: &[u8] = b"store";
const HISTORY: &[u8] = b"history";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreMetadata {
    format_version: u32,
    database_id: String,
    next_group_id: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Mapping {
    format_version: u32,
    group_id: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryMetadata {
    format_version: u32,
    identity: LogIdentity,
    initial_schema: SchemaDefinition,
    last_revision: u64,
    reclaimed_through: u64,
    #[serde(default)]
    retired: bool,
}
enum HistoryState {
    NeedsRecovery,
    Recovering(Arc<()>),
    Ready,
    RecoveryFailed,
}
impl HistoryState {
    fn owns_session(&self, session: &Arc<()>) -> bool {
        matches!(self, Self::Recovering(active) if Arc::ptr_eq(active, session))
    }
}

struct History {
    group: u64,
    metadata: HistoryMetadata,
    state: HistoryState,
    schemas: HashMap<u64, SchemaDefinition>,
}

struct Resources {
    backend: Arc<Backend>,
    reader: backend::ReadLane,
    directory_lock: File,
    metadata: StoreMetadata,
    histories: HashMap<LogIdentity, History>,
    failed: bool,
    #[cfg(test)]
    fail_after_write: bool,
}

impl Resources {
    fn write(&mut self, batch: &mut LogBatch) -> Result<(), WalError> {
        backend::write(&self.backend, batch)?;
        #[cfg(test)]
        if std::mem::take(&mut self.fail_after_write) {
            return Err(backend::error(
                "write completion",
                raft_engine::Error::Io(io::Error::other("injected unknown write completion")),
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Closing,
    Closed,
}
struct Gate {
    state: State,
    // Entered append calls retain backend lifetime while encoding without a lease.
    active_appends: usize,
    executor_claimed: bool,
    failed: bool,
    // None while an admitted call exclusively owns the resources.
    resources: Option<Resources>,
    close_error: Option<Arc<io::Error>>,
}
struct Shared {
    #[cfg(test)]
    sync_fault: Arc<super::filesystem::SyncFault>,
    config: WalConfig,
    gate: Mutex<Gate>,
    changed: Condvar,
}

/// A synchronous raft-engine WAL with exclusive directory ownership.
///
/// Use [`WalStorage`] for constructors and operations. Calls serialize through
/// an operation lease. Append encoding runs before acquiring that lease.
/// Close seals admission and drains entered calls, including their encoding.
/// Recovery cursors hold only a weak reference; they cannot retain an open store.
pub struct WalStore {
    shared: Arc<Shared>,
}

/// Sequential recovery of a fixed history range. See [`RecoveryReader`].
pub struct WalRecoveryReader {
    shared: Weak<Shared>,
    identity: LogIdentity,
    checkpoint: u64,
    end: u64,
    delivered: u64,
    schemas: HashMap<u64, SchemaDefinition>,
    failed: bool,
    summary: Option<RecoverySummary>,
    // Private allocation identity binds this cursor to one recovery attempt.
    session: Arc<()>,
    confirmed: bool,
}

struct Operation<'a> {
    shared: &'a Shared,
    resources: Option<Resources>,
}

/// An entered call may obtain its write lease while Close drains the store.
/// Prepared bytes alone carry no such admission right.
pub(super) struct EnteredAppend {
    shared: Arc<Shared>,
}

impl EnteredAppend {
    fn lease(&self) -> Result<Operation<'_>, WalError> {
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if gate.failed {
                return Err(WalError::Failed);
            }
            if let Some(resources) = &gate.resources {
                if resources.failed {
                    return Err(WalError::Failed);
                }
                return Ok(Operation {
                    shared: &self.shared,
                    resources: gate.resources.take(),
                });
            }
            gate = self
                .shared
                .changed
                .wait(gate)
                .unwrap_or_else(|p| p.into_inner());
        }
    }
}

impl Drop for EnteredAppend {
    fn drop(&mut self) {
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        gate.active_appends -= 1;
        gate.failed |= std::thread::panicking();
        self.shared.changed.notify_all();
    }
}
impl Operation<'_> {
    fn resources(&mut self) -> &mut Resources {
        self.resources
            .as_mut()
            .expect("active operation owns resources")
    }
}
impl Drop for Operation<'_> {
    fn drop(&mut self) {
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        if std::thread::panicking() {
            // Never admit another operation if an outer caller catches an
            // upstream panic. Recovery requires a new process/store instance.
            if let Some(resources) = &mut self.resources {
                resources.failed = true;
            }
        }
        gate.failed |= self.resources.as_ref().is_some_and(|r| r.failed);
        gate.resources = self.resources.take();
        self.shared.changed.notify_all();
    }
}
impl Shared {
    fn enter_append(self: &Arc<Self>) -> Result<EnteredAppend, WalError> {
        let mut gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if gate.state != State::Open {
            return Err(WalError::Closed);
        }
        if gate.failed || gate.resources.as_ref().is_some_and(|r| r.failed) {
            return Err(WalError::Failed);
        }
        gate.active_appends = gate
            .active_appends
            .checked_add(1)
            .ok_or_else(|| invalid("active append count overflow"))?;
        Ok(EnteredAppend {
            shared: self.clone(),
        })
    }

    fn enter(&self) -> Result<Operation<'_>, WalError> {
        let mut gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            if gate.state != State::Open {
                return Err(WalError::Closed);
            }
            if gate.failed {
                return Err(WalError::Failed);
            }
            if let Some(resources) = &gate.resources {
                if resources.failed {
                    return Err(WalError::Failed);
                }
                return Ok(Operation {
                    shared: self,
                    resources: gate.resources.take(),
                });
            }
            gate = self.changed.wait(gate).unwrap_or_else(|p| p.into_inner());
        }
    }
}

fn io_error(operation: &'static str, source: io::Error) -> WalError {
    WalError::Io { operation, source }
}
fn version(format: &'static str, v: u32) -> Result<(), WalError> {
    if v != 1 {
        Err(WalError::UnsupportedVersion {
            format,
            version: v.into(),
        })
    } else {
        Ok(())
    }
}
fn mapping_key(id: &LogIdentity, config: &WalConfig) -> Result<Vec<u8>, WalError> {
    let size = (id.table_id.len() as u64)
        .saturating_add(id.history_epoch.len() as u64)
        .saturating_add(9);
    limit("identity bytes", size, config.max_record_bytes)?;
    let mut key = vec![b'h'];
    for part in [&id.table_id, &id.history_epoch] {
        key.extend_from_slice(&(part.len() as u32).to_le_bytes());
        key.extend_from_slice(part.as_bytes());
    }
    Ok(key)
}
fn put<T: Serialize>(
    batch: &mut LogBatch,
    group: u64,
    key: &[u8],
    value: &T,
    config: &WalConfig,
) -> Result<(), WalError> {
    batch
        .put(
            group,
            key.to_vec(),
            codec::json(value, config.max_record_bytes)?,
        )
        .map_err(|e| backend::error("encode control value", e))
}
fn get<T: serde::de::DeserializeOwned>(
    engine: &Backend,
    group: u64,
    key: &[u8],
    config: &WalConfig,
) -> Result<T, WalError> {
    let bytes = engine
        .get(group, key)
        .ok_or_else(|| corrupt("missing control metadata"))?;
    codec::parse_json(&bytes, config)
}
fn check_indexes(engine: &Backend, history: &History) -> Result<(), WalError> {
    if history.metadata.retired
        && history.metadata.reclaimed_through != history.metadata.last_revision
    {
        return Err(corrupt("retired history coverage"));
    }
    let last = history.metadata.last_revision;
    let reclaimed = history.metadata.reclaimed_through;
    if reclaimed > last {
        return Err(corrupt("reclaimed prefix exceeds durable end"));
    }
    let expected_last = if last == reclaimed { None } else { Some(last) };
    let expected_first = if last == reclaimed {
        None
    } else {
        Some(reclaimed + 1)
    };
    if engine.last_index(history.group) != expected_last
        || engine.first_index(history.group) != expected_first
    {
        return Err(corrupt("history metadata and backend index range disagree"));
    }
    Ok(())
}

/// State-dependent checks retained after the original rows have been encoded.
pub(super) struct RecordBinding {
    pub(super) revision: u64,
    pub(super) schema_version: u64,
    pub(super) definition: Option<SchemaDefinition>,
}

/// Checked envelopes retain schema bindings, but do not retain raw input rows.
/// Construction depends only on immutable input and the store's fixed limits.
pub(super) struct PreparedAppend {
    pub(super) identity: LogIdentity,
    pub(super) bindings: Vec<RecordBinding>,
    pub(super) entries: Vec<KivoWalEntry>,
    pub(super) encoded_bytes: u64,
}

enum PendingEncoding {
    Data(codec::PreparedData, OperationResult),
    Schema(DecidedRecord),
}
/// Payload preparation and decision finalization have independent CPU capacity.
pub(super) struct PreparedGroup {
    identity: LogIdentity,
    records: Vec<(RecordBinding, PendingEncoding)>,
    config: WalConfig,
}
impl PreparedGroup {
    pub(super) fn new(input: AppendGroup, config: &WalConfig) -> Result<Self, WalError> {
        codec::identity(&input.identity)?;
        if input.records.is_empty() {
            return Err(invalid("empty append group"));
        }
        limit(
            "group records",
            input.records.len() as u64,
            config.max_group_records as u64,
        )?;
        let mut records = Vec::with_capacity(input.records.len());
        let mut ipc_bytes = 0_u64;
        for record in input.records {
            let binding = RecordBinding {
                revision: record.revision,
                schema_version: record.schema_version,
                definition: match &record.body {
                    RecordBody::Schema { definition } => Some(definition.clone()),
                    _ => None,
                },
            };
            let body = match record.body {
                RecordBody::Data {
                    operation_id,
                    request_digest,
                    result,
                    mutations,
                    payload,
                } => {
                    if result.revision != record.revision {
                        return Err(invalid("record/result revision mismatch"));
                    }
                    PendingEncoding::Data(
                        codec::PreparedData::new(
                            codec::DataInput {
                                identity: input.identity.clone(),
                                schema_version: record.schema_version,
                                operation_id,
                                request_digest,
                                mutations,
                                payload,
                            },
                            config,
                        )?,
                        result,
                    )
                }
                body => PendingEncoding::Schema(DecidedRecord { body, ..record }),
            };
            if let PendingEncoding::Data(data, _) = &body {
                ipc_bytes = ipc_bytes.saturating_add(data.ipc_bytes() as u64);
                limit(
                    "prepared group IPC bytes",
                    ipc_bytes,
                    config.max_group_bytes,
                )?;
            }
            records.push((binding, body));
        }
        Ok(Self {
            identity: input.identity,
            records,
            config: config.clone(),
        })
    }

    pub(super) fn finalize(self) -> Result<PreparedAppend, WalError> {
        let config = &self.config;
        let mut encoded_bytes = 0u64;
        let mut wrapped_bytes = 0u64;
        let mut entries = Vec::with_capacity(self.records.len());
        let mut bindings = Vec::with_capacity(self.records.len());
        for (binding, body) in self.records {
            let bytes = match body {
                PendingEncoding::Data(data, result) => data.finalize(result)?,
                PendingEncoding::Schema(record) => {
                    codec::encode_owned(self.identity.clone(), record, config)?
                }
            };
            encoded_bytes = encoded_bytes
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("group byte overflow"))?;
            limit("group bytes", encoded_bytes, config.max_group_bytes)?;
            // Protobuf adds at most 16 bytes per entry (tag, index, length).
            wrapped_bytes = wrapped_bytes
                .checked_add(bytes.len() as u64 + 16)
                .ok_or_else(|| invalid("backend byte overflow"))?;
            limit("backend entry bytes", wrapped_bytes, i32::MAX as u64)?;
            let mut entry = KivoWalEntry::new();
            entry.index = binding.revision;
            entry.record = bytes;
            entries.push(entry);
            bindings.push(binding);
        }
        Ok(PreparedAppend {
            identity: self.identity,
            bindings,
            entries,
            encoded_bytes,
        })
    }
}

impl PreparedAppend {
    fn new(input: AppendGroup, config: &WalConfig) -> Result<Self, WalError> {
        codec::identity(&input.identity)?;
        if input.records.is_empty() {
            return Err(invalid("empty append group"));
        }
        limit(
            "group records",
            input.records.len() as u64,
            config.max_group_records as u64,
        )?;
        let mut encoded_bytes = 0u64;
        let mut wrapped_bytes = 0u64;
        let mut entries = Vec::with_capacity(input.records.len());
        let mut bindings = Vec::with_capacity(input.records.len());
        for record in input.records {
            let binding = RecordBinding {
                revision: record.revision,
                schema_version: record.schema_version,
                definition: match &record.body {
                    RecordBody::Schema { definition } => Some(definition.clone()),
                    RecordBody::Data { .. } => None,
                },
            };
            let bytes = codec::encode_owned(input.identity.clone(), record, config)?;
            encoded_bytes = encoded_bytes
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| invalid("group byte overflow"))?;
            limit("group bytes", encoded_bytes, config.max_group_bytes)?;
            // Protobuf adds at most 16 bytes per entry (tag, index, length).
            wrapped_bytes = wrapped_bytes
                .checked_add(bytes.len() as u64 + 16)
                .ok_or_else(|| invalid("backend byte overflow"))?;
            limit("backend entry bytes", wrapped_bytes, i32::MAX as u64)?;
            let mut entry = KivoWalEntry::new();
            entry.index = binding.revision;
            entry.record = bytes;
            entries.push(entry);
            bindings.push(binding);
        }
        Ok(Self {
            identity: input.identity,
            bindings,
            entries,
            encoded_bytes,
        })
    }
}

impl WalStore {
    /// Observe shared backend file usage. It includes other histories and backend overhead.
    pub fn observed_bytes(&self) -> Result<u64, WalError> {
        let mut operation = self.shared.enter()?;
        Ok(operation.resources().backend.get_used_size() as u64)
    }

    fn start(config: WalConfig, database_id: String, initialize: bool) -> Result<Self, WalError> {
        config.validate().map_err(|e| invalid(e.to_string()))?;
        if database_id.is_empty() {
            return Err(invalid("empty database identity"));
        }
        limit(
            "database identity bytes",
            database_id.len() as u64,
            config.max_record_bytes,
        )?;
        let path = Path::new(&config.dir);
        let mut new_directory_parents = Vec::new();
        if initialize {
            for directory in path.ancestors().filter(|p| !p.as_os_str().is_empty()) {
                match fs::metadata(directory) {
                    Ok(_) => break,
                    Err(e) if e.kind() == io::ErrorKind::NotFound => {
                        new_directory_parents.push(
                            directory
                                .parent()
                                .filter(|p| !p.as_os_str().is_empty())
                                .unwrap_or(Path::new("."))
                                .to_path_buf(),
                        );
                    }
                    Err(e) => return Err(io_error("inspect WAL parent", e)),
                }
            }
            // The lock file remains after any partial initialization. No retry
            // silently deletes it or starts a new database over partial data.
            fs::create_dir_all(path).map_err(|e| io_error("create WAL directory", e))?;
        } else {
            match fs::metadata(path) {
                Err(e) if e.kind() == io::ErrorKind::NotFound => {
                    return Err(WalError::NotInitialized { path: path.into() });
                }
                Err(e) => return Err(io_error("inspect WAL directory", e)),
                Ok(m) if !m.is_dir() => return Err(invalid("WAL path is not a directory")),
                _ => {}
            }
        }
        let lock_path = path.join(LOCK);
        let existed = lock_path
            .try_exists()
            .map_err(|e| io_error("inspect directory lock", e))?;
        if !initialize && !existed {
            return Err(WalError::NotInitialized { path: path.into() });
        }
        let directory_lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(initialize)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| io_error("open directory lock", e))?;
        directory_lock.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => WalError::Locked { path: path.into() },
            std::fs::TryLockError::Error(e) => io_error("lock WAL directory", e),
        })?;
        let mut has_content = existed;
        let mut has_backend = false;
        for entry in fs::read_dir(path).map_err(|e| io_error("read WAL directory", e))? {
            let entry = entry.map_err(|e| io_error("read WAL directory entry", e))?;
            if entry.file_name() != LOCK {
                has_content = true;
            }
            if entry.path().extension().is_some_and(|ext| ext == "raftlog") {
                has_backend = true;
            }
        }
        if initialize && has_content {
            return Err(WalError::AlreadyInitialized { path: path.into() });
        }
        if !initialize && !has_backend {
            return Err(WalError::NotInitialized { path: path.into() });
        }
        let backend_config = Config {
            dir: config.dir.clone(),
            target_file_size: ReadableSize(config.segment_bytes),
            // Purge is shared across histories; a small segment configuration
            // must not inherit the backend's unrelated default 10 GiB threshold.
            purge_threshold: ReadableSize(config.segment_bytes * 2),
            recovery_mode: RecoveryMode::TolerateTailCorruption,
            recovery_threads: 1,
            batch_compression_threshold: ReadableSize(0),
            enable_log_recycle: false,
            prefill_for_recycle: false,
            ..Config::default()
        };
        let filesystem = Arc::new(super::filesystem::MeasuredFs::default());
        #[cfg(test)]
        let sync_fault = filesystem.fault.clone();
        let engine = Backend::open_with_file_system(backend_config, filesystem)
            .map_err(|e| backend::error("open", e))?;
        let metadata: StoreMetadata;
        let mut histories = HashMap::new();
        if initialize {
            metadata = StoreMetadata {
                format_version: 1,
                database_id,
                next_group_id: 1,
            };
            let mut batch = LogBatch::default();
            put(&mut batch, 0, STORE, &metadata, &config)?;
            backend::write(&engine, &mut batch)?;
            // Persist the new directory entry as well as its synchronized log.
            File::open(path)
                .and_then(|f| f.sync_all())
                .map_err(|e| io_error("sync WAL directory", e))?;
            // create_dir_all can create multiple ancestors. Persist each new
            // directory entry, including the first one in an existing parent.
            for parent in new_directory_parents {
                File::open(parent)
                    .and_then(|f| f.sync_all())
                    .map_err(|e| io_error("sync WAL parent", e))?;
            }
        } else {
            metadata = get(&engine, 0, STORE, &config)?;
            version("store", metadata.format_version)?;
            if metadata.database_id.is_empty() || metadata.next_group_id == 0 {
                return Err(corrupt("invalid store metadata"));
            }
            if metadata.database_id != database_id {
                return Err(WalError::DatabaseIdentityMismatch {
                    expected: database_id,
                    actual: metadata.database_id,
                });
            }
            let groups = engine.raft_groups();

            let mut expected_keys = HashSet::new();
            for group in groups.into_iter().filter(|g| *g != 0) {
                if group >= metadata.next_group_id {
                    return Err(corrupt("invalid allocated group"));
                }
                let h: HistoryMetadata = get(&engine, group, HISTORY, &config)?;
                version("history", h.format_version)?;
                codec::identity(&h.identity)
                    .map_err(|_| corrupt("empty stored history identity"))?;
                codec::schema(&h.initial_schema).map_err(|e| match e {
                    WalError::InvalidInput { .. } => corrupt("invalid initial schema"),
                    e => e,
                })?;
                let key = mapping_key(&h.identity, &config)?;
                let mapping: Mapping = get(&engine, 0, &key, &config)?;
                version("mapping", mapping.format_version)?;
                if mapping.group_id != group || !expected_keys.insert(key) {
                    return Err(corrupt("invalid or repeated history mapping"));
                }
                let history = History {
                    group,
                    metadata: h,
                    state: HistoryState::NeedsRecovery,
                    schemas: HashMap::new(),
                };
                check_indexes(&engine, &history)?;
                histories.insert(history.metadata.identity.clone(), history);
            }
            limit(
                "active histories",
                histories.values().filter(|h| !h.metadata.retired).count() as u64,
                config.max_open_logs as u64,
            )?;
            // Control metadata only: no second scan of business records.
            let mut mapping_error = false;
            engine
                .scan_raw_messages(0, None, None, false, |key, _| {
                    if key != STORE && !expected_keys.remove(key) {
                        mapping_error = true;
                    }
                    true
                })
                .map_err(|e| backend::error("scan mappings", e))?;
            if mapping_error
                || !expected_keys.is_empty()
                || metadata.next_group_id != histories.len() as u64 + 1
                || engine.first_index(0).is_some()
            {
                return Err(corrupt("inconsistent control mappings"));
            }
        }
        let engine = Arc::new(engine);
        let reader = backend::ReadLane::new(engine.clone())?;
        Ok(Self {
            shared: Arc::new(Shared {
                #[cfg(test)]
                sync_fault,
                config,
                gate: Mutex::new(Gate {
                    state: State::Open,
                    active_appends: 0,
                    executor_claimed: false,
                    failed: false,
                    resources: Some(Resources {
                        backend: engine,
                        reader,
                        directory_lock,
                        metadata,
                        histories,
                        failed: false,
                        #[cfg(test)]
                        fail_after_write: false,
                    }),
                    close_error: None,
                }),
                changed: Condvar::new(),
            }),
        })
    }
}

impl WalStore {
    pub(super) fn execution_config(&self) -> WalConfig {
        self.shared.config.clone()
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.shared
            .gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .failed
    }

    pub(super) fn fail_executor(&self) {
        self.shared
            .gate
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .failed = true;
        self.shared.changed.notify_all();
    }

    #[cfg(test)]
    pub(crate) fn fail_next_write(&self) {
        self.shared.enter().unwrap().resources().fail_after_write = true;
    }

    pub(super) fn claim_executor(&self) -> Result<WalConfig, WalError> {
        let mut gate = self.shared.gate.lock().unwrap_or_else(|e| e.into_inner());
        if gate.state != State::Open {
            return Err(WalError::Closed);
        }
        if gate.executor_claimed {
            return Err(WalError::Conflict {
                reason: "WAL executor already claimed".into(),
            });
        }
        gate.executor_claimed = true;
        Ok(self.shared.config.clone())
    }

    pub(super) fn admit_append(&self) -> Result<EnteredAppend, WalError> {
        self.shared.enter_append()
    }

    #[cfg(test)]
    pub(crate) fn sync_fault(&self) -> Arc<super::filesystem::SyncFault> {
        self.shared.sync_fault.clone()
    }

    pub(super) fn append_prepared(
        &self,
        entered: &EnteredAppend,
        prepared: PreparedAppend,
    ) -> Result<DurableReceipt, AppendError> {
        let rejected = |source| AppendError::Rejected {
            source: Box::new(source),
        };
        let wait = std::time::Instant::now();
        let mut operation = entered.lease().map_err(rejected)?;
        super::measure::update(|m| m.lease_wait = wait.elapsed());
        let framing = std::time::Instant::now();
        let r = operation.resources();
        let config = &self.shared.config;
        let prepared = (|| {
            let history =
                r.histories
                    .get(&prepared.identity)
                    .ok_or_else(|| WalError::HistoryNotFound {
                        identity: prepared.identity.clone(),
                    })?;
            if history.metadata.retired {
                return Err(WalError::Conflict {
                    reason: "retired history".into(),
                });
            }
            match history.state {
                HistoryState::Ready => {}
                HistoryState::RecoveryFailed => {
                    return Err(WalError::RecoveryFailed {
                        identity: prepared.identity.clone(),
                    });
                }
                _ => {
                    return Err(WalError::RecoveryRequired {
                        identity: prepared.identity.clone(),
                    });
                }
            }
            let mut schemas = history.schemas.clone();
            let mut last = history.metadata.last_revision;
            for record in &prepared.bindings {
                let expected = last
                    .checked_add(1)
                    .ok_or_else(|| invalid("revision overflow"))?;
                if record.revision != expected {
                    return Err(WalError::RevisionMismatch {
                        identity: prepared.identity.clone(),
                        expected,
                        actual: record.revision,
                    });
                }
                codec::apply_schema_binding(
                    &mut schemas,
                    record.schema_version,
                    record.definition.as_ref(),
                )?;
                last = record.revision;
            }
            let mut metadata = history.metadata.clone();
            metadata.last_revision = last;
            let mut batch = LogBatch::default();
            batch
                .add_entries::<Entries>(history.group, &prepared.entries)
                .map_err(|e| backend::error("encode entries", e))?;
            put(&mut batch, history.group, HISTORY, &metadata, config)?;
            // The public upstream bound includes control metadata and footer.
            // Reject before write; never infer backend size from envelopes alone.
            limit(
                "backend framed bytes",
                batch.approximate_size() as u64,
                i32::MAX as u64,
            )?;
            super::measure::update(|m| {
                m.framing = framing.elapsed();
                m.entry_copy_bytes = prepared.encoded_bytes;
                m.framed_bytes = batch.approximate_size() as u64;
            });
            let receipt = DurableReceipt {
                identity: prepared.identity.clone(),
                first_revision: prepared.bindings[0].revision,
                last_revision: last,
                record_count: prepared.bindings.len(),
                encoded_bytes: prepared.encoded_bytes,
            };
            Ok((batch, metadata, schemas, receipt))
        })();
        let (mut batch, metadata, schemas, receipt) = prepared.map_err(rejected)?;
        let backend_start = std::time::Instant::now();
        let result = r.write(&mut batch);
        super::measure::update(|m| m.backend = backend_start.elapsed());
        if let Err(source) = result {
            r.failed = true;
            return Err(AppendError::OutcomeUnknown {
                identity: receipt.identity,
                first_revision: receipt.first_revision,
                last_revision: receipt.last_revision,
                source: Box::new(source),
            });
        }
        let history = r
            .histories
            .get_mut(&receipt.identity)
            .expect("validated history under exclusive operation");
        history.metadata = metadata;
        history.schemas = schemas;
        Ok(receipt)
    }
}

impl WalStore {
    /// Snapshot known mappings without creating a missing history. Ordinary
    /// startup uses this only after the backend has validated local metadata.
    pub fn histories(&self) -> Result<Vec<WalHistory>, WalError> {
        let mut operation = self.shared.enter()?;
        Ok(operation
            .resources()
            .histories
            .values()
            .map(|h| WalHistory {
                identity: h.metadata.identity.clone(),
                initial_schema: h.metadata.initial_schema.clone(),
                last_revision: h.metadata.last_revision,
                reclaimed_through: h.metadata.reclaimed_through,
                retired: h.metadata.retired,
            })
            .collect())
    }
}

impl WalStorage for WalStore {
    type Reader = WalRecoveryReader;

    fn initialize(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        Self::start(config, database_id, true)
    }

    fn open(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        Self::start(config, database_id, false)
    }

    fn create_history(
        &self,
        identity: LogIdentity,
        initial_schema: SchemaDefinition,
    ) -> Result<(), WalError> {
        let mut operation = self.shared.enter()?;
        let r = operation.resources();
        codec::identity(&identity)?;
        codec::schema(&initial_schema)?;
        if let Some(history) = r.histories.get(&identity) {
            if history.metadata.retired {
                return Err(WalError::Conflict {
                    reason: "history identity is retired forever".into(),
                });
            }
            if history.metadata.initial_schema != initial_schema {
                return Err(WalError::Conflict {
                    reason: "different initial schema".into(),
                });
            }
            return Ok(());
        }
        let config = &self.shared.config;
        limit(
            "histories",
            r.histories.values().filter(|h| !h.metadata.retired).count() as u64 + 1,
            config.max_open_logs as u64,
        )?;
        let group = r.metadata.next_group_id;
        let mut metadata = r.metadata.clone();
        metadata.next_group_id = group
            .checked_add(1)
            .ok_or_else(|| invalid("group identity overflow"))?;
        let history_metadata = HistoryMetadata {
            format_version: 1,
            identity: identity.clone(),
            initial_schema: initial_schema.clone(),
            last_revision: 0,
            reclaimed_through: 0,
            retired: false,
        };
        let mut batch = LogBatch::default();
        put(
            &mut batch,
            0,
            &mapping_key(&identity, config)?,
            &Mapping {
                format_version: 1,
                group_id: group,
            },
            config,
        )?;
        put(&mut batch, 0, STORE, &metadata, config)?;
        put(&mut batch, group, HISTORY, &history_metadata, config)?;
        if let Err(error) = r.write(&mut batch) {
            r.failed = true;
            return Err(error);
        }
        r.metadata = metadata;
        r.histories.insert(
            identity,
            History {
                group,
                metadata: history_metadata,
                state: HistoryState::Ready,
                schemas: HashMap::from([(1, initial_schema)]),
            },
        );
        Ok(())
    }

    fn append_group(&self, group: AppendGroup) -> Result<DurableReceipt, AppendError> {
        let rejected = |source| AppendError::Rejected {
            source: Box::new(source),
        };
        let entered = self.shared.enter_append().map_err(rejected)?;
        let prepared = PreparedAppend::new(group, &self.shared.config).map_err(rejected)?;
        self.append_prepared(&entered, prepared)
    }

    fn recover(&self, baseline: RecoveryBaseline) -> Result<Self::Reader, WalError> {
        let mut operation = self.shared.enter()?;
        let r = operation.resources();
        let id = baseline.checkpoint.identity;
        codec::identity(&id)?;
        let history = r
            .histories
            .get_mut(&id)
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: id.clone(),
            })?;
        if history.metadata.retired {
            return Err(WalError::Conflict {
                reason: "retired history".into(),
            });
        }
        match history.state {
            HistoryState::NeedsRecovery => {}
            HistoryState::RecoveryFailed => return Err(WalError::RecoveryFailed { identity: id }),
            _ => {
                return Err(WalError::Conflict {
                    reason: "history is ready or has an active recovery reader".into(),
                });
            }
        }
        check_indexes(&r.backend, history)?;
        let end = history.metadata.last_revision;
        let checkpoint = baseline.checkpoint.revision;
        if checkpoint < history.metadata.reclaimed_through {
            return Err(corrupt("checkpoint does not cover reclaimed WAL"));
        }
        if checkpoint > end {
            return Err(WalError::RevisionMismatch {
                identity: id,
                expected: end,
                actual: checkpoint,
            });
        }
        let mut schemas = HashMap::new();
        if checkpoint == 0 {
            schemas.insert(1, history.metadata.initial_schema.clone());
        }
        if checkpoint != 0 && baseline.schemas.is_empty() {
            return Err(invalid("nonzero checkpoint requires schema snapshots"));
        }
        for snapshot in baseline.schemas {
            if snapshot.version == 0 {
                return Err(invalid("zero baseline schema version"));
            }
            codec::schema(&snapshot.definition)?;
            if snapshot.version == 1 && snapshot.definition != history.metadata.initial_schema {
                return Err(invalid("baseline conflicts with initial schema"));
            }
            codec::json(&snapshot.definition, self.shared.config.max_record_bytes)?;
            if let Some(old) = schemas.insert(snapshot.version, snapshot.definition.clone())
                && old != snapshot.definition
            {
                return Err(invalid("conflicting baseline schemas"));
            }
        }
        let session = Arc::new(());
        history.state = HistoryState::Recovering(session.clone());
        Ok(WalRecoveryReader {
            shared: Arc::downgrade(&self.shared),
            identity: id,
            checkpoint,
            end,
            delivered: checkpoint,
            schemas,
            failed: false,
            summary: None,
            session,
            confirmed: false,
        })
    }

    fn finish_recovery(&self, mut reader: Self::Reader) -> Result<RecoverySummary, WalError> {
        // Validate the owner before acquiring any operation lease. A rejected
        // cursor is dropped against its own store, never under this store's lease.
        if !Weak::ptr_eq(&reader.shared, &Arc::downgrade(&self.shared)) {
            return Err(WalError::Conflict {
                reason: "recovery reader belongs to another store instance".into(),
            });
        }
        let mut operation = self.shared.enter()?;
        let history = operation
            .resources()
            .histories
            .get_mut(&reader.identity)
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: reader.identity.clone(),
            })?;
        if reader.failed {
            return Err(WalError::RecoveryFailed {
                identity: reader.identity.clone(),
            });
        }
        if !history.state.owns_session(&reader.session) {
            return Err(WalError::Conflict {
                reason: "recovery session is no longer active".into(),
            });
        }
        let summary = reader.summary.take().ok_or_else(|| WalError::Conflict {
            reason: "recovery reader has not reached successful EOF".into(),
        })?;
        history.schemas = std::mem::take(&mut reader.schemas);
        history.state = HistoryState::Ready;
        reader.confirmed = true;
        // On every return path the local lease drops before the reader parameter.
        // Its Drop may need a fresh lease to abandon an unconfirmed session.
        Ok(summary)
    }

    fn reclaim(&self, boundary: ReclaimBoundary) -> Result<ReclaimReport, WalError> {
        let mut operation = self.shared.enter()?;
        let r = operation.resources();
        let token = boundary.safe_through;
        let h = r
            .histories
            .get(&token.identity)
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: token.identity.clone(),
            })?;
        if !matches!(h.state, HistoryState::Ready) {
            return Err(WalError::Conflict {
                reason: "reclaim requires finished recovery".into(),
            });
        }
        if token.revision > h.metadata.last_revision {
            return Err(invalid("reclaim exceeds durable coverage"));
        }
        if token.revision <= h.metadata.reclaimed_through {
            return Ok(ReclaimReport {
                reclaimed_through: RevisionToken {
                    identity: token.identity,
                    revision: h.metadata.reclaimed_through,
                },
            });
        }
        let index = token
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("reclaim boundary overflow"))?;
        let mut metadata = h.metadata.clone();
        metadata.reclaimed_through = token.revision;
        let mut batch = LogBatch::default();
        batch.add_command(h.group, raft_engine::Command::Compact { index });
        put(&mut batch, h.group, HISTORY, &metadata, &self.shared.config)?;
        #[cfg(test)]
        crate::write::recovery_crashpoint("before_reclaim");
        if let Err(e) = r.write(&mut batch) {
            // A returned write error can follow application. Reopen validates the
            // atomic command/metadata pair; never retry with stale in-memory state.
            r.failed = true;
            return Err(e);
        }
        #[cfg(test)]
        crate::write::recovery_crashpoint("after_reclaim");
        r.histories
            .get_mut(&token.identity)
            .expect("leased history")
            .metadata = metadata;
        Ok(ReclaimReport {
            reclaimed_through: token,
        })
    }

    fn retire_history(&self, identity: LogIdentity) -> Result<(), WalError> {
        let mut operation = self.shared.enter()?;
        let r = operation.resources();
        let h = r
            .histories
            .get(&identity)
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: identity.clone(),
            })?;
        if h.metadata.retired {
            return Ok(());
        }
        if matches!(h.state, HistoryState::Recovering(_)) {
            return Err(WalError::Conflict {
                reason: "retirement conflicts with recovery".into(),
            });
        }
        let mut metadata = h.metadata.clone();
        metadata.retired = true;
        metadata.reclaimed_through = metadata.last_revision;
        let mut batch = LogBatch::default();
        if metadata.last_revision > 0 {
            batch.add_command(
                h.group,
                raft_engine::Command::Compact {
                    index: metadata
                        .last_revision
                        .checked_add(1)
                        .ok_or_else(|| invalid("retirement revision overflow"))?,
                },
            );
        }
        put(&mut batch, h.group, HISTORY, &metadata, &self.shared.config)?;
        if let Err(e) = r.write(&mut batch) {
            r.failed = true;
            return Err(e);
        }
        r.histories
            .get_mut(&identity)
            .expect("leased history")
            .metadata = metadata;
        Ok(())
    }

    fn purge(&self) -> Result<PurgeReport, WalError> {
        let mut operation = self.shared.enter()?;
        let r = operation.resources();
        let before = r.backend.get_used_size() as u64;
        // Backend rewrites live entries and control metadata across ALL groups.
        // Suggested compaction group IDs are not caller authorization.
        r.backend
            .purge_expired_files()
            .map_err(|e| backend::error("purge", e))?;
        Ok(PurgeReport {
            observed_bytes_before: before,
            observed_bytes_after: r.backend.get_used_size() as u64,
        })
    }

    fn close(&self) -> Result<(), WalError> {
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        if gate.state != State::Open {
            while gate.state == State::Closing {
                gate = self
                    .shared
                    .changed
                    .wait(gate)
                    .unwrap_or_else(|p| p.into_inner());
            }
            return close_result(&gate.close_error);
        }
        gate.state = State::Closing;
        self.shared.changed.notify_all();
        while gate.resources.is_none() || gate.active_appends != 0 {
            gate = self
                .shared
                .changed
                .wait(gate)
                .unwrap_or_else(|p| p.into_inner());
        }
        let resources = gate.resources.take().expect("close owns idle resources");
        drop(gate);
        let Resources {
            backend,
            reader,
            directory_lock,
            histories,
            ..
        } = resources;
        drop(reader);
        drop(backend);
        drop(histories);
        // Backend destruction has no fallible API. Its close errors are
        // logged upstream. The directory lock has an explicit fallible release.
        let error = directory_lock.unlock().err().map(Arc::new);
        drop(directory_lock);
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        gate.close_error = error;
        gate.state = State::Closed;
        self.shared.changed.notify_all();
        close_result(&gate.close_error)
    }
}

fn close_result(error: &Option<Arc<io::Error>>) -> Result<(), WalError> {
    match error {
        Some(error) => Err(WalError::Backend {
            operation: "close",
            source: Box::new(error.clone()),
        }),
        None => Ok(()),
    }
}

impl RecoveryReader for WalRecoveryReader {
    fn next(&mut self) -> Result<Option<DecidedRecord>, WalError> {
        let shared = self.shared.upgrade().ok_or(WalError::Closed)?;
        let mut operation = shared.enter()?;
        let r = operation.resources();
        if self.failed {
            return Err(WalError::RecoveryFailed {
                identity: self.identity.clone(),
            });
        }
        let history = r
            .histories
            .get_mut(&self.identity)
            .expect("reader owns an existing history");
        if !history.state.owns_session(&self.session) {
            return Err(WalError::Conflict {
                reason: "recovery session is no longer active".into(),
            });
        }
        if self.summary.is_some() {
            return Ok(None);
        }
        if self.delivered == self.end {
            self.summary = Some(RecoverySummary {
                identity: self.identity.clone(),
                checkpoint_revision: self.checkpoint,
                recovered_revision: self.end,
                replayed_records: self.end - self.checkpoint,
            });
            return Ok(None);
        }
        let revision = self.delivered + 1; // delivered < end, so this cannot overflow.
        let outcome = (|| {
            let entry =
                r.reader
                    .read(history.group, revision)?
                    .ok_or_else(|| WalError::Corruption {
                        identity: Some(self.identity.clone()),
                        revision: Some(revision),
                        reason: "missing revision in recovery range".into(),
                    })?;
            if entry.index != revision {
                return Err(WalError::RevisionMismatch {
                    identity: self.identity.clone(),
                    expected: revision,
                    actual: entry.index,
                });
            }
            let record = codec::decode(&self.identity, revision, &entry.record, &shared.config)?;
            codec::apply_schema(&mut self.schemas, &record).map_err(|_| WalError::Corruption {
                identity: Some(self.identity.clone()),
                revision: Some(revision),
                reason: "unknown or conflicting schema in recovery".into(),
            })?;
            Ok(record)
        })();
        match outcome {
            Ok(record) => {
                self.delivered = revision;
                Ok(Some(record))
            }
            Err(error) => {
                self.failed = true;
                history.state = HistoryState::RecoveryFailed;
                if matches!(error, WalError::Backend { .. } | WalError::Io { .. }) {
                    r.failed = true;
                }
                Err(error)
            }
        }
    }

    fn summary(&self) -> Option<&RecoverySummary> {
        self.summary.as_ref()
    }
}
impl Drop for WalRecoveryReader {
    fn drop(&mut self) {
        if self.confirmed || self.failed {
            return;
        }
        if let Some(shared) = self.shared.upgrade()
            && let Ok(mut operation) = shared.enter()
            && let Some(history) = operation.resources().histories.get_mut(&self.identity)
            && history.state.owns_session(&self.session)
        {
            history.state = HistoryState::NeedsRecovery;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::ordered_tests::ordered_record;
    use crate::wal::tests::{
        append, baseline, config, definition, fixtures, identity, result_only,
    };

    #[test]
    fn preparation_progresses_without_write_lease_and_close_drains_entered_call() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = Arc::new(WalStore::initialize(config.clone(), "db".into()).unwrap());
        store.create_history(identity(), definition(1)).unwrap();
        let busy = store.shared.enter().unwrap();
        let (ready, prepared) = std::sync::mpsc::channel();
        let writer = {
            let store = store.clone();
            std::thread::spawn(move || {
                let entered = store.shared.enter_append().unwrap();
                let group = PreparedAppend::new(
                    AppendGroup {
                        identity: identity(),
                        records: vec![ordered_record(1, true)],
                    },
                    &store.shared.config,
                )
                .unwrap();
                ready.send(group.encoded_bytes).unwrap();
                store.append_prepared(&entered, group)
            })
        };
        // The exclusive operation is still held. Full IPC/envelope preparation
        // must finish before that operation releases its write turn.
        assert!(
            prepared
                .recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
                > 0
        );
        let closer = {
            let store = store.clone();
            std::thread::spawn(move || store.close())
        };
        let mut gate = store.shared.gate.lock().unwrap();
        while gate.state == State::Open {
            gate = store.shared.changed.wait(gate).unwrap();
        }
        assert_eq!(gate.active_appends, 1);
        drop(gate);
        assert!(!closer.is_finished());
        assert!(matches!(append(&store, vec![result_only(2, 1)]),
            Err(AppendError::Rejected { source }) if matches!(*source, WalError::Closed)));
        drop(busy);
        assert_eq!(writer.join().unwrap().unwrap().last_revision, 1);
        closer.join().unwrap().unwrap();
        let reopened = WalStore::open(config, "db".into()).unwrap();
        let mut reader = reopened.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), ordered_record(1, true));
        assert!(reader.next().unwrap().is_none());
        reopened.finish_recovery(reader).unwrap();
        reopened.close().unwrap();
    }

    #[test]
    fn prepared_group_rechecks_revision_before_backend_mutation() {
        let directory = tempfile::tempdir().unwrap();
        let store = WalStore::initialize(config(&directory), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let entered = store.shared.enter_append().unwrap();
        let prepared = PreparedAppend::new(
            AppendGroup {
                identity: identity(),
                records: vec![ordered_record(1, false)],
            },
            &store.shared.config,
        )
        .unwrap();
        append(&store, vec![result_only(1, 1)]).unwrap();
        assert!(matches!(store.append_prepared(&entered, prepared),
            Err(AppendError::Rejected { source }) if matches!(*source,
                WalError::RevisionMismatch { expected: 2, actual: 1, .. })));
        drop(entered);
        append(&store, vec![result_only(2, 1)]).unwrap();
        store.close().unwrap();
    }

    #[test]
    fn prepared_group_rechecks_retirement_and_unknown_retirement_reopens_sealed() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = config(&dir);
        let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let entered = store.shared.enter_append().unwrap();
        let prepared = PreparedAppend::new(
            AppendGroup {
                identity: identity(),
                records: vec![ordered_record(1, false)],
            },
            &store.shared.config,
        )
        .unwrap();
        store.retire_history(identity()).unwrap();
        assert!(
            matches!(store.append_prepared(&entered, prepared), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Conflict { .. }))
        );
        drop(entered);
        store.close().unwrap();
        let store = WalStore::open(cfg, "db".into()).unwrap();
        assert!(store.histories().unwrap()[0].retired);
        store.close().unwrap();
        let second = tempfile::tempdir().unwrap();
        let cfg = config(&second);
        let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        append(&store, vec![result_only(1, 1)]).unwrap();
        store.fail_next_write();
        assert!(store.retire_history(identity()).is_err());
        store.close().unwrap();
        let store = WalStore::open(cfg, "db".into()).unwrap();
        let h = &store.histories().unwrap()[0];
        assert!(h.retired);
        assert_eq!(h.reclaimed_through, 1);
        store.retire_history(identity()).unwrap();
        assert!(store.recover(baseline(1)).is_err());
        store.close().unwrap();
    }

    #[test]
    fn mixed_envelope_history_recovers_in_order_and_can_continue() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let records = fixtures();
        // Seed real raft-engine entries with the historical encoder. This is
        // test-only storage setup; production append cannot submit raw bytes.
        {
            let mut op = store.shared.enter().unwrap();
            let r = op.resources();
            let history = r.histories.get_mut(&identity()).unwrap();
            let entries: Vec<_> = records
                .iter()
                .map(|record| {
                    let mut entry = KivoWalEntry::new();
                    entry.index = record.revision;
                    entry.record = codec::encode_v1(&identity(), record, &config).unwrap();
                    entry
                })
                .collect();
            history.metadata.last_revision = 3;
            let mut batch = LogBatch::default();
            batch
                .add_entries::<Entries>(history.group, &entries)
                .unwrap();
            put(
                &mut batch,
                history.group,
                HISTORY,
                &history.metadata,
                &config,
            )
            .unwrap();
            backend::write(&r.backend, &mut batch).unwrap();
        }
        store.close().unwrap();
        let store = WalStore::open(config.clone(), "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        for record in &records {
            assert_eq!(reader.next().unwrap().as_ref(), Some(record));
        }
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        let mut ordered = ordered_record(4, true);
        ordered.schema_version = 2;
        append(&store, vec![ordered.clone()]).unwrap();
        store.close().unwrap();

        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        for record in records.into_iter().chain([ordered]) {
            assert_eq!(reader.next().unwrap().unwrap(), record);
        }
        assert!(reader.next().unwrap().is_none());
        assert_eq!(store.finish_recovery(reader).unwrap().recovered_revision, 4);
        append(&store, vec![result_only(5, 2)]).unwrap();
        store.close().unwrap();
    }

    #[test]
    fn unknown_ordered_group_recovers_exact_atomic_records() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        let records = vec![ordered_record(1, false), ordered_record(2, true)];
        store.shared.enter().unwrap().resources().fail_after_write = true;
        assert!(matches!(append(&store, records.clone()),
            Err(AppendError::OutcomeUnknown { identity: id, first_revision: 1, last_revision: 2, .. }) if id == identity()));
        assert!(matches!(append(&store, vec![result_only(3, 1)]),
            Err(AppendError::Rejected { source }) if matches!(*source, WalError::Failed)));
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        for original in records {
            assert_eq!(reader.next().unwrap().unwrap(), original);
        }
        assert!(reader.next().unwrap().is_none());
        assert_eq!(store.finish_recovery(reader).unwrap().recovered_revision, 2);
        append(&store, vec![result_only(3, 1)]).unwrap();
        store.close().unwrap();
    }

    #[test]
    fn unknown_completion_fails_store_and_preserves_original_record() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        store.shared.enter().unwrap().resources().fail_after_write = true;
        let error = append(&store, vec![result_only(1, 1)]).unwrap_err();
        match error {
            AppendError::OutcomeUnknown {
                first_revision,
                last_revision,
                source,
                ..
            } => {
                assert_eq!((first_revision, last_revision), (1, 1));
                let WalError::Backend { source, .. } = *source else {
                    panic!("backend source missing")
                };
                assert!(source.downcast_ref::<raft_engine::Error>().is_some());
            }
            other => panic!("wrong outcome: {other}"),
        }
        assert!(
            matches!(append(&store, vec![result_only(2, 1)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Failed))
        );
        assert!(matches!(
            store.create_history(identity(), definition(1)),
            Err(WalError::Failed)
        ));
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), result_only(1, 1));
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        append(&store, vec![result_only(2, 1)]).unwrap();
        store.close().unwrap();
    }

    #[test]
    fn complete_corrupt_entry_fails_recovery_without_eof() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        // Write valid physical framing around a damaged logical entry. This is
        // logical corruption, not an incomplete backend tail simulation.
        {
            let mut op = store.shared.enter().unwrap();
            let r = op.resources();
            let history = r.histories.get_mut(&identity()).unwrap();
            let mut entry = KivoWalEntry::new();
            entry.index = 1;
            entry.record = codec::encode(&identity(), &result_only(1, 1), &config).unwrap();
            entry.record[24] ^= 1;
            history.metadata.last_revision = 1;
            let mut batch = LogBatch::default();
            batch
                .add_entries::<Entries>(history.group, &[entry])
                .unwrap();
            put(
                &mut batch,
                history.group,
                HISTORY,
                &history.metadata,
                &config,
            )
            .unwrap();
            backend::write(&r.backend, &mut batch).unwrap();
        }
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert!(matches!(reader.next(), Err(WalError::Corruption { .. })));
        assert!(reader.summary().is_none());
        assert!(matches!(
            reader.next(),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(
            store.recover(baseline(0)),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(
            matches!(append(&store, vec![result_only(2, 1)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryFailed { .. }))
        );
        store.close().unwrap();
    }

    #[test]
    fn missing_revision_during_replay_fails_without_eof() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        append(&store, fixtures()).unwrap();
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert_eq!(reader.next().unwrap().unwrap(), fixtures()[0]);
        // Test-only removal after the reader captures its range forces a
        // missing next entry while revision 3 still exists. This is a logical
        // read fault, not a physical tail-write simulation or public reclaim.
        {
            let mut operation = store.shared.enter().unwrap();
            let r = operation.resources();
            let group = r.histories[&identity()].group;
            let mut batch = LogBatch::default();
            batch.add_command(group, raft_engine::Command::Compact { index: 3 });
            backend::write(&r.backend, &mut batch).unwrap();
            assert!(r.backend.get_entry::<Entries>(group, 2).unwrap().is_none());
            assert!(r.backend.get_entry::<Entries>(group, 3).unwrap().is_some());
        }
        assert!(matches!(reader.next(), Err(WalError::Corruption {
            identity: Some(id), revision: Some(2), ..
        }) if id == identity()));
        assert!(reader.summary().is_none());
        assert!(matches!(
            reader.next(),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::RecoveryFailed { .. })
        ));
        assert!(matches!(append(&store, vec![result_only(4, 2)]),
            Err(AppendError::Rejected { source }) if matches!(*source, WalError::RecoveryFailed { .. })));
        store.close().unwrap();
    }

    #[test]
    fn concurrent_close_stops_admission_and_waits_for_active_call() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = Arc::new(WalStore::initialize(config.clone(), "db".into()).unwrap());
        store.create_history(identity(), definition(1)).unwrap();
        append(&store, fixtures()).unwrap();
        let active = store.shared.enter().unwrap();
        let closer = {
            let store = store.clone();
            std::thread::spawn(move || store.close())
        };
        // Wait for the close transition, without a clock or sleep.
        let mut gate = store.shared.gate.lock().unwrap();
        while gate.state == State::Open {
            gate = store.shared.changed.wait(gate).unwrap();
        }
        assert!(matches!(gate.state, State::Closing));
        drop(gate);
        assert!(
            matches!(append(&store, vec![result_only(4, 2)]), Err(AppendError::Rejected { source }) if matches!(*source, WalError::Closed))
        );
        let second = {
            let store = store.clone();
            std::thread::spawn(move || store.close())
        };
        drop(active);
        closer.join().unwrap().unwrap();
        second.join().unwrap().unwrap();
        let reopened = WalStore::open(config, "db".into()).unwrap();
        reopened.close().unwrap();
    }

    #[test]
    fn competing_appends_cannot_overwrite_a_revision() {
        let directory = tempfile::tempdir().unwrap();
        let store = Arc::new(WalStore::initialize(config(&directory), "db".into()).unwrap());
        store.create_history(identity(), definition(1)).unwrap();
        let start = Arc::new(std::sync::Barrier::new(3));
        let threads: Vec<_> = (0..2)
            .map(|_| {
                let (store, start) = (store.clone(), start.clone());
                std::thread::spawn(move || {
                    start.wait();
                    append(&store, vec![result_only(1, 1)])
                })
            })
            .collect();
        start.wait();
        let results: Vec<_> = threads.into_iter().map(|t| t.join().unwrap()).collect();
        assert_eq!(results.iter().filter(|r| r.is_ok()).count(), 1);
        assert!(results.iter().any(|r| matches!(r, Err(AppendError::Rejected { source }) if matches!(**source, WalError::RevisionMismatch { .. }))));
        store.close().unwrap();
    }
    #[test]
    fn stale_session_cannot_confirm_or_abandon_current_recovery() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        append(&store, fixtures()).unwrap();
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut stale = store.recover(baseline(0)).unwrap();
        while stale.next().unwrap().is_some() {}
        // Inject a superseded session to verify the private token guard. Public
        // readers cannot be cloned or superseded while they remain active.
        store
            .shared
            .enter()
            .unwrap()
            .resources()
            .histories
            .get_mut(&identity())
            .unwrap()
            .state = HistoryState::NeedsRecovery;
        let mut current = store.recover(baseline(0)).unwrap();
        assert!(matches!(stale.next(), Err(WalError::Conflict { .. })));
        assert!(matches!(
            store.finish_recovery(stale),
            Err(WalError::Conflict { .. })
        ));
        assert!(matches!(
            store.recover(baseline(0)),
            Err(WalError::Conflict { .. })
        ));
        while current.next().unwrap().is_some() {}
        store.finish_recovery(current).unwrap();
        append(&store, vec![result_only(4, 2)]).unwrap();
        store.close().unwrap();
    }

    #[test]
    fn failed_store_rejects_confirmation_even_after_eof() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        store.close().unwrap();
        let store = WalStore::open(config, "db".into()).unwrap();
        let mut reader = store.recover(baseline(0)).unwrap();
        assert!(reader.next().unwrap().is_none());
        let other = LogIdentity {
            table_id: "other".into(),
            history_epoch: "other-history".into(),
        };
        store.create_history(other.clone(), definition(1)).unwrap();
        store.shared.enter().unwrap().resources().fail_after_write = true;
        assert!(matches!(
            store.append_group(AppendGroup {
                identity: other,
                records: vec![result_only(1, 1)]
            }),
            Err(AppendError::OutcomeUnknown { .. })
        ));
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::Failed)
        ));
        store.close().unwrap();
    }

    #[test]
    fn closing_store_rejects_confirmation_without_waiting_for_idle_reader() {
        let directory = tempfile::tempdir().unwrap();
        let config = config(&directory);
        let store = WalStore::initialize(config.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        store.close().unwrap();
        let store = Arc::new(WalStore::open(config.clone(), "db".into()).unwrap());
        let mut reader = store.recover(baseline(0)).unwrap();
        assert!(reader.next().unwrap().is_none());
        let active = store.shared.enter().unwrap();
        let closer = {
            let store = store.clone();
            std::thread::spawn(move || store.close())
        };
        let mut gate = store.shared.gate.lock().unwrap();
        while gate.state == State::Open {
            gate = store.shared.changed.wait(gate).unwrap();
        }
        drop(gate);
        // Both confirmation and the consumed reader's Drop must respect Closing.
        assert!(matches!(
            store.finish_recovery(reader),
            Err(WalError::Closed)
        ));
        drop(active);
        closer.join().unwrap().unwrap();
        let reopened = WalStore::open(config, "db".into()).unwrap();
        reopened.close().unwrap();
    }
}

#[cfg(test)]
mod prepared_equivalence {
    use super::*;
    #[test]
    fn phased_and_synchronous_envelopes_share_bytes_and_limits() {
        let config = WalConfig::default();
        let mut records = super::super::tests::fixtures();
        records[0] = super::super::ordered_tests::ordered_record(1, true);
        let group = AppendGroup {
            identity: super::super::tests::identity(),
            records,
        };
        let direct = PreparedAppend::new(group.clone(), &config).unwrap();
        let phased = PreparedGroup::new(group.clone(), &config)
            .unwrap()
            .finalize()
            .unwrap();
        assert_eq!(direct.entries, phased.entries);
        assert_eq!(direct.encoded_bytes, phased.encoded_bytes);
        let tight = WalConfig {
            max_group_bytes: direct.encoded_bytes - 1,
            ..config
        };
        assert!(matches!(
            PreparedAppend::new(group.clone(), &tight),
            Err(WalError::ResourceExhausted { .. })
        ));
        assert!(matches!(
            PreparedGroup::new(group, &tight).and_then(PreparedGroup::finalize),
            Err(WalError::ResourceExhausted { .. })
        ));
    }
}
