//! Database directory ownership and routing to independent history backends.
//! Registry guards never span encoding, filesystem I/O, or backend destruction.
use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, Weak};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::codec::{self, corrupt, invalid};
use super::filesystem::Quota;
use super::history::HistoryLog;
#[cfg(test)]
use super::history::{self, BackendLockPause};
use super::prepared::PreparedAppend;
use super::*;
use crate::common::config::WalConfig;

const LOCK: &str = "KIVO.LOCK";
const STORE: &str = "STORE.json";
const HISTORIES: &str = "histories";
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreIdentity {
    format_version: u32,
    database_id: String,
}
/// The weak handle prevents a stale abandonment from closing a replacement
/// that happens to have the same schema and identity.
#[derive(Clone)]
pub(crate) struct NewHistory {
    pub(super) identity: TableHistory,
    initial: Arc<SchemaDefinition>,
    log: Weak<HistoryLog>,
}

#[derive(Clone)]
enum Entry {
    Open(Arc<HistoryLog>),
    Retired(WalHistory),
}
#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Open,
    Closing,
    Closed,
}
struct Registry {
    state: State,
    executor_claimed: bool,
    calls: usize,
    creating: HashSet<TableHistory>,
    histories: HashMap<TableHistory, Entry>,
    directory_lock: Option<File>,
    close_error: Option<Arc<WalError>>,
}
// Declared before lock guards and owned resources, so unwind cleanup precedes notification.
struct CloseCompletion<'a> {
    shared: &'a Shared,
    armed: bool,
}
impl Drop for CloseCompletion<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.shared.failed.store(true, Ordering::Release);
        state.close_error = Some(Arc::new(WalError::Failed));
        state.state = State::Closed;
        self.shared.changed.notify_all();
    }
}
struct Shared {
    quota: Arc<Quota>,
    config: WalConfig,
    database_id: String,
    failed: AtomicBool,
    registry: Mutex<Registry>,
    changed: Condvar,
}
/// Database WAL owner. Each history has an independent raft-engine directory.
/// Accepted calls retain admission through completion; idle readers do not.
/// Runtime mutations must use the claimed [`WalExecutor`].
pub struct WalStore {
    shared: Arc<Shared>,
}
/// Recovery cursor bound weakly to both the database and the history instance.
/// It cannot retain an open database or bypass its failure/close barrier.
pub struct WalRecoveryReader {
    owner: Weak<Shared>,
    inner: super::history::HistoryRecoveryReader,
}
impl RecoveryReader for WalRecoveryReader {
    fn next(&mut self) -> Result<Option<CommitRecord>, WalError> {
        let shared = self.owner.upgrade().ok_or(WalError::Closed)?;
        let store = WalStore { shared };
        let _call = store.enter(false, false)?;
        let result = self.inner.next();
        if let Ok(log) = store.log(&self.inner.identity) {
            store.check_log(&log);
        }
        result
    }

    fn summary(&self) -> Option<&RecoverySummary> {
        self.inner.summary()
    }
}
struct Call {
    shared: Arc<Shared>,
}
impl Drop for Call {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.shared.failed.store(true, Ordering::Release);
        }
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        r.calls -= 1;
        self.shared.changed.notify_all();
    }
}
pub(super) struct EnteredAppend {
    _call: Call,
    log: Arc<HistoryLog>,
    entered: super::history::EnteredAppend,
}
impl WalStore {
    pub(crate) fn database_id(&self) -> &str {
        &self.shared.database_id
    }

    fn enter(&self, mutation: bool, managed: bool) -> Result<Call, WalError> {
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if r.state != State::Open {
            return Err(WalError::Closed);
        }
        if self.is_failed() {
            return Err(WalError::Failed);
        }
        if mutation && r.executor_claimed && !managed {
            return Err(WalError::Conflict {
                reason: "runtime mutations belong to WalExecutor".into(),
            });
        }
        r.calls = r
            .calls
            .checked_add(1)
            .ok_or_else(|| invalid("WAL call count overflow"))?;
        Ok(Call {
            shared: self.shared.clone(),
        })
    }

    fn entry(&self, id: &TableHistory) -> Result<Entry, WalError> {
        self.shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .histories
            .get(id)
            .cloned()
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: id.clone(),
            })
    }

    fn log(&self, id: &TableHistory) -> Result<Arc<HistoryLog>, WalError> {
        match self.entry(id)? {
            Entry::Open(log) => Ok(log),
            Entry::Retired(_) => Err(WalError::Conflict {
                reason: "retired history".into(),
            }),
        }
    }

    fn check_log(&self, log: &HistoryLog) {
        if log.is_failed() {
            self.fail_executor();
        }
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.shared.failed.load(Ordering::Acquire)
    }

    pub(super) fn fail_executor(&self) {
        self.shared.failed.store(true, Ordering::Release);
    }

    pub(super) fn execution_config(&self) -> WalConfig {
        self.shared.config.clone()
    }

    pub(super) fn claim_executor(&self) -> Result<WalConfig, WalError> {
        let _call = self.enter(false, false)?;
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if r.executor_claimed {
            return Err(WalError::Conflict {
                reason: "WAL executor already claimed".into(),
            });
        }
        r.executor_claimed = true;
        Ok(self.execution_config())
    }

    pub(super) fn admit_append(&self, id: &TableHistory) -> Result<EnteredAppend, WalError> {
        self.admit(id, true)
    }

    fn admit(&self, id: &TableHistory, managed: bool) -> Result<EnteredAppend, WalError> {
        let call = self.enter(true, managed)?;
        let log = self.log(id)?;
        let entered = log.admit_append()?;
        Ok(EnteredAppend {
            _call: call,
            log,
            entered,
        })
    }

    pub(super) fn append_prepared(
        &self,
        entered: &EnteredAppend,
        prepared: PreparedAppend,
    ) -> Result<DurableReceipt, AppendError> {
        if self.is_failed() {
            return Err(AppendError::Rejected {
                source: Box::new(WalError::Failed),
            });
        }
        let result = entered.log.append_prepared(&entered.entered, prepared);
        self.check_log(&entered.log);
        result
    }

    /// Backend file-span estimate for this history, including rewrite files.
    /// This is not allocated disk blocks or a hard disk quota.
    pub fn observed_bytes(&self, id: &TableHistory) -> Result<u64, WalError> {
        let _call = self.enter(false, false)?;
        match self.entry(id)? {
            Entry::Open(log) => log.observed_bytes(),
            Entry::Retired(_) => Ok(0),
        }
    }

    /// Snapshot history metadata. No database registry guard spans a history wait.
    pub fn histories(&self) -> Result<Vec<WalHistory>, WalError> {
        let _call = self.enter(false, false)?;
        let entries: Vec<_> = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .histories
            .iter()
            .map(|(id, entry)| (id.clone(), entry.clone()))
            .collect();
        let mut result = Vec::with_capacity(entries.len());
        for (id, entry) in entries {
            match entry {
                Entry::Open(log) => match log.histories() {
                    Ok(records) => result.extend(records),
                    Err(WalError::Closed) => match self.entry(&id)? {
                        Entry::Retired(metadata) => result.push(metadata),
                        _ => return Err(WalError::Closed),
                    },
                    Err(error) => return Err(error),
                },
                Entry::Retired(metadata) => result.push(metadata),
            }
        }
        Ok(result)
    }

    fn history_config(&self, path: &Path) -> WalConfig {
        WalConfig {
            dir: path.to_string_lossy().into_owned(),
            ..self.execution_config()
        }
    }

    fn create(
        &self,
        id: TableHistory,
        schema: SchemaDefinition,
        managed: bool,
    ) -> Result<(), WalError> {
        let _call = self.enter(true, managed)?;
        codec::identity(&id)?;
        codec::schema(&schema)?;
        codec::json(&schema, self.shared.config.max_record_bytes)?;
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        while r.creating.contains(&id) && !self.is_failed() {
            r = self
                .shared
                .changed
                .wait(r)
                .unwrap_or_else(|e| e.into_inner());
        }
        if self.is_failed() {
            return Err(WalError::Failed);
        }
        if let Some(entry) = r.histories.get(&id).cloned() {
            drop(r);
            return match entry {
                Entry::Open(_) if managed => Err(WalError::Conflict {
                    reason: "managed CREATE requires a fresh history".into(),
                }),
                Entry::Open(log) => log.create_history(id, schema),
                Entry::Retired(_) => Err(WalError::Conflict {
                    reason: "history identity is retired forever".into(),
                }),
            };
        }
        let active = r
            .histories
            .values()
            .filter(|e| matches!(e, Entry::Open(_)))
            .count()
            + r.creating.len();
        codec::limit(
            "histories",
            active as u64 + 1,
            self.shared.config.max_open_logs as u64,
        )?;
        r.creating.insert(id.clone());
        drop(r);
        let result = self.create_directory(&id, schema);
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        r.creating.remove(&id);
        if let Ok(log) = &result {
            r.histories.insert(id, Entry::Open(log.clone()));
        }
        if matches!(
            &result,
            Err(WalError::Io { .. } | WalError::Backend { .. } | WalError::Failed)
        ) {
            self.fail_executor();
        }
        self.shared.changed.notify_all();
        result.map(|_| ())
    }

    fn create_directory(
        &self,
        id: &TableHistory,
        schema: SchemaDefinition,
    ) -> Result<Arc<HistoryLog>, WalError> {
        let parent = Path::new(&self.shared.config.dir).join(HISTORIES);
        let destination = parent.join(history_name(id));
        if destination
            .try_exists()
            .map_err(|e| io_error("inspect history directory", e))?
        {
            return Err(corrupt("unregistered history directory already exists"));
        }
        let temporary = parent.join(format!(".creating-{}", uuid::Uuid::new_v4()));
        let log = HistoryLog::start(
            self.history_config(&temporary),
            self.shared.database_id.clone(),
            true,
            self.shared.quota.clone(),
        )?;
        let result = log.create_history(id.clone(), schema);
        let closed = log.close();
        result?;
        closed?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("before_history_publish");
        fs::rename(&temporary, &destination)
            .map_err(|e| io_error("publish history directory", e))?;
        sync_directory(&parent)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_history_publish");
        let log = Arc::new(HistoryLog::start(
            self.history_config(&destination),
            self.shared.database_id.clone(),
            false,
            self.shared.quota.clone(),
        )?);
        let recovered = (|| -> Result<(), WalError> {
            // A newly published history contains only its initial schema, no data.
            let mut reader = log.recover(RecoveryBaseline {
                checkpoint: CommitPoint {
                    history: id.clone(),
                    csn: 0,
                },
                manifest_generation: 0,
                schemas: vec![],
            })?;
            if reader.next()?.is_some() {
                return Err(corrupt("new history contains records"));
            }
            log.finish_recovery(reader)?;
            Ok(())
        })();
        if let Err(error) = recovered {
            let _ = log.close();
            return Err(error);
        }
        Ok(log)
    }

    pub(super) fn create_managed(
        &self,
        id: TableHistory,
        schema: SchemaDefinition,
    ) -> Result<(), WalError> {
        self.create(id, schema, true)
    }

    /// Called after a fresh managed CREATE or a fenced startup orphan check.
    pub(crate) fn unpublished(
        &self,
        identity: TableHistory,
        initial: SchemaDefinition,
    ) -> Result<NewHistory, WalError> {
        let log = Arc::downgrade(&self.log(&identity)?);
        Ok(NewHistory {
            identity,
            initial: Arc::new(initial),
            log,
        })
    }

    pub(super) fn abandon_managed(&self, history: &NewHistory) -> Result<(), WalError> {
        let _call = self.enter(true, true)?;
        let id = &history.identity;
        let log = self.log(id)?;
        if !Weak::ptr_eq(&history.log, &Arc::downgrade(&log)) {
            return Err(WalError::Conflict {
                reason: "stale history owner".into(),
            });
        }
        if let Err(error) = log.close_empty(id, &history.initial) {
            self.check_log(&log);
            if matches!(error, WalError::Io { .. } | WalError::Failed) {
                self.fail_executor();
            }
            return Err(error);
        }
        // This lane owns the history until the rename and parent sync commit.
        // After closing the backend any failure requires fenced startup.
        let result = self.remove_empty(id);
        if result.is_err() {
            self.fail_executor();
        }
        result
    }

    fn remove_empty(&self, id: &TableHistory) -> Result<(), WalError> {
        let parent = Path::new(&self.shared.config.dir).join(HISTORIES);
        let name = history_name(id);
        let abandoned = parent.join(format!(".abandoned-{name}-{}", uuid::Uuid::new_v4()));
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("before_abandon_rename");
        fs::rename(parent.join(name), &abandoned).map_err(|e| io_error("abandon history", e))?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_abandon_rename");
        sync_directory(&parent)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_abandon_sync");
        // Reap one directory on the same bounded lane. A crash leaves a
        // recognizable marker for the startup sweep.
        self.shared
            .quota
            .remove_empty_history(&abandoned)
            .map_err(|e| io_error("remove abandoned history", e))?;
        sync_directory(&parent)?;
        let removed = self
            .shared
            .registry
            .lock()
            .map_err(|_| WalError::Failed)?
            .histories
            .remove(id);
        drop(removed);
        Ok(())
    }

    pub(super) fn reclaim_managed(
        &self,
        boundary: ReclaimBoundary,
    ) -> Result<ReclaimReport, WalError> {
        self.reclaim_inner(boundary, true)
    }

    fn reclaim_inner(
        &self,
        boundary: ReclaimBoundary,
        managed: bool,
    ) -> Result<ReclaimReport, WalError> {
        let _call = self.enter(true, managed)?;
        let log = self.log(&boundary.safe_through.history)?;
        let result = log.reclaim(boundary);
        self.check_log(&log);
        result
    }

    pub(super) fn retire_managed(&self, id: TableHistory) -> Result<(), WalError> {
        self.retire_inner(id, true)
    }

    fn retire_inner(&self, id: TableHistory, managed: bool) -> Result<(), WalError> {
        let _call = self.enter(true, managed)?;
        if matches!(self.entry(&id)?, Entry::Retired(_)) {
            return Ok(());
        }
        let log = self.log(&id)?;
        let result = log.retire_history(id);
        self.check_log(&log);
        result
    }

    pub(super) fn purge_managed(&self, id: &TableHistory) -> Result<PurgeReport, WalError> {
        self.purge_inner(id, true)
    }

    fn purge_inner(&self, id: &TableHistory, managed: bool) -> Result<PurgeReport, WalError> {
        let _call = self.enter(true, managed)?;
        if matches!(self.entry(id)?, Entry::Retired(_)) {
            return Ok(PurgeReport {
                observed_bytes_before: 0,
                observed_bytes_after: 0,
            });
        }
        let log = self.log(id)?;
        let result = log.purge(id);
        self.check_log(&log);
        let report = result?;
        if let Some(metadata) = log.histories()?.into_iter().find(|h| h.retired) {
            let old = self
                .shared
                .registry
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .histories
                .insert(id.clone(), Entry::Retired(metadata));
            drop(old);
            log.close()?;
        }
        Ok(report)
    }

    #[cfg(test)]
    pub(crate) fn sync_fault(&self, id: &TableHistory) -> Arc<super::filesystem::SyncFault> {
        self.log(id).unwrap().sync_fault()
    }

    #[cfg(test)]
    pub(crate) fn fail_next_write(&self, id: &TableHistory) {
        self.log(id).unwrap().fail_next_write();
    }

    #[cfg(test)]
    pub(super) fn history_directory(&self, id: &TableHistory) -> std::path::PathBuf {
        Path::new(&self.shared.config.dir)
            .join(HISTORIES)
            .join(history_name(id))
    }

    #[cfg(test)]
    pub(super) fn pause_next_backend_lock_fence(&self, id: &TableHistory) -> BackendLockPause {
        history::pause_next_backend_lock_fence(self.history_directory(id))
    }

    fn start(config: WalConfig, database_id: String, initialize: bool) -> Result<Self, WalError> {
        let quota = Quota::new(config.max_disk_bytes);
        config.validate().map_err(|e| invalid(e.to_string()))?;
        if database_id.is_empty() {
            return Err(invalid("empty database identity"));
        }
        codec::limit(
            "database identity bytes",
            database_id.len() as u64,
            config.max_record_bytes,
        )?;
        let path = Path::new(&config.dir);
        if initialize {
            fs::create_dir_all(path).map_err(|e| io_error("create WAL root", e))?;
        }
        let lock_path = path.join(LOCK);
        let existed = lock_path
            .try_exists()
            .map_err(|e| io_error("inspect WAL root", e))?;
        if !initialize && !existed {
            return Err(WalError::NotInitialized { path: path.into() });
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(initialize)
            .truncate(false)
            .open(&lock_path)
            .map_err(|e| io_error("open WAL root lock", e))?;
        lock.try_lock().map_err(|e| match e {
            fs::TryLockError::WouldBlock => WalError::Locked { path: path.into() },
            fs::TryLockError::Error(e) => io_error("lock WAL root", e),
        })?;
        let mut histories = HashMap::new();
        let startup = (|| -> Result<(), WalError> {
            let entries = fs::read_dir(path)
                .map_err(|e| io_error("scan WAL root", e))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| io_error("scan WAL root", e))?;
            if initialize {
                if existed || entries.iter().any(|e| e.file_name() != LOCK) {
                    return Err(WalError::AlreadyInitialized { path: path.into() });
                }
                fs::create_dir(path.join(HISTORIES))
                    .map_err(|e| io_error("create histories directory", e))?;
                let metadata = StoreIdentity {
                    format_version: 2,
                    database_id: database_id.clone(),
                };
                let bytes = codec::json(&metadata, config.max_record_bytes)?;
                let mut file = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(path.join(STORE))
                    .map_err(|e| io_error("create WAL identity", e))?;
                file.write_all(&bytes)
                    .and_then(|_| file.sync_all())
                    .map_err(|e| io_error("sync WAL identity", e))?;
                // Persist root and any newly created ancestors before returning.
                for parent in path.ancestors() {
                    sync_directory(if parent.as_os_str().is_empty() {
                        Path::new(".")
                    } else {
                        parent
                    })?;
                }
            } else {
                if entries
                    .iter()
                    .any(|e| e.path().extension().is_some_and(|v| v == "raftlog"))
                {
                    return Err(WalError::UnsupportedVersion {
                        format: "database layout",
                        version: 1,
                    });
                }
                let file = File::open(path.join(STORE)).map_err(|e| {
                    if e.kind() == io::ErrorKind::NotFound {
                        WalError::NotInitialized { path: path.into() }
                    } else {
                        io_error("open WAL identity", e)
                    }
                })?;
                let mut bytes = Vec::new();
                file.take(config.max_record_bytes + 1)
                    .read_to_end(&mut bytes)
                    .map_err(|e| io_error("read WAL identity", e))?;
                codec::limit(
                    "store identity",
                    bytes.len() as u64,
                    config.max_record_bytes,
                )?;
                let metadata: StoreIdentity = codec::parse_json(&bytes, &config)?;
                if metadata.format_version != 2 {
                    return Err(WalError::UnsupportedVersion {
                        format: "database layout",
                        version: metadata.format_version as u64,
                    });
                }
                if metadata.database_id != database_id {
                    return Err(WalError::DatabaseIdentityMismatch {
                        expected: database_id.clone(),
                        actual: metadata.database_id,
                    });
                }
            }
            sweep_abandoned(&path.join(HISTORIES))?;
            for entry in
                fs::read_dir(path.join(HISTORIES)).map_err(|e| io_error("scan histories", e))?
            {
                let entry = entry.map_err(|e| io_error("scan history", e))?;
                let name = entry.file_name().to_string_lossy().into_owned();
                if name.starts_with(".creating-") {
                    continue;
                }
                if name.len() != 64
                    || !name.bytes().all(|b| b.is_ascii_hexdigit())
                    || !entry
                        .file_type()
                        .map_err(|e| io_error("inspect history", e))?
                        .is_dir()
                {
                    return Err(corrupt("invalid history directory"));
                }
                let child_config = WalConfig {
                    dir: entry.path().to_string_lossy().into_owned(),
                    ..config.clone()
                };
                let log = Arc::new(HistoryLog::start(
                    child_config,
                    database_id.clone(),
                    false,
                    quota.clone(),
                )?);
                struct InspectedHistory {
                    id: TableHistory,
                    entry: Entry,
                }
                let inspected = (|| -> Result<InspectedHistory, WalError> {
                    let mut records = log.histories()?;
                    if records.len() != 1 {
                        return Err(corrupt("history directory must contain one identity"));
                    }
                    let metadata = records.pop().expect("one checked history");
                    if history_name(&metadata.identity) != name {
                        return Err(corrupt("history directory identity mismatch"));
                    }
                    let id = metadata.identity.clone();
                    let entry = if metadata.retired {
                        // Finish physical cleanup if a crash followed the durable marker.
                        log.purge(&id)?;
                        log.close()?;
                        Entry::Retired(metadata)
                    } else {
                        Entry::Open(log.clone())
                    };
                    Ok(InspectedHistory { id, entry })
                })();
                let InspectedHistory { id, entry } = match inspected {
                    Ok(inspected) => inspected,
                    Err(error) => {
                        let _ = log.close();
                        return Err(error);
                    }
                };
                if histories.contains_key(&id) {
                    if matches!(entry, Entry::Open(_)) {
                        let _ = log.close();
                    }
                    return Err(corrupt("duplicate history identity"));
                }
                histories.insert(id, entry);
                codec::limit(
                    "active histories",
                    histories
                        .values()
                        .filter(|e| matches!(e, Entry::Open(_)))
                        .count() as u64,
                    config.max_open_logs as u64,
                )?;
            }
            Ok(())
        })();
        if let Err(error) = startup {
            for entry in histories.into_values() {
                if let Entry::Open(log) = entry {
                    let _ = log.close();
                }
            }
            let _ = lock.unlock();
            drop(lock);
            return Err(error);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                quota,
                config,
                database_id,
                failed: AtomicBool::new(false),
                registry: Mutex::new(Registry {
                    state: State::Open,
                    executor_claimed: false,
                    calls: 0,
                    creating: HashSet::new(),
                    histories,
                    directory_lock: Some(lock),
                    close_error: None,
                }),
                changed: Condvar::new(),
            }),
        })
    }
}
/// Sweep under the exclusive store lock before opening or counting any log.
fn sweep_abandoned(parent: &Path) -> Result<(), WalError> {
    for entry in fs::read_dir(parent).map_err(|e| io_error("scan abandoned histories", e))? {
        let entry = entry.map_err(|e| io_error("scan abandoned history", e))?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(marker) = name.strip_prefix(".abandoned-") else {
            continue;
        };
        let valid = marker.split_once('-').is_some_and(|(hash, token)| {
            hash.len() == 64
                && hash
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                && uuid::Uuid::parse_str(token).is_ok_and(|id| id.to_string() == token)
        });
        if !valid
            || !entry
                .file_type()
                .map_err(|e| io_error("inspect abandoned history", e))?
                .is_dir()
        {
            return Err(corrupt("invalid abandoned history directory"));
        }
        fs::remove_dir_all(entry.path()).map_err(|e| io_error("sweep abandoned history", e))?;
    }
    sync_directory(parent)
}

fn history_name(id: &TableHistory) -> String {
    let mut digest = Sha256::new();
    for part in [&id.table_id, &id.history_id] {
        digest.update((part.len() as u64).to_le_bytes());
        digest.update(part.as_bytes());
    }
    format!("{:x}", digest.finalize())
}
fn io_error(operation: &'static str, source: io::Error) -> WalError {
    WalError::Io { operation, source }
}
fn sync_directory(path: &Path) -> Result<(), WalError> {
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(|e| io_error("sync WAL directory", e))
}
impl WalStorage for WalStore {
    type Reader = WalRecoveryReader;

    fn initialize(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        Self::start(config, database_id, true)
    }

    fn open(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        Self::start(config, database_id, false)
    }

    fn create_history(&self, id: TableHistory, schema: SchemaDefinition) -> Result<(), WalError> {
        self.create(id, schema, false)
    }

    fn append_group(&self, group: AppendGroup) -> Result<DurableReceipt, AppendError> {
        let reject = |source| AppendError::Rejected {
            source: Box::new(source),
        };
        let entered = self.admit(&group.identity, false).map_err(reject)?;
        let prepared = PreparedAppend::new(group, &self.shared.config).map_err(reject)?;
        self.append_prepared(&entered, prepared)
    }

    fn recover(&self, baseline: RecoveryBaseline) -> Result<Self::Reader, WalError> {
        let _call = self.enter(false, false)?;
        let log = self.log(&baseline.checkpoint.history)?;
        let result = log.recover(baseline);
        self.check_log(&log);
        result.map(|inner| WalRecoveryReader {
            owner: Arc::downgrade(&self.shared),
            inner,
        })
    }

    fn finish_recovery(&self, reader: Self::Reader) -> Result<RecoverySummary, WalError> {
        let _call = self.enter(false, false)?;
        if !Weak::ptr_eq(&reader.owner, &Arc::downgrade(&self.shared)) {
            return Err(WalError::Conflict {
                reason: "recovery reader belongs to another database instance".into(),
            });
        }
        self.log(&reader.inner.identity)?
            .finish_recovery(reader.inner)
    }

    fn reclaim(&self, boundary: ReclaimBoundary) -> Result<ReclaimReport, WalError> {
        self.reclaim_inner(boundary, false)
    }

    fn retire_history(&self, id: TableHistory) -> Result<(), WalError> {
        self.retire_inner(id, false)
    }

    fn purge(&self, id: &TableHistory) -> Result<PurgeReport, WalError> {
        self.purge_inner(id, false)
    }

    fn close(&self) -> Result<(), WalError> {
        let mut completion = CloseCompletion {
            shared: &self.shared,
            armed: false,
        };
        let mut r = self
            .shared
            .registry
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if r.state == State::Open {
            r.state = State::Closing;
            completion.armed = true;
            while r.calls != 0 {
                r = self
                    .shared
                    .changed
                    .wait(r)
                    .unwrap_or_else(|e| e.into_inner());
            }
            let histories = std::mem::take(&mut r.histories);
            let lock = r.directory_lock.take();
            drop(r);
            let mut error = None;
            for entry in histories.into_values() {
                if let Entry::Open(log) = entry
                    && let Err(e) = log.close()
                {
                    error.get_or_insert(Arc::new(e));
                }
            }
            if let Some(lock) = lock
                && let Err(e) = lock.unlock()
            {
                error.get_or_insert(Arc::new(io_error("unlock WAL root", e)));
            }
            r = self
                .shared
                .registry
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            r.close_error = error;
            r.state = State::Closed;
            completion.armed = false;
            self.shared.changed.notify_all();
        }
        while r.state == State::Closing {
            r = self
                .shared
                .changed
                .wait(r)
                .unwrap_or_else(|e| e.into_inner());
        }
        match &r.close_error {
            Some(e) => Err(WalError::Backend {
                operation: "close",
                source: Box::new(e.clone()),
            }),
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod close_unwind_tests {
    use super::*;

    #[test]
    fn close_panic_completes_store_and_history_observers() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            WalStore::initialize(crate::wal::tests::config(&dir), "close".into()).unwrap(),
        );
        let id = crate::wal::tests::identity();
        store
            .create_history(id.clone(), crate::wal::tests::definition(1))
            .unwrap();
        let log = store.log(&id).unwrap();
        let fault = store.sync_fault(&id);
        fault.arm(true);
        let owner = store.clone();
        let closer = std::thread::spawn(move || owner.close());
        fault.wait();
        let (done, wait) = std::sync::mpsc::channel();
        let observer = store.clone();
        let concurrent = std::thread::spawn(move || {
            done.send(observer.close().is_err()).unwrap();
        });
        fault.release();
        assert!(closer.join().is_err());
        assert!(
            wait.recv_timeout(std::time::Duration::from_secs(5))
                .unwrap()
        );
        concurrent.join().unwrap();
        assert!(store.shared.registry.lock().unwrap().state == State::Closed);
        assert!(store.close().is_err());
        assert!(log.close().is_err());
        assert!(
            store
                .create_history(id, crate::wal::tests::definition(1))
                .is_err()
        );
    }
}

#[cfg(test)]
mod abandonment_tests {
    use super::*;
    use crate::common::config::WriteConfig;
    use crate::wal::tests::{baseline, config, definition, identity, result_only};

    #[tokio::test]
    async fn fresh_history_requires_matching_empty_idle_log() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(&dir);
        cfg.max_buffer_bytes = 512 << 20;
        let store = Arc::new(WalStore::initialize(cfg.clone(), "db".into()).unwrap());
        store.create_history(identity(), definition(1)).unwrap();
        store.close().unwrap();
        let store = Arc::new(WalStore::open(cfg.clone(), "db".into()).unwrap());
        let executor = WalExecutor::new(store.clone(), &WriteConfig::default()).unwrap();
        assert!(matches!(
            executor.create_history(identity(), definition(1)).await,
            Err(WalError::Conflict { .. })
        ));
        let reader = store.recover(baseline(0)).unwrap();
        let proof = store.unpublished(identity(), definition(1)).unwrap();
        assert!(executor.abandon(&proof).await.is_err());
        let mut reader = reader;
        assert!(reader.next().unwrap().is_none());
        store.finish_recovery(reader).unwrap();
        let wrong = store.unpublished(identity(), definition(2)).unwrap();
        assert!(executor.abandon(&wrong).await.is_err());
        executor.abandon(&proof).await.unwrap();
        assert!(store.histories().unwrap().is_empty());
        let new = executor
            .create_history(identity(), definition(1))
            .await
            .unwrap();
        assert!(executor.abandon(&proof).await.is_err(), "stale capability");
        executor
            .submit(AppendGroup {
                identity: identity(),
                records: vec![result_only(1, 1)],
            })
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(executor.abandon(&new).await.is_err());
        assert_eq!(store.histories().unwrap()[0].last_csn, 1);
        executor.retire_and_purge(identity()).await.unwrap();
        assert!(executor.abandon(&new).await.is_err());
        assert!(
            executor
                .create_history(identity(), definition(1))
                .await
                .is_err()
        );
        executor.close().await.unwrap();
        let reopened = WalStore::open(cfg, "db".into()).unwrap();
        assert!(reopened.histories().unwrap()[0].retired);
        reopened.close().unwrap();
    }

    #[test]
    fn sweep_validates_names_and_directory_type_before_opening_logs() {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(&dir);
        cfg.max_open_logs = 1;
        let store = WalStore::initialize(cfg.clone(), "db".into()).unwrap();
        store.create_history(identity(), definition(1)).unwrap();
        store.close().unwrap();
        let parent = Path::new(&cfg.dir).join(HISTORIES);
        let marker = parent.join(format!(
            ".abandoned-{}-{}",
            history_name(&identity()),
            uuid::Uuid::new_v4()
        ));
        let bad = parent.join(format!(
            ".abandoned-{}-not-a-uuid",
            history_name(&identity())
        ));
        fs::create_dir(&bad).unwrap();
        assert!(WalStore::open(cfg.clone(), "db".into()).is_err());
        fs::remove_dir(&bad).unwrap();
        fs::write(&marker, b"file").unwrap();
        assert!(WalStore::open(cfg.clone(), "db".into()).is_err());
        fs::remove_file(&marker).unwrap();
        #[cfg(unix)]
        {
            std::os::unix::fs::symlink(parent.join(history_name(&identity())), &marker).unwrap();
            assert!(WalStore::open(cfg.clone(), "db".into()).is_err());
            fs::remove_file(&marker).unwrap();
        }
        fs::create_dir(&marker).unwrap();
        fs::write(marker.join("partial"), b"x").unwrap();
        let reopened = WalStore::open(cfg, "db".into()).unwrap();
        assert!(!marker.exists());
        assert_eq!(reopened.histories().unwrap().len(), 1);
        reopened.close().unwrap();
    }
}
