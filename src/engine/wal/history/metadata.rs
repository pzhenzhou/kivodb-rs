//! History metadata, initialization, and persisted index validation.
use std::collections::HashMap;
use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::{fs, io};

use raft_engine::{Config, LogBatch, ReadableSize, RecoveryMode};
use serde::Serialize;
use serde::de::DeserializeOwned;

#[cfg(test)]
use super::super::filesystem::SyncFault;
use super::super::filesystem::{MeasuredFs, Quota};
use super::{
    Gate, HISTORY, History, HistoryLog, HistoryMetadata, HistoryState, LOCK, Resources, STORE,
    Shared, State, StoreMetadata,
};
use crate::common::config::WalConfig;
use crate::wal::backend::{Backend, ReadLane};
use crate::wal::codec::{corrupt, invalid, limit};
use crate::wal::error::WalError;
use crate::wal::{backend, codec};

const BACKEND_LOCK: &str = "LOCK";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BackendLock {
    NotOpened,
    Attempted,
    Opened,
}

struct OpenedHistory {
    engine: Arc<Backend>,
    reader: ReadLane,
    history: Option<History>,
    #[cfg(test)]
    sync_fault: Arc<SyncFault>,
}

fn fence_backend_lock(directory: &Path, backend_lock: BackendLock) -> io::Result<()> {
    let lock_file = match OpenOptions::new()
        .read(true)
        .write(true)
        .open(directory.join(BACKEND_LOCK))
    {
        Ok(file) => file,
        Err(error)
            if backend_lock == BackendLock::Attempted
                && error.kind() == io::ErrorKind::NotFound =>
        {
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    #[cfg(test)]
    super::pause_before_backend_lock(directory);
    lock_file.lock()?;
    let unlock_result = lock_file.unlock();
    drop(lock_file);
    unlock_result
}

/// Release the backend `LOCK` and `KIVO.LOCK` after `raft-engine` drops.
///
/// `raft-engine` releases `<dir>/LOCK` by closing its file descriptor without
/// `LOCK_UN`. If a concurrent process spawn inherited that descriptor before
/// `exec`, reopening can fail with `WouldBlock` until the child finishes
/// `exec`. Acquiring and explicitly unlocking `<dir>/LOCK` while holding
/// `KIVO.LOCK` waits for any inherited descriptor to close.
pub(super) fn release_directory_locks(
    directory: &Path,
    directory_lock: File,
    backend_lock: BackendLock,
) -> io::Result<()> {
    let mut first_error = None;
    if backend_lock != BackendLock::NotOpened
        && let Err(error) = fence_backend_lock(directory, backend_lock)
    {
        first_error = Some(error);
    }
    if let Err(error) = directory_lock.unlock()
        && first_error.is_none()
    {
        first_error = Some(error);
    }
    drop(directory_lock);
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub(super) fn io_error(operation: &'static str, source: io::Error) -> WalError {
    WalError::Io { operation, source }
}
pub(super) fn version(format: &'static str, v: u32) -> Result<(), WalError> {
    if v != 1 {
        Err(WalError::UnsupportedVersion {
            format,
            version: v.into(),
        })
    } else {
        Ok(())
    }
}
pub(super) fn put<T: Serialize>(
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
pub(super) fn get<T: DeserializeOwned>(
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
pub(super) fn check_indexes(engine: &Backend, history: &History) -> Result<(), WalError> {
    if history.metadata.retired && history.metadata.reclaimed_through != history.metadata.last_csn {
        return Err(corrupt("retired history coverage"));
    }
    let last = history.metadata.last_csn;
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

impl HistoryLog {
    /// Observe this history backend file-span estimate, including rewrite files.
    pub(crate) fn observed_bytes(&self) -> Result<u64, WalError> {
        // Keep close waiting for this observation without waiting for an append
        // lease. File-span metadata does not use the dependency entry cache.
        let _entered = self.shared.enter_append()?;
        let backend = self.shared.backend.upgrade().ok_or(WalError::Closed)?;
        Ok(backend.get_used_size() as u64)
    }

    pub(in crate::wal) fn start(
        config: WalConfig,
        database_id: String,
        initialize: bool,
        quota: Arc<Quota>,
    ) -> Result<Self, WalError> {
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
            TryLockError::WouldBlock => WalError::Locked { path: path.into() },
            TryLockError::Error(e) => io_error("lock WAL directory", e),
        })?;
        let mut backend_lock = BackendLock::NotOpened;
        let opened = (|| -> Result<OpenedHistory, WalError> {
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
                // Purge applies only to this history; a small segment configuration
                // must not inherit the backend's unrelated default 10 GiB threshold.
                purge_threshold: ReadableSize(config.segment_bytes * 2),
                recovery_mode: RecoveryMode::TolerateTailCorruption,
                recovery_threads: 1,
                batch_compression_threshold: ReadableSize(0),
                enable_log_recycle: false,
                prefill_for_recycle: false,
                ..Config::default()
            };
            let filesystem = Arc::new(MeasuredFs::new(quota.clone()));
            #[cfg(test)]
            let sync_fault = filesystem.fault.clone();
            backend_lock = BackendLock::Attempted;
            let engine = Backend::open_with_file_system(backend_config, filesystem)
                .map_err(|e| backend::error("open", e))?;
            backend_lock = BackendLock::Opened;
            let metadata: StoreMetadata;
            let mut history = None;
            if initialize {
                metadata = StoreMetadata {
                    format_version: 1,
                    database_id,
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
                if metadata.database_id.is_empty() {
                    return Err(corrupt("invalid store metadata"));
                }
                if metadata.database_id != database_id {
                    return Err(WalError::DatabaseIdentityMismatch {
                        expected: database_id,
                        actual: metadata.database_id,
                    });
                }
                let groups = engine.raft_groups();
                if groups.iter().any(|g| *g > 1) || engine.first_index(0).is_some() {
                    return Err(corrupt("unexpected group in history backend"));
                }
                if groups.contains(&1) {
                    let history_metadata: HistoryMetadata = get(&engine, 1, HISTORY, &config)?;
                    version("history", history_metadata.format_version)?;
                    codec::identity(&history_metadata.identity)?;
                    codec::schema(&history_metadata.initial_schema)?;
                    let found = History {
                        group: 1,
                        metadata: history_metadata,
                        state: HistoryState::NeedsRecovery,
                        schemas: HashMap::new(),
                    };
                    check_indexes(&engine, &found)?;
                    history = Some(found);
                }
            }
            let engine = Arc::new(engine);
            let reader = ReadLane::new(engine.clone())?;
            Ok(OpenedHistory {
                engine,
                reader,
                history,
                #[cfg(test)]
                sync_fault,
            })
        })();
        match opened {
            Ok(opened) => Ok(Self {
                shared: Arc::new(Shared {
                    quota,
                    backend: Arc::downgrade(&opened.engine),
                    #[cfg(test)]
                    sync_fault: opened.sync_fault,
                    config,
                    gate: Mutex::new(Gate {
                        state: State::Open,
                        active_appends: 0,
                        failed: false,
                        resources: Some(Resources {
                            backend: opened.engine,
                            reader: opened.reader,
                            directory_lock,
                            history: opened.history,
                            failed: false,
                            #[cfg(test)]
                            fail_after_write: false,
                        }),
                        close_error: None,
                    }),
                    changed: Condvar::new(),
                }),
            }),
            Err(error) => {
                let _ = release_directory_locks(path, directory_lock, backend_lock);
                Err(error)
            }
        }
    }
}
