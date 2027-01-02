//! Exclusive synchronous operations move resources out of the lifecycle lock.
//! No state guard spans encoding, filesystem I/O, or backend destruction.
use std::collections::HashMap;
use std::fs::File;
use std::path::Path;
#[cfg(test)]
use std::path::PathBuf;
#[cfg(test)]
use std::sync::mpsc;
use std::sync::{Arc, Condvar, Mutex, Weak};
use std::{io, mem, thread};

#[cfg(test)]
use raft_engine::Error;
use raft_engine::{Command, LogBatch};
use serde::{Deserialize, Serialize};

use super::backend::{self, Backend, KivoWalEntry};
use super::codec::{self, corrupt, invalid};
use super::error::{AppendError, WalError};
use super::filesystem::Quota;
#[cfg(test)]
use super::filesystem::SyncFault;
use super::prepared::PreparedAppend;
#[cfg(test)]
use super::prepared::PreparedGroup;
use super::storage::WalStorage;
use super::{
    AppendGroup, DurableReceipt, PurgeReport, ReclaimBoundary, ReclaimReport, RecoveryBaseline,
    RecoverySummary, SchemaDefinition, WalHistory,
};
use crate::common::config::WalConfig;
use crate::common::identity::{CommitPoint, CommitSeq, TableHistory};

const LOCK: &str = "KIVO.LOCK";
const STORE: &[u8] = b"store";
const HISTORY: &[u8] = b"history";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoreMetadata {
    format_version: u32,
    database_id: String,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct HistoryMetadata {
    format_version: u32,
    identity: TableHistory,
    initial_schema: SchemaDefinition,
    #[serde(rename = "last_revision")]
    last_csn: CommitSeq,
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
    history: Option<History>,
    failed: bool,
    #[cfg(test)]
    fail_after_write: bool,
}

impl Resources {
    fn is_failed(&self) -> bool {
        self.failed
    }

    fn fail(&mut self) {
        self.failed = true;
    }

    #[cfg(test)]
    fn arm_fail_after_write(&mut self) {
        self.fail_after_write = true;
    }

    fn history_for(&self, identity: &TableHistory) -> Option<&History> {
        self.history
            .as_ref()
            .filter(|h| h.metadata.identity == *identity)
    }

    fn history_for_mut(&mut self, identity: &TableHistory) -> Option<&mut History> {
        self.history
            .as_mut()
            .filter(|h| h.metadata.identity == *identity)
    }

    fn create_history(
        &mut self,
        identity: TableHistory,
        initial_schema: SchemaDefinition,
        config: &WalConfig,
    ) -> Result<(), WalError> {
        if let Some(history) = self.history_for(&identity) {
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
        if self.history.is_some() {
            return Err(invalid("backend already belongs to another history"));
        }
        let group = 1;
        let history_metadata = HistoryMetadata {
            format_version: 1,
            identity,
            initial_schema: initial_schema.clone(),
            last_csn: 0,
            reclaimed_through: 0,
            retired: false,
        };
        let mut batch = LogBatch::default();
        put(&mut batch, group, HISTORY, &history_metadata, config)?;
        self.write(&mut batch)?;
        self.history = Some(History {
            group,
            metadata: history_metadata,
            state: HistoryState::Ready,
            schemas: HashMap::from([(1, initial_schema)]),
        });
        Ok(())
    }

    fn history_summaries(&self) -> Vec<WalHistory> {
        self.history
            .iter()
            .map(|h| WalHistory {
                identity: h.metadata.identity.clone(),
                initial_schema: h.metadata.initial_schema.clone(),
                last_csn: h.metadata.last_csn,
                reclaimed_through: h.metadata.reclaimed_through,
                retired: h.metadata.retired,
            })
            .collect()
    }

    fn check_indexes(&self, identity: &TableHistory) -> Result<(), WalError> {
        let history = self
            .history_for(identity)
            .ok_or_else(|| WalError::HistoryNotFound {
                identity: identity.clone(),
            })?;
        check_indexes(&self.backend, history)
    }

    fn read_commit(
        &self,
        identity: &TableHistory,
        csn: CommitSeq,
    ) -> Result<KivoWalEntry, WalError> {
        let group = self
            .history_for(identity)
            .expect("reader owns an existing history")
            .group;
        self.reader
            .read(group, csn)?
            .ok_or_else(|| WalError::Corruption {
                identity: Some(identity.clone()),
                csn: Some(csn),
                reason: "missing revision in recovery range".into(),
            })
    }

    /// Write a batch durably. Any error poisons the resources so no caller can
    /// retry with stale in-memory state after an unknown backend outcome.
    fn write(&mut self, batch: &mut LogBatch) -> Result<(), WalError> {
        let result = (|| {
            backend::write(&self.backend, batch)?;
            #[cfg(test)]
            if mem::take(&mut self.fail_after_write) {
                return Err(backend::error(
                    "write completion",
                    Error::Io(io::Error::other("injected unknown write completion")),
                ));
            }
            Ok(())
        })();
        if result.is_err() {
            self.failed = true;
        }
        result
    }

    fn purge(&mut self) -> Result<PurgeReport, WalError> {
        let before = self.backend.get_used_size() as u64;
        // Backend rewrites live entries and control metadata across ALL groups.
        // Suggested compaction group IDs are not caller authorization.
        if let Err(error) = self.reader.purge() {
            self.failed = true;
            return Err(error);
        }
        Ok(PurgeReport {
            observed_bytes_before: before,
            observed_bytes_after: self.backend.get_used_size() as u64,
        })
    }

    fn shutdown(self, directory: &Path) -> Option<Arc<io::Error>> {
        let Resources {
            backend,
            reader,
            directory_lock,
            history,
            ..
        } = self;
        drop(reader);
        debug_assert_eq!(
            Arc::strong_count(&backend),
            1,
            "WAL close must hold the sole strong reference to the backend"
        );
        drop(backend);
        drop(history);
        release_directory_locks(directory, directory_lock, BackendLock::Opened)
            .err()
            .map(Arc::new)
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
    failed: bool,
    // None while an admitted call exclusively owns the resources.
    resources: Option<Resources>,
    close_error: Option<Arc<io::Error>>,
}
// Declared before lock guards and owned resources, so unwind cleanup precedes notification.
#[must_use]
struct CloseCompletion<'a> {
    shared: &'a Shared,
    armed: bool,
}
impl Drop for CloseCompletion<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let mut state = self.shared.gate.lock().unwrap_or_else(|e| e.into_inner());
        state.close_error = Some(Arc::new(io::Error::other("WAL close owner panicked")));
        state.state = State::Closed;
        self.shared.changed.notify_all();
    }
}
struct Shared {
    quota: Arc<Quota>,
    backend: Weak<Backend>,
    #[cfg(test)]
    sync_fault: Arc<SyncFault>,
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
pub(crate) struct HistoryLog {
    shared: Arc<Shared>,
}

/// Sequential recovery of a fixed history range. See [`RecoveryReader`].
pub(crate) struct HistoryRecoveryReader {
    shared: Weak<Shared>,
    pub(super) identity: TableHistory,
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

#[must_use]
struct Operation<'a> {
    shared: &'a Shared,
    resources: Option<Resources>,
}

/// An entered call may obtain its write lease while Close drains the store.
/// Prepared bytes alone carry no such admission right.
#[must_use]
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
                if resources.is_failed() {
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
        gate.failed |= thread::panicking();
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
        if thread::panicking() {
            // Never admit another operation if an outer caller catches an
            // upstream panic. Recovery requires a new process/store instance.
            if let Some(resources) = &mut self.resources {
                resources.fail();
            }
        }
        gate.failed |= self.resources.as_ref().is_some_and(Resources::is_failed);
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
        if gate.failed || gate.resources.as_ref().is_some_and(Resources::is_failed) {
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
                if resources.is_failed() {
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

impl HistoryLog {
    /// Snapshot known mappings without creating a missing history. Ordinary
    /// startup uses this only after the backend has validated local metadata.
    pub(crate) fn histories(&self) -> Result<Vec<WalHistory>, WalError> {
        let mut operation = self.shared.enter()?;
        Ok(operation.resources().history_summaries())
    }
}

impl WalStorage for HistoryLog {
    type Reader = HistoryRecoveryReader;

    fn initialize(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        let quota = Quota::new(config.max_disk_bytes);
        Self::start(config, database_id, true, quota)
    }

    fn open(config: WalConfig, database_id: String) -> Result<Self, WalError> {
        let quota = Quota::new(config.max_disk_bytes);
        Self::start(config, database_id, false, quota)
    }

    fn create_history(
        &self,
        identity: TableHistory,
        initial_schema: SchemaDefinition,
    ) -> Result<(), WalError> {
        let mut operation = self.shared.enter()?;
        codec::identity(&identity)?;
        codec::schema(&initial_schema)?;
        operation
            .resources()
            .create_history(identity, initial_schema, &self.shared.config)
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
        let resources = operation.resources();
        let id = baseline.checkpoint.history;
        codec::identity(&id)?;
        let (end, reclaimed_through, initial_schema) = {
            let history = resources
                .history_for(&id)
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
                HistoryState::RecoveryFailed => {
                    return Err(WalError::RecoveryFailed { identity: id });
                }
                _ => {
                    return Err(WalError::Conflict {
                        reason: "history is ready or has an active recovery reader".into(),
                    });
                }
            }
            (
                history.metadata.last_csn,
                history.metadata.reclaimed_through,
                history.metadata.initial_schema.clone(),
            )
        };
        resources.check_indexes(&id)?;
        let checkpoint = baseline.checkpoint.csn;
        if checkpoint < reclaimed_through {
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
            schemas.insert(1, initial_schema.clone());
        }
        if checkpoint != 0 && baseline.schemas.is_empty() {
            return Err(invalid("nonzero checkpoint requires schema snapshots"));
        }
        for snapshot in baseline.schemas {
            if snapshot.version == 0 {
                return Err(invalid("zero baseline schema version"));
            }
            codec::schema(&snapshot.definition)?;
            if snapshot.version == 1 && snapshot.definition != initial_schema {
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
        resources
            .history_for_mut(&id)
            .expect("validated history under exclusive operation")
            .state = HistoryState::Recovering(session.clone());
        Ok(HistoryRecoveryReader {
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
            .history_for_mut(&reader.identity)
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
        history.schemas = mem::take(&mut reader.schemas);
        history.state = HistoryState::Ready;
        reader.confirmed = true;
        // On every return path the local lease drops before the reader parameter.
        // Its Drop may need a fresh lease to abandon an unconfirmed session.
        Ok(summary)
    }

    fn reclaim(&self, boundary: ReclaimBoundary) -> Result<ReclaimReport, WalError> {
        let mut operation = self.shared.enter()?;
        let resources = operation.resources();
        let point = boundary.safe_through;
        let history =
            resources
                .history_for(&point.history)
                .ok_or_else(|| WalError::HistoryNotFound {
                    identity: point.history.clone(),
                })?;
        if !matches!(history.state, HistoryState::Ready) {
            return Err(WalError::Conflict {
                reason: "reclaim requires finished recovery".into(),
            });
        }
        if point.csn > history.metadata.last_csn {
            return Err(invalid("reclaim exceeds durable coverage"));
        }
        if point.csn <= history.metadata.reclaimed_through {
            return Ok(ReclaimReport {
                reclaimed_through: CommitPoint {
                    history: point.history,
                    csn: history.metadata.reclaimed_through,
                },
            });
        }
        let index = point
            .csn
            .checked_add(1)
            .ok_or_else(|| invalid("reclaim boundary overflow"))?;
        let mut metadata = history.metadata.clone();
        metadata.reclaimed_through = point.csn;
        let mut batch = LogBatch::default();
        batch.add_command(history.group, Command::Compact { index });
        put(
            &mut batch,
            history.group,
            HISTORY,
            &metadata,
            &self.shared.config,
        )?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("before_reclaim");
        // A returned write error poisons `resources`; never retry with stale state.
        resources.write(&mut batch)?;
        #[cfg(test)]
        crate::common::test_support::recovery_crashpoint("after_reclaim");
        resources
            .history_for_mut(&point.history)
            .expect("leased history")
            .metadata = metadata;
        Ok(ReclaimReport {
            reclaimed_through: point,
        })
    }

    fn retire_history(&self, identity: TableHistory) -> Result<(), WalError> {
        let mut operation = self.shared.enter()?;
        let resources = operation.resources();
        let history =
            resources
                .history_for(&identity)
                .ok_or_else(|| WalError::HistoryNotFound {
                    identity: identity.clone(),
                })?;
        if history.metadata.retired {
            return Ok(());
        }
        if matches!(history.state, HistoryState::Recovering(_)) {
            return Err(WalError::Conflict {
                reason: "retirement conflicts with recovery".into(),
            });
        }
        let mut metadata = history.metadata.clone();
        metadata.retired = true;
        metadata.reclaimed_through = metadata.last_csn;
        let mut batch = LogBatch::default();
        if metadata.last_csn > 0 {
            batch.add_command(
                history.group,
                Command::Compact {
                    index: metadata
                        .last_csn
                        .checked_add(1)
                        .ok_or_else(|| invalid("retirement revision overflow"))?,
                },
            );
        }
        put(
            &mut batch,
            history.group,
            HISTORY,
            &metadata,
            &self.shared.config,
        )?;
        resources.write(&mut batch)?;
        resources
            .history_for_mut(&identity)
            .expect("leased history")
            .metadata = metadata;
        Ok(())
    }

    fn purge(&self, _identity: &TableHistory) -> Result<PurgeReport, WalError> {
        let mut operation = self.shared.enter()?;
        operation.resources().purge()
    }

    fn close(&self) -> Result<(), WalError> {
        let mut completion = CloseCompletion {
            shared: &self.shared,
            armed: false,
        };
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
        completion.armed = true;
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
        self.finish_close(resources, completion)
    }
}

impl HistoryLog {
    /// Keep the exclusive history lease through the transition to Closing.
    /// A concurrent append or recovery must never start after the empty check.
    pub(super) fn close_empty(
        &self,
        id: &TableHistory,
        schema: &SchemaDefinition,
    ) -> Result<(), WalError> {
        let mut completion = CloseCompletion {
            shared: &self.shared,
            armed: false,
        };
        let mut operation = self.shared.enter()?;
        let resources = operation.resources();
        let history = resources
            .history_for(id)
            .ok_or_else(|| corrupt("abandon history identity"))?;
        let metadata = &history.metadata;
        if metadata.initial_schema != *schema
            || metadata.last_csn != 0
            || metadata.reclaimed_through != 0
            || metadata.retired
            || !matches!(
                history.state,
                HistoryState::Ready | HistoryState::NeedsRecovery
            )
        {
            return Err(WalError::Conflict {
                reason: "history is not empty and idle at its initial schema".into(),
            });
        }
        resources.check_indexes(id)?;
        {
            let mut gate = self.shared.gate.lock().map_err(|_| WalError::Failed)?;
            if gate.state != State::Open || gate.active_appends != 0 || gate.failed {
                return Err(WalError::Conflict {
                    reason: "history is busy or closing".into(),
                });
            }
            gate.state = State::Closing;
            completion.armed = true;
        }
        let resources = operation.resources.take().expect("exclusive history lease");
        drop(operation);
        self.finish_close(resources, completion)
    }

    fn finish_close(
        &self,
        resources: Resources,
        mut completion: CloseCompletion<'_>,
    ) -> Result<(), WalError> {
        let error = resources.shutdown(Path::new(&self.shared.config.dir));
        let mut gate = self.shared.gate.lock().unwrap_or_else(|p| p.into_inner());
        gate.close_error = error;
        gate.state = State::Closed;
        completion.armed = false;
        self.shared.changed.notify_all();
        close_result(&gate.close_error)
    }
}

#[cfg(test)]
pub(crate) struct BackendLockPause {
    pub entered: mpsc::Receiver<()>,
    pub release: mpsc::SyncSender<()>,
}

#[cfg(test)]
struct BackendFenceHook {
    directory: PathBuf,
    entered: mpsc::SyncSender<()>,
    release: mpsc::Receiver<()>,
}

#[cfg(test)]
static BACKEND_FENCE_HOOK: Mutex<Option<BackendFenceHook>> = Mutex::new(None);

#[cfg(test)]
pub(crate) fn pause_next_backend_lock_fence(directory: PathBuf) -> BackendLockPause {
    let (entered_tx, entered) = mpsc::sync_channel(1);
    let (release, release_rx) = mpsc::sync_channel(1);
    let mut guard = BACKEND_FENCE_HOOK.lock().expect("backend fence hook mutex");
    assert!(guard.is_none(), "backend fence hook already armed");
    *guard = Some(BackendFenceHook {
        directory,
        entered: entered_tx,
        release: release_rx,
    });
    BackendLockPause { entered, release }
}

#[cfg(test)]
fn pause_before_backend_lock(directory: &Path) {
    let matched = {
        let mut guard = BACKEND_FENCE_HOOK.lock().expect("backend fence hook mutex");
        if guard
            .as_ref()
            .is_some_and(|hook| hook.directory == directory)
        {
            guard.take()
        } else {
            None
        }
    };
    if let Some(hook) = matched {
        let _ = hook.entered.send(());
        let _ = hook.release.recv();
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

#[cfg(test)]
mod tests;

mod append;
mod metadata;
mod recovery;
use metadata::{BackendLock, check_indexes, put, release_directory_locks};
#[cfg(test)]
mod prepared_equivalence;
