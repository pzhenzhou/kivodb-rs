//! Local artifact ownership. Failed deletion retains its disk reservation.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::{fs, io, mem};

use imbl::HashMap as PersistentMap;
use serde::{Deserialize, Serialize};

use crate::domain::error::EngineError;
use crate::resources::volume::{ExactLease, Purpose, Volume};
use crate::resources::{Claim, Ledger};

struct Retired {
    path: PathBuf,
    _lease: Option<Arc<ExactLease>>,
    next: Option<Box<Retired>>,
}
#[derive(Default)]
struct Pending {
    head: Option<Box<Retired>>,
    installed: HashMap<PathBuf, Installed>,
}

/// Identity of the immutable route file owned with the installed shard set.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Routes {
    pub snapshot: u64,
    pub id: u128,
    pub count: u64,
    pub digest: [u8; 32],
}

#[derive(Clone, Default)]
pub(super) struct Installed {
    pub routes: Option<Routes>,
    files: PersistentMap<PathBuf, Charge>,
}
#[derive(Clone)]
struct Charge {
    lease: Arc<ExactLease>,
    lower: Arc<[u8]>,
}

impl Installed {
    pub fn add(&mut self, file: &OwnedFile, lower: &[u8]) -> Result<(), EngineError> {
        if !self.files.contains_key(file.path()) {
            self.files.insert(
                file.path.clone(),
                Charge {
                    lease: file.lease.clone().ok_or_else(failed)?,
                    lower: lower.into(),
                },
            );
        }
        Ok(())
    }

    // Keep unchanged paths shared with the installed generation. Only a
    // shard rewrite changes the index. Delta and carry commits skip this.
    pub fn prune(&mut self, keep: impl Fn(&Path, &[u8]) -> bool) -> Vec<PathBuf> {
        let mut retired = Vec::new();
        for (path, charge) in &self.files {
            if !keep(path, &charge.lower) {
                retired.push(path.clone());
            }
        }
        for path in &retired {
            self.files.remove(path);
        }
        retired
    }
}
/// Composition supplies the service ledger. The lock only links owned nodes;
/// allocation, file I/O and lease release happen outside the critical section.
pub(super) struct LocalFiles {
    ledger: Arc<Ledger>,
    limit: u64,
    volume: Option<Arc<Volume>>,
    pending: Mutex<Pending>,
}
impl LocalFiles {
    #[cfg(test)]
    pub fn new(ledger: Arc<Ledger>, limit: u64) -> Arc<Self> {
        Self::with_volume(ledger, limit, None)
    }

    pub fn with_volume(ledger: Arc<Ledger>, limit: u64, volume: Option<Arc<Volume>>) -> Arc<Self> {
        Arc::new(Self {
            volume,
            ledger,
            limit,
            pending: Mutex::new(Pending::default()),
        })
    }

    pub fn own(self: &Arc<Self>, path: PathBuf) -> OwnedFile {
        OwnedFile {
            path,
            lease: None,
            owner: self.clone(),
        }
    }

    fn charge(
        &self,
        path: &Path,
        bytes: u64,
        purpose: Purpose,
    ) -> Result<Arc<ExactLease>, EngineError> {
        let installed = self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .get(path.parent().ok_or_else(failed)?)
            .and_then(|state| state.files.get(path))
            .map(|charge| charge.lease.clone());
        if let Some(lease) = installed {
            return Ok(lease);
        }
        let claims = vec![Claim::global("exact local shards", bytes, self.limit)];
        let lease = self
            .ledger
            .reserve(&mut self.ledger.lock(), claims, "exact shard build")?;
        Ok(Arc::new(ExactLease {
            component: lease,
            space: self
                .volume
                .as_ref()
                .map(|v| v.claim(bytes, purpose))
                .transpose()?,
        }))
    }

    /// Never create an unlink-on-drop owner for an existing file before
    /// admission succeeds. A resource error must preserve the installation.
    pub fn restore(
        self: &Arc<Self>,
        path: &Path,
        bytes: u64,
        lower: &[u8],
    ) -> Result<OwnedFile, EngineError> {
        let lease = self.charge(path, bytes, Purpose::Shared)?;
        let file = OwnedFile {
            path: path.to_owned(),
            lease: Some(lease),
            owner: self.clone(),
        };
        self.retain(&file, lower)?;
        Ok(file)
    }

    pub fn current(&self, directory: &Path) -> Result<Installed, EngineError> {
        Ok(self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .get(directory)
            .cloned()
            .unwrap_or_default())
    }

    /// The publication owner serializes replacements for one history.
    pub fn install(
        &self,
        directory: &Path,
        replacement: Installed,
        retired: &[PathBuf],
    ) -> Result<(), EngineError> {
        let previous = self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .insert(directory.to_path_buf(), replacement);
        if let Some(previous) = previous {
            for path in retired {
                if let Some(charge) = previous.files.get(path)
                    && Arc::strong_count(&charge.lease) == 1
                {
                    self.retire(
                        Box::new(Retired {
                            path: path.clone(),
                            _lease: Some(charge.lease.clone()),
                            next: None,
                        }),
                        |path| fs::remove_file(path),
                    );
                }
            }
        }
        Ok(())
    }

    pub fn retain(&self, file: &OwnedFile, lower: &[u8]) -> Result<(), EngineError> {
        let directory = file.path.parent().ok_or_else(failed)?;
        let mut current = self.current(directory)?;
        // Recovery may replace a missing shard under a fresh filename.
        current.routes = None;
        current.add(file, lower)?;
        self.install(directory, current, &[])
    }

    /// Retry a detached list once. A failed unlink stays charged for a later
    /// retry; absence means cleanup already succeeded. Poison stops admission.
    pub fn reclaim(&self) -> Result<(), EngineError> {
        let mut pending = {
            let mut state = self.pending.lock().map_err(|_| failed())?;
            state.head.take()
        };
        while let Some(mut file) = pending {
            pending = file.next.take();
            self.retire(file, |path| fs::remove_file(path));
        }
        Ok(())
    }

    fn retire(&self, mut file: Box<Retired>, remove: impl FnOnce(&Path) -> io::Result<()>) {
        match remove(&file.path) {
            Ok(()) => return,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return,
            Err(error) => log::warn!(
                "exact shard cleanup failed: {}: {error}",
                file.path.display()
            ),
        }
        match self.pending.lock() {
            Ok(mut pending) => {
                file.next = pending.head.take();
                pending.head = Some(file);
            }
            Err(_) => {
                // A failed owner must not declare an undeleted file free.
                // Retain this lease until process exit; future admission fails.
                mem::forget(file);
            }
        }
    }
}
impl Drop for LocalFiles {
    fn drop(&mut self) {
        // Avoid recursively dropping a long retry list at service shutdown.
        let Ok(pending) = self.pending.get_mut() else {
            return;
        };
        let mut next = pending.head.take();
        while let Some(mut file) = next {
            next = file.next.take();
            if let Err(error) = fs::remove_file(&file.path)
                && error.kind() != io::ErrorKind::NotFound
            {
                // A surviving service ledger must still see these disk bytes.
                mem::forget(file);
            }
        }
    }
}
#[must_use]
pub(super) struct OwnedFile {
    path: PathBuf,
    lease: Option<Arc<ExactLease>>,
    owner: Arc<LocalFiles>,
}
impl OwnedFile {
    pub fn projection_lease(&self) -> Result<Arc<ExactLease>, EngineError> {
        self.lease.clone().ok_or_else(failed)
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reserve the complete output before the first write, including a partial
    /// file left by failed write/sync/validation. A file is charged only once.
    pub fn reserve(&mut self, bytes: u64) -> Result<(), EngineError> {
        self.reserve_for(bytes, Purpose::Shared)
    }

    pub fn reserve_for(&mut self, bytes: u64, purpose: Purpose) -> Result<(), EngineError> {
        if self.lease.is_some() {
            return Err(EngineError::Conflict {
                reason: "local file already charged".into(),
            });
        }
        self.lease = Some(self.owner.charge(&self.path, bytes, purpose)?);
        Ok(())
    }
}
impl Drop for OwnedFile {
    fn drop(&mut self) {
        match self.owner.pending.lock() {
            Ok(state)
                if self
                    .path
                    .parent()
                    .and_then(|parent| state.installed.get(parent))
                    .is_some_and(|state| state.files.contains_key(&self.path)) =>
            {
                return;
            }
            Ok(_) => {}
            Err(_) => {
                mem::forget(self.lease.take());
                return;
            }
        }
        let file = Box::new(Retired {
            path: mem::take(&mut self.path),
            _lease: self.lease.take(),
            next: None,
        });
        self.owner.retire(file, |path| fs::remove_file(path));
    }
}
fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "exact local files",
        reason: "poisoned cleanup ownership".into(),
    }
}

#[cfg(test)]
#[path = "local_files_tests.rs"]
mod tests;
