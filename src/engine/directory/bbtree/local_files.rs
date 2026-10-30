//! Local artifact ownership. Failed deletion retains its disk reservation.
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::{fs, io, mem};

use crate::domain::error::EngineError;
use crate::resources::{Claim, Lease, Ledger};

struct Retired {
    path: PathBuf,
    _lease: Option<Arc<Lease>>,
    next: Option<Box<Retired>>,
}
#[derive(Default)]
struct Pending {
    head: Option<Box<Retired>>,
    installed: HashMap<PathBuf, Arc<HashMap<PathBuf, Arc<Lease>>>>,
}
/// Composition supplies the service ledger. The lock only links owned nodes;
/// allocation, file I/O and lease release happen outside the critical section.
pub(super) struct LocalFiles {
    ledger: Arc<Ledger>,
    limit: u64,
    pending: Mutex<Pending>,
}
impl LocalFiles {
    pub fn new(ledger: Arc<Ledger>, limit: u64) -> Arc<Self> {
        Arc::new(Self {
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

    /// Installed files keep their disk charge after their last mmap closes.
    /// The publication owner serializes replacements for one history.
    pub fn install(&self, directory: &Path, files: &[&OwnedFile]) -> Result<(), EngineError> {
        let replacement: HashMap<_, _> = files
            .iter()
            .map(|file| Ok((file.path.clone(), file.lease.clone().ok_or_else(failed)?)))
            .collect::<Result<_, EngineError>>()?;
        let replacement = Arc::new(replacement);
        let previous = self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .insert(directory.to_path_buf(), replacement.clone());
        if let Some(previous) = previous {
            for (path, lease) in previous.iter() {
                // One reference belongs to the previous installed record. A live
                // ReadView owns another reference and defers deletion to Drop.
                if !replacement.contains_key(path) && Arc::strong_count(lease) == 1 {
                    self.retire(
                        Box::new(Retired {
                            path: path.clone(),
                            _lease: Some(lease.clone()),
                            next: None,
                        }),
                        |path| fs::remove_file(path),
                    );
                }
            }
        }
        Ok(())
    }

    pub fn retain(&self, file: &OwnedFile) -> Result<(), EngineError> {
        let lease = file.lease.clone().ok_or_else(failed)?;
        let directory = file.path.parent().ok_or_else(failed)?.to_path_buf();
        let previous = self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .get(&directory)
            .cloned();
        let mut replacement = previous.as_deref().cloned().unwrap_or_default();
        replacement.insert(file.path.clone(), lease);
        let replacement = Arc::new(replacement);
        // All installation and recovery mutations hold the service exact-work
        // permit. File Drop only observes this registry.
        let old = self
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .insert(directory, replacement);
        drop(old);
        Ok(())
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
    lease: Option<Arc<Lease>>,
    owner: Arc<LocalFiles>,
}
impl OwnedFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Reserve the complete output before the first write, including a partial
    /// file left by failed write/sync/validation. A file is charged only once.
    pub fn reserve(&mut self, bytes: u64) -> Result<(), EngineError> {
        if self.lease.is_some() {
            return Err(EngineError::Conflict {
                reason: "local file already charged".into(),
            });
        }
        let installed = self
            .owner
            .pending
            .lock()
            .map_err(|_| failed())?
            .installed
            .get(self.path.parent().ok_or_else(failed)?)
            .and_then(|files| files.get(&self.path))
            .cloned();
        if let Some(lease) = installed {
            self.lease = Some(lease);
            return Ok(());
        }
        let claims = vec![Claim::global("exact local shards", bytes, self.owner.limit)];
        let lease = self.owner.ledger.reserve(
            &mut self.owner.ledger.lock(),
            claims,
            "exact shard build",
        )?;
        self.lease = Some(Arc::new(lease));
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
                    .is_some_and(|files| files.contains_key(&self.path)) =>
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
