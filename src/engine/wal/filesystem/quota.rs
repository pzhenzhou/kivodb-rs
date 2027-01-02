//! All history backends on this WAL share the same physical file budget.
//! File identity survives publication of a new history by directory rename.
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex};

use crate::common::config::WalConfig;
use crate::wal::codec;
use crate::wal::error::WalError;

#[cfg(unix)]
type Id = (u64, u64);
#[cfg(not(unix))]
type Id = std::path::PathBuf;

fn identity(path: &Path) -> io::Result<Id> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = path.metadata()?;
        Ok((m.dev(), m.ino()))
    }
    #[cfg(not(unix))]
    {
        path.canonicalize()
    }
}

#[derive(Default)]
struct Used {
    bytes: u64,
    files: HashMap<Id, u64>,
}

pub(in crate::wal) struct Quota {
    limit: u64,
    used: Mutex<Used>,
}

pub(super) struct FileCharge {
    quota: Arc<Quota>,
    id: Id,
}
fn unavailable() -> io::Error {
    io::Error::other("WAL disk accounting unavailable")
}
impl Quota {
    pub(in crate::wal) fn new(limit: u64) -> Arc<Self> {
        Arc::new(Self {
            limit,
            used: Mutex::default(),
        })
    }

    pub(in crate::wal) fn check_append(&self, bytes: u64) -> Result<(), WalError> {
        let used = self.used.lock().map_err(|_| WalError::Failed)?.bytes;
        // Leave the configured control headroom available for purge.
        codec::limit(
            "WAL disk bytes",
            used.saturating_add(bytes)
                .saturating_add(WalConfig::CONTROL_BYTES),
            self.limit,
        )
    }

    pub(super) fn attach(self: &Arc<Self>, path: &Path) -> io::Result<FileCharge> {
        let charge = FileCharge {
            quota: self.clone(),
            id: identity(path)?,
        };
        charge.grow(path.metadata()?.len())?;
        Ok(charge)
    }

    pub(super) fn delete(
        &self,
        path: &Path,
        remove: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        let id = identity(path)?;
        remove()?;
        let mut used = self.used.lock().map_err(|_| unavailable())?;
        if let Some(bytes) = used.files.remove(&id) {
            used.bytes -= bytes;
        }
        Ok(())
    }

    pub(in crate::wal) fn remove_empty_history(&self, path: &Path) -> io::Result<()> {
        for file in std::fs::read_dir(path)? {
            let file = file?;
            if file.file_type()?.is_file() {
                self.delete(&file.path(), || std::fs::remove_file(file.path()))?;
            }
        }
        std::fs::remove_dir_all(path)
    }
}
impl FileCharge {
    // Each raft-engine file has one writer. Never keep a quota guard during I/O.
    pub(super) fn grow(&self, end: u64) -> io::Result<()> {
        let mut used = self.quota.used.lock().map_err(|_| unavailable())?;
        let current = used.files.get(&self.id).copied().unwrap_or_default();
        if end > current {
            if end - current > self.quota.limit - used.bytes {
                return Err(io::Error::new(io::ErrorKind::StorageFull, "WAL disk bytes"));
            }
            used.bytes += end - current;
            used.files.insert(self.id.to_owned(), end);
        }
        Ok(())
    }

    pub(super) fn truncate(
        &self,
        end: u64,
        operation: impl FnOnce() -> io::Result<()>,
    ) -> io::Result<()> {
        self.grow(end)?;
        operation()?;
        let mut used = self.quota.used.lock().map_err(|_| unavailable())?;
        if let Some(bytes) = used.files.get_mut(&self.id) {
            let removed = bytes.saturating_sub(end);
            *bytes = end;
            used.bytes -= removed;
        }
        Ok(())
    }
}
