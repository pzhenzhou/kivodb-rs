//! Public raft-engine FileSystem adapter. All bytes and syncs use real files.
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission, WriteExt};

type NativeHandle = <DefaultFileSystem as FileSystem>::Handle;
type NativeWriter = <DefaultFileSystem as FileSystem>::Writer;
#[derive(Default)]
pub(super) struct MeasuredFs {
    #[cfg(test)]
    pub fault: Arc<SyncFault>,
}
pub(super) struct FileHandle {
    inner: Arc<NativeHandle>,
    #[cfg(test)]
    fault: Arc<SyncFault>,
}
pub(super) struct FileWriter(NativeWriter);
impl FileSystem for MeasuredFs {
    type Handle = FileHandle;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = FileWriter;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<FileHandle> {
        Ok(FileHandle {
            inner: Arc::new(DefaultFileSystem.create(path)?),
            #[cfg(test)]
            fault: self.fault.clone(),
        })
    }

    fn open<P: AsRef<Path>>(&self, path: P, permission: Permission) -> io::Result<FileHandle> {
        Ok(FileHandle {
            inner: Arc::new(DefaultFileSystem.open(path, permission)?),
            #[cfg(test)]
            fault: self.fault.clone(),
        })
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        DefaultFileSystem.delete(path)
    }

    fn rename<P: AsRef<Path>>(&self, a: P, b: P) -> io::Result<()> {
        DefaultFileSystem.rename(a, b)
    }

    fn new_reader(&self, h: Arc<FileHandle>) -> io::Result<Self::Reader> {
        DefaultFileSystem.new_reader(h.inner.clone())
    }

    fn new_writer(&self, h: Arc<FileHandle>) -> io::Result<FileWriter> {
        Ok(FileWriter(DefaultFileSystem.new_writer(h.inner.clone())?))
    }
}
impl Handle for FileHandle {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.inner.truncate(offset)
    }

    fn file_size(&self) -> io::Result<usize> {
        self.inner.file_size()
    }

    fn sync(&self) -> io::Result<()> {
        let start = Instant::now();
        #[cfg(test)]
        self.fault.enter()?;
        let result = self.inner.sync();
        super::measure::update(|s| {
            s.sync += start.elapsed();
            s.sync_calls += 1;
        });
        result
    }
}
impl Write for FileWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let start = Instant::now();
        let result = self.0.write(bytes);
        super::measure::update(|s| {
            s.file_write += start.elapsed();
            if let Ok(n) = &result {
                s.written_bytes += *n as u64;
            }
        });
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}
impl Seek for FileWriter {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        self.0.seek(p)
    }
}
impl WriteExt for FileWriter {
    fn truncate(&mut self, n: usize) -> io::Result<()> {
        self.0.truncate(n)
    }

    fn allocate(&mut self, offset: usize, size: usize) -> io::Result<()> {
        self.0.allocate(offset, size)
    }
}

#[cfg(test)]
#[derive(Default)]
pub(crate) struct SyncFault {
    state: std::sync::Mutex<(bool, bool, bool, bool)>,
    changed: std::sync::Condvar,
}
#[cfg(test)]
impl SyncFault {
    pub fn arm(&self, fail: bool) {
        *self.state.lock().unwrap() = (true, false, false, fail);
    }

    pub fn wait(&self) {
        let (state, timeout) = self
            .changed
            .wait_timeout_while(
                self.state.lock().unwrap(),
                std::time::Duration::from_secs(10),
                |s| !s.1,
            )
            .unwrap();
        assert!(
            !timeout.timed_out() && state.1,
            "real backend never entered sync"
        );
    }

    pub fn entered(&self) -> bool {
        self.state.lock().unwrap().1
    }

    pub fn release(&self) {
        self.state.lock().unwrap().2 = true;
        self.changed.notify_all();
    }

    fn enter(&self) -> io::Result<()> {
        let mut s = self.state.lock().unwrap();
        if !s.0 {
            return Ok(());
        }
        s.0 = false;
        s.1 = true;
        self.changed.notify_all();
        let (s, timeout) = self
            .changed
            .wait_timeout_while(s, std::time::Duration::from_secs(15), |s| !s.2)
            .unwrap();
        assert!(!timeout.timed_out(), "sync fault was not released");
        if s.3 {
            Err(io::Error::other("injected real sync failure"))
        } else {
            Ok(())
        }
    }
}
