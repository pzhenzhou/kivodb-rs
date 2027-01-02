//! Public raft-engine FileSystem adapter. All bytes and syncs use real files.
use std::io::{self, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

use raft_engine::env::{DefaultFileSystem, FileSystem, Handle, Permission, WriteExt};

type NativeHandle = <DefaultFileSystem as FileSystem>::Handle;
type NativeWriter = <DefaultFileSystem as FileSystem>::Writer;
mod quota;
pub(super) use quota::Quota;
pub(super) struct MeasuredFs {
    quota: Arc<Quota>,
    #[cfg(test)]
    pub fault: Arc<SyncFault>,
}
impl MeasuredFs {
    pub(super) fn new(quota: Arc<Quota>) -> Self {
        Self {
            quota,
            #[cfg(test)]
            fault: Arc::default(),
        }
    }
}
pub(super) struct FileHandle {
    charge: quota::FileCharge,
    inner: Arc<NativeHandle>,
    #[cfg(test)]
    fault: Arc<SyncFault>,
}
pub(super) struct FileWriter {
    inner: NativeWriter,
    handle: Arc<FileHandle>,
    offset: u64,
}
impl FileSystem for MeasuredFs {
    type Handle = FileHandle;
    type Reader = <DefaultFileSystem as FileSystem>::Reader;
    type Writer = FileWriter;

    fn create<P: AsRef<Path>>(&self, path: P) -> io::Result<FileHandle> {
        Ok(FileHandle {
            inner: Arc::new(DefaultFileSystem.create(path.as_ref())?),
            charge: self.quota.attach(path.as_ref())?,
            #[cfg(test)]
            fault: self.fault.clone(),
        })
    }

    fn open<P: AsRef<Path>>(&self, path: P, permission: Permission) -> io::Result<FileHandle> {
        Ok(FileHandle {
            inner: Arc::new(DefaultFileSystem.open(path.as_ref(), permission)?),
            charge: self.quota.attach(path.as_ref())?,
            #[cfg(test)]
            fault: self.fault.clone(),
        })
    }

    fn delete<P: AsRef<Path>>(&self, path: P) -> io::Result<()> {
        self.quota
            .delete(path.as_ref(), || DefaultFileSystem.delete(path.as_ref()))
    }

    fn rename<P: AsRef<Path>>(&self, a: P, b: P) -> io::Result<()> {
        DefaultFileSystem.rename(a, b)
    }

    fn new_reader(&self, h: Arc<FileHandle>) -> io::Result<Self::Reader> {
        DefaultFileSystem.new_reader(h.inner.clone())
    }

    fn new_writer(&self, h: Arc<FileHandle>) -> io::Result<FileWriter> {
        Ok(FileWriter {
            inner: DefaultFileSystem.new_writer(h.inner.clone())?,
            handle: h,
            offset: 0,
        })
    }
}
impl Handle for FileHandle {
    fn truncate(&self, offset: usize) -> io::Result<()> {
        self.charge
            .truncate(offset as u64, || self.inner.truncate(offset))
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
        self.handle
            .charge
            .grow(self.offset.saturating_add(bytes.len() as u64))?;
        let result = self.inner.write(bytes);
        if let Ok(n) = result {
            self.offset += n as u64;
        }
        super::measure::update(|s| {
            s.file_write += start.elapsed();
            if let Ok(n) = &result {
                s.written_bytes += *n as u64;
            }
        });
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
impl Seek for FileWriter {
    fn seek(&mut self, p: SeekFrom) -> io::Result<u64> {
        self.offset = self.inner.seek(p)?;
        Ok(self.offset)
    }
}
impl WriteExt for FileWriter {
    fn truncate(&mut self, n: usize) -> io::Result<()> {
        self.handle
            .charge
            .truncate(n as u64, || self.inner.truncate(n))?;
        self.offset = n as u64;
        Ok(())
    }

    fn allocate(&mut self, offset: usize, size: usize) -> io::Result<()> {
        // Preallocation is optional. Actual writes always check the hard limit.
        #[cfg(target_os = "linux")]
        if self
            .handle
            .charge
            .grow(offset.saturating_add(size) as u64)
            .is_err()
        {
            return Ok(());
        }
        self.inner.allocate(offset, size)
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

#[cfg(test)]
#[test]
fn media_capacity_wal_shared_growth_and_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let a = dir.path().join("a");
    let b = dir.path().join("b");
    let quota = Quota::new(100);
    let fs = MeasuredFs::new(quota.clone());
    let other = MeasuredFs::new(quota);
    let mut writer = fs.new_writer(Arc::new(fs.create(&a).unwrap())).unwrap();
    writer.write_all(&[7; 60]).unwrap();
    drop(writer);
    let reopened = fs.open(&a, Permission::ReadWrite).unwrap();
    let mut second = other
        .new_writer(Arc::new(other.create(&b).unwrap()))
        .unwrap();
    second.write_all(&[1; 40]).unwrap();
    assert_eq!(
        second.write(&[0]).unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    reopened.truncate(30).unwrap();
    second.write_all(&[2; 30]).unwrap();
    drop(reopened);
    fs.delete(a).unwrap();
    second.write_all(&[3; 30]).unwrap();
    assert_eq!(b.metadata().unwrap().len(), 100);
}
