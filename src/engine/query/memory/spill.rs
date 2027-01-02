//! Database-owned temporary disk space shared by all query sessions.
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::{fs, io};

use bytes::Bytes;
use datafusion::common::Result as DataFusionResult;
use datafusion::execution::disk_manager::{DiskManager, DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::spill_file::{SpillFile, SpillWriter, TempFileFactory};
use futures_util::Stream;

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::query::error;
use crate::query::registry::Registration;
use crate::resources::volume::{Space, Volume};

pub(in crate::query) struct Spill {
    volume: Option<Arc<Volume>>,
    manager: Arc<DiskManager>,
}

impl Spill {
    /// Remove only the owned child and construct the shared ledger. The caller
    /// runs this on a blocking thread, before the database accepts queries.
    pub(in crate::query) fn open(
        config: &KivoConfig,
        volume: Option<Arc<Volume>>,
    ) -> Result<Self, EngineError> {
        let directory = Path::new(&config.wal.dir)
            .join(&config.query.spill.dir)
            .join("kivodb-spill");
        match fs::remove_dir_all(&directory) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(EngineError::LocalIo(Arc::new(error))),
        }
        fs::create_dir_all(&directory).map_err(|error| EngineError::LocalIo(Arc::new(error)))?;
        let manager = DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Directories(vec![directory]))
            .with_max_temp_directory_size(config.query.spill.max_bytes)
            .build()
            .map_err(|error| EngineError::LocalIo(Arc::new(io::Error::other(error))))?;
        Ok(Self {
            volume,
            manager: Arc::new(manager),
        })
    }

    pub(in crate::query) fn manager(&self) -> Arc<DiskManager> {
        self.manager.clone()
    }

    /// Files retain this query's completion responsibility while the shared
    /// manager owns file creation, writing and the global disk limit.
    pub(in crate::query) fn for_query(
        &self,
        registration: Arc<Registration>,
    ) -> Result<Arc<DiskManager>, EngineError> {
        DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Custom(Arc::new(QuerySpillFiles {
                volume: self.volume.clone(),
                shared: self.manager(),
                registration,
            })))
            .build()
            .map(Arc::new)
            .map_err(error::from_datafusion)
    }
}

struct QuerySpillFiles {
    volume: Option<Arc<Volume>>,
    shared: Arc<DiskManager>,
    registration: Arc<Registration>,
}

impl TempFileFactory for QuerySpillFiles {
    fn create_temp_file(&self, description: &str) -> DataFusionResult<Arc<dyn SpillFile>> {
        let file: Arc<dyn SpillFile> = Arc::new(QuerySpillFile {
            file: self.shared.create_tmp_file(description)?,
            space: self
                .volume
                .as_ref()
                .map(|v| v.reserve(0).map(Arc::new))
                .transpose()
                .map_err(error::to_datafusion)?,
            registration: self.registration.clone(),
        });
        let path = file.path().ok_or_else(|| {
            datafusion::error::DataFusionError::Internal("local spill file has no path".into())
        })?;
        self.registration
            .register_spill(path, Arc::downgrade(&file))
            .map_err(error::to_datafusion)?;
        Ok(file)
    }
}

#[must_use]
struct QuerySpillFile {
    // Rust drops fields in declaration order. Delete the file before releasing
    // the registration, so registry drain cannot finish while this file remains.
    file: Arc<dyn SpillFile>,
    space: Option<Arc<Space>>,
    registration: Arc<Registration>,
}

impl Drop for QuerySpillFile {
    fn drop(&mut self) {
        if let Some(path) = self.file.path() {
            self.registration.remove_spill(path);
        }
    }
}

impl SpillFile for QuerySpillFile {
    fn path(&self) -> Option<&Path> {
        self.file.path()
    }

    fn size(&self) -> Option<u64> {
        self.file.size()
    }

    fn read_stream(
        &self,
    ) -> DataFusionResult<Pin<Box<dyn Stream<Item = DataFusionResult<Bytes>> + Send>>> {
        self.file.read_stream()
    }

    fn open_writer(&self) -> DataFusionResult<Box<dyn SpillWriter>> {
        let inner = self.file.open_writer()?;
        let Some(space) = self.space.clone() else {
            return Ok(inner);
        };
        Ok(Box::new(Writer {
            inner,
            space,
            bytes: self.file.size().unwrap_or_default(),
        }))
    }
}
struct Writer {
    inner: Box<dyn SpillWriter>,
    space: Arc<Space>,
    bytes: u64,
}
impl io::Write for Writer {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.space
            .resize(self.bytes.saturating_add(data.len() as u64))
            .map_err(io::Error::other)?;
        let result = self.inner.write(data);
        if let Ok(n) = result {
            self.bytes += n as u64;
        }
        self.space.resize(self.bytes).map_err(io::Error::other)?;
        result
    }

    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}
impl SpillWriter for Writer {
    fn finish(&mut self) -> DataFusionResult<()> {
        self.inner.finish()
    }
}
