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

use super::error;
use super::registry::Registration;
use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;

pub(super) struct Spill {
    manager: Arc<DiskManager>,
}

impl Spill {
    /// Remove only the owned child and construct the shared ledger. The caller
    /// runs this on a blocking thread, before the database accepts queries.
    pub(super) fn open(config: &KivoConfig) -> Result<Self, EngineError> {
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
            manager: Arc::new(manager),
        })
    }

    pub(super) fn manager(&self) -> Arc<DiskManager> {
        self.manager.clone()
    }

    /// Files retain this query's completion responsibility while the shared
    /// manager owns file creation, writing and the global disk limit.
    pub(super) fn for_query(
        &self,
        registration: Arc<Registration>,
    ) -> Result<Arc<DiskManager>, EngineError> {
        DiskManagerBuilder::default()
            .with_mode(DiskManagerMode::Custom(Arc::new(QuerySpillFiles {
                shared: self.manager(),
                registration,
            })))
            .build()
            .map(Arc::new)
            .map_err(error::from_datafusion)
    }
}

struct QuerySpillFiles {
    shared: Arc<DiskManager>,
    registration: Arc<Registration>,
}

impl TempFileFactory for QuerySpillFiles {
    fn create_temp_file(&self, description: &str) -> DataFusionResult<Arc<dyn SpillFile>> {
        Ok(Arc::new(QuerySpillFile {
            file: self.shared.create_tmp_file(description)?,
            _registration: self.registration.clone(),
        }))
    }
}

#[must_use]
struct QuerySpillFile {
    // Rust drops fields in declaration order. Delete the file before releasing
    // the registration, so registry drain cannot finish while this file remains.
    file: Arc<dyn SpillFile>,
    _registration: Arc<Registration>,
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
        self.file.open_writer()
    }
}
