//! Temporary artifacts and their resource ownership for checkpoint construction.
use std::path::PathBuf;
use std::sync::Arc;

use tokio::sync::OwnedSemaphorePermit;

use super::{Utilization, io};
use crate::domain::error::EngineError;
use crate::resources::volume::Space;
use crate::visibility::ReadView;

/// A reservation follows files through success and failed cleanup, not observers.
pub(crate) struct Directory {
    pub path: PathBuf,
    pub bytes: u64,
    pub(super) owned: bool,
    job: Option<Arc<crate::resources::pressure::Job>>,
    space: Option<Space>,
    permit: Option<OwnedSemaphorePermit>,
}
impl Directory {
    pub(crate) fn reserved(path: PathBuf, permit: OwnedSemaphorePermit) -> Self {
        Self {
            path,
            bytes: 0,
            owned: false,
            job: None,
            space: None,
            permit: Some(permit),
        }
    }

    pub(crate) fn with_space(mut self, space: Option<Space>) -> Self {
        self.space = space;
        self
    }

    pub(crate) fn with_job(mut self, job: Arc<crate::resources::pressure::Job>) -> Self {
        self.job = Some(job);
        self
    }

    pub(crate) fn job(&self) -> Option<&Arc<crate::resources::pressure::Job>> {
        self.job.as_ref()
    }

    pub(crate) fn deadline(&self, timeout: std::time::Duration) -> tokio::time::Instant {
        self.job.as_ref().map_or_else(
            || tokio::time::Instant::now() + timeout,
            |job| job.deadline(),
        )
    }

    pub(crate) fn record_encoder_yields(&self, count: u64) {
        if let Some(job) = &self.job {
            job.record_encoder_yields(count);
        }
    }

    pub(crate) async fn step(&self) -> Result<(), EngineError> {
        if let Some(job) = &self.job {
            job.step().await?;
        }
        Ok(())
    }

    /// Move the directory reservation with blocking local work, including unwind.
    pub(crate) async fn blocking<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, EngineError> + Send + 'static,
    ) -> Result<T, EngineError> {
        let placeholder = Self {
            path: self.path.clone(),
            bytes: self.bytes,
            owned: false,
            job: None,
            space: None,
            permit: None,
        };
        let mut owned = std::mem::replace(self, placeholder);
        let (returned, result) = crate::resources::pressure::blocking(move || {
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operation(&mut owned)))
                    .unwrap_or_else(|_| {
                        Err(super::worker_error("local directory worker panicked"))
                    });
            (owned, result)
        })
        .await
        .map_err(super::worker_error)?;
        *self = returned;
        result
    }

    pub fn cleanup(&mut self) -> Result<(), EngineError> {
        if self.owned {
            match std::fs::remove_dir_all(&self.path) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(io(e)),
            }
            self.owned = false;
        }
        self.bytes = 0;
        self.space.take();
        self.permit.take();
        Ok(())
    }
}
/// Only consolidation admission can interrupt a cut. Errors from running
/// queries, encoding, cleanup and publication retain their normal meaning.
#[derive(Debug)]
pub(crate) enum BuildExit {
    Failed(EngineError),
    Interrupted(EngineError),
}

impl From<EngineError> for BuildExit {
    fn from(error: EngineError) -> Self {
        Self::Failed(error)
    }
}

pub(crate) struct Failure<E = EngineError> {
    pub error: E,
    pub debt: Option<Directory>,
    pub cleanup_failure: Option<EngineError>,
    pub utilization: Utilization,
}
/// Runs only inside a scheduler-owned blocking task with a full workspace lease.
pub(crate) enum Input {
    IndexedView(Arc<ReadView>),
    /// Owns only the pinned run interval and base descriptors. The build
    /// reduces this interval before any consumer can read its winners.
    HistoricalCut(Arc<ReadView>),
}

impl Input {
    pub(crate) fn capture(&self) -> &Arc<ReadView> {
        match self {
            Self::IndexedView(v) | Self::HistoricalCut(v) => v,
        }
    }
}
