//! Fenced recovery of existing GC metadata. This does not enable deletion.
use std::sync::Arc;

use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::publication::SnapshotPublication;
use super::{Recovered, format};
use crate::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
use crate::common::identity;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::gc::control::GcRevision;
use crate::resources::Retained;
use crate::storage::analytics::file_write::{DataObjects, FileWriter};

/// Owns one startup fence and its original publication across cancellation.
/// The caller must already hold exclusive database ownership, keep deletion
/// disabled, and retain this owner until admitted work has joined. A remote
/// CURRENT fence cannot exclude another process's readers or DELETE requests.
/// After success, protection bootstrap and graph reconciliation are still required.
#[must_use]
pub struct Recovery<S: DataObjects> {
    origin: Origin,
    objects: Arc<S>,
    writer: Arc<FileWriter<S>>,
    database: String,
    fence: String,
    config: GcPersistenceConfig,
    lease: Retained,
    loading: Option<JoinHandle<Result<Recovered, EngineError>>>,
    loaded: Option<Recovered>,
    pending: Option<SnapshotPublication<S>>,
    confirmed: Option<Recovered>,
    rejected: Option<EngineError>,
}

enum Origin {
    Existing,
    Initialize,
}

impl<S: DataObjects> Recovery<S> {
    /// Prepare to recover existing state. Missing state is an error; explicit
    /// first initialization uses Commit and must follow protection bootstrap.
    pub fn new(
        objects: Arc<S>,
        writer: Arc<FileWriter<S>>,
        database: String,
        config: GcPersistenceConfig,
        lease: Retained,
    ) -> Result<Self, EngineError> {
        config
            .validate()
            .map_err(|error| EngineError::InvalidInput {
                reason: error.to_string(),
            })?;
        if database.is_empty() || database.len() > 256 {
            return Err(EngineError::InvalidInput {
                reason: "GC recovery database identity length".into(),
            });
        }
        Ok(Self {
            origin: Origin::Existing,
            objects,
            writer,
            database,
            fence: identity::fresh_id(),
            config,
            lease,
            loading: None,
            loaded: None,
            pending: None,
            confirmed: None,
            rejected: None,
        })
    }

    /// Explicit first initialization after Catalog/table authority recovery,
    /// with deletion disabled.
    /// IfAbsent protects existing GC authority. A conflict never falls back to
    /// opening or replacing that authority. Retain this owner across Unknown.
    pub fn initialize(
        objects: Arc<S>,
        writer: Arc<FileWriter<S>>,
        database: String,
        limits: AnalyticsFormatLimits,
        config: GcPersistenceConfig,
        lease: Retained,
    ) -> Result<Self, EngineError> {
        let mut owner = Self::new(objects, writer, database, config, lease)?;
        let snapshot = format::Snapshot::new(
            owner.database.clone(),
            owner.fence.clone(),
            GcRevision::next(None)?,
            limits,
            None,
        );
        snapshot.open_trees()?;
        owner.pending = Some(SnapshotPublication::prepare(
            owner.objects.clone(),
            owner.writer.clone(),
            None,
            snapshot,
            owner.config.clone(),
            owner.lease.clone(),
        )?);
        owner.origin = Origin::Initialize;
        Ok(owner)
    }

    /// Perform one bounded attempt. The caller limits retry count and total
    /// duration. Unknown outcomes retain the same snapshot and CURRENT bytes.
    /// For existing state, a confirmed competing CURRENT returns Conflict;
    /// the next call reloads that authority before proposing a fence. Explicit
    /// initialization instead retains a terminal Conflict. No attempt resets an index.
    pub async fn finish(&mut self, deadline: Instant) -> Result<Recovered, EngineError> {
        if let Some(error) = &self.rejected {
            return Err(error.clone());
        }
        if let Some(confirmed) = &self.confirmed {
            return Ok(confirmed.clone());
        }
        if self.pending.is_none() {
            if self.loaded.is_none() {
                if self.loading.is_none() {
                    let objects = self.objects.clone();
                    let writer = self.writer.clone();
                    let database = self.database.clone();
                    let config = self.config.clone();
                    let lease = self.lease.clone();
                    self.loading = Some(tokio::spawn(async move {
                        let _lease = lease;
                        super::recover(objects.as_ref(), &writer, &database, &config, deadline)
                            .await
                    }));
                }
                self.join_loading().await?;
            }
            let recovered = self.loaded.as_ref().expect("joined GC metadata load");
            let mut snapshot = recovered.snapshot.clone();
            snapshot.fence = self.fence.clone();
            snapshot.revision = GcRevision::next(Some(recovered.current()))?;
            let retained = Arc::new(RecoveryDependencies {
                _parent: recovered.clone(),
                _caller: self.lease.clone(),
            });
            self.pending = Some(SnapshotPublication::prepare(
                self.objects.clone(),
                self.writer.clone(),
                Some(recovered.current()),
                snapshot,
                self.config.clone(),
                Retained::from_arc(retained),
            )?);
            self.loaded = None;
        }
        let result = self
            .pending
            .as_mut()
            .expect("prepared recovery fence")
            .finish(deadline)
            .await;
        match &result {
            Ok(confirmed) => {
                self.confirmed = Some(confirmed.clone());
                self.pending = None;
            }
            Err(error @ EngineError::Conflict { .. }) => {
                // The control publisher has joined its request and observed
                // another exact CURRENT. Only that proof permits a new parent.
                self.pending = None;
                if matches!(self.origin, Origin::Initialize) {
                    self.rejected = Some(error.clone());
                }
            }
            Err(_) => {}
        }
        result
    }

    /// Join accepted reads, encoding, upload and CURRENT work without dispatching more.
    /// Unresolved CURRENT is an error. Retain this owner for finish or require
    /// fenced process recovery; do not report that error as successful Close.
    /// Ok means local drain only, not that the startup fence succeeded.
    pub async fn join(&mut self) -> Result<(), EngineError> {
        self.join_loading().await?;
        if let Some(pending) = self.pending.as_mut() {
            pending.join().await?;
        }
        Ok(())
    }

    async fn join_loading(&mut self) -> Result<(), EngineError> {
        if let Some(loading) = self.loading.as_mut() {
            let result = loading.await;
            self.loading = None;
            self.loaded = Some(result.map_err(failure::worker_error)??);
        }
        Ok(())
    }
}

struct RecoveryDependencies {
    _parent: Recovered,
    _caller: Retained,
}
