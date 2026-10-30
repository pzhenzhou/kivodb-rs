//! Explicit analytics adapters for the existing database protocol tests.
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicUsize};
use std::sync::{Arc, Mutex};

use futures_util::future::BoxFuture;

use super::compaction_exact::RemoteRoots;
use super::reader::Reader;
use crate::catalog::{CatalogError, MetadataObjects};
use crate::common::config::KivoConfig;
use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::storage::analytics::HistoryFormat;
use crate::storage::analytics::file_write::DataObjects;
use crate::write::WriteTable;
use crate::write::recovery::{RecoveryRequest, RecoveryRoots, RecoverySource};

struct Recovery<S>(Arc<S>);
impl<S: MetadataObjects + 'static> RecoverySource for Recovery<S> {
    fn load(&self, request: RecoveryRequest) -> BoxFuture<'_, Result<RecoveryRoots, EngineError>> {
        Box::pin(async move {
            let reader = Arc::new(Reader {
                objects: self.0.clone(),
                definition: request.schema.clone(),
                format: Arc::new(
                    HistoryFormat::from_definition(&request.schema)
                        .unwrap()
                        .unwrap(),
                ),
                fail: AtomicBool::new(false),
                reads: Mutex::new(Vec::new()),
                pk_reads: AtomicUsize::new(0),
            });
            RemoteRoots(reader).load(request).await
        })
    }
}

pub(in crate::write) struct Database<S: MetadataObjects> {
    database: crate::database::Database<S>,
    objects: Arc<S>,
}
impl<S: MetadataObjects> Clone for Database<S> {
    fn clone(&self) -> Self {
        Self {
            database: self.database.clone(),
            objects: self.objects.clone(),
        }
    }
}
impl<S: MetadataObjects> Deref for Database<S> {
    type Target = crate::database::Database<S>;

    fn deref(&self) -> &Self::Target {
        &self.database
    }
}
impl<S: MetadataObjects + DataObjects + 'static> Database<S> {
    pub async fn initialize(
        objects: Arc<S>,
        config: KivoConfig,
        id: String,
    ) -> Result<Self, CatalogError> {
        let database = crate::database::Database::initialize_with_analytics_recovery(
            objects.clone(),
            config,
            id,
            Arc::new(Recovery(objects.clone())),
        )
        .await?;
        Ok(Self { database, objects })
    }

    pub async fn open(
        objects: Arc<S>,
        config: KivoConfig,
        id: String,
    ) -> Result<Self, CatalogError> {
        let database = crate::database::Database::open_with_analytics_recovery(
            objects.clone(),
            config,
            id,
            Arc::new(Recovery(objects.clone())),
        )
        .await?;
        Ok(Self { database, objects })
    }

    pub fn writer(&self, identity: &LogIdentity) -> Result<WriteTable, EngineError> {
        let table = self.database.writer(identity)?;
        let available = table
            .inner
            .checkpoint
            .lock()
            .unwrap()
            .analytics_backend
            .available();
        if !available {
            let reader = Arc::new(Reader {
                objects: self.objects.clone(),
                definition: table.inner.definition.clone(),
                format: table.inner.history_format.clone().unwrap(),
                fail: AtomicBool::new(false),
                reads: Mutex::new(Vec::new()),
                pk_reads: AtomicUsize::new(0),
            });
            table.bind_analytics_checkpoint(
                self.objects.clone(),
                reader.clone(),
                reader.clone(),
                reader.clone(),
                reader,
            )?;
        }
        Ok(table)
    }
}
