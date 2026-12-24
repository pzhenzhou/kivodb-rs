//! Shared immutable snapshot upload and conditional CURRENT publication.
use std::sync::Arc;

use tokio::time::Instant;

use super::{Recovered, format};
use crate::common::config::GcPersistenceConfig;
use crate::common::identity;
use crate::domain::error::EngineError;
use crate::gc::control::{ConfirmedRoot, Publication};
use crate::object_store::ObjectKey;
use crate::resources::Retained;
use crate::storage::analytics::ObjectRef;
use crate::storage::analytics::file_write::{
    ArtifactBytes, DataObjects, EncodedArtifact, EncodedFile, FileWriter, PendingFileWrite,
};

pub(super) struct SnapshotPublication<S: DataObjects> {
    objects: Arc<S>,
    pub writer: Arc<FileWriter<S>>,
    config: GcPersistenceConfig,
    parent: Option<ConfirmedRoot>,
    // The index commit fills these roots before the first finish call.
    pub snapshot: format::Snapshot,
    key: ObjectKey,
    encoding: Option<PendingFileWrite<EncodedArtifact<()>>>,
    encoded: Option<Arc<EncodedFile>>,
    upload: Option<PendingFileWrite<Arc<ObjectRef>>>,
    uploaded: Option<Arc<ObjectRef>>,
    publication: Option<Publication<S>>,
    pub confirmed: Option<Recovered>,
    lease: Retained,
}

impl<S: DataObjects> SnapshotPublication<S> {
    pub fn prepare(
        objects: Arc<S>,
        writer: Arc<FileWriter<S>>,
        parent: Option<&ConfirmedRoot>,
        snapshot: format::Snapshot,
        config: GcPersistenceConfig,
        lease: Retained,
    ) -> Result<Self, EngineError> {
        let metadata = writer.reserve_artifact_metadata(config.snapshot_decoded_bytes)?;
        Ok(Self {
            objects,
            writer,
            config,
            parent: parent.cloned(),
            snapshot,
            key: ObjectKey::new(format!(
                "rust-analytics-1/gc/snapshot/{}.json",
                identity::fresh_id()
            ))?,
            encoding: None,
            encoded: None,
            upload: None,
            uploaded: None,
            publication: None,
            confirmed: None,
            lease: Retained::new(HeldMetadata {
                _caller: lease,
                _allocation: Retained::from_arc(metadata),
            }),
        })
    }

    pub async fn finish(&mut self, deadline: Instant) -> Result<Recovered, EngineError> {
        if let Some(confirmed) = &self.confirmed {
            return Ok(confirmed.clone());
        }
        if self.encoded.is_none() {
            if self.encoding.is_none() {
                let snapshot = self.snapshot.clone();
                let config = self.config.clone();
                let writer = self
                    .writer
                    .for_round(crate::resources::encoding::EncodingRound::gc(deadline));
                self.encoding = Some(writer.encode_artifact(
                    config.snapshot_bytes as u64,
                    config.snapshot_decoded_bytes,
                    move || {
                        snapshot.encode(&config).map(|bytes| ArtifactBytes {
                            bytes,
                            metadata: (),
                        })
                    },
                )?);
            }
            self.join_encoding().await?;
        }
        if self.uploaded.is_none() {
            if self.upload.is_none() {
                self.upload = Some(self.writer.upload_gc_snapshot_before(
                    self.encoded.as_ref().expect("encoded snapshot").clone(),
                    self.key.clone(),
                    deadline,
                )?);
            }
            self.join_upload().await?;
        }
        if self.publication.is_none() {
            self.publication = Some(Publication::prepare(
                self.objects.clone(),
                self.parent.as_ref(),
                self.snapshot.database.clone(),
                self.snapshot.fence.clone(),
                format::identity(self.uploaded.as_ref().expect("confirmed snapshot upload"))?,
                self.config.snapshot_bytes,
                self.lease.clone(),
            )?);
        }
        let current = self
            .publication
            .as_mut()
            .expect("GC publication owner")
            .finish(deadline)
            .await?;
        let allocation = self
            .writer
            .reserve_artifact_metadata(super::snapshot_allocation(
                current.snapshot().length,
                &self.config,
            )?)?;
        let trees = self.snapshot.open_trees()?;
        let recovered = Recovered {
            current,
            tree: trees.work,
            source: trees.source,
            graph: trees.graph,
            graph_job: trees.graph_job,
            sweep: trees.sweep,
            snapshot: self.snapshot.clone(),
            _lease: Retained::from_arc(allocation),
        };
        self.confirmed = Some(recovered.clone());
        Ok(recovered)
    }

    // These methods retain tickets in self across observer cancellation.
    async fn join_encoding(&mut self) -> Result<(), EngineError> {
        if let Some(encoding) = self.encoding.as_mut() {
            let result = encoding.wait_mut().await;
            self.encoding = None;
            self.encoded = Some(result?.file);
        }
        Ok(())
    }

    async fn join_upload(&mut self) -> Result<(), EngineError> {
        if let Some(upload) = self.upload.as_mut() {
            let result = upload.wait_mut().await;
            self.upload = None;
            self.uploaded = Some(result?);
        }
        Ok(())
    }

    /// Drain admitted work only. Never start an upload or CURRENT request.
    pub async fn join(&mut self) -> Result<(), EngineError> {
        self.join_encoding().await?;
        self.join_upload().await?;
        if let Some(publication) = self.publication.as_mut() {
            publication.join().await?;
        }
        Ok(())
    }
}

struct HeldMetadata {
    _caller: Retained,
    _allocation: Retained,
}
