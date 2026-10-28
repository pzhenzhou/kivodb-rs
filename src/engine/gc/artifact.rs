//! Authenticated graph and lineage metadata reads. No namespace listing.
use std::sync::Arc;

use tokio::time::Instant;

use super::edges;
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::{AnalyticsFormatLimits, GcConfig};
use crate::object_store::{ObjectIdentity, VerifiedBytes};
use crate::resources::Lease;
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::{ObjectKind, graph};

pub(super) async fn bytes<S: DataObjects>(
    writer: &Arc<FileWriter<S>>,
    object: &ObjectIdentity,
    config: &GcConfig,
) -> Result<VerifiedBytes, EngineError> {
    let maximum = (config.scan_bytes / 4).min(config.persistence.pack_read_bytes);
    checkpoint::bound("graph object read", object.length, maximum)?;
    writer
        .read_metadata_before(
            object.clone(),
            maximum as usize,
            Instant::now() + config.timeout,
        )
        .await
}
pub(super) async fn children<S: DataObjects>(
    writer: &Arc<FileWriter<S>>,
    object: &ObjectIdentity,
    config: &GcConfig,
    lease: Arc<Lease>,
) -> Result<Vec<ObjectIdentity>, EngineError> {
    let kind = edges::role(object.key.as_str())?;
    let manifest = kind == ObjectKind::Manifest;
    let attachments = kind == ObjectKind::FileMetadata
        && object
            .key
            .as_str()
            .rsplit('/')
            .next()
            .is_some_and(|name| name.starts_with("metadata-"));
    let zonemap = object
        .key
        .as_str()
        .rsplit('/')
        .next()
        .is_some_and(|name| name.starts_with("zonemap-") || name == "deletions");
    if !manifest
        && !attachments
        && !zonemap
        && !matches!(kind, ObjectKind::DirectoryPack | ObjectKind::Results)
    {
        return Ok(Vec::new());
    }
    let bytes = bytes(writer, object, config).await?;
    let budget = config.scan_bytes / 4;
    if manifest || attachments {
        checkpoint::bound(
            "graph metadata decode",
            object.length.saturating_mul(32).saturating_add(4096),
            budget,
        )?;
    }
    tokio::task::spawn_blocking(move || {
        let _lease = lease;
        if manifest {
            edges::manifest(bytes.bytes().as_slice())
        } else if zonemap {
            crate::storage::analytics::zonemap::graph::children(
                &bytes,
                crate::common::config::ArtifactCaps {
                    encoded: budget,
                    decoded: budget,
                },
            )
        } else if attachments {
            edges::attachments(bytes.bytes().as_slice())
        } else {
            graph::children(
                &bytes,
                &AnalyticsFormatLimits::correctness_profile(),
                budget,
            )
        }
    })
    .await
    .map_err(checkpoint::worker_error)?
}
