//! Recovery uses a fixed remote capture. It cannot install a partial directory.
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tokio::sync::Semaphore;
use tokio::task;

use super::local::Installed;
use super::persist::Remote;
use super::{BbtreeDirectory, ExactResources, decode};
use crate::common::config::ArtifactCaps;
use crate::common::identity::TableHistory;
use crate::directory::Generation;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::{ObjectKind, ObjectRef, references};

pub(crate) trait Source: Send + Sync {
    /// Charge the IPC decode and owned materialization until layer handoff.
    fn reserve(&self, bytes: u64) -> Result<crate::resources::Retained, EngineError>;

    /// Authenticate the pinned identity and bound both bytes and total duration.
    fn read(&self, object: Arc<ObjectRef>) -> BoxFuture<'_, Result<Bytes, EngineError>>;
}
pub(crate) struct Request {
    pub identity: TableHistory,
    pub generation: crate::common::identity::ManifestGeneration,
    pub checkpoint: u64,
    pub remote: Remote,
    pub directory: PathBuf,
    pub resources: Arc<ExactResources>,
    pub caps: ArtifactCaps,
    pub work: Arc<Semaphore>,
}
impl Request {
    // Validate before any object read. Each gap between maximal carry
    // ranges consists entirely of deltas. Their headers bind the order.
    fn validate_coverage(&self) -> Result<(), EngineError> {
        let invalid = || failure::corrupt("PK recovery generation coverage");
        let remote = &self.remote;
        let mut cursor = remote.snapshot_generation;
        if cursor == 0
            || cursor > self.generation
            || (remote.snapshot.is_none() && cursor != 1)
            || remote.carried_generations.len() > remote.deltas.len() + 1
        {
            return Err(invalid());
        }
        let mut deltas = 0;
        for (index, &(start, end)) in remote.carried_generations.iter().enumerate() {
            if start <= cursor || start > end || end > self.generation {
                return Err(invalid());
            }
            let gap = start - cursor - 1;
            if index != 0 && gap == 0 {
                return Err(invalid());
            }
            deltas += gap;
            cursor = end;
        }
        if deltas + (self.generation - cursor) != remote.deltas.len() as u64 {
            return Err(invalid());
        }
        Ok(())
    }

    pub(crate) async fn load(
        mut self,
        source: &dyn Source,
    ) -> Result<BbtreeDirectory, EngineError> {
        self.validate_coverage()?;
        let mut keys = HashSet::new();
        for (object, kind) in self
            .remote
            .snapshot
            .iter()
            .map(|o| (o, ObjectKind::PkIndex))
            .chain(self.remote.deltas.iter().map(|o| (o, ObjectKind::PkDelta)))
            .chain(
                self.remote
                    .covered_delta
                    .iter()
                    .map(|o| (o, ObjectKind::PkDelta)),
            )
        {
            references::identity(object)?;
            if object.kind() != kind || !keys.insert(object.key().to_owned()) {
                return Err(failure::corrupt("PK duplicate or wrong object role"));
            }
        }
        failure::bound(
            "PK delta replay",
            self.remote.replay_bytes(),
            self.resources.replay_limit(),
        )?;
        let (files, restored_shards) = if let Some(object) = &self.remote.snapshot {
            let mut stack = vec![(object.clone(), None)];
            let mut specs: Vec<decode::ShardSpec> = Vec::new();
            let mut dictionary = None;
            let mut pages = None;
            while let Some((object, expected)) = stack.pop() {
                let (generation, checkpoint) = if expected.is_some() {
                    (0, 0)
                } else {
                    (self.remote.snapshot_generation, self.checkpoint)
                };
                let bytes = source.read(object.clone()).await?;
                let _permit = self
                    .work
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| EngineError::Closed)?;
                let page = decode::snapshot(
                    bytes,
                    &self.identity,
                    generation,
                    checkpoint,
                    self.caps,
                    |bytes| source.reserve(bytes),
                )?;
                if let Some(level) = expected {
                    if page.level != level {
                        return Err(failure::corrupt("misplaced PK index page"));
                    }
                    if pages.is_none() {
                        pages = Some(super::page_index::PageWriter::new(|| {
                            self.resources.projection_writer(&self.directory)
                        })?);
                    }
                    pages
                        .as_mut()
                        .expect("initialized page index")
                        .push(page.digest, &object)?;
                }
                for child in page.children.into_iter().rev() {
                    references::identity(&child)?;
                    if references::role(child.key())? != ObjectKind::PkIndex
                        || keys.contains(child.key())
                    {
                        return Err(failure::corrupt("PK index page identity"));
                    }
                    stack.push((child, Some(page.level - 1)));
                }
                for spec in page.shards {
                    if dictionary.is_some()
                        || specs.last().is_some_and(|prev| prev.lower >= spec.lower)
                    {
                        return Err(failure::corrupt("PK index shard order"));
                    }
                    specs.push(spec);
                }
                for (number, file) in page.files {
                    if dictionary.is_none() {
                        dictionary = Some(super::value::Builder::new(|| {
                            self.resources.projection_writer(&self.directory)
                        })?);
                    }
                    dictionary
                        .as_mut()
                        .expect("initialized dictionary")
                        .push(number, &file)?;
                }
            }
            self.remote.pages = pages
                .map(super::page_index::PageWriter::finish)
                .transpose()?
                .unwrap_or_default();
            let files = dictionary
                .map(super::value::Builder::finish)
                .transpose()?
                .unwrap_or_default();
            // Reject overflowing object lengths even when the shard is already local.
            specs
                .iter()
                .try_fold(self.remote.recovery_bytes(), |bytes, shard| {
                    bytes
                        .checked_add(shard.object.length())
                        .ok_or_else(|| failure::corrupt("PK recovery bytes overflow"))
                })?;
            let installed = self.installation().await?;
            let mut objects = Vec::new();
            let mut shards = Vec::new();
            for spec in specs {
                if !keys.insert(spec.object.key().to_owned()) {
                    return Err(failure::corrupt("duplicate PK shard"));
                }
                let object_identity = references::identity(&spec.object)?;
                let path = installed
                    .as_ref()
                    .map(|local| local.path(&self.directory, &object_identity))
                    .transpose()?
                    .flatten();
                let shard = if let Some(path) = path {
                    let object = spec.object.clone();
                    let lower = spec.lower.clone();
                    let resources = self.resources.clone();
                    self.blocking(move || {
                        resources.restore_shard(&path, lower, spec.layout, &object)
                    })
                    .await?
                } else {
                    None
                };
                let shard = match shard {
                    Some(shard) => shard,
                    None => {
                        let bytes = source.read(spec.object.clone()).await?;
                        let object = spec.object.clone();
                        let lower = spec.lower;
                        let resources = self.resources.clone();
                        let directory = self.directory.clone();
                        self.blocking(move || {
                            resources.download_shard(
                                &directory,
                                lower,
                                spec.layout,
                                &object,
                                &bytes,
                            )
                        })
                        .await?
                    }
                };
                objects.push(spec.object);
                shards.push(shard);
            }
            {
                let _permit = self
                    .work
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(|_| EngineError::Closed)?;
                for (index, shard) in shards.iter().enumerate() {
                    for (key, value) in shard.open()?.iter() {
                        if key < shard.lower.as_slice()
                            || shards
                                .get(index + 1)
                                .is_some_and(|next| key >= next.lower.as_slice())
                            || files.decode(&value, u64::MAX)?.is_none()
                        {
                            return Err(failure::corrupt("PK shard bounds or live value"));
                        }
                    }
                }
            }
            (files, shards.into_iter().zip(objects).collect())
        } else {
            self.installation().await?;
            (super::value::Files::default(), Vec::new())
        };
        let mut view = BbtreeDirectory::restored(
            self.identity.clone(),
            Generation(self.remote.snapshot_generation),
            self.directory.clone(),
            self.resources.clone(),
            files,
            restored_shards,
            self.remote.clone(),
        );
        let mut carries = self.remote.carried_generations.iter().peekable();
        let mut deltas = self.remote.deltas.iter();
        while view.generation.0 < self.generation {
            let generation = view.generation.0 + 1;
            if let Some(&(_, end)) = carries.next_if(|&&(start, _)| start == generation) {
                view.generation = Generation(end);
                continue;
            }
            let object = deltas
                .next()
                .ok_or_else(|| failure::corrupt("missing PK delta"))?;
            let bytes = source.read(object.clone()).await?;
            let identity = self.identity.clone();
            let checkpoint = self.checkpoint;
            let caps = self.caps;
            let _permit = self
                .work
                .clone()
                .acquire_owned()
                .await
                .map_err(|_| EngineError::Closed)?;
            // The input and its winner map remain charged through updated().
            // build_layer reserves and transfers the persistent charge independently.
            let (entries, _workspace) =
                decode::delta(bytes, &identity, generation, checkpoint, caps, |bytes| {
                    source.reserve(bytes)
                })?;
            view = view.updated(Generation(generation), &entries)?;
        }
        Ok(view)
    }

    async fn installation(&self) -> Result<Option<Installed>, EngineError> {
        let directory = self.directory.clone();
        let identity = self.identity.clone();
        let generation = self.generation;
        let resources = self.resources.clone();
        self.blocking(move || Installed::load(&directory, &identity, generation, &resources))
            .await
    }

    async fn blocking<T: Send + 'static>(
        &self,
        action: impl FnOnce() -> Result<T, EngineError> + Send + 'static,
    ) -> Result<T, EngineError> {
        let permit = self
            .work
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| EngineError::Closed)?;
        task::spawn_blocking(move || {
            let _permit = permit;
            action()
        })
        .await
        .map_err(failure::worker_error)?
    }
}
