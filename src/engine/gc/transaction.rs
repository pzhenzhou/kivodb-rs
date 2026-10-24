//! Bounded path reads and five-index commits for one metadata owner.
use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::time::Instant;

use super::snapshot::reader::PageReader;
use super::snapshot::{Candidates, Commit, Recovered};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::config::GcConfig;
use crate::object_store::ObjectIdentity;
use crate::resources::{Claim, Lease, Ledger};
use crate::storage::analytics::FormatError;
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::page::{LeafEntry, LeafValue};
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{BuildError, Candidate, Mutation, PageSet, Tree};

pub(super) struct Transaction<S: DataObjects> {
    pub current: Recovered,
    #[cfg(test)]
    pub evaluations: std::sync::atomic::AtomicUsize,
    pub writer: Arc<FileWriter<S>>,
    pub objects: Arc<S>,
    pub config: GcConfig,
    pub lease: Arc<Lease>,
    reader: PageReader<S>,
    pending: Option<Commit<S>>,
    children: BTreeMap<String, CachedChildren>,
    child_bytes: u64,
}
struct CachedChildren {
    object: ObjectIdentity,
    children: Arc<Vec<ObjectIdentity>>,
    bytes: u64,
}
#[derive(Default)]
pub(super) struct Changes {
    pub work: Vec<Mutation>,
    pub source: Vec<Mutation>,
    pub graph: Vec<Mutation>,
    pub jobs: Vec<Mutation>,
}
impl<S: DataObjects> Transaction<S> {
    pub fn new(
        current: Recovered,
        writer: Arc<FileWriter<S>>,
        objects: Arc<S>,
        ledger: Arc<Ledger>,
        config: GcConfig,
    ) -> Result<Self, EngineError> {
        let reader = current.reader(writer.clone(), config.persistence.clone())?;
        let lease = Arc::new(ledger.reserve(
            &mut ledger.lock(),
            vec![Claim::global(
                "GC graph workspace",
                config.scan_bytes,
                config.scan_bytes,
            )],
            "GC graph owner",
        )?);
        Ok(Self {
            current,
            #[cfg(test)]
            evaluations: std::sync::atomic::AtomicUsize::new(0),
            lease,
            writer,
            objects,
            config,
            reader,
            pending: None,
            children: BTreeMap::new(),
            child_bytes: 0,
        })
    }

    async fn evaluate<T: Send + 'static>(
        &self,
        tree: &Tree,
        action: impl Fn(&Tree, &PageSet) -> Result<T, BuildError> + Send + Sync + 'static,
    ) -> Result<T, EngineError> {
        #[cfg(test)]
        self.evaluations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut pages = PageSet::default();
        let lease = self.lease.clone();
        let deadline = Instant::now() + self.config.timeout;
        let action = Arc::new(action);
        loop {
            let tree_owned = tree.clone();
            let action = action.clone();
            let held = lease.clone();
            let (result, retained) = tokio::task::spawn_blocking(move || {
                let _lease = held;
                (action(&tree_owned, &pages), pages)
            })
            .await
            .map_err(checkpoint::worker_error)?;
            pages = retained;
            match result {
                Ok(value) => return Ok(value),
                Err(BuildError::NeedPages(references)) => {
                    for reference in references {
                        if pages.contains(&reference) {
                            return Err(checkpoint::corrupt("GC repeated missing page"));
                        }
                        let required = pages
                            .decoded_bytes()
                            .map_err(checkpoint::corrupt)?
                            .checked_add(reference.decoded_bytes())
                            .ok_or_else(|| checkpoint::corrupt("GC page accounting overflow"))?;
                        checkpoint::bound(
                            "GC path workspace",
                            required,
                            self.config.scan_bytes / 4,
                        )?;
                        let loaded = self
                            .reader
                            .load(PageRequest {
                                references: vec![reference.clone()],
                                binding: tree.binding().clone(),
                                decoded_bytes: reference.decoded_bytes(),
                                deadline,
                                cancellation: ReadCancellation::default(),
                                lease: lease.clone(),
                            })
                            .await?;
                        if loaded.len() != 1 || loaded[0].reference() != &reference {
                            return Err(checkpoint::corrupt("GC page response"));
                        }
                        for page in loaded {
                            pages.insert(page);
                        }
                    }
                }
                Err(BuildError::Resource(error)) => return Err(error),
                Err(BuildError::Format(FormatError::ResourceExhausted(resource))) => {
                    return Err(EngineError::ResourceExhausted { resource });
                }
                Err(error) => return Err(checkpoint::corrupt(error)),
            }
        }
    }

    pub async fn children(
        &mut self,
        object: &ObjectIdentity,
    ) -> Result<Arc<Vec<ObjectIdentity>>, EngineError> {
        if let Some(cached) = self.children.get(object.key.as_str()) {
            if cached.object != *object {
                return Err(checkpoint::corrupt("cached graph identity conflict"));
            }
            return Ok(cached.children.clone());
        }
        let children =
            super::artifact::children(&self.writer, object, &self.config, self.lease.clone())
                .await?;
        let bytes = children
            .iter()
            .chain(std::iter::once(object))
            .map(|object| object.key.as_str().len() as u64 + object.version.0.len() as u64 + 256)
            .sum::<u64>();
        let capacity = self.config.scan_bytes / 4;
        checkpoint::bound("GC child cache", bytes, capacity)?;
        while self.child_bytes.saturating_add(bytes) > capacity {
            let Some((_, old)) = self.children.pop_first() else {
                break;
            };
            self.child_bytes -= old.bytes;
        }
        let children = Arc::new(children);
        self.children.insert(
            object.key.as_str().into(),
            CachedChildren {
                object: object.clone(),
                children: children.clone(),
                bytes,
            },
        );
        self.child_bytes += bytes;
        Ok(children)
    }

    pub fn forget_children(&mut self, object: &ObjectIdentity) {
        if let Some(cached) = self.children.remove(object.key.as_str()) {
            self.child_bytes -= cached.bytes;
        }
    }

    pub async fn lookup(
        &self,
        tree: &Tree,
        key: Vec<u8>,
    ) -> Result<Option<LeafValue>, EngineError> {
        self.evaluate(tree, move |tree, pages| tree.lookup(&key, pages))
            .await
    }

    pub async fn scan(
        &self,
        tree: &Tree,
        start: Option<Vec<u8>>,
        count: usize,
    ) -> Result<Vec<LeafEntry>, EngineError> {
        self.evaluate(tree, move |tree, pages| {
            tree.scan_page(start.as_deref(), None, pages, count)
        })
        .await
    }

    async fn candidate(
        &self,
        tree: &Tree,
        mut changes: Vec<Mutation>,
        budget: u64,
    ) -> Result<Candidate, EngineError> {
        changes.sort_by(|left, right| left.key.cmp(&right.key));
        self.evaluate(tree, move |tree, pages| tree.apply(&changes, pages, budget))
            .await
    }

    /// Once accepted, the caller retains this transaction across errors. A lost
    /// response resolves the original commit before a new change is admitted.
    pub async fn commit(&mut self, changes: Changes) -> Result<(), EngineError> {
        if self.pending.is_some() {
            return Err(checkpoint::corrupt("unresolved GC transaction"));
        }
        let lease = self.lease.clone();
        let mut budget = self.config.scan_bytes / 4;
        let work = self
            .candidate(self.current.work(), changes.work, budget)
            .await?;
        budget = budget
            .checked_sub(work.workspace_charged)
            .ok_or_else(|| checkpoint::corrupt("GC candidate accounting"))?;
        let source = self
            .candidate(self.current.source(), changes.source, budget)
            .await?;
        budget = budget
            .checked_sub(source.workspace_charged)
            .ok_or_else(|| checkpoint::corrupt("GC candidate accounting"))?;
        let graph = self
            .candidate(self.current.graph(), changes.graph, budget)
            .await?;
        budget = budget
            .checked_sub(graph.workspace_charged)
            .ok_or_else(|| checkpoint::corrupt("GC candidate accounting"))?;
        let graph_job = self
            .candidate(self.current.graph_job(), changes.jobs, budget)
            .await?;
        budget = budget
            .checked_sub(graph_job.workspace_charged)
            .ok_or_else(|| checkpoint::corrupt("GC candidate accounting"))?;
        let sweep = self
            .candidate(self.current.sweep(), Vec::new(), budget)
            .await?;
        let candidates = Candidates {
            work,
            source,
            graph,
            graph_job,
            sweep,
        };
        self.pending = Some(Commit::prepare(
            self.objects.clone(),
            self.writer.clone(),
            Some(self.current.current()),
            self.current.current().fence().into(),
            candidates,
            self.config.persistence.clone(),
            lease,
        )?);
        self.resolve().await
    }

    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub async fn resolve(&mut self) -> Result<(), EngineError> {
        if let Some(commit) = &mut self.pending {
            self.current = commit.finish(Instant::now() + self.config.timeout).await?;
            self.pending = None;
        }
        Ok(())
    }

    pub async fn close(&mut self) -> Result<(), EngineError> {
        if let Some(commit) = &mut self.pending {
            commit.join().await?;
        }
        self.reader.close().await
    }
}
