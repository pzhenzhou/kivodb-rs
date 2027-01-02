//! Bounded path reads and five-index commits for one metadata owner.
use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::time::Instant;

use super::snapshot::reader::PageReader;
use super::snapshot::{Candidates, Commit, Recovered};
use crate::common::config::GcConfig;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::page::{Entries, LeafEntry, LeafValue};
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::resources::{Claim, Lease, Ledger, Retained};
use crate::storage::analytics::FormatError;
use crate::storage::analytics::file_write::{DataObjects, FileWriter};
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::tree::scheduler::{PageRequest, PageSource};
use crate::storage::analytics::tree::{BuildError, Candidate, Link, Mutation, PageSet, Tree};

pub(super) struct Transaction<S: DataObjects> {
    pub current: Recovered,
    #[cfg(test)]
    source_scans: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    pub evaluations: std::sync::atomic::AtomicUsize,
    pub writer: Arc<FileWriter<S>>,
    pub objects: Arc<S>,
    pub config: GcConfig,
    pub lease: Arc<Lease>,
    ledger: Arc<Ledger>,
    reader: PageReader<S>,
    pending: Option<Commit<S>>,
    children: BTreeMap<String, CachedChildren>,
    child_bytes: u64,
    durable_bytes: Option<u64>,
    pending_bytes: Option<u64>,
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
    pub sweep: Vec<Mutation>,
}
impl<S: DataObjects> Transaction<S> {
    /// Metadata sweep uses the confirmed snapshot only. No other transaction
    /// may publish while this proof and the corresponding delete are running.
    pub async fn metadata_protected(&self, object: &ListedObject) -> Result<bool, EngineError> {
        if self.pending.is_some() {
            return Err(failure::corrupt("metadata sweep during pending CAS"));
        }
        let snapshot = self.current.current().snapshot();
        if snapshot.key == object.key {
            if snapshot.version != object.version || snapshot.length != object.length {
                return Err(failure::corrupt("snapshot identity conflict"));
            }
            return Ok(true);
        }
        if !object.key.as_str().starts_with("rust-analytics-1/gc/pack/") {
            return Ok(false);
        }
        for tree in [
            self.current.work(),
            self.current.source(),
            self.current.graph(),
            self.current.graph_job(),
            self.current.sweep(),
        ] {
            let mut pending = Vec::new();
            if let Some(Link::Remote(root)) = tree.root() {
                pending.push(root.clone());
            }
            while let Some(reference) = pending.pop() {
                let pack = reference.pack().object();
                if pack.key() == object.key.as_str() {
                    if pack.version() != object.version.0 || pack.length() != object.length {
                        return Err(failure::corrupt("metadata pack identity conflict"));
                    }
                    return Ok(true);
                }
                let pages = self
                    .reader
                    .load(PageRequest {
                        references: vec![reference.clone()],
                        binding: tree.binding().clone(),
                        decoded_bytes: reference.decoded_bytes(),
                        deadline: Instant::now() + self.config.timeout,
                        cancellation: ReadCancellation::default(),
                        lease: Retained::from_arc(self.lease.clone()),
                    })
                    .await?;
                for page in pages {
                    if let Entries::Internal(children) =
                        page.page().map_err(failure::corrupt)?.entries()
                    {
                        pending.extend(children.iter().map(|child| child.page.clone()));
                    }
                }
                failure::bound(
                    "GC metadata sweep paths",
                    pending.len() as u64 * 16384,
                    self.config.scan_bytes / 4,
                )?;
            }
        }
        Ok(false)
    }

    pub fn new(
        current: Recovered,
        writer: Arc<FileWriter<S>>,
        objects: Arc<S>,
        ledger: Arc<Ledger>,
        config: GcConfig,
    ) -> Result<Self, EngineError> {
        let lease = Arc::new(ledger.reserve(
            &mut ledger.lock(),
            vec![Claim::global(
                "GC graph workspace",
                config.scan_bytes,
                config.scan_bytes,
            )],
            "GC graph owner",
        )?);
        let reader = current.reader(writer.clone(), config.persistence.clone())?;
        Ok(Self {
            current,
            #[cfg(test)]
            source_scans: std::sync::atomic::AtomicUsize::new(0),
            #[cfg(test)]
            evaluations: std::sync::atomic::AtomicUsize::new(0),
            lease,
            ledger,
            writer,
            objects,
            config,
            reader,
            pending: None,
            children: BTreeMap::new(),
            child_bytes: 0,
            durable_bytes: None,
            pending_bytes: None,
        })
    }

    #[cfg(test)]
    pub(super) fn record_source_scan(&self) {
        self.source_scans
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn take_source_scans(&self) -> usize {
        self.source_scans
            .swap(0, std::sync::atomic::Ordering::Relaxed)
    }

    pub(super) fn reserve_completion(&self) -> Result<Arc<Lease>, EngineError> {
        self.ledger
            .reserve(
                &mut self.ledger.lock(),
                vec![Claim::global(
                    "GC completion",
                    self.config.scan_bytes / 4,
                    self.config.completion_bytes,
                )],
                "GC completion reserve",
            )
            .map(Arc::new)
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
        loop {
            let result = action(tree, &pages);
            match result {
                Ok(value) => return Ok(value),
                Err(BuildError::NeedPages(references)) => {
                    for reference in references {
                        if pages.contains(&reference) {
                            return Err(failure::corrupt("GC repeated missing page"));
                        }
                        let required = pages
                            .decoded_bytes()
                            .map_err(failure::corrupt)?
                            .checked_add(reference.decoded_bytes())
                            .ok_or_else(|| failure::corrupt("GC page accounting overflow"))?;
                        failure::bound("GC path workspace", required, self.config.scan_bytes / 4)?;
                        let loaded = self
                            .reader
                            .load(PageRequest {
                                references: vec![reference.clone()],
                                binding: tree.binding().clone(),
                                decoded_bytes: reference.decoded_bytes(),
                                deadline,
                                cancellation: ReadCancellation::default(),
                                lease: Retained::from_arc(lease.clone()),
                            })
                            .await?;
                        if loaded.len() != 1 || loaded[0].reference() != &reference {
                            return Err(failure::corrupt("GC page response"));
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
                Err(error) => return Err(failure::corrupt(error)),
            }
        }
    }

    pub async fn children(
        &mut self,
        object: &ObjectIdentity,
    ) -> Result<Arc<Vec<ObjectIdentity>>, EngineError> {
        if let Some(cached) = self.children.get(object.key.as_str()) {
            if cached.object != *object {
                return Err(failure::corrupt("cached graph identity conflict"));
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
        failure::bound("GC child cache", bytes, capacity)?;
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

    /// Project against confirmed rows only. Commit enforces the same bounds on
    /// the final trees, including recovery with an already oversized queue.
    pub(super) async fn project_bytes(
        &mut self,
        changes: &[&[Mutation]],
    ) -> Result<u64, EngineError> {
        super::accounting::apply(self.durable_bytes().await?, changes)
    }

    pub(super) fn work_count(&self) -> Result<u64, EngineError> {
        match self.current.work().summary() {
            Some(crate::storage::analytics::SubtreeSummary::Count(count)) => Ok(*count),
            None => Ok(0),
            _ => Err(failure::corrupt("work count summary")),
        }
    }

    /// Once accepted, the caller retains this transaction across errors. A lost
    /// response resolves the original commit before a new change is admitted.
    pub async fn commit(&mut self, changes: Changes) -> Result<(), EngineError> {
        if self.pending.is_some() {
            return Err(failure::corrupt("unresolved GC transaction"));
        }
        let used = self.durable_bytes().await?;
        let next_bytes = self
            .project_bytes(&[&changes.work, &changes.source, &changes.sweep])
            .await?;
        failure::bound(
            "GC durable records",
            next_bytes,
            used.max(self.config.durable_record_bytes),
        )?;
        let lease = self.lease.clone();
        let mut budget = self.config.scan_bytes / 4;
        let work = self
            .candidate(self.current.work(), changes.work, budget)
            .await?;
        let work_count = |tree: &Tree| match tree.summary() {
            Some(crate::storage::analytics::SubtreeSummary::Count(count)) => *count,
            _ => 0,
        };
        failure::bound(
            "GC retirement candidates",
            work_count(&work.tree),
            self.work_count()?.max(self.config.durable_objects as u64),
        )?;
        budget = budget
            .checked_sub(work.workspace_charged)
            .ok_or_else(|| failure::corrupt("GC candidate accounting"))?;
        let source = self
            .candidate(self.current.source(), changes.source, budget)
            .await?;
        budget = budget
            .checked_sub(source.workspace_charged)
            .ok_or_else(|| failure::corrupt("GC candidate accounting"))?;
        let graph = self
            .candidate(self.current.graph(), changes.graph, budget)
            .await?;
        budget = budget
            .checked_sub(graph.workspace_charged)
            .ok_or_else(|| failure::corrupt("GC candidate accounting"))?;
        let graph_job = self
            .candidate(self.current.graph_job(), changes.jobs, budget)
            .await?;
        budget = budget
            .checked_sub(graph_job.workspace_charged)
            .ok_or_else(|| failure::corrupt("GC candidate accounting"))?;
        let sweep = self
            .candidate(self.current.sweep(), changes.sweep, budget)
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
            Retained::from_arc(lease),
        )?);
        self.pending_bytes = Some(next_bytes);
        self.resolve().await
    }

    pub fn has_pending(&self) -> bool {
        self.pending.is_some()
    }

    pub async fn resolve(&mut self) -> Result<(), EngineError> {
        if let Some(commit) = &mut self.pending {
            self.current = commit.finish(Instant::now() + self.config.timeout).await?;
            self.pending = None;
            self.durable_bytes = self.pending_bytes.take();
        }
        Ok(())
    }

    /// The retirement queue owns the byte limit. Live edges and their DFS stack
    /// have separate page, path, depth and candidate workspace bounds. An Add
    /// must remain possible with a full retirement queue.
    pub(super) async fn durable_bytes(&mut self) -> Result<u64, EngineError> {
        if let Some(used) = self.durable_bytes {
            return Ok(used);
        }
        let mut used = 0u64;
        // Recovery reconstructs this derived counter once from authenticated
        // rows. Later commits apply only their exact mutation deltas.
        for tree in [
            self.current.work(),
            self.current.source(),
            self.current.sweep(),
        ] {
            let mut cursor = None;
            loop {
                let rows = self.scan(tree, cursor, self.config.list_page).await?;
                if rows.is_empty() {
                    break;
                }
                for row in &rows {
                    used = used
                        .checked_add(super::accounting::bytes(&row.key, &row.value)?)
                        .ok_or_else(|| failure::corrupt("GC durable accounting overflow"))?;
                }
                cursor = rows.last().map(|row| {
                    let mut key = row.key.clone();
                    key.push(0);
                    key
                });
            }
        }
        self.durable_bytes = Some(used);
        Ok(used)
    }

    pub async fn close(&mut self) -> Result<(), EngineError> {
        if let Some(commit) = &mut self.pending {
            commit.join().await?;
        }
        self.reader.close().await
    }
}
