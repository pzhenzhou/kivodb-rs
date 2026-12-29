//! Async page acquisition and owned CPU dispatch for a private tree candidate.
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::*;
use crate::common::config::TreeBuildConfig;
use crate::domain::error::EngineError;
use crate::resources::{Claim, Ledger, Retained};
use crate::storage::analytics::file_write::Registry;
use crate::storage::analytics::read::ReadCancellation;
use crate::storage::analytics::{FormatError, PageRef, PageSchema, ReferenceBound};

/// A source must authenticate the footer and decode every requested block with
/// `VerifiedPage::decode`, in request order. It cannot replace a missing
/// referenced page with absence. The supplied lease follows
/// actual I/O and any escaped decoded allocation, including observer cancellation.
#[derive(Clone)]
pub struct PageRequest {
    pub references: Vec<Arc<PageRef>>,
    pub binding: PageSchema,
    pub decoded_bytes: u64,
    pub deadline: Instant,
    pub cancellation: ReadCancellation,
    pub lease: Retained,
}
pub trait PageSource: Send + Sync {
    fn load(&self, request: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>>;
}
pub struct UnavailablePageSource;
impl PageSource for UnavailablePageSource {
    fn load(&self, _: PageRequest) -> BoxFuture<'_, Result<Vec<VerifiedPage>, EngineError>> {
        Box::pin(async {
            Err(EngineError::Unsupported {
                operation: "analytics page source",
            })
        })
    }
}
#[derive(Debug, thiserror::Error)]
pub enum ScheduleError {
    #[error(transparent)]
    Engine(#[from] EngineError),
    #[error(transparent)]
    Build(#[from] BuildError),
    #[error("directory build cancelled")]
    Cancelled,
    #[error("directory build deadline expired")]
    Deadline,
}
#[derive(Default)]
struct BuildProgress {
    checked: usize,
    capacity: bool,
}
impl From<FormatError> for ScheduleError {
    fn from(value: FormatError) -> Self {
        Self::Build(value.into())
    }
}
/// Dropping the observer cancels observation only. The service drains the owner.
pub struct PendingTreeBuild(oneshot::Receiver<Result<Candidate, ScheduleError>>);
impl PendingTreeBuild {
    pub async fn wait(self) -> Result<Candidate, ScheduleError> {
        self.0.await.map_err(|_| EngineError::ComponentFailed {
            component: "directory scheduler",
            reason: "completion owner lost".into(),
        })?
    }
}
pub struct Scheduler {
    ledger: Arc<Ledger>,
    workspace: Option<Arc<crate::resources::ReservedPool>>,
    config: TreeBuildConfig,
    source: Arc<dyn PageSource>,
    registry: Arc<Registry>,
    /// Planned reference lengths of the adapter that will upload the packs.
    reference: ReferenceBound,
}
impl Scheduler {
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        config: TreeBuildConfig,
        source: Arc<dyn PageSource>,
        reference: ReferenceBound,
    ) -> Result<Arc<Self>, EngineError> {
        config.validate().map_err(|e| EngineError::InvalidInput {
            reason: e.to_string(),
        })?;
        Ok(Arc::new(Self {
            ledger,
            workspace: None,
            config,
            source,
            registry: Arc::new(Registry::default()),
            reference,
        }))
    }

    pub(crate) fn new_shared(
        ledger: Arc<Ledger>,
        config: TreeBuildConfig,
        source: Arc<dyn PageSource>,
        workspace: Arc<crate::resources::ReservedPool>,
        reference: ReferenceBound,
    ) -> Result<Arc<Self>, EngineError> {
        let mut owner = Self::new(ledger, config, source, reference)?;
        Arc::get_mut(&mut owner).expect("new scheduler").workspace = Some(workspace);
        Ok(owner)
    }

    pub(crate) fn registry(&self) -> Arc<Registry> {
        self.registry.clone()
    }

    /// Input keys are stably sorted. All chunks remain private until the caller
    /// receives the final candidate and validates its publication capture.
    pub fn build(
        self: &Arc<Self>,
        tree: Tree,
        mutations: Vec<Mutation>,
        reservation: NodeReservation,
        deadline: Instant,
        cancellation: ReadCancellation,
    ) -> Result<PendingTreeBuild, ScheduleError> {
        if mutations.windows(2).any(|w| w[0].key > w[1].key) {
            return Err(FormatError::Corruption("mutation order").into());
        }
        let active = self.registry.enter()?;
        let owner = self.clone();
        let (send, receive) = oneshot::channel();
        tokio::spawn(async move {
            let result = owner
                .run(tree, mutations, reservation, deadline, cancellation)
                .await;
            let _ = send.send(result);
            drop(active);
        });
        Ok(PendingTreeBuild(receive))
    }

    fn check(
        &self,
        deadline: Instant,
        cancellation: &ReadCancellation,
    ) -> Result<(), ScheduleError> {
        if self.registry.is_closed() {
            return Err(EngineError::Closed.into());
        }
        if cancellation.is_cancelled() {
            return Err(ScheduleError::Cancelled);
        }
        if Instant::now() >= deadline {
            return Err(ScheduleError::Deadline);
        }
        Ok(())
    }

    async fn workspace(&self) -> Result<Retained, ScheduleError> {
        let config = &self.config;
        Ok(match &self.workspace {
            Some(pool) => Retained::new(pool.borrow(config.workspace_bytes).await?),
            None => Retained::new(self.ledger.reserve(
                &mut self.ledger.lock(),
                vec![Claim::global(
                    "Q workspace",
                    config.workspace_bytes,
                    config.global_workspace_bytes,
                )],
                "directory workspace",
            )?),
        })
    }

    /// Look up key-ordered keys at the fixed root of `tree`. Keys are processed
    /// in chunks that share path pages under the same workspace bound and
    /// adaptive chunk length as `build`. Missing pages are errors, never absence.
    /// Dropping the future stops new work; the source's request lease covers
    /// I/O that it has already accepted.
    pub async fn lookup(
        &self,
        tree: &Tree,
        keys: &[Vec<u8>],
        deadline: Instant,
        cancellation: &ReadCancellation,
    ) -> Result<Vec<Option<LeafValue>>, ScheduleError> {
        if keys.windows(2).any(|w| w[0] > w[1]) {
            return Err(FormatError::Corruption("lookup order").into());
        }
        let _active = self.registry.enter()?;
        self.check(deadline, cancellation)?;
        let workspace = self.workspace().await?;
        let mut out = Vec::with_capacity(keys.len());
        let mut chunk_len = self.config.keys_per_chunk;
        let mut start = 0;
        let mut pages = PageSet::default();
        let mut decoded = 0u64;
        while start < keys.len() {
            let mut end = (start + chunk_len).min(keys.len());
            let values = loop {
                self.check(deadline, cancellation)?;
                let needed = match tree.lookup_batch(&keys[start..end], &pages) {
                    Ok(values) => break values,
                    Err(BuildError::NeedPages(needed)) => needed,
                    Err(error) => return Err(error.into()),
                };
                if let Err(error) = self
                    .load(
                        tree,
                        needed,
                        &mut pages,
                        &mut decoded,
                        workspace.clone(),
                        deadline,
                        cancellation,
                    )
                    .await
                {
                    if workspace_limit(&error) {
                        // Evict verified pages from earlier chunks before shrinking the chunk.
                        let before = decoded;
                        shrink(
                            tree,
                            lookup_keys(&keys[start..end]),
                            &mut pages,
                            &mut decoded,
                        )?;
                        if decoded < before {
                            continue;
                        }
                        if end - start > 1 {
                            end = start + (end - start).div_ceil(2);
                            shrink(
                                tree,
                                lookup_keys(&keys[start..end]),
                                &mut pages,
                                &mut decoded,
                            )?;
                            continue;
                        }
                    }
                    return Err(error);
                }
            };
            out.extend(values);
            chunk_len = (end - start)
                .saturating_mul(2)
                .min(self.config.keys_per_chunk);
            start = end;
        }
        Ok(out)
    }

    async fn run(
        &self,
        tree: Tree,
        mutations: Vec<Mutation>,
        reservation: NodeReservation,
        deadline: Instant,
        cancellation: ReadCancellation,
    ) -> Result<Candidate, ScheduleError> {
        let original = tree.unique_insert.map(|reason| (tree.clone(), reason));
        let mut progress = BuildProgress::default();
        let result = self
            .apply_chunks(
                tree,
                &mutations,
                reservation,
                deadline,
                &cancellation,
                &mut progress,
            )
            .await;
        // Private candidate and workspace are gone before checking the unproved suffix.
        if progress.capacity
            && let Some((base, reason)) = original
            && matches!(result, Err(ScheduleError::Build(_)))
        {
            for chunk in mutations[progress.checked..].chunks(self.config.keys_per_chunk) {
                let keys: Vec<_> = chunk.iter().map(|m| m.key.clone()).collect();
                if self
                    .lookup(&base, &keys, deadline, &cancellation)
                    .await?
                    .iter()
                    .any(Option::is_some)
                {
                    return Err(FormatError::Corruption(reason).into());
                }
            }
        }
        result
    }

    async fn apply_chunks(
        &self,
        mut tree: Tree,
        mutations: &[Mutation],
        mut reservation: NodeReservation,
        deadline: Instant,
        cancellation: &ReadCancellation,
        progress: &mut BuildProgress,
    ) -> Result<Candidate, ScheduleError> {
        let config = &self.config;
        self.check(deadline, cancellation)?;
        tree = tree.with_reference_bound(self.reference);
        let workspace = self.workspace().await?;
        let mut mismatches = Vec::new();
        let mut mismatch_bytes = 0u64;
        let mut replaced = Vec::new();
        let mut replaced_set = std::collections::HashSet::new();
        let mut final_candidate;
        // A workspace failure halves the chunk and keeps its verified pages; a
        // success doubles the length back toward the configured maximum.
        let mut chunk_len = config.keys_per_chunk;
        // Even an empty mutation list returns a complete candidate.
        let mut start = 0;
        let mut pages = PageSet::default();
        let mut decoded = 0u64;
        loop {
            let mut end = (start + chunk_len).min(mutations.len());
            loop {
                self.check(deadline, cancellation)?;
                let chunk = &mutations[start..end];
                let needed = path_pages(&tree, mutation_keys(chunk), &pages)?.needed;
                if !needed.is_empty() {
                    if let Err(error) = self
                        .load(
                            &tree,
                            needed,
                            &mut pages,
                            &mut decoded,
                            workspace.clone(),
                            deadline,
                            cancellation,
                        )
                        .await
                    {
                        if workspace_limit(&error) {
                            let before = decoded;
                            shrink(
                                &tree,
                                mutation_keys(&mutations[start..end]),
                                &mut pages,
                                &mut decoded,
                            )?;
                            if decoded < before {
                                continue;
                            }
                            if end - start > 1 {
                                end = start + (end - start).div_ceil(2);
                                shrink(
                                    &tree,
                                    mutation_keys(&mutations[start..end]),
                                    &mut pages,
                                    &mut decoded,
                                )?;
                                continue;
                            }
                        }
                        return Err(error);
                    }
                    continue;
                }
                let cpu = self.ledger.reserve(
                    &mut self.ledger.lock(),
                    vec![Claim::global("directory CPU", 1, config.workers)],
                    "directory CPU",
                )?;
                let budget = config
                    .workspace_bytes
                    .checked_sub(decoded)
                    .ok_or(FormatError::ResourceExhausted("decoded page workspace"))?;
                let result = tree.apply_reserved(chunk, &pages, budget, &mut reservation);
                drop(cpu);
                if let Err(BuildError::Format(FormatError::Corruption(reason))) = &result
                    && Some(*reason) == tree.unique_insert
                {
                    return Err(FormatError::Corruption(reason).into());
                }
                if matches!(
                    result,
                    Err(BuildError::Resource(
                        EngineError::ResourceExhausted { .. } | EngineError::ReservationRejected(_)
                    ))
                ) {
                    progress.capacity = true;
                }
                self.check(deadline, cancellation)?;
                match result {
                    Ok(mut candidate) => {
                        progress.checked = end;
                        for mismatch in candidate.mismatches.drain(..) {
                            mismatch_bytes =
                                mismatch_bytes.saturating_add(mismatch.key.len() as u64 + 64);
                            if mismatch_bytes > config.workspace_bytes {
                                return Err(FormatError::ResourceExhausted(
                                    "conditional mutation results",
                                )
                                .into());
                            }
                            mismatches.push(mismatch);
                        }
                        for page in candidate.replaced.drain(..) {
                            if replaced_set.insert(page.clone()) {
                                replaced.push(page);
                            }
                        }
                        if replaced.len() as u64 * 512 > config.workspace_bytes {
                            progress.capacity = true;
                            return Err(
                                FormatError::ResourceExhausted("replaced page cursor").into()
                            );
                        }
                        tree = candidate.tree.clone();
                        pages.retain(|r| !replaced_set.contains(r));
                        decoded = pages.decoded_bytes()?;
                        final_candidate = candidate;
                        break;
                    }
                    Err(BuildError::NeedPages(needed)) => {
                        if let Err(error) = self
                            .load(
                                &tree,
                                needed,
                                &mut pages,
                                &mut decoded,
                                workspace.clone(),
                                deadline,
                                cancellation,
                            )
                            .await
                        {
                            if workspace_limit(&error) {
                                let before = decoded;
                                shrink(
                                    &tree,
                                    mutation_keys(&mutations[start..end]),
                                    &mut pages,
                                    &mut decoded,
                                )?;
                                if decoded < before {
                                    continue;
                                }
                                if end - start > 1 {
                                    end = start + (end - start).div_ceil(2);
                                    shrink(
                                        &tree,
                                        mutation_keys(&mutations[start..end]),
                                        &mut pages,
                                        &mut decoded,
                                    )?;
                                    continue;
                                }
                            }
                            return Err(error);
                        }
                    }
                    Err(BuildError::Format(FormatError::ResourceExhausted(_))) => {
                        let before = decoded;
                        shrink(
                            &tree,
                            mutation_keys(&mutations[start..end]),
                            &mut pages,
                            &mut decoded,
                        )?;
                        if decoded < before {
                            continue;
                        }
                        if end - start > 1 {
                            end = start + (end - start).div_ceil(2);
                            shrink(
                                &tree,
                                mutation_keys(&mutations[start..end]),
                                &mut pages,
                                &mut decoded,
                            )?;
                            continue;
                        }
                        progress.capacity = true;
                        return Err(FormatError::ResourceExhausted("decoded page workspace").into());
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            chunk_len = (end - start).saturating_mul(2).min(config.keys_per_chunk);
            start = end;
            if start >= mutations.len() {
                break;
            }
        }
        let mut result = final_candidate;
        result.replaced = replaced;
        result.mismatches = mismatches;
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn load(
        &self,
        tree: &Tree,
        needed: Vec<Arc<PageRef>>,
        pages: &mut PageSet,
        decoded: &mut u64,
        lease: Retained,
        deadline: Instant,
        cancellation: &ReadCancellation,
    ) -> Result<(), ScheduleError> {
        for batch in needed.chunks(self.config.pages_per_read) {
            self.check(deadline, cancellation)?;
            let bytes = batch
                .iter()
                .try_fold(0u64, |sum, p| sum.checked_add(p.decoded_bytes()))
                .ok_or(FormatError::ResourceExhausted("page decode sum"))?;
            *decoded = decoded
                .checked_add(bytes)
                .filter(|n| *n < self.config.workspace_bytes)
                .ok_or(FormatError::ResourceExhausted("decoded page workspace"))?;
            if let Some(limit) = &tree.work_limit {
                limit.charge(batch.len() as u64)?;
            }
            let result = self
                .source
                .load(PageRequest {
                    references: batch.to_vec(),
                    binding: tree.binding.clone(),
                    decoded_bytes: bytes,
                    deadline,
                    cancellation: cancellation.clone(),
                    lease: lease.clone(),
                })
                .await?;
            if result.len() != batch.len()
                || result
                    .iter()
                    .zip(batch)
                    .any(|(page, r)| page.reference() != r)
            {
                return Err(FormatError::Corruption("page source result identity").into());
            }
            // Each page was decoded against its reference; no re-encoding check.
            for page in result {
                if let Some(protection) = &tree.protection {
                    protection.borrowed_page(&page)?;
                }
                pages.insert(page);
            }
        }
        Ok(())
    }
}
/// Path keys of a lookup chunk.
fn lookup_keys(keys: &[Vec<u8>]) -> Vec<(&[u8], bool)> {
    keys.iter().map(|k| (k.as_slice(), false)).collect()
}
/// Path keys of a mutation chunk. Deletes also need immediate rebalance siblings.
pub(super) fn mutation_keys(mutations: &[Mutation]) -> Vec<(&[u8], bool)> {
    mutations
        .iter()
        .map(|m| (m.key.as_slice(), m.value.is_none()))
        .collect()
}
/// Pages on the paths of a chunk: missing ones to load, present ones to keep.
pub(super) struct PathPages {
    pub(super) needed: Vec<Arc<PageRef>>,
    pub(super) present: std::collections::HashSet<Arc<PageRef>>,
}
/// Walk known paths by level without copying entries. Returns the missing
/// pages, deduplicated before I/O, and the present pages that the paths use.
/// Deeper rebalance dependencies use NeedPages replay.
pub(super) fn path_pages(
    tree: &Tree,
    keys: Vec<(&[u8], bool)>,
    pages: &PageSet,
) -> Result<PathPages, BuildError> {
    let mut needed = Vec::new();
    let mut missing = std::collections::HashSet::new();
    let mut present = std::collections::HashSet::new();
    let mut note = |r: &Arc<PageRef>| {
        if pages.contains(r) {
            present.insert(r.clone());
        } else if missing.insert(r.clone()) {
            needed.push(r.clone());
        }
    };
    for (key, delete) in keys {
        let Some(mut link) = tree.root.clone() else {
            continue;
        };
        let mut level = tree.binding.level;
        let mut lower: Option<Vec<u8>> = None;
        let mut upper: Option<Vec<u8>> = None;
        loop {
            if let Link::Remote(r) = &link {
                note(r);
                if !pages.contains(r) {
                    break;
                }
            }
            let (next_lower, next_upper, next) = match view(
                &link,
                level,
                &tree.binding,
                pages,
                lower.as_deref(),
                upper.as_deref(),
            )? {
                View::Leaf(_) | View::RemoteLeaf(_) => break,
                View::Internal(children) => {
                    let i = children.route(key);
                    if delete {
                        for j in i.saturating_sub(1)..(i + 2).min(children.len()) {
                            if let Link::Remote(p) = children.link(j)? {
                                note(&p);
                            }
                        }
                    }
                    (
                        children.lower(i).map(<[u8]>::to_vec),
                        children.lower(i + 1).map(<[u8]>::to_vec),
                        children.link(i)?,
                    )
                }
            };
            lower = next_lower;
            upper = next_upper.or(upper);
            link = next;
            level -= 1;
        }
    }
    Ok(PathPages { needed, present })
}
/// After a chunk shrinks, keep only the verified pages its paths still use and
/// recount their decoded charge.
pub(super) fn shrink(
    tree: &Tree,
    keys: Vec<(&[u8], bool)>,
    pages: &mut PageSet,
    decoded: &mut u64,
) -> Result<(), ScheduleError> {
    let present = path_pages(tree, keys, pages)?.present;
    pages.retain(|r| present.contains(r));
    *decoded = pages.decoded_bytes()?;
    Ok(())
}

fn workspace_limit(error: &ScheduleError) -> bool {
    matches!(
        error,
        ScheduleError::Build(BuildError::Format(FormatError::ResourceExhausted(_)))
    )
}
