//! Async page acquisition and owned CPU dispatch for a private tree candidate.
use std::sync::Arc;

use futures_util::future::BoxFuture;
use tokio::sync::oneshot;
use tokio::time::Instant;

use super::*;
use crate::api::EngineError;
use crate::common::config::TreeBuildConfig;
use crate::resources::{Claim, Ledger};
use crate::storage::analytics::file_write::Registry;
use crate::storage::analytics::read::ReadCancellation;

/// A source must authenticate the footer and every requested block. It cannot
/// replace a missing referenced page with absence. The supplied lease follows
/// actual I/O and any escaped decoded allocation, including observer cancellation.
#[derive(Clone)]
pub struct PageRequest {
    pub references: Vec<Arc<PageRef>>,
    pub binding: PageSchema,
    pub decoded_bytes: u64,
    pub deadline: Instant,
    pub cancellation: ReadCancellation,
    pub lease: Arc<dyn Send + Sync>,
}
pub trait PageSource: Send + Sync {
    fn load(&self, request: PageRequest) -> BoxFuture<'_, Result<Vec<Page>, EngineError>>;
}
pub struct UnavailablePageSource;
impl PageSource for UnavailablePageSource {
    fn load(&self, _: PageRequest) -> BoxFuture<'_, Result<Vec<Page>, EngineError>> {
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
impl From<FormatError> for ScheduleError {
    fn from(value: FormatError) -> Self {
        Self::Build(value.into())
    }
}
/// Dropping the ticket cancels observation only. The service drains the owner.
pub struct BuildTicket(oneshot::Receiver<Result<Candidate, ScheduleError>>);
impl BuildTicket {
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
}
impl Scheduler {
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        config: TreeBuildConfig,
        source: Arc<dyn PageSource>,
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
        }))
    }

    pub(crate) fn new_shared(
        ledger: Arc<Ledger>,
        config: TreeBuildConfig,
        source: Arc<dyn PageSource>,
        workspace: Arc<crate::resources::ReservedPool>,
    ) -> Result<Arc<Self>, EngineError> {
        let mut owner = Self::new(ledger, config, source)?;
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
    ) -> Result<BuildTicket, ScheduleError> {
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
        Ok(BuildTicket(receive))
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

    async fn run(
        &self,
        mut tree: Tree,
        mutations: Vec<Mutation>,
        mut reservation: NodeReservation,
        deadline: Instant,
        cancellation: ReadCancellation,
    ) -> Result<Candidate, ScheduleError> {
        let config = &self.config;
        self.check(deadline, &cancellation)?;
        let workspace: Arc<dyn Send + Sync> = match &self.workspace {
            Some(pool) => Arc::new(pool.borrow(config.workspace_bytes).await?),
            None => Arc::new(self.ledger.reserve(
                &mut self.ledger.lock(),
                vec![Claim::global(
                    "Q workspace",
                    config.workspace_bytes,
                    config.global_workspace_bytes,
                )],
                "directory workspace",
            )?),
        };
        let mut replaced = Vec::new();
        let mut final_candidate;
        // Even an empty mutation list returns a complete candidate.
        let mut start = 0;
        loop {
            let mut end = (start + config.keys_per_chunk).min(mutations.len());
            let mut pages = PageSet::default();
            let mut decoded = 0u64;
            loop {
                self.check(deadline, &cancellation)?;
                let chunk = &mutations[start..end];
                let needed = path_requests(&tree, chunk, &pages)?;
                if !needed.is_empty() {
                    if let Err(error) = self
                        .load(
                            &tree,
                            needed,
                            &mut pages,
                            &mut decoded,
                            workspace.clone(),
                            deadline,
                            &cancellation,
                        )
                        .await
                    {
                        if end - start > 1 && workspace_limit(&error) {
                            end = start + (end - start).div_ceil(2);
                            pages = PageSet::default();
                            decoded = 0;
                        } else {
                            return Err(error);
                        }
                    }
                    continue;
                }
                let cpu = self.ledger.reserve(
                    &mut self.ledger.lock(),
                    vec![Claim::global("directory CPU", 1, config.workers)],
                    "directory CPU",
                )?;
                let input = tree.clone();
                let changes = chunk.to_vec();
                let budget = config
                    .workspace_bytes
                    .checked_sub(decoded)
                    .ok_or(FormatError::ResourceExhausted("decoded page workspace"))?;
                let work_lease = workspace.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    let _cpu = cpu;
                    let _workspace = work_lease;
                    let result = input.apply_reserved(&changes, &pages, budget, &mut reservation);
                    (result, pages, reservation)
                })
                .await
                .map_err(|e| EngineError::ComponentFailed {
                    component: "directory CPU",
                    reason: e.to_string(),
                })?;
                let (result, returned_pages, returned_reservation) = joined;
                pages = returned_pages;
                reservation = returned_reservation;
                self.check(deadline, &cancellation)?;
                match result {
                    Ok(mut candidate) => {
                        for page in candidate.replaced.drain(..) {
                            if !replaced.contains(&page) {
                                replaced.push(page);
                            }
                        }
                        if replaced.len() as u64 * 512 > config.workspace_bytes {
                            return Err(
                                FormatError::ResourceExhausted("replaced page cursor").into()
                            );
                        }
                        tree = candidate.tree.clone();
                        final_candidate = candidate;
                        break;
                    }
                    Err(BuildError::NeedPages(needed)) => {
                        self.load(
                            &tree,
                            needed,
                            &mut pages,
                            &mut decoded,
                            workspace.clone(),
                            deadline,
                            &cancellation,
                        )
                        .await?;
                    }
                    Err(BuildError::Format(FormatError::ResourceExhausted(_)))
                        if end - start > 1 =>
                    {
                        end = start + (end - start).div_ceil(2);
                        pages = PageSet::default();
                        decoded = 0;
                    }
                    Err(error) => return Err(error.into()),
                }
            }
            start = end;
            if start >= mutations.len() {
                break;
            }
        }
        let mut result = final_candidate;
        result.replaced = replaced;
        Ok(result)
    }

    #[allow(clippy::too_many_arguments)]
    async fn load(
        &self,
        tree: &Tree,
        needed: Vec<Arc<PageRef>>,
        pages: &mut PageSet,
        decoded: &mut u64,
        lease: Arc<dyn Send + Sync>,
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
            if result.len() != batch.len() {
                return Err(FormatError::Corruption("page source result count").into());
            }
            let cpu = self.ledger.reserve(
                &mut self.ledger.lock(),
                vec![Claim::global("directory CPU", 1, self.config.workers)],
                "directory CPU",
            )?;
            let references = batch.to_vec();
            let mut verified = std::mem::take(pages);
            let owner = lease.clone();
            *pages = tokio::task::spawn_blocking(move || {
                let _cpu = cpu;
                let _owner = owner;
                for (reference, page) in references.into_iter().zip(result) {
                    verified.insert(reference, page)?;
                }
                Ok::<_, FormatError>(verified)
            })
            .await
            .map_err(|e| EngineError::ComponentFailed {
                component: "directory page validation",
                reason: e.to_string(),
            })??;
        }
        Ok(())
    }
}
/// Walk known paths by level. Shared paths and immediate rebalance siblings are
/// deduplicated before I/O. Deeper rebalance dependencies use NeedPages replay.
fn path_requests(
    tree: &Tree,
    mutations: &[Mutation],
    pages: &PageSet,
) -> Result<Vec<Arc<PageRef>>, BuildError> {
    let mut needed = Vec::new();
    for mutation in mutations {
        let Some(mut link) = tree.root.clone() else {
            continue;
        };
        let mut level = tree.binding.level;
        let mut lower = None;
        let mut upper = None;
        loop {
            let contents = match load(
                &link,
                level,
                &tree.binding,
                pages,
                lower.as_deref(),
                upper.as_deref(),
            ) {
                Ok((_, contents)) => contents,
                Err(BuildError::NeedPages(refs)) => {
                    for p in refs {
                        if !needed.contains(&p) {
                            needed.push(p);
                        }
                    }
                    break;
                }
                Err(e) => return Err(e),
            };
            match contents {
                Contents::Leaf(_) => break,
                Contents::Internal(branches) => {
                    let i = route(&branches, &mutation.key);
                    if mutation.value.is_none() {
                        for sibling in branches
                            .iter()
                            .take((i + 2).min(branches.len()))
                            .skip(i.saturating_sub(1))
                        {
                            if let Link::Remote(p) = &sibling.link
                                && !pages.pages.iter().any(|(r, _)| r == p)
                                && !needed.contains(p)
                            {
                                needed.push(p.clone());
                            }
                        }
                    }
                    lower = branches[i].lower.clone();
                    upper = branches.get(i + 1).and_then(|b| b.lower.clone()).or(upper);
                    link = branches[i].link.clone();
                    level -= 1;
                }
            }
        }
    }
    Ok(needed)
}

fn workspace_limit(error: &ScheduleError) -> bool {
    matches!(
        error,
        ScheduleError::Build(BuildError::Format(FormatError::ResourceExhausted(_)))
    )
}
