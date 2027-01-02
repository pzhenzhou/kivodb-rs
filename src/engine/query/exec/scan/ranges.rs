//! Sibling streams pull disjoint ranges. The cursor only advances when the
//! corresponding survivor batch is published. No producer runs ahead of demand.
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryLimit, MemoryReservation};
use futures_util::FutureExt;
use futures_util::future::{BoxFuture, Shared};

use super::{ScanContext, ScanDescription, ScanTask, tail};
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::{PATCH_ROWS, SELECTION_PAGE_ROWS};
use crate::query::access::{BloomReader, Candidates, FileProjection, Position, Survivors};
use crate::query::error;
use crate::query::snapshot::TailPage;
use crate::query::source::filter::ScanFilter;
use crate::query::source::{FileScan, RangeWidth};

type Refill = Shared<BoxFuture<'static, Result<(), EngineError>>>;

pub(super) struct ScanState {
    context: Arc<ScanContext>,
    candidates: Arc<Candidates>,
    filtered: bool,
    nonempty: usize,
    limit: Option<usize>,
    emitted: AtomicU64,
    target: usize,
    #[cfg(test)]
    share_ranges: bool,
    tail: Vec<Arc<[TailPage]>>,
    charge: MemoryReservation,
    progress: Mutex<Progress>,
}

#[derive(Default)]
struct Progress {
    streams: usize,
    started: bool,
    next_tail: usize,
    limit_owner: bool,
    exhausted: bool,
    generation: u64,
    pending_refill: Option<Refill>,
    committed_cursor_pos: Arc<Position>,
    batch: Option<Arc<Survivors>>,
    next_candidate: usize,
    // A detached owner returns only its unclaimed suffix. Retaining the
    // same input preserves first-open accounting across stream attachment.
    resumed: Vec<Active>,
}

struct Active {
    file: Arc<FileScan>,
    active_file_resume: (FileKey, u64),
    end: u64,
    width: RangeWidth,
}

#[must_use]
pub(super) struct Partition {
    state: Arc<ScanState>,
    active: Option<Active>,
    limit_owner: bool,
}

enum Claim {
    Resume(Active),
    File(Arc<Survivors>, usize),
    Tail(Arc<[TailPage]>),
    Wait(Refill),
    Done,
}

impl ScanState {
    pub(super) fn new(
        context: Arc<ScanContext>,
        description: &ScanDescription,
        limit: Option<usize>,
    ) -> Result<Arc<Self>, EngineError> {
        let registration = &context.base.reads.registration;
        let charge = MemoryConsumer::new("scan execution").register(registration.memory());
        let pages = context.snapshot.visible_rows().tail();
        charge
            .try_grow(pages.len() * (size_of::<TailPage>() + 64))
            .map_err(error::from_datafusion)?;
        let tail = tail::groups(tail::prune_pages(
            &context.snapshot,
            pages,
            &description.filter(),
        ));
        let covered = limit.is_some_and(|n| {
            tail.iter()
                .flat_map(|g| g.iter())
                .map(|p| p.live.cardinality())
                .sum::<u64>()
                >= n as u64
        });
        let exhausted = covered
            || context
                .snapshot
                .view()
                .directories()
                .and_then(|d| d.files.as_ref())
                .is_none_or(|s| s.directory.is_empty());
        let candidates = Arc::new(description.candidates(&context.snapshot)?);
        let pool = registration.memory();
        let target = match pool.memory_limit() {
            MemoryLimit::Finite(n) => {
                n.saturating_sub(pool.reserved())
                    .saturating_sub(context.partitions * size_of::<Active>())
                    / (2 * context.partitions)
            }
            _ => usize::MAX,
        };
        let nonempty = if description.filtered() {
            0
        } else {
            context
                .snapshot
                .view()
                .directories()
                .and_then(|d| d.files.as_ref())
                .map(|s| s.counts())
                .transpose()
                .map_err(crate::format::format_error)?
                .unwrap_or_default()
                .nonempty_files as usize
        };
        let progress = Progress {
            exhausted,
            ..Default::default()
        };
        Ok(Arc::new(Self {
            context,
            candidates,
            target,
            #[cfg(test)]
            share_ranges: false,
            filtered: description.filtered(),
            nonempty,
            tail,
            charge,
            limit,
            emitted: AtomicU64::new(0),
            progress: Mutex::new(progress),
        }))
    }

    pub(super) fn attach(self: &Arc<Self>) -> Result<Partition, EngineError> {
        self.progress
            .lock()
            .map_err(|_| error::poisoned("scan progress"))?
            .streams += 1;
        Ok(Partition {
            state: self.clone(),
            active: None,
            limit_owner: false,
        })
    }

    pub(super) fn remaining(&self) -> Option<usize> {
        self.limit
            .map(|n| n.saturating_sub(self.emitted.load(Ordering::Acquire) as usize))
    }

    pub(super) fn record_emitted(&self, rows: u64) {
        self.emitted.fetch_add(rows, Ordering::AcqRel);
    }

    async fn refill(
        weak: Weak<Self>,
        generation: u64,
        position: Arc<Position>,
        first_batch: bool,
    ) -> Result<(), EngineError> {
        let Some(state) = weak.upgrade() else {
            return Ok(());
        };
        let context = state.context.clone();
        let blooms = BloomReader {
            cache: context.base.cache.clone(),
            reads: context.base.reads.clone(),
            partitions: context.partitions,
        };
        let mut next = position.try_clone()?;
        let candidates = state.candidates.clone();
        drop(state);
        let result = next.refill(&context.snapshot, &blooms, &candidates).await;
        let Some(state) = weak.upgrade() else {
            return Ok(());
        };
        // Keep admission failure on the cursor. A single refill allocates
        // the detached-owner slots before publishing the first Base work.
        let prepared = result.and_then(|batch| {
            let slots = if first_batch && batch.is_some() {
                state
                    .charge
                    .try_grow(context.partitions * size_of::<Active>())
                    .map_err(error::from_datafusion)?;
                Some(Vec::with_capacity(context.partitions))
            } else {
                None
            };
            Ok((batch.map(Arc::new), slots))
        });
        let (batch, slots) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => {
                blooms
                    .reads
                    .registration
                    .fail("query -> directory refill", &error);
                let mut progress = state
                    .progress
                    .lock()
                    .map_err(|_| error::poisoned("scan progress"))?;
                progress.generation += 1;
                let old = progress.pending_refill.take();
                drop(progress);
                drop(old);
                return Err(error);
            }
        };
        let next = if batch.is_some() {
            Arc::new(next)
        } else {
            Arc::default()
        };
        let count = batch.as_ref().map_or(0, |b| b.len());
        let mut progress = state
            .progress
            .lock()
            .map_err(|_| error::poisoned("scan progress"))?;
        if progress.generation != generation {
            return Ok(());
        }
        let old = std::mem::replace(&mut progress.committed_cursor_pos, next);
        progress.exhausted = batch.is_none();
        if let Some(slots) = slots {
            progress.resumed = slots;
        }
        progress.batch = batch;
        progress.next_candidate = 0;
        progress.generation += 1;
        let pending = progress.pending_refill.take();
        drop(progress);
        drop((pending, old));
        if state.filtered {
            blooms.reads.registration.record_selected(count)
        }
        Ok(())
    }
}

impl Drop for ScanState {
    fn drop(&mut self) {
        let Ok(progress) = self.progress.get_mut() else {
            self.context
                .base
                .reads
                .registration
                .fail("scan drop", &error::poisoned("scan progress"));
            return;
        };
        if self.filtered && progress.started && !progress.exhausted {
            self.context.base.reads.registration.incomplete_selection();
        }
    }
}

impl Partition {
    fn claim(&mut self) -> Result<Claim, EngineError> {
        let state = &self.state;
        let mut progress = state
            .progress
            .lock()
            .map_err(|_| error::poisoned("scan progress"))?;
        if !progress.started {
            if !state.filtered {
                state
                    .context
                    .base
                    .reads
                    .registration
                    .record_selected(state.nonempty);
            }
            progress.started = true;
        }
        if state.limit.is_some() || (progress.exhausted && progress.resumed.is_empty()) {
            if let Some(group) = state.tail.get(progress.next_tail) {
                progress.next_tail += 1;
                return Ok(Claim::Tail(group.clone()));
            }
            if progress.exhausted && progress.resumed.is_empty() {
                return Ok(Claim::Done);
            }
        }
        if state.remaining().is_some_and(|n| n <= SELECTION_PAGE_ROWS) && !self.limit_owner {
            if progress.limit_owner {
                return Ok(Claim::Done);
            }
            self.limit_owner = true;
            progress.limit_owner = true;
        }
        if let Some(active) = progress.resumed.pop() {
            return Ok(Claim::Resume(active));
        }
        if let Some(batch) = progress.batch.clone() {
            let index = progress.next_candidate;
            progress.next_candidate += 1;
            if progress.next_candidate == batch.len() {
                progress.batch = None
            }
            return Ok(Claim::File(batch, index));
        }
        if progress.pending_refill.is_none() {
            progress.pending_refill = Some(
                ScanState::refill(
                    Arc::downgrade(state),
                    progress.generation,
                    progress.committed_cursor_pos.clone(),
                    progress.resumed.capacity() == 0,
                )
                .boxed()
                .shared(),
            );
        }
        Ok(Claim::Wait(
            progress
                .pending_refill
                .as_ref()
                .expect("installed refill")
                .clone(),
        ))
    }

    /// The ordinary prefix was already claimed. Only an admitted decoded
    /// stream owns the wider suffix. A decline keeps this file on the narrow
    /// path, including when another partition resumes the file.
    pub(super) fn resolve_candidate(&mut self, end: u64) {
        let active = self
            .active
            .as_mut()
            .expect("candidate has an unclaimed suffix");
        if end == active.active_file_resume.1 {
            active.width = RangeWidth::Ordinary(PATCH_ROWS);
        } else if end == active.end {
            self.active = None;
        } else {
            active.active_file_resume.1 = end;
        }
    }

    pub(super) async fn next(
        &mut self,
        fields: &FileProjection,
        filter: &ScanFilter,
    ) -> Result<Option<ScanTask>, EngineError> {
        loop {
            let registration = self.state.context.base.reads.registration.clone();
            if registration.is_cancelled() {
                return Err(registration.stop_reason());
            }
            if self.state.remaining() == Some(0) {
                return Ok(None);
            }
            let mut active = if let Some(active) = self.active.take() {
                active
            } else {
                match self.claim()? {
                    Claim::Done => return Ok(None),
                    Claim::Tail(pages) => return Ok(Some(ScanTask::Tail(pages))),
                    Claim::Resume(active) => active,
                    Claim::Wait(refill) => {
                        tokio::select! {
                            result=refill=>result?,
                            ()=registration.cancelled()=>return Err(registration.stop_reason())
                        }
                        continue;
                    }
                    Claim::File(batch, index) => {
                        let context = &self.state.context;
                        let state = batch.file(&context.snapshot, index)?;
                        let end = state.data().row_count();
                        let key = FileKey::from_file(state.data());
                        let file = FileScan::admitted(
                            context.snapshot.visible_rows().file(state),
                            &context.base.reads,
                        )?;
                        let width = file.range_width(fields, filter, self.state.target);
                        Active {
                            file: Arc::new(file),
                            active_file_resume: (key, 0),
                            end,
                            width,
                        }
                    }
                }
            };
            let (key, start) = &mut active.active_file_resume;
            debug_assert_eq!(
                key.file_id(),
                active.file.visibility.file().data().file_id()
            );
            let page = SELECTION_PAGE_ROWS as u64;
            let width = match active.width {
                RangeWidth::Ordinary(width) | RangeWidth::DecodedOnly(width) => width,
            };
            let mut end = active
                .end
                .min(start.saturating_add(width))
                .min(start.saturating_add(page - *start % page));
            if active
                .file
                .mixed_windows(fields, Some(filter), &(*start..end))
            {
                end = (*start + PATCH_ROWS).min(end);
            }
            let decoded_end = if matches!(active.width, RangeWidth::DecodedOnly(_))
                && end - *start > PATCH_ROWS
            {
                let candidate = end;
                end = *start + PATCH_ROWS;
                Some(candidate)
            } else {
                None
            };
            let task = ScanTask::Base {
                decoded_end,
                file: active.file.clone(),
                rows: *start..end,
            };
            if end < active.end {
                *start = end;
                #[cfg(test)]
                if self.state.share_ranges && !self.limit_owner && decoded_end.is_none() {
                    self.state
                        .progress
                        .lock()
                        .map_err(|_| error::poisoned("scan progress"))?
                        .resumed
                        .push(active);
                    return Ok(Some(task));
                }
                self.active = Some(active);
            }
            return Ok(Some(task));
        }
    }
}

impl Drop for Partition {
    fn drop(&mut self) {
        let Ok(mut progress) = self.state.progress.lock() else {
            self.state
                .context
                .base
                .reads
                .registration
                .fail("partition drop", &error::poisoned("scan progress"));
            return;
        };
        progress.streams -= 1;
        if self.limit_owner {
            progress.limit_owner = false;
        }
        if let Some(active) = self.active.take() {
            progress.resumed.push(active)
        }
        if progress.streams == 0 {
            progress.generation += 1;
            let pending = progress.pending_refill.take();
            drop(progress);
            drop(pending);
        }
    }
}

#[cfg(test)]
pub(in crate::query) async fn scan_window(
    context: Arc<ScanContext>,
    count: u64,
) -> (usize, usize, usize) {
    let desc = ScanDescription::new(
        context.schema.clone(),
        vec![0],
        None,
        context.schema.fields().len(),
        None,
        None,
        None,
    );
    let fields = desc.projection();
    let filter = desc.filter();
    let state = ScanState::new(context.clone(), &desc, None).unwrap();
    let mut partitions = (0..context.partitions)
        .map(|_| state.attach().unwrap())
        .collect::<Vec<_>>();
    let mut peak = 0;
    let mut bytes = 0;
    let mut active = 0;
    let mut seen = 0u64;
    loop {
        let mut tasks = Vec::new();
        for stream in &mut partitions {
            if let Some(task) = stream.next(&fields, &filter).await.unwrap() {
                let ScanTask::Base { file, rows, .. } = &task else {
                    panic!("unexpected Tail")
                };
                assert_eq!(file.visibility.file().data().file_id(), seen.to_string());
                assert_eq!(rows, &(0..10));
                seen += 1;
                tasks.push(task);
            }
            let progress = state.progress.lock().unwrap();
            bytes = bytes.max(progress.batch.as_ref().map_or(0, |b| b.window_bytes()));
            peak = peak.max(progress.batch.as_ref().map_or(0, |b| b.len()));
            assert!(progress.pending_refill.is_none());
        }
        if tasks.is_empty() {
            break;
        }
        active = active.max(tasks.len());
    }
    assert_eq!(seen, count);
    assert_eq!(active, context.partitions);
    assert!(peak <= 64);
    (peak, active, bytes)
}

#[cfg(test)]
pub(in crate::query) async fn check_split_claims(context: Arc<ScanContext>) {
    let desc = ScanDescription::new(
        context.schema.clone(),
        vec![0],
        None,
        context.schema.fields().len(),
        None,
        None,
        None,
    );
    let fields = desc.projection();
    let filter = desc.filter();
    for share in [false, true] {
        let mut state = ScanState::new(context.clone(), &desc, None).unwrap();
        Arc::get_mut(&mut state).unwrap().share_ranges = share;
        let mut owner = state.attach().unwrap();
        let Some(ScanTask::Base { file, rows, .. }) = owner.next(&fields, &filter).await.unwrap()
        else {
            panic!("first range")
        };
        assert_eq!(rows, 0..65536);
        // C releases the unclaimed suffix on detach. D permits the second
        // claim while the first range and its owner are both live.
        let retained = share.then_some(owner);
        let mut second = state.attach().unwrap();
        let Some(ScanTask::Base {
            file: other, rows, ..
        }) = second.next(&fields, &filter).await.unwrap()
        else {
            panic!("second range")
        };
        assert_eq!(rows, 65536..65537);
        assert!(Arc::ptr_eq(&file, &other));
        assert!(second.next(&fields, &filter).await.unwrap().is_none());
        drop(retained);
    }
    let state = ScanState::new(context, &desc, None).unwrap();
    let mut partition = state.attach().unwrap();
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _held = state.progress.lock().unwrap();
                    panic!("poison progress");
                })
                .join()
                .is_err()
        );
    });
    assert!(matches!(
        partition.claim(),
        Err(EngineError::ComponentFailed { .. })
    ));
    assert!(matches!(
        state.attach(),
        Err(EngineError::ComponentFailed { .. })
    ));
    drop(partition);
    assert!(matches!(
        state.context.base.reads.registration.stop_reason(),
        EngineError::ComponentFailed { .. }
    ));
}
