//! A physical proposal retains its sorted destinations across parent changes.
use std::collections::BTreeMap;
use std::sync::Arc;

use tokio::time::Instant;

use super::{DataObjects, FreezeState, Ready, bound, corrupt};
use crate::checkpoint;
use crate::checkpoint::analytics::data::LocalFile;
use crate::checkpoint::compaction::commit::Commit;
use crate::common::identity::MutationStamp;
use crate::directory::change_run::{PkChangeRun, PkChangeWriter, Slot};
use crate::directory::{DirectorySnapshot, ExactLocation};
use crate::domain::error::EngineError;
use crate::format::page::FileKey;

#[derive(Default)]
pub(super) struct Physical {
    sorted: Option<Arc<PkChangeRun>>,
    temp: u64,
    rounds: usize,
    parent: Option<Arc<ReadView>>,
    prepared: Option<Commit>,
    touched: std::collections::BTreeSet<(usize, u64, u64)>,
    patches: BTreeMap<usize, remap::Patches>,
}

impl Physical {
    fn temp_bytes(&self, files: &[LocalFile]) -> u64 {
        self.temp + files.iter().map(local_bytes).sum::<u64>()
    }

    fn sorted(&self) -> Result<&Arc<PkChangeRun>, EngineError> {
        self.sorted.as_ref().ok_or_else(|| corrupt("physical run"))
    }

    fn retain_run(&mut self, run: PkChangeRun) {
        self.temp += run.spill_bytes();
        self.sorted = Some(Arc::new(run));
    }

    fn parent(&self, capture: &Arc<ReadView>) -> Arc<ReadView> {
        self.parent.as_ref().unwrap_or(capture).clone()
    }

    fn begin(&mut self, head: &ReadView, outside: bool) -> Option<Commit> {
        if !outside && self.parent.as_ref().is_some_and(|p| same_parent(p, head)) {
            return self.prepared.take();
        }
        None
    }

    fn prior_deletions(&mut self) -> Option<Vec<Vec<u64>>> {
        self.prepared.take().map(|commit| commit.deleted)
    }

    fn has_patches(&self) -> bool {
        !self.patches.is_empty()
    }

    fn clear_patches(&mut self) {
        self.patches.clear();
    }

    pub(super) fn prepared(
        &mut self,
        head: Arc<ReadView>,
        commit: Commit,
    ) -> Result<(), EngineError> {
        if head.indexed_csn() != head.checkpoint_csn() || head.tail().records().next().is_some() {
            return Err(corrupt("physical catch-up retained indexed tail"));
        }
        if self.parent.as_ref().is_some_and(|old| {
            old.identity() != head.identity() || old.checkpoint_csn() > head.checkpoint_csn()
        }) {
            return Err(corrupt("physical parent regressed"));
        }
        self.parent = Some(head);
        self.prepared = Some(commit);
        Ok(())
    }

    fn affected(&self, index: usize) -> impl Iterator<Item = (usize, u64, u64)> + '_ {
        self.touched
            .range((index, 0, 0)..=(index, u64::MAX, u64::MAX))
            .copied()
    }

    fn remember(&mut self, index: usize, before: &Values, latest: &Values) {
        self.touched.extend(
            before
                .keys()
                .chain(latest.keys())
                .map(|&(field, row)| (index, field, row)),
        );
    }

    fn stage(
        &mut self,
        mut plans: BTreeMap<usize, remap::Patches>,
        files: &mut BTreeMap<String, Arc<super::EncodedFile>>,
    ) {
        for plan in plans.values_mut() {
            plan.stage(files);
        }
        self.patches = plans;
    }

    pub(super) fn new(temp: u64) -> Self {
        Self {
            temp,
            ..Self::default()
        }
    }
}

fn local_bytes(file: &LocalFile) -> u64 {
    file.length
        + file.statistics.length()
        + file.sparse.as_ref().map_or(0, |f| f.length())
        + file
            .blooms
            .iter()
            .filter_map(|(_, f)| f.as_ref())
            .map(|f| f.length())
            .sum::<u64>()
}

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn sort_relocations(
        &self,
        state: &mut FreezeState,
    ) -> Result<(), EngineError> {
        let temp = state.physical.temp_bytes(&state.data.files);
        bound("physical local outputs", temp, self.config.temp_bytes)?;
        let chunk = self.config.analytics_sort_chunk_bytes();
        let mut writer = PkChangeWriter::new(
            state.data.sorted.dir(),
            chunk,
            self.config.temp_bytes - temp,
        );
        let mut rows = state.data.sorted.open_async(chunk).await?;
        for (index, file) in state.data.files.iter().enumerate() {
            // The private run carries a stable slot. Only the resolved iterator
            // may supply locations to the persistent directory.
            let slot =
                FileKey::new(file.cluster_min.clone(), index.to_string()).map_err(corrupt)?;
            for ordinal in 0..file.rows {
                if ordinal % 1024 == 0
                    && let Some(job) = self.round.job()
                {
                    job.step().await?;
                }
                let row = rows
                    .next_async()
                    .await?
                    .ok_or_else(|| corrupt("missing final file row"))?;
                if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                    return Err(corrupt("final cluster extent"));
                }
                writer.push(
                    row.primary,
                    Some(ExactLocation {
                        stamp: MutationStamp {
                            csn: row.csn,
                            mutation_ordinal: row.mutation,
                        },
                        file: slot.clone(),
                        ordinal,
                    }),
                )?;
            }
        }
        if rows.next_async().await?.is_some() {
            return Err(corrupt("unassigned final row"));
        }
        if let Some(job) = self.round.job() {
            job.step().await?;
        }
        let run = crate::resources::pressure::blocking(move || writer.finish())
            .await
            .map_err(checkpoint::worker_error)??;
        state.physical.retain_run(run);
        compaction_update(self.table()?.as_ref(), |policy| {
            policy.sorted_pk();
            Ok(())
        })
    }

    pub(super) fn check_exact_origins(
        &self,
        state: &FreezeState,
        previous: &DirectorySnapshot,
        commit: &Commit,
    ) -> Result<PkChangeRun, EngineError> {
        let run = state.physical.sorted()?;
        let exact = previous
            .exact
            .as_ref()
            .ok_or_else(|| corrupt("compaction exact directory absent"))?;
        let mut iter = run.iter()?;
        let mut count = 0;
        loop {
            let batch = iter.by_ref().take(128).collect::<Result<Vec<_>, _>>()?;
            if batch.is_empty() {
                break;
            }
            let mut keys = Vec::with_capacity(batch.len());
            let mut origins = Vec::with_capacity(batch.len());
            for change in batch {
                let location = change
                    .value
                    .ok_or_else(|| corrupt("missing physical destination"))?;
                let index = location.file.file_id().parse::<usize>().map_err(corrupt)?;
                let origin = commit
                    .origins
                    .get(&(index, location.ordinal))
                    .ok_or_else(|| corrupt("missing output origin"))?;
                keys.push(change.key);
                origins.push((origin, location.stamp));
            }
            let values = exact.lookup_batch(&keys, self.config.memory_bytes)?;
            if values.len() != keys.len() {
                return Err(corrupt("compaction PK result association"));
            }
            count += values.len();
            for ((origin, stamp), value) in origins.into_iter().zip(values) {
                let same = value.as_ref().is_some_and(|loc| {
                    loc.file == self.removed[origin.input] && loc.ordinal == origin.ordinal
                });
                if same == origin.deleted || (same && value.is_none_or(|loc| loc.stamp != stamp)) {
                    return Err(corrupt("compaction exact PK mismatch outside D_new"));
                }
            }
        }
        if count != commit.origins.len() {
            return Err(corrupt("physical PK coverage"));
        }
        let slots = state
            .data
            .files
            .iter()
            .zip(&commit.deleted)
            .map(|(file, deleted)| {
                Ok(Slot {
                    file: FileKey::new(file.cluster_min.clone(), file.id.clone())
                        .map_err(corrupt)?,
                    deleted: deleted.clone(),
                })
            })
            .collect::<Result<_, EngineError>>()?;
        Ok(run.relocate(slots))
    }
}

use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::session::VortexSession;

use super::columns::remap;
use crate::checkpoint::analytics::data;
use crate::format::{FilePatches, LegacyPatch, ObjectRef};
use crate::storage::analytics::columns::{self, scan_error};
use crate::storage::{relation, segment_checksum, shredding};
use crate::visibility::ReadView;
use crate::write::table_core::{compaction_lock, compaction_update};

struct Source {
    file: VortexFile,
    session: VortexSession,
}
impl Source {
    fn open(bytes: Vec<u8>) -> Result<Self, EngineError> {
        let session = segment_checksum::vortex_session(TokioRuntime::current());
        let file = session
            .open_options()
            .open_buffer(ByteBuffer::from(bytes))
            .map_err(scan_error)?;
        segment_checksum::require_checksums(&file).map_err(scan_error)?;
        Ok(Self { file, session })
    }

    async fn base(
        &self,
        view: &ReadView,
        rows: u64,
        budget: u64,
    ) -> Result<RecordBatch, EngineError> {
        if self.file.row_count() != rows {
            return Err(corrupt("physical rebase rows"));
        }
        let schema = relation::table_schema(view.schema());
        let empty = RecordBatch::new_empty(schema.clone());
        let stamps = UInt64Array::from(Vec::<u64>::new());
        let physical = data::physical(view.schema(), &empty, stamps.clone(), stamps)?.schema();
        let expected = Arc::new(crate::storage::storage_schema(&physical));
        let inferred = self
            .session
            .arrow()
            .to_arrow_schema(self.file.dtype())
            .map_err(scan_error)?;
        let stored = shredding::file_schema(&expected, &inferred);
        if self
            .session
            .arrow()
            .from_arrow_schema(&stored)
            .map_err(scan_error)?
            != *self.file.dtype()
        {
            return Err(corrupt("physical rebase schema"));
        }
        let batch = columns::project(
            &self.file,
            &self.session,
            (*stored).clone(),
            0..rows,
            None,
            budget,
        )
        .await?;
        let arrays = schema
            .fields()
            .iter()
            .zip(batch.columns())
            .map(|(field, array)| shredding::decode(array.clone(), field).map_err(corrupt))
            .collect::<Result<Vec<_>, _>>()?;
        RecordBatch::try_new(schema, arrays).map_err(corrupt)
    }
}

type Values = BTreeMap<(u64, u64), (ArrayRef, usize)>;

#[derive(Default, Debug, Clone, Copy)]
struct Tail {
    rows: u64,
    objects: u64,
    bytes: u64,
    requests: u64,
}
const LIMIT: Tail = Tail {
    rows: 1024,
    objects: 4,
    bytes: 256 * 1024,
    requests: 8,
};
use crate::write::proposal::PHYSICAL_LANE as OCCUPANCY;
impl Tail {
    fn fits(self, elapsed: std::time::Duration) -> bool {
        self.rows <= LIMIT.rows
            && self.objects <= LIMIT.objects
            && self.bytes <= LIMIT.bytes
            && self.requests <= LIMIT.requests
            && elapsed <= OCCUPANCY
    }

    fn include(&mut self, patches: &FilePatches, rows: u64) {
        for object in patches.objects() {
            self.objects += 1;
            self.requests += 1;
            self.bytes = self.bytes.saturating_add(object.length());
        }
        self.rows += patches.packs().map(|p| p.rows()).sum::<u64>();
        if patches.legacy(LegacyPatch::Dynamic).is_some() || !patches.fields().is_empty() {
            self.rows += rows;
        }
    }
}

impl<S: DataObjects + 'static> Ready<S> {
    async fn step(&self, outside: bool) -> Result<(), EngineError> {
        if let Some(job) = self.round.job() {
            if outside {
                job.step().await?;
            } else {
                job.check()?;
            }
        }
        Ok(())
    }

    async fn persisted(
        &self,
        state: &FreezeState,
        object: &ObjectRef,
        outside: bool,
    ) -> Result<Source, EngineError> {
        self.step(outside).await?;
        let budget = self.config.analytics_materialize_bytes();
        bound("rebase object", object.length(), budget)?;
        state.page_work.as_ref().expect("page budget").charge(1)?;
        state
            .upload_work
            .as_ref()
            .expect("IO budget")
            .charge(object.length())?;
        self.writer.charge_rebase_read(object.length())?;
        let bytes = self
            .writer
            .read_metadata_before(
                super::object_identity(object)?,
                budget as usize,
                state.deadline.expect("job deadline"),
            )
            .await?;
        Source::open(bytes.bytes().as_slice().to_vec())
    }

    async fn values(
        &self,
        state: &FreezeState,
        file: &FileState,
        checkpoint: u64,
        outside: bool,
        remaining: &mut u64,
    ) -> Result<Values, EngineError> {
        use crate::common::schema::LogicalType;
        let def = self.view.schema();
        let patches = file.patches();
        let rows = file.data().row_count();
        let mut dynamic = BTreeMap::<u64, crate::storage::analytics::member_stream::Rows>::new();
        let mut result = Values::new();
        let mut insert = |field, ordinal, a: &ArrayRef, i| -> Result<(), EngineError> {
            let size = crate::storage::analytics::ceiling::contribution(a, i, i + 1) + 112;
            *remaining = remaining
                .checked_sub(size)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "physical rebase values",
                })?;
            result.insert((field, ordinal), (a.clone(), i));
            Ok(())
        };
        if let Some(object) = patches.legacy(LegacyPatch::Fixed) {
            let src = self.persisted(state, object, outside).await?;
            let batch = columns::project(
                &src.file,
                &src.session,
                columns::fixed_schema(def, patches.fields())?,
                0..rows,
                None,
                self.config.analytics_materialize_bytes(),
            )
            .await?;
            for (&field, a) in patches.fields().iter().zip(batch.columns()) {
                for i in 0..rows {
                    insert(field, i, a, i as usize)?;
                }
            }
        }
        if let Some(object) = patches.legacy(LegacyPatch::Dynamic) {
            let src = self.persisted(state, object, outside).await?;
            let batch = columns::project(
                &src.file,
                &src.session,
                columns::sparse_schema(def)?,
                0..src.file.row_count(),
                None,
                self.config.analytics_materialize_bytes(),
            )
            .await?;
            let field = def
                .fields()
                .iter()
                .find(|f| matches!(f.logical_type, LogicalType::Dynamic))
                .ok_or_else(|| corrupt("legacy Dynamic field"))?;
            for (ordinal, a, i) in columns::SparseValues::decode(&batch, rows)?.assignments() {
                insert(field.id, ordinal, a, i)?;
            }
        }
        for group in patches.groups() {
            let src = self.persisted(state, group[0].source().0, outside).await?;
            for pack in group {
                if src.file.row_count() != pack.source().1 {
                    return Err(corrupt("physical patch domain"));
                }
                for (block, _, _) in pack.spans() {
                    self.step(outside).await?;
                    let block = u64::from(block);
                    let fixed = pack.stream().selector == crate::format::Selector::Fixed;
                    let schema = if fixed {
                        columns::block_schema(def, pack.field(), pack.dense())?
                    } else {
                        pack.member_schema()
                    };
                    let range = pack
                        .span(block)
                        .ok_or_else(|| corrupt("physical patch span"))?;
                    let batch = columns::project(
                        &src.file,
                        &src.session,
                        schema,
                        range,
                        None,
                        self.config.analytics_materialize_bytes(),
                    )
                    .await?;
                    if !fixed {
                        pack.decode_members(
                            dynamic.entry(pack.field()).or_default(),
                            &batch,
                            block,
                            rows,
                            checkpoint,
                            patches.residual_validator(),
                        )?;
                        continue;
                    }
                    for (ordinal, a, i) in
                        columns::block_values(&batch, block, rows, pack.dense())?.assignments()
                    {
                        insert(pack.field(), ordinal, a, i)?;
                    }
                }
            }
        }
        // Replacements already carry complete values. Only path edits with
        // no replacement need the parent Base outside the publication lane.
        let mut unresolved = Vec::new();
        for (id, edits) in dynamic {
            if let Some((array, _)) = edits
                .0
                .values()
                .next()
                .and_then(|(root, _)| root.as_ref()?.value.as_ref())
                && edits
                    .0
                    .values()
                    .all(|(root, _)| root.as_ref().is_some_and(|c| c.value.is_some()))
            {
                let ordinals = edits.0.keys().copied().collect::<Vec<_>>();
                let values = edits.apply(array.slice(0, 0), &ordinals)?;
                for (i, ord) in ordinals.into_iter().enumerate() {
                    insert(id, ord, &values, i)?;
                }
            } else {
                unresolved.push((id, edits));
            }
        }
        if !unresolved.is_empty() {
            if !outside {
                return Err(return_to_worker());
            }
            let src = self.persisted(state, file.data().data(), outside).await?;
            for (id, edits) in unresolved {
                let field = def
                    .fields()
                    .iter()
                    .find(|f| f.id == id)
                    .ok_or_else(|| corrupt("rebase Dynamic field"))?;
                let schema = arrow_schema::Schema::new(vec![
                    crate::storage::relation::arrow_field(field).with_name(format!("f_{id}")),
                ]);
                let ordinals = edits.0.keys().copied().collect::<Vec<_>>();
                let positions = vortex::scan::strict_sorted_buffer::StrictSortedBuffer::try_new(
                    vortex::buffer::Buffer::from(ordinals.clone()),
                )
                .map_err(corrupt)?;
                let base = columns::project(
                    &src.file,
                    &src.session,
                    schema,
                    0..rows,
                    Some(&positions),
                    self.config.analytics_materialize_bytes(),
                )
                .await?;
                let values = edits.apply(base.column(0).clone(), &ordinals)?;
                for (i, &ord) in ordinals.iter().enumerate() {
                    insert(id, ord, &values, i)?;
                }
            }
        }
        Ok(result)
    }

    async fn absorb(
        &self,
        state: &mut FreezeState,
        index: usize,
        batch: RecordBatch,
    ) -> Result<(), EngineError> {
        let file = &state.data.files[index];
        let temp = state.physical.temp_bytes(&state.data.files);
        bound(
            "coexisting physical outputs",
            temp + self.config.max_object_bytes as u64,
            self.config.temp_bytes,
        )?;
        let mut sorted = state
            .data
            .sorted
            .open_async(self.config.analytics_sort_chunk_bytes())
            .await?;
        let offset = state.data.files[..index]
            .iter()
            .map(|f| f.rows)
            .sum::<u64>();
        let mut rows = Vec::new();
        for n in 0..offset + file.rows {
            if n % 1024 == 0 {
                self.step(true).await?;
            }
            let row = sorted
                .next_async()
                .await?
                .ok_or_else(|| corrupt("absorption row coverage"))?;
            if n >= offset {
                rows.push(row)
            }
        }
        let physical = data::physical(
            self.view.schema(),
            &batch,
            UInt64Array::from_iter_values(rows.iter().map(|r| r.csn)),
            UInt64Array::from_iter_values(rows.iter().map(|r| r.mutation)),
        )?;
        let mut files = Vec::new();
        let writer = self.writer.for_round(self.round.clone());
        data::encode_block(
            &self.view,
            &writer,
            &mut files,
            &rows,
            batch,
            physical,
            (file.closing, None),
        )
        .await?;
        if files.len() != 1 || files[0].rows != file.rows {
            return Err(EngineError::ResourceExhausted {
                resource: "physical absorption split",
            });
        }
        bound(
            "coexisting physical outputs",
            temp + local_bytes(&files[0]),
            self.config.temp_bytes,
        )?;
        let old = std::mem::replace(&mut state.data.files[index], files.remove(0));
        let bytes = state
            .objects
            .iter()
            .filter(|(key, _)| key.contains(&old.id))
            .map(|(_, object)| object.length())
            .sum();
        compaction_update(self.table()?.as_ref(), |policy| {
            policy.absorbed(old.rows, bytes);
            Ok(())
        })?;
        self.upload_files(
            state,
            &writer,
            state.deadline.expect("physical deadline"),
            crate::common::config::COMPACTION_UPLOADS,
            true,
        )
        .await?;
        drop(old);
        Ok(())
    }
}

use crate::checkpoint::compaction::commit::Rejection;
use crate::checkpoint::compaction::fanout::Bounds;
use crate::format::FileState;

impl Physical {
    pub(super) fn bind(
        &self,
        index: usize,
        file: FileState,
        objects: &BTreeMap<String, Arc<ObjectRef>>,
    ) -> Result<FileState, EngineError> {
        if let Some(p) = self.patches.get(&index) {
            let patches = p.bind(objects, file.data().row_count())?;
            return Ok(file.with_patches(patches));
        }
        Ok(file)
    }

    pub(super) fn removed_blooms(&self, index: usize) -> Option<&std::collections::BTreeSet<u64>> {
        self.patches
            .get(&index)
            .map(remap::Patches::removed)
            .filter(|keys| !keys.is_empty())
    }

    pub(super) fn apply(&self, index: usize, entry: &mut crate::format::zonemap::Entry) {
        if let Some(p) = self.patches.get(&index) {
            p.apply(entry)
        }
    }

    fn next_round(&mut self) -> Result<(), EngineError> {
        if self.rounds >= 3 {
            return Err(EngineError::ResourceExhausted {
                resource: "physical catchup budget",
            });
        }
        self.rounds += 1;
        Ok(())
    }
}

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn prepare_physical(
        &self,
        state: &mut FreezeState,
        head: Arc<ReadView>,
        outside: bool,
    ) -> Result<Commit, EngineError> {
        self.step(outside).await?;
        let mapping = self.mapping.as_ref().expect("physical mapping");
        let deadline = state.deadline.expect("job deadline");
        let previous = head
            .directories()
            .ok_or_else(|| corrupt("physical parent"))?
            .clone();
        previous.validate(self.view.schema())?;
        let parent = state.physical.parent(&self.view);
        let started = Instant::now();
        if let Some(commit) = state.physical.begin(&head, outside) {
            return Ok(commit);
        }
        let mut tail = Tail::default();
        let mut updated = Vec::new();
        let mut changed = false;
        for (index, key) in self.removed.iter().enumerate() {
            let old = input(&parent, key)?;
            let new = input(&head, key)?;
            let (Some(old), Some(new)) = (old, new) else {
                return Err(self.reject(Rejection::ChangedBase)?);
            };
            if old.data() != new.data() || new.data() != mapping.inputs[index].data() {
                return Err(self.reject(Rejection::ChangedBase)?);
            }
            tail.rows += new
                .deleted()
                .cardinality()
                .checked_sub(old.deleted().cardinality())
                .ok_or_else(|| corrupt("deletion regression"))?;
            if old.deleted() != new.deleted() {
                changed |= state.physical.has_patches();
                for selection in [old.deleted(), new.deleted()] {
                    if let crate::format::SelectionMode::Flat(object) = selection.mode() {
                        tail.bytes += object.length();
                        tail.objects += 1;
                        tail.requests += 1;
                    }
                }
            }
            if old.patches() != new.patches() {
                changed = true;
                for patches in [old.patches(), new.patches()] {
                    tail.include(patches, new.data().row_count());
                }
            }
            updated.push(new);
        }
        if !outside
            && (!tail.fits(started.elapsed()) || (changed && !same_parent(&parent, &self.view)))
        {
            return Err(return_to_worker());
        }
        // A freeze retry must reacquire the map allowance before rebuilding.
        let lease = state
            .commit_lease
            .as_mut()
            .expect("commit lease")
            .prepare()?;
        let table = self.table.upgrade().ok_or(EngineError::Closed)?;
        let policy = compaction_lock(&table)?;
        let (candidate, catalog) = policy.commit_inputs()?;
        if outside && catalog.generation.0 > previous.generation {
            return Err(EngineError::ResourceExhausted {
                resource: "physical parent advanced",
            });
        }
        if outside {
            state.physical.next_round()?;
        }
        let prior = state.physical.prior_deletions();
        let outputs = state
            .data
            .files
            .iter()
            .map(|file| {
                (
                    Bounds {
                        min: file.cluster_min.clone(),
                        max: file.cluster_max.clone(),
                    },
                    file.rows,
                )
            })
            .collect();
        let mut rejection = crate::checkpoint::compaction::commit::Rejection::LostProgress;
        let commit = crate::checkpoint::compaction::commit::prepare(
            mapping.clone(),
            &candidate,
            &mut rejection,
            self.view
                .directories()
                .expect("captured directories")
                .clone(),
            previous.clone(),
            &catalog,
            outputs,
            self.deletions.as_ref(),
            &self.table()?.service.config.compaction,
            deadline,
            lease,
            state.page_work.clone().expect("compaction page allowance"),
        )
        .await;
        if matches!(commit, Err(EngineError::CompactionNoBenefit)) {
            return Err(crate::write::table_core::compaction_update(
                self.table()?.as_ref(),
                |state| state.rejected_head(rejection),
            )?);
        }

        let commit = commit?;
        if let Some(prior) = prior {
            for (old, new) in prior.iter().zip(&commit.deleted) {
                if old
                    .iter()
                    .any(|ordinal| new.binary_search(ordinal).is_err())
                {
                    return Err(corrupt("physical deletion regression"));
                }
            }
        }
        if changed || (outside && !same_parent(&parent, &self.view)) {
            self.remap(state, &updated, &commit, head.checkpoint_csn(), outside)
                .await?;
            if !outside {
                for file in state.columns.values() {
                    tail.objects += 1;
                    tail.requests += 1;
                    tail.bytes = tail.bytes.saturating_add(file.length());
                }
                if !tail.fits(started.elapsed()) {
                    return Err(return_to_worker());
                }
            }
            compaction_update(&table, |policy| {
                policy.rebased(tail.rows, tail.bytes);
                Ok(())
            })?;
        }
        if !outside && started.elapsed() >= OCCUPANCY {
            return Err(return_to_worker());
        }
        Ok(commit)
    }

    fn reject(&self, reason: Rejection) -> Result<EngineError, EngineError> {
        compaction_update(self.table()?.as_ref(), |policy| {
            policy.rejected_head(reason)
        })
    }
}
fn input(view: &ReadView, key: &FileKey) -> Result<Option<FileState>, EngineError> {
    view.directories()
        .and_then(|d| d.files.as_ref())
        .ok_or_else(|| corrupt("physical directory"))?
        .file(key)
        .map_err(corrupt)
}
fn same_parent(a: &ReadView, b: &ReadView) -> bool {
    a.identity() == b.identity()
        && a.base_manifest() == b.base_manifest()
        && a.checkpoint_csn() == b.checkpoint_csn()
        && a.directories().map(|d| d.generation) == b.directories().map(|d| d.generation)
}
fn return_to_worker() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "physical catch-up required",
    }
}
impl<S: DataObjects + 'static> Ready<S> {
    async fn remap(
        &self,
        state: &mut FreezeState,
        updated: &[FileState],
        commit: &Commit,
        checkpoint: u64,
        outside: bool,
    ) -> Result<(), EngineError> {
        let budget = self.config.analytics_materialize_bytes();
        let _scratch = self.decode_lease(budget)?;
        let mut remaining = budget / 2;
        let mut destinations = BTreeMap::<usize, remap::EditsByField>::new();
        let mapping = self.mapping.as_ref().expect("physical mapping");
        let def = self.view.schema();
        let mut plans = BTreeMap::new();
        state.columns.clear();
        state.physical.clear_patches();
        for (index, (old, new)) in mapping.inputs.iter().zip(updated).enumerate() {
            let rows = new.data().row_count();
            if old.patches() == new.patches() && state.physical.affected(index).next().is_none() {
                continue;
            }
            let mut latest = self
                .values(state, new, checkpoint, outside, &mut remaining)
                .await?;
            if old.patches() != new.patches() {
                let before = self
                    .values(
                        state,
                        old,
                        self.view.checkpoint_csn(),
                        outside,
                        &mut remaining,
                    )
                    .await?;
                state.physical.remember(index, &before, &latest);
            }
            let mut fallback = None;
            for (i, field, ordinal) in state.physical.affected(index) {
                let records = &commit.positions[i];
                let Ok(pos) = records.binary_search_by_key(&ordinal, |r| r.old_ordinal) else {
                    continue;
                };
                let dest = records[pos].position;
                let value = if let Some(value) = latest.remove(&(field, ordinal)) {
                    value
                } else {
                    if fallback.is_none() {
                        if !outside {
                            return Err(return_to_worker());
                        }
                        let source = self.persisted(state, new.data().data(), outside).await?;
                        fallback = Some(source.base(&self.view, rows, remaining).await?);
                    }
                    let Some(column) = def.fields().iter().position(|f| f.id == field) else {
                        return Err(self.reject(Rejection::ChangedPatch)?);
                    };
                    (
                        fallback
                            .as_ref()
                            .expect("loaded parent Base")
                            .column(column)
                            .clone(),
                        ordinal as usize,
                    )
                };
                destinations
                    .entry(dest.output)
                    .or_default()
                    .entry(field)
                    .or_default()
                    .insert(dest.ordinal as usize, value);
            }
        }
        for (index, mut edits) in destinations {
            self.step(outside).await?;
            let file = &mut state.data.files[index];
            let encoded = file
                .data
                .clone()
                .ok_or_else(|| corrupt("missing staged Base"))?;
            bound("staged read", encoded.length(), budget)?;
            let bytes = crate::resources::pressure::blocking(move || encoded.verified())
                .await
                .map_err(checkpoint::worker_error)??;
            let base = Source::open(bytes)?
                .base(&self.view, file.rows, budget)
                .await?;
            remap::changed(def, &base, &mut edits);
            if edits.is_empty() {
                continue;
            }
            let writer = if outside {
                self.writer.for_round(self.round.clone())
            } else {
                self.writer.clone()
            };
            #[cfg(test)]
            let remaining = self.round.job().map_or(remaining, |job| {
                remaining.min(
                    job.patch_workspace
                        .load(std::sync::atomic::Ordering::Relaxed),
                )
            });
            let plan = remap::prepare(
                &self.view, &writer, file, &base, &edits, remaining, checkpoint,
            )
            .await;
            match plan {
                Ok(Some(patches)) => {
                    plans.insert(index, patches);
                }
                Ok(None)
                | Err(EngineError::ResourceExhausted {
                    resource: "column patch workspace",
                }) => {
                    if !outside {
                        return Err(return_to_worker());
                    }
                    let batch = remap::replace(def, &base, &edits)?;
                    self.absorb(state, index, batch).await?;
                }
                Err(e) => return Err(e),
            }
        }
        state.physical.stage(plans, &mut state.columns);
        let temp = state.physical.temp_bytes(&state.data.files)
            + state.columns.values().map(|f| f.length()).sum::<u64>();
        bound("physical remap temp", temp, self.config.temp_bytes)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn m9_s10_absolute_tail_caps_and_three_rounds() {
        assert!(LIMIT.fits(OCCUPANCY));
        for over in [
            Tail {
                rows: LIMIT.rows + 1,
                ..LIMIT
            },
            Tail {
                bytes: LIMIT.bytes + 1,
                ..LIMIT
            },
            Tail {
                objects: LIMIT.objects + 1,
                ..LIMIT
            },
            Tail {
                requests: LIMIT.requests + 1,
                ..LIMIT
            },
        ] {
            assert!(!over.fits(OCCUPANCY))
        }
        assert!(!LIMIT.fits(OCCUPANCY + std::time::Duration::from_nanos(1)));
        let mut state = Physical::default();
        for _ in 0..3 {
            state.next_round().unwrap();
        }
        assert!(state.next_round().is_err());
    }
    #[tokio::test(start_paused = true)]
    async fn m9_s8_staged_corruption_is_fatal() {
        let bytes = b"staged";
        let digest = crate::object_store::digest(bytes);
        super::super::EncodedFile::verify_digest(bytes, digest).unwrap();
        assert!(matches!(
            super::super::EncodedFile::verify_digest(b"damage", digest),
            Err(EngineError::Corruption { .. })
        ));
    }
}
