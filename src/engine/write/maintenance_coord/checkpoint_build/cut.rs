//! Reduce historical winners from pinned records. Only the directory owns spill files.
//! Reopen both sorted streams for every freeze attempt.
use std::sync::Arc;

use tokio::time::Instant;

use crate::checkpoint::analytics::sort::{Reader, Row, Run, Sorter};
use crate::checkpoint::build::Directory;
use crate::checkpoint::{corrupt, io, key_error};
use crate::common::config::CheckpointConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::base::CutHit;
use crate::index::{EncodedKey, KeyCodec};
use crate::resources::Loan;
use crate::visibility::ReadView;
use crate::wal::{MutationKind, RecordBody};
use crate::write::indexing::{self, LookupBudget};
use crate::write::table_core::Table;

pub(super) struct Cut {
    pub columns: super::columns::Changes,
    pub deletes: Run,
    hits: Run,
    pub spill_bytes: u64,
}

pub(super) struct Prepared {
    pub sorted: Run,
    pub assignments: crate::checkpoint::analytics::sort::Assignments,
    pub cut: Option<Cut>,
}

// The primary pass borrows keys from the pinned records. Keep only row
// references while they fit one sort chunk. Oversized cuts use the same
// external ordering by logical key, revision and mutation ordinal.
enum Winners<'a> {
    Borrowed(std::vec::IntoIter<(&'a [u8], u64, usize)>),
    External {
        run: Run,
        reader: Box<Reader>,
        next: Option<Row>,
    },
}

impl<'a> Winners<'a> {
    fn open(
        view: &'a ReadView,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<Self, EngineError> {
        let chunk = cfg.analytics_sort_chunk_bytes();
        let count = view
            .tail()
            .records()
            .map(|raw| match &raw.record.body {
                RecordBody::Data { mutations, .. } => mutations.len(),
                _ => 0,
            })
            .sum::<usize>();
        if count > chunk as usize / size_of::<(&[u8], u64, usize)>() {
            let run = primary_run(view, dir, cfg)?;
            let mut reader = Box::new(run.open(chunk)?);
            let next = reader.next()?;
            return Ok(Self::External { run, reader, next });
        }
        let mut refs = Vec::with_capacity(count);
        for raw in view.tail().records() {
            if let RecordBody::Data { mutations, .. } = &raw.record.body {
                for (ordinal, m) in mutations.iter().enumerate() {
                    refs.push((m.primary_key.as_slice(), raw.record.revision, ordinal));
                }
            }
        }
        refs.sort_unstable();
        Ok(Self::Borrowed(refs.into_iter()))
    }

    fn next(&mut self) -> Result<Option<Row>, EngineError> {
        match self {
            Self::Borrowed(rows) => {
                let Some((key, mut revision, mut ordinal)) = rows.next() else {
                    return Ok(None);
                };
                while rows.as_slice().first().is_some_and(|row| row.0 == key) {
                    (_, revision, ordinal) = rows.next().ok_or_else(|| corrupt("cut order"))?;
                }
                Ok(Some(Row {
                    cluster: Vec::new(),
                    primary: key.to_vec(),
                    revision,
                    mutation: ordinal as u64,
                    payload_row: 0,
                }))
            }
            Self::External { reader, next, .. } => {
                while let Some(row) = next.take() {
                    *next = reader.next()?;
                    if next.as_ref().is_none_or(|n| n.primary != row.primary) {
                        return Ok(Some(row));
                    }
                }
                Ok(None)
            }
        }
    }

    fn remove(self, dir: &mut Directory) -> Result<(), EngineError> {
        if let Self::External { run, reader, .. } = self {
            drop(reader);
            run.remove(dir)?;
        }
        Ok(())
    }
}

fn primary_run(
    view: &ReadView,
    dir: &mut Directory,
    cfg: &CheckpointConfig,
) -> Result<Run, EngineError> {
    std::fs::create_dir_all(&dir.path).map_err(io)?;
    let mut primary = Sorter::default();
    for raw in view.tail().records() {
        let RecordBody::Data { mutations, .. } = &raw.record.body else {
            continue;
        };
        for (ordinal, mutation) in mutations.iter().enumerate() {
            primary.push(
                Row {
                    cluster: Vec::new(),
                    primary: mutation.primary_key.clone(),
                    revision: raw.record.revision,
                    mutation: ordinal as u64,
                    payload_row: mutation.payload_row.unwrap_or(u64::MAX),
                },
                dir,
                cfg,
            )?;
        }
    }
    primary.finish(dir, cfg)
}

struct Lookup<'a> {
    table: &'a Table,
    snapshot: Arc<DirectorySnapshot>,
    workspace: Arc<Loan>,
    deadline: Instant,
    keys: Vec<EncodedKey>,
    budget: LookupBudget,
}
impl Lookup<'_> {
    fn flush(
        &mut self,
        hits: &mut Sorter,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<(), EngineError> {
        if self.keys.is_empty() {
            return Ok(());
        }
        let files = self
            .snapshot
            .files
            .as_ref()
            .ok_or_else(|| corrupt("cut file directory"))?;
        let mut keys = std::mem::take(&mut self.keys);
        keys.sort_unstable();
        let _timer = crate::common::metrics::ElapsedMicros::start(
            &self.table.checkpoint_timings.overlay_rebase_us,
        );
        let results =
            tokio::runtime::Handle::current().block_on(indexing::resolve_base_for_handoff(
                self.table,
                self.snapshot.clone(),
                &keys,
                self.workspace.clone(),
                self.deadline.into_std(),
            ))?;
        for (_, value) in results {
            let Some(hit) = value else { continue };
            // A position in the captured immutable directory identifies the
            // file without copying variable cluster bounds into every row.
            let pos = files
                .directory
                .position(hit.file_key.file_id())
                .ok_or_else(|| corrupt("cut file position"))?;
            hits.push(
                CutHit {
                    position: *pos,
                    ordinal: hit.ordinal,
                }
                .into(),
                dir,
                cfg,
            )?;
        }
        Ok(())
    }
}

/// Runs on the directory's blocking owner. The borrowed records remain
/// immutable until all winners and predecessor locations have been emitted.
pub(super) fn build(
    table: &Table,
    view: &Arc<ReadView>,
    dir: &mut Directory,
    cfg: &CheckpointConfig,
    deadline: Instant,
    columns: super::columns::Changes,
) -> Result<Prepared, EngineError> {
    let format = view.history_format().ok_or_else(|| corrupt("cut format"))?;
    let snapshot = view
        .directories()
        .ok_or_else(|| corrupt("cut directories"))?;
    let codec = KeyCodec::new(view.schema().limits());
    std::fs::create_dir_all(&dir.path).map_err(io)?;
    let mut rows = Winners::open(view, dir, cfg)?;
    let mut data = Sorter::default();
    let mut deletes = Sorter::default();
    // A captured cut is a subset of Q. A different installed directory
    // invalidates both positive positions and negative evidence.
    let indexed = table
        .publication
        .lock()
        .map_err(|_| crate::write::failed())?
        .index
        .view
        .clone();
    let coverage = indexed.roots().predecessors(snapshot).filter(|_| {
        indexed.queryable() >= view.queryable()
            && !view.tail().records.iter().any(|r| r.record.is_assignment())
    });
    let mut hits = Sorter::default();
    let mut lookup = if coverage.is_none()
        && snapshot
            .files
            .as_ref()
            .is_some_and(|f| !f.directory.is_empty())
    {
        let workspace = tokio::runtime::Handle::current().block_on(async {
            tokio::time::timeout_at(
                deadline,
                table
                    .service
                    .handoff_workspace
                    .borrow(table.service.config.write.index_workspace_bytes),
            )
            .await
            .map_err(|_| EngineError::MaintenanceDeadline {
                phase: "cut workspace",
            })?
        })?;
        Some(Lookup {
            table,
            snapshot: snapshot.clone(),
            workspace: Arc::new(workspace),
            deadline,
            keys: Vec::new(),
            budget: indexing::lookup_budget(table)?,
        })
    } else {
        None
    };
    let mut pending = super::consolidate::Pending::new(table, view, cfg, deadline);
    let updates = view.roots().updates();
    let mut bound = None;
    while let Some(mut winner) = rows.next()? {
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "cut winners",
            });
        }
        let raw = view
            .tail()
            .record(winner.revision)
            .ok_or_else(|| corrupt("cut revision"))?;
        let RecordBody::Data {
            mutations, payload, ..
        } = &raw.record.body
        else {
            return Err(corrupt("cut record"));
        };
        let mutation = mutations
            .get(winner.mutation as usize)
            .ok_or_else(|| corrupt("cut mutation"))?;
        if mutation.primary_key != winner.primary
            || (matches!(rows, Winners::External { .. })
                && mutation.payload_row.unwrap_or(u64::MAX) != winner.payload_row)
        {
            return Err(corrupt("cut identity"));
        }
        winner.payload_row = mutation.payload_row.unwrap_or(u64::MAX);
        let logical = EncodedKey::from_record(&winner.primary)?;
        if mutation.kind == MutationKind::Assign
            && updates
                .base_location(logical.as_bytes())
                .is_some_and(|loc| columns.contains_key(&loc.file))
        {
            continue;
        }
        let key = codec
            .physical_primary(view.schema(), format.layout(), &logical)
            .map_err(key_error)?;
        winner.primary = key.as_bytes().to_vec();
        if mutation.kind == MutationKind::Assign
            && let Some(location) = updates.base_location(logical.as_bytes())
        {
            let position = *snapshot
                .files
                .as_ref()
                .and_then(|files| files.directory.position(location.file.file_id()))
                .ok_or_else(|| corrupt("assignment cut file"))?;
            hits.push(
                CutHit {
                    position,
                    ordinal: location.ordinal,
                }
                .into(),
                dir,
                cfg,
            )?;
        } else if let Some(evidence) = coverage {
            if let Some(hit) = evidence.hit(&key) {
                hits.push(hit.into(), dir, cfg)?;
            }
        } else if let Some(request) = &mut lookup {
            if !request.budget.try_add(key.as_bytes().len()) {
                request.flush(&mut hits, dir, cfg)?;
                request.budget = indexing::lookup_budget(table)?;
                if !request.budget.try_add(key.as_bytes().len()) {
                    return Err(corrupt("oversized cut key"));
                }
            }
            request.keys.push(key);
        }
        if mutation.kind == MutationKind::Assign {
            pending.push(logical, winner, &mut data, dir, cfg)?;
        } else if mutation.kind == MutationKind::Delete {
            deletes.push(winner, dir, cfg)?;
        } else {
            let batch = payload.as_ref().ok_or_else(|| corrupt("cut payload"))?;
            if !matches!(bound,Some((rev,_,_)) if rev==winner.revision) {
                let keys = codec.bind(view.schema(), batch).map_err(key_error)?;
                let slots = keys.cluster_slots(format.layout()).map_err(key_error)?;
                bound = Some((winner.revision, keys, slots));
            }
            let (_, keys, slots) = bound.as_ref().ok_or_else(|| corrupt("cut keys"))?;
            let row = winner.payload_row as usize;
            if keys.logical_primary_at(row).map_err(key_error)?.as_bytes() != mutation.primary_key {
                return Err(corrupt("cut primary"));
            }
            winner.cluster = keys
                .cluster_at(slots, row)
                .map_err(key_error)?
                .as_bytes()
                .to_vec();
            data.push(winner, dir, cfg)?;
        }
    }
    rows.remove(dir)?;
    let assignments = pending.finish(&mut data, dir, cfg)?;
    if let Some(mut request) = lookup {
        request.flush(&mut hits, dir, cfg)?;
    }
    let hits = hits.finish(dir, cfg)?;
    let deletes = deletes.finish(dir, cfg)?;
    let sorted = data.finish(dir, cfg)?;
    Ok(Prepared {
        sorted,
        assignments,
        cut: Some(Cut {
            columns,
            hits,
            deletes,
            spill_bytes: dir.bytes,
        }),
    })
}

pub(super) struct Hits {
    reader: Reader,
    next: Option<CutHit>,
}
impl Cut {
    pub(super) async fn open(&self, chunk: u64) -> Result<Hits, EngineError> {
        let mut reader = self.hits.open_async(chunk).await?;
        let next = reader.next_async().await?.map(Row::into_hit).transpose()?;
        Ok(Hits { reader, next })
    }
}
impl Hits {
    pub(super) async fn next(
        &mut self,
        snapshot: &DirectorySnapshot,
        config: &CheckpointConfig,
    ) -> Result<Option<(FileKey, crate::index::snapshot::FileOverlay)>, EngineError> {
        let Some(row) = &self.next else {
            return Ok(None);
        };
        let pos = row.position;
        let files = snapshot
            .files
            .as_ref()
            .ok_or_else(|| corrupt("missing cut files"))?;
        let entry = files
            .directory
            .shards
            .get(pos.shard)
            .filter(|s| pos.row < s.shard.len())
            .ok_or_else(|| corrupt("cut file index"))?
            .shard
            .entry(&files.layout, pos.row, usize::MAX)
            .map_err(corrupt)?;
        let key = FileKey::from_file(&entry.file);
        let root = files
            .roots
            .get(key.file_id())
            .ok_or_else(|| corrupt("cut root"))?;
        let mut overlay = crate::index::snapshot::FileOverlay::empty(root);
        let mut hits = 0;
        while let Some(row) = &self.next {
            if row.position != pos {
                break;
            }
            if row.ordinal >= entry.file.row_count() {
                return Err(corrupt("cut file ordinal"));
            }
            overlay.insert(row.ordinal)?;
            hits += 1;
            check_masks(config, overlay.page_numbers().len(), hits)?;
            self.next = self
                .reader
                .next_async()
                .await?
                .map(Row::into_hit)
                .transpose()?;
        }
        Ok(Some((key, overlay)))
    }
}

fn check_masks(config: &CheckpointConfig, pages: usize, hits: u64) -> Result<(), EngineError> {
    crate::checkpoint::bound(
        "cut file masks",
        crate::index::snapshot::FileOverlay::mask_bound(pages, hits),
        config.analytics_materialize_bytes(),
    )
}

#[test]
fn cut_masks_fit_one_hit_on_each_of_100_pages() {
    use crate::format::{SelectionMode, SelectionRoot};
    let config = CheckpointConfig {
        memory_bytes: 8 << 20,
        ..CheckpointConfig::default()
    };
    let rows = crate::storage::analytics::SELECTION_PAGE_ROWS as u64;
    let root = SelectionRoot::new(
        "t".into(),
        "h".into(),
        "f".into(),
        100 * rows,
        0,
        SelectionMode::None,
    )
    .unwrap();
    let mut overlay = crate::index::snapshot::FileOverlay::empty(&root);
    for page in 0..100 {
        overlay.insert(page * rows).unwrap();
        check_masks(&config, overlay.page_numbers().len(), page + 1).unwrap();
    }
    assert_eq!(overlay.page_numbers().len(), 100);
    check_masks(&config, 256, 256 * rows).unwrap();
    assert!(matches!(
        check_masks(&config, 512, 512 * rows),
        Err(EngineError::CheckpointCapacity {
            resource: "cut file masks",
            ..
        })
    ));
}
