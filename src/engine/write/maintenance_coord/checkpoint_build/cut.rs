//! External reduction of a historical cut. Only the directory owns spill files.
//! Reopen both sorted streams for every freeze attempt.
use std::sync::Arc;

use tokio::time::Instant;

use crate::checkpoint::analytics::sort::{CutHit, Reader, Row, Run, Sorter};
use crate::checkpoint::build::Directory;
use crate::checkpoint::{corrupt, io, key_error};
use crate::common::config::CheckpointConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::index::{EncodedKey, KeyCodec};
use crate::resources::Loan;
use crate::visibility::ReadView;
use crate::wal::{MutationKind, RecordBody};
use crate::write::table_core::Table;

pub(super) struct Cut {
    pub deletes: Run,
    hits: Run,
    pub spill_bytes: u64,
}

pub(super) struct Prepared {
    pub sorted: Run,
    pub cut: Option<Cut>,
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
    hits: Sorter,
}
impl Lookup<'_> {
    fn flush(&mut self, dir: &mut Directory, cfg: &CheckpointConfig) -> Result<(), EngineError> {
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
        let results = tokio::runtime::Handle::current().block_on(
            crate::write::indexing::resolve_base_for_handoff(
                self.table,
                self.snapshot.clone(),
                &keys,
                self.workspace.clone(),
                self.deadline.into_std(),
            ),
        )?;
        for (_, value) in results {
            let Some(hit) = value else { continue };
            // A position in the captured immutable directory identifies the
            // file without copying variable cluster bounds into every row.
            let pos = files
                .directory
                .position(hit.file_key.file_id())
                .ok_or_else(|| corrupt("cut file position"))?;
            self.hits.push(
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
    view: &ReadView,
    dir: &mut Directory,
    cfg: &CheckpointConfig,
    deadline: Instant,
) -> Result<Prepared, EngineError> {
    let format = view.history_format().ok_or_else(|| corrupt("cut format"))?;
    let snapshot = view
        .directories()
        .ok_or_else(|| corrupt("cut directories"))?;
    let codec = KeyCodec::new(view.schema().limits());
    let primary = primary_run(view, dir, cfg)?;
    let mut rows = primary.open(cfg.analytics_sort_chunk_bytes())?;
    let mut data = Sorter::default();
    let mut deletes = Sorter::default();
    let mut lookup = if snapshot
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
            hits: Sorter::default(),
        })
    } else {
        None
    };
    let mut bound = None;
    let mut next = rows.next()?;
    while let Some(mut winner) = next {
        next = rows.next()?;
        if next.as_ref().is_some_and(|n| n.primary == winner.primary) {
            continue;
        }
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
            || mutation.payload_row.unwrap_or(u64::MAX) != winner.payload_row
        {
            return Err(corrupt("cut identity"));
        }
        let key = codec
            .physical_primary(
                view.schema(),
                format.layout(),
                &EncodedKey::from_record(&winner.primary)?,
            )
            .map_err(key_error)?;
        winner.primary = key.as_bytes().to_vec();
        if let Some(request) = &mut lookup {
            request.keys.push(key);
            if request.keys.len() == crate::write::indexing::lookup_width(table)? {
                request.flush(dir, cfg)?;
            }
        }
        if mutation.kind == MutationKind::Delete {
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
    drop(rows);
    primary.remove(dir)?;
    let hits = if let Some(mut request) = lookup {
        request.flush(dir, cfg)?;
        request.hits
    } else {
        Sorter::default()
    };
    let hits = hits.finish(dir, cfg)?;
    let deletes = deletes.finish(dir, cfg)?;
    let sorted = data.finish(dir, cfg)?;
    Ok(Prepared {
        sorted,
        cut: Some(Cut {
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
        let next = reader
            .next_async()
            .await?
            .map(CutHit::try_from)
            .transpose()?;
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
                .map(CutHit::try_from)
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
