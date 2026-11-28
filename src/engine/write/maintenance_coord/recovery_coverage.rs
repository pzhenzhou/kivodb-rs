//! Verify one exact entry per live physical ordinal in the fenced manifest.
use std::collections::HashMap;

use arrow_buffer::{BooleanBuffer, Buffer};
use bytes::Bytes;
use tokio::time::Instant;

use super::checkpoint_state::RemoteBounds;
use super::table_core::Table;
use crate::checkpoint::analytics::format_error;
use crate::checkpoint::corrupt;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::row_selection::{Domain, DomainKind};
use crate::format::zonemap::selection;
use crate::format::{SelectionMode, SelectionPayload, references, selection_span};
use crate::object_store::{MetadataObjects, ReadTarget, control};
use crate::resources::{Claim, Lease};

struct File {
    lower: Vec<u8>,
    rows: u64,
    marked: Vec<u64>,
    _charge: Lease,
}
impl File {
    fn mark(&mut self, ordinal: u64) -> Result<(), EngineError> {
        if ordinal >= self.rows {
            return Err(corrupt("PK ordinal outside file"));
        }
        let word = &mut self.marked[(ordinal / 64) as usize];
        let bit = 1 << (ordinal % 64);
        if *word & bit != 0 {
            return Err(corrupt("PK points to deleted or duplicate ordinal"));
        }
        *word |= bit;
        Ok(())
    }
}

pub(super) async fn verify(
    table: &Table,
    snapshot: &DirectorySnapshot,
    objects: &impl MetadataObjects,
    bounds: RemoteBounds,
    deadline: Instant,
) -> Result<(), EngineError> {
    snapshot.validate_pk_coverage()?;
    let exact = snapshot
        .exact
        .clone()
        .ok_or_else(|| corrupt("missing exact version"))?;
    let files = snapshot
        .files
        .as_ref()
        .ok_or_else(|| corrupt("missing file directory"))?;
    let mut coverage = HashMap::new();
    let mut live = 0u64;
    let reserve = |amount| {
        let write = &table.service.config.write;
        let ledger = &table.service.resources;
        ledger.reserve(
            &mut ledger.lock(),
            vec![
                Claim::history(
                    "recovery decode",
                    &snapshot.identity,
                    amount,
                    write.index_handoff_bytes,
                ),
                Claim::global("recovery decode", amount, write.index_handoff_pool_bytes),
            ],
            "recovery coverage",
        )
    };
    let limits = snapshot.format.limits();
    for shard in &files.directory.shards {
        for row in 0..shard.shard.len() {
            let data = shard
                .shard
                .entry(&files.layout, row, table.definition.limits().max_key_bytes)
                .map_err(format_error)?
                .file;
            let id = data.file_id();
            let root = files
                .roots
                .get(id)
                .ok_or_else(|| corrupt("missing deletion root"))?;
            let rows = data.row_count();
            let words = rows.div_ceil(64);
            let charge =
                reserve(words * 8 + (256 + id.len() + data.cluster_bounds().0.len()) as u64)?;
            let mut file = File {
                lower: data.cluster_bounds().0.to_vec(),
                rows,
                marked: vec![0; usize::try_from(words).map_err(corrupt)?],
                _charge: charge,
            };
            let (table_id, history, root_file, root_rows) = root.domain();
            if table_id != snapshot.identity.table_id
                || history != snapshot.identity.history_epoch
                || root_file != id
                || root_rows != rows
                || data.schema() != table.definition.fingerprint()
            {
                return Err(corrupt("PK coverage file identity"));
            }
            live = live
                .checked_add(rows - root.cardinality())
                .ok_or_else(|| corrupt("PK coverage count overflow"))?;
            match root.mode() {
                SelectionMode::All => file.marked.fill(u64::MAX),
                SelectionMode::None => {}
                SelectionMode::Flat(object) => {
                    let _workspace = reserve(
                        object
                            .length()
                            .saturating_mul(2)
                            .saturating_add(limits.zonemap.decoded),
                    )?;
                    let pin = references::identity(object)?;
                    let read = control::read(
                        objects,
                        ReadTarget::Pinned(pin.clone()),
                        limits.zonemap.encoded as usize,
                        &bounds.control,
                        deadline,
                    )
                    .await?;
                    if read.identity != pin {
                        return Err(corrupt("coverage selection identity"));
                    }
                    let domain = Domain::new(
                        table_id.into(),
                        history.into(),
                        DomainKind::File(id.into()),
                        rows,
                    )
                    .map_err(format_error)?;
                    let pages = selection::decode(
                        Bytes::copy_from_slice(read.bytes.as_slice()),
                        object,
                        &domain,
                        limits.selection_page,
                        limits.zonemap,
                    )
                    .map_err(format_error)?;
                    if pages.values().map(|p| p.cardinality()).sum::<u64>() != root.cardinality() {
                        return Err(corrupt("coverage selection cardinality"));
                    }
                    for (number, page) in pages {
                        let (start, end) = selection_span(rows, number).map_err(format_error)?;
                        match page.payload() {
                            SelectionPayload::All => {
                                for i in start..end {
                                    file.mark(i)?;
                                }
                            }
                            SelectionPayload::Ranges(ranges) => {
                                for &(a, b) in ranges {
                                    for i in a..b {
                                        file.mark(start + u64::from(i))?;
                                    }
                                }
                            }
                            SelectionPayload::Positions(items) => {
                                for &i in items {
                                    file.mark(start + u64::from(i))?;
                                }
                            }
                            SelectionPayload::Bitmap(bits) => {
                                for i in BooleanBuffer::new(
                                    Buffer::from_slice_ref(bits),
                                    0,
                                    (end - start) as usize,
                                )
                                .set_indices()
                                {
                                    file.mark(start + i as u64)?;
                                }
                            }
                        }
                    }
                }
            }
            coverage.insert(id.to_owned(), file);
        }
    }
    let permit = table
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| EngineError::Closed)?;
    let checkpoint = snapshot.checkpoint;
    let cap = table.service.config.write.index_handoff_bytes;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        for entry in exact.scan_prefix(&[], cap) {
            if Instant::now() >= deadline {
                return Err(EngineError::MaintenanceDeadline {
                    phase: "recovery decode",
                });
            }
            let location = entry?.value;
            let file = coverage
                .get_mut(location.file.file_id())
                .ok_or_else(|| corrupt("PK file absent from manifest"))?;
            if file.lower != location.file.cluster_min()
                || location.stamp.revision == 0
                || location.stamp.revision > checkpoint
            {
                return Err(corrupt("PK file or revision mismatch"));
            }
            file.mark(location.ordinal)?;
            live = live
                .checked_sub(1)
                .ok_or_else(|| corrupt("excess PK entries"))?;
        }
        if live != 0 {
            return Err(corrupt("missing exact PK coverage"));
        }
        Ok(())
    })
    .await
    .map_err(crate::checkpoint::worker_error)?
}
