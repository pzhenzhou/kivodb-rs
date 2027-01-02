//! Verify one exact entry per live physical ordinal in the fenced manifest.
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;

use arrow_buffer::{BooleanBuffer, Buffer};

use super::checkpoint_state::RemoteBounds;
use super::table_core::Table;
use crate::checkpoint::analytics::format_error;
use crate::checkpoint::{corrupt, io};
use crate::directory::DirectorySnapshot;
use crate::directory::bbtree::{ExactResources, local};
use crate::domain::error::EngineError;
use crate::format::row_selection::{Domain, DomainKind};
use crate::format::zonemap::selection;
use crate::format::{SelectionMode, SelectionPayload, references, selection_span};
use crate::object_store::{MetadataObjects, ReadTarget, control};
use crate::resources::Claim;

const BLOCK: usize = 4096;

/// Keep small histories in memory. For larger histories sort each bounded
/// batch by disk block, so scattered keys share one read and write per block.
/// The scratch bitmap uses one bit per physical row and is never authoritative.
struct Coverage {
    bits: Vec<u8>,
    spill: Option<local::Scratch>,
    pending: Vec<u64>,
    remaining: u64,
}

fn mark(bits: &mut [u8], ordinal: u64) -> Result<(), EngineError> {
    let byte = bits
        .get_mut(usize::try_from(ordinal / 8).map_err(corrupt)?)
        .ok_or_else(|| corrupt("PK ordinal outside coverage"))?;
    let bit = 1 << (ordinal % 8);
    if *byte & bit != 0 {
        return Err(corrupt("PK points to deleted or duplicate ordinal"));
    }
    *byte |= bit;
    Ok(())
}

impl Coverage {
    fn new(
        rows: u64,
        budget: u64,
        directory: &Path,
        resources: &ExactResources,
    ) -> Result<Self, EngineError> {
        let bytes = rows.div_ceil(8);
        if bytes <= budget {
            return Ok(Self {
                bits: vec![0; usize::try_from(bytes).map_err(corrupt)?],
                spill: None,
                pending: Vec::new(),
                remaining: rows,
            });
        }
        let capacity = budget.saturating_sub(BLOCK as u64) / 8;
        if capacity == 0 {
            return Err(EngineError::ResourceExhausted {
                resource: "recovery coverage window",
            });
        }
        let size = bytes.next_multiple_of(BLOCK as u64);
        Ok(Self {
            bits: vec![0; BLOCK],
            spill: Some(resources.coverage_file(directory, size)?),
            pending: Vec::with_capacity(usize::try_from(capacity).map_err(corrupt)?),
            remaining: rows,
        })
    }

    fn insert(&mut self, ordinal: u64) -> Result<(), EngineError> {
        self.remaining = self
            .remaining
            .checked_sub(1)
            .ok_or_else(|| corrupt("excess PK entries"))?;
        if self.spill.is_none() {
            return mark(&mut self.bits, ordinal);
        }
        self.pending.push(ordinal);
        if self.pending.len() == self.pending.capacity() {
            self.flush()?;
        }
        Ok(())
    }

    fn delete_page(
        &mut self,
        offset: u64,
        rows: u64,
        number: u64,
        payload: &SelectionPayload,
    ) -> Result<(), EngineError> {
        let (start, end) = selection_span(rows, number).map_err(format_error)?;
        match payload {
            SelectionPayload::All => {
                for i in start..end {
                    self.insert(offset + i)?;
                }
            }
            SelectionPayload::Ranges(ranges) => {
                for &(a, b) in ranges {
                    for i in a..b {
                        self.insert(offset + start + u64::from(i))?;
                    }
                }
            }
            SelectionPayload::Positions(items) => {
                for &i in items {
                    self.insert(offset + start + u64::from(i))?;
                }
            }
            SelectionPayload::Bitmap(bits) => {
                for i in BooleanBuffer::new(Buffer::from_slice_ref(bits), 0, (end - start) as usize)
                    .set_indices()
                {
                    self.insert(offset + start + i as u64)?;
                }
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), EngineError> {
        let Some(spill) = self.spill.as_mut() else {
            return Ok(());
        };
        let block = BLOCK as u64 * 8;
        self.pending.sort_unstable();
        for group in self.pending.chunk_by(|a, b| a / block == b / block) {
            let offset = group[0] / block * BLOCK as u64;
            let file = &mut spill.file;
            file.seek(SeekFrom::Start(offset)).map_err(io)?;
            file.read_exact(&mut self.bits).map_err(io)?;
            for ordinal in group {
                mark(&mut self.bits, ordinal % block)?;
            }
            file.seek(SeekFrom::Start(offset)).map_err(io)?;
            file.write_all(&self.bits).map_err(io)?;
        }
        self.pending.clear();
        Ok(())
    }

    fn finish(mut self) -> Result<(), EngineError> {
        self.flush()?;
        if self.remaining != 0 {
            return Err(corrupt("missing exact PK coverage"));
        }
        Ok(())
    }
}

pub(super) async fn verify(
    table: &Table,
    snapshot: &DirectorySnapshot,
    objects: &impl MetadataObjects,
    bounds: RemoteBounds,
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

    let write = &table.service.config.write;
    let ledger = &table.service.resources;
    let claims = |amount| {
        [
            Claim::history(
                "recovery decode",
                &snapshot.identity,
                amount,
                write.index_handoff_bytes,
            ),
            Claim::global("recovery decode", amount, write.index_handoff_pool_bytes),
        ]
    };
    let reserve = |amount| {
        ledger.reserve(
            &mut ledger.lock(),
            claims(amount).into(),
            "recovery coverage",
        )
    };
    let limits = snapshot.format.limits();
    let rows = files
        .roots
        .values()
        .try_fold(0u64, |n, root| n.checked_add(root.domain().3))
        .ok_or_else(|| corrupt("PK coverage count overflow"))?;
    let cap = table.service.config.write.index_handoff_bytes;
    let budget = (cap / 8).min(32 << 20).min(rows.div_ceil(8));
    let charge = reserve(budget)?;
    let resources = table.service.exact_resources.clone();
    let directory = local::directory(
        Path::new(&table.service.config.checkpoint.directory),
        &snapshot.identity,
    );
    let mut coverage = blocking(table, move || {
        Ok((Coverage::new(rows, budget, &directory, &resources)?, charge))
    })
    .await?;
    let mut start_row = 0u64;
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
            let (table_id, history, root_file, root_rows) = root.domain();
            if table_id != snapshot.identity.table_id
                || history != snapshot.identity.history_id
                || root_file != id
                || root_rows != rows
                || data.schema() != table.definition.fingerprint()
            {
                return Err(corrupt("PK coverage file identity"));
            }
            let offset = start_row;
            start_row = start_row
                .checked_add(rows)
                .ok_or_else(|| corrupt("PK coverage count overflow"))?;
            match root.mode() {
                SelectionMode::All => {
                    coverage.0.remaining = coverage
                        .0
                        .remaining
                        .checked_sub(rows)
                        .ok_or_else(|| corrupt("deleted coverage"))?
                }
                SelectionMode::None => {}
                SelectionMode::Flat(object) => {
                    // The roots and bitmap share this pool. Bound a file by the
                    // remaining workspace, without charging the full format ceiling
                    // for a small selection. The IPC decoder borrows the read buffer.
                    let (caps, workspace) = {
                        let mut tx = ledger.lock();
                        let available =
                            claims(0).iter().map(|c| tx.available(c)).min().unwrap_or(0);
                        let mut caps = limits.zonemap;
                        caps.decoded = caps.decoded.min(available.saturating_sub(object.length()));
                        let amount = object.length().saturating_add(caps.decoded);
                        (
                            caps,
                            ledger.reserve(&mut tx, claims(amount).into(), "recovery selection")?,
                        )
                    };
                    let pin = references::identity(object)?;
                    let read = control::read(
                        objects,
                        ReadTarget::Pinned(pin.clone()),
                        limits.zonemap.encoded as usize,
                        &bounds.control,
                        bounds.deadline(),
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
                        read.bytes.into_bytes(),
                        object,
                        &domain,
                        limits.selection_page,
                        caps,
                    )
                    .map_err(format_error)?;
                    if pages.values().map(|p| p.cardinality()).sum::<u64>() != root.cardinality() {
                        return Err(corrupt("coverage selection cardinality"));
                    }
                    coverage = blocking(table, move || {
                        let _workspace = workspace;
                        for (number, page) in pages {
                            coverage
                                .0
                                .delete_page(offset, rows, number, page.payload())?;
                        }
                        Ok(coverage)
                    })
                    .await?;
                }
            }
        }
    }
    if start_row != rows {
        return Err(corrupt("PK file directory coverage"));
    }
    let files = files.clone();
    let checkpoint = snapshot.checkpoint;
    blocking(table, move || {
        let (mut coverage, _charge) = coverage;
        for entry in exact.scan_prefix(&[], cap) {
            let location = entry?.value;
            if location.stamp.csn == 0 || location.stamp.csn > checkpoint {
                return Err(corrupt("PK revision mismatch"));
            }
            let ordinal = files
                .directory
                .recovery_ordinal(&location.file, location.ordinal)
                .map_err(format_error)?;
            if files
                .roots
                .get(location.file.file_id())
                .is_none_or(|root| matches!(root.mode(), SelectionMode::All))
            {
                return Err(corrupt("PK points to deleted file"));
            }
            coverage.insert(ordinal)?;
        }
        coverage.finish()
    })
    .await
}

async fn blocking<T: Send + 'static>(
    table: &Table,
    work: impl FnOnce() -> Result<T, EngineError> + Send + 'static,
) -> Result<T, EngineError> {
    let permit = table
        .service
        .exact_work
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| EngineError::Closed)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        work()
    })
    .await
    .map_err(crate::checkpoint::worker_error)?
}

#[cfg(test)]
#[test]
fn bounded_coverage_checks_collisions_across_windows_and_missing_rows() {
    let dir = tempfile::tempdir().unwrap();
    let resources = ExactResources::new(Default::default()).unwrap();
    let rows = 131_072u64;
    let budget = 8192;
    assert!(rows.div_ceil(8) > budget);
    let make = || Coverage::new(rows, budget, dir.path(), &resources).unwrap();
    let mut coverage = make();
    for i in 0..rows {
        coverage.insert(i * 7919 % rows).unwrap();
    }
    coverage.finish().unwrap();
    let mut missing = make();
    missing.insert(2).unwrap();
    assert!(missing.finish().is_err());
    for deleted in [false, true] {
        let mut duplicate = make();
        if deleted {
            duplicate
                .delete_page(0, rows, 0, &SelectionPayload::Positions(vec![3]))
                .unwrap();
            duplicate.flush().unwrap();
        } else {
            duplicate.insert(3).unwrap();
        }
        duplicate.insert(3).unwrap();
        assert!(duplicate.flush().is_err());
    }
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
}
