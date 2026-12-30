//! Bounded mechanism counters. Sampling never changes cache admission or execution.
use std::array;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::query::sample::{CacheWorkSample, ReadOwner};

/// Column work phase. Mixed is the pre-late-materialization fill path.
#[derive(Clone, Copy)]
pub(in crate::query) enum ColumnPhase {
    Predicate = 1,
    Output,
}

#[derive(Clone, Copy)]
pub(in crate::query) enum Delivery {
    Ram = 0,
    Shared,
    Disk,
    Origin,
}

#[derive(Default)]
pub(in crate::query) struct CacheWork {
    #[cfg(test)]
    column_hits: AtomicU64,
    #[cfg(test)]
    decoded_payload_bytes: AtomicU64,
    #[cfg(test)]
    path_extraction_rows: AtomicU64,
    predicate_acquisitions: AtomicU64,
    skipped_blocks: AtomicU64,
    block_regroups: AtomicU64,
    packed_scans: AtomicU64,
    packed_rows: AtomicU64,
    physical_column_fills: AtomicU64,
    resolved_column_fills: AtomicU64,
    column_joins: AtomicU64,
    fill_rows: [AtomicU64; 3],
    fill_us: [AtomicU64; 3],
    conversion_rows: [AtomicU64; 3],
    conversion_us: [AtomicU64; 3],
    wait_us: [AtomicU64; 3],
    delivery_bytes: [[AtomicU64; 4]; 3],
    crc_bytes: [AtomicU64; 3],
    object_decode_bytes: [AtomicU64; 3],
    hash_bytes: [AtomicU64; 3],
}

/// Elapsed service or wait observation; cancellation also ends the measured span.
#[must_use]
pub(in crate::query) struct WorkTimer<'a> {
    counter: &'a AtomicU64,
    started: Instant,
}

impl Drop for WorkTimer<'_> {
    fn drop(&mut self) {
        self.counter.fetch_add(
            self.started.elapsed().as_micros().min(u64::MAX as u128) as u64,
            Ordering::Relaxed,
        );
    }
}

impl super::ReadCache {
    pub(in crate::query) fn observations(&self) -> &CacheWork {
        &self.work
    }
}

#[cfg(test)]
impl CacheWork {
    pub(in crate::query) fn column_hit(&self) {
        self.column_hits.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn extraction(&self, rows: usize) {
        self.path_extraction_rows
            .fetch_add(rows as u64, Ordering::Relaxed);
    }

    // Logical buffer lengths on export, including child buffers and validity.
    // A borrowed buffer counts on each export. Backing charges are separate.
    pub(in crate::query) fn decoded(&self, array: &arrow_array::ArrayRef) {
        fn payload(data: &arrow_data::ArrayData) -> usize {
            data.buffers().iter().map(|b| b.len()).sum::<usize>()
                + data.nulls().map_or(0, |n| n.len().div_ceil(8))
                + data.child_data().iter().map(payload).sum::<usize>()
        }
        self.decoded_payload_bytes
            .fetch_add(payload(&array.to_data()) as u64, Ordering::Relaxed);
    }
}

impl CacheWork {
    pub(in crate::query) fn record_phase(
        &self,
        phase: ColumnPhase,
        keys: usize,
        physical: usize,
        resolved: usize,
        joins: usize,
    ) {
        if matches!(phase, ColumnPhase::Predicate) {
            self.predicate_acquisitions
                .fetch_add(keys as u64, Ordering::Relaxed);
        }
        if physical != 0 {
            self.physical_column_fills
                .fetch_add(physical as u64, Ordering::Relaxed);
        }
        if resolved != 0 {
            self.resolved_column_fills
                .fetch_add(resolved as u64, Ordering::Relaxed);
        }
        if joins != 0 {
            self.column_joins.fetch_add(joins as u64, Ordering::Relaxed);
        }
    }

    pub(in crate::query) fn record_packed(&self, rows: usize) {
        self.packed_scans.fetch_add(1, Ordering::Relaxed);
        self.packed_rows.fetch_add(rows as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn record_skipped_block(&self) {
        self.skipped_blocks.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn record_regroup(&self) {
        self.block_regroups.fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn fill(&self, phase: ColumnPhase) -> WorkTimer<'_> {
        WorkTimer {
            counter: &self.fill_us[phase as usize],
            started: Instant::now(),
        }
    }

    pub(in crate::query) fn filled(&self, phase: ColumnPhase, rows: usize) {
        self.fill_rows[phase as usize].fetch_add(rows as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn conversion(&self, phase: ColumnPhase, rows: usize) -> WorkTimer<'_> {
        self.conversion_rows[phase as usize].fetch_add(rows as u64, Ordering::Relaxed);
        WorkTimer {
            counter: &self.conversion_us[phase as usize],
            started: Instant::now(),
        }
    }

    pub(in crate::query) fn wait(&self, phase: ColumnPhase) -> WorkTimer<'_> {
        WorkTimer {
            counter: &self.wait_us[phase as usize],
            started: Instant::now(),
        }
    }

    pub(in crate::query) fn delivery(&self, owner: ReadOwner, source: Delivery, bytes: usize) {
        self.delivery_bytes[owner as usize][source as usize]
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn crc(&self, owner: ReadOwner, bytes: usize) {
        self.crc_bytes[owner as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn hash(&self, owner: ReadOwner, bytes: usize) {
        self.hash_bytes[owner as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn object_decode(&self, owner: ReadOwner, bytes: usize) {
        self.object_decode_bytes[owner as usize].fetch_add(bytes as u64, Ordering::Relaxed);
    }

    pub(in crate::query) fn sample(&self) -> CacheWorkSample {
        let load = |values: &[AtomicU64; 3]| array::from_fn(|i| values[i].load(Ordering::Relaxed));
        let physical_column_fills = self.physical_column_fills.load(Ordering::Relaxed);
        let resolved_column_fills = self.resolved_column_fills.load(Ordering::Relaxed);
        CacheWorkSample {
            #[cfg(test)]
            column_hits: self.column_hits.load(Ordering::Relaxed),
            #[cfg(test)]
            decoded_payload_bytes: self.decoded_payload_bytes.load(Ordering::Relaxed),
            #[cfg(test)]
            path_extraction_rows: self.path_extraction_rows.load(Ordering::Relaxed),
            predicate_acquisitions: self.predicate_acquisitions.load(Ordering::Relaxed),
            skipped_blocks: self.skipped_blocks.load(Ordering::Relaxed),
            block_regroups: self.block_regroups.load(Ordering::Relaxed),
            packed_scans: self.packed_scans.load(Ordering::Relaxed),
            packed_rows: self.packed_rows.load(Ordering::Relaxed),
            column_fills: physical_column_fills.wrapping_add(resolved_column_fills),
            physical_column_fills,
            resolved_column_fills,
            column_joins: self.column_joins.load(Ordering::Relaxed),
            fill_rows: load(&self.fill_rows),
            fill_us: load(&self.fill_us),
            conversion_rows: load(&self.conversion_rows),
            conversion_us: load(&self.conversion_us),
            wait_us: load(&self.wait_us),
            delivery_bytes: array::from_fn(|owner| {
                array::from_fn(|source| self.delivery_bytes[owner][source].load(Ordering::Relaxed))
            }),
            crc_bytes: load(&self.crc_bytes),
            object_decode_bytes: load(&self.object_decode_bytes),
            hash_bytes: load(&self.hash_bytes),
            ..CacheWorkSample::default()
        }
    }
}
