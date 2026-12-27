//! Per-table read metrics in pull mode.
//!
//! Only metrics whose data exists in the current call chain are recorded:
//! finished queries, errors by class, duration and admission wait.

use std::array;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::common::metrics::{Histogram, HistogramSample};
use crate::domain::error::EngineError;
use crate::object_store::ObjectError;

/// Error classes of `kivodb_query_errors_total{error}`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorClass {
    Cancelled,
    ResourceExhausted,
    Unavailable,
    Corruption,
    Other,
}

impl ErrorClass {
    const COUNT: usize = 5;

    pub(crate) fn of(error: &EngineError) -> Self {
        match error {
            EngineError::Cancelled => Self::Cancelled,
            EngineError::ResourceExhausted { .. }
            | EngineError::ReservationRejected(_)
            | EngineError::Object(ObjectError::ResourceExhausted) => Self::ResourceExhausted,
            EngineError::Object(ObjectError::Transient(_)) => Self::Unavailable,
            EngineError::Corruption { .. } | EngineError::Object(ObjectError::Corruption(_)) => {
                Self::Corruption
            }
            _ => Self::Other,
        }
    }
}

pub(super) enum ScanInput {
    Base,
    Patch,
    DynamicPatch,
}

/// Work for a single successful virtual path evaluation. Reuse includes joined fills.
#[derive(Default)]
pub(in crate::query) struct TailDynamicWork {
    pub raw_extract_rows: u64,
    pub sealed_fill_rows: u64,
    pub sealed_direct_rows: u64,
    pub overlay_rows: u64,
    pub sealed_hit_rows: u64,
    pub sealed_requested_rows: u64,
}

impl TailDynamicWork {
    pub(in crate::query) fn extracted(&self) -> u64 {
        self.raw_extract_rows + self.sealed_fill_rows + self.sealed_direct_rows + self.overlay_rows
    }
}

/// Recorders of one table. A query records once, when its registration ends.
#[derive(Debug, Default)]
pub(crate) struct QueryMetrics {
    pub(in crate::query) owner: ReadOwner,
    queries: AtomicU64,
    cpu_turn_ns: AtomicU64,
    cpu_slot_wait_ns: AtomicU64,
    scan_polls: AtomicU64,
    scan_service_ns: AtomicU64,
    scan_partition_max_ns: AtomicU64,
    scan_poll_max_ns: AtomicU64,
    scan_selected_files: AtomicU64,
    scan_executed_files: AtomicU64,
    scan_tasks: AtomicU64,
    scan_tail_tasks: AtomicU64,
    scan_footer_inits: AtomicU64,
    scan_files: AtomicU64,
    scan_bytes: AtomicU64,
    scan_base_opens: AtomicU64,
    scan_patch_opens: AtomicU64,
    scan_segment_requests: AtomicU64,
    query_read_retry_attempts: AtomicU64,
    tail_chunks: AtomicU64,
    tail_stage1_survivor_rows: AtomicU64,
    tail_dynamic_raw_extract_rows: AtomicU64,
    tail_dynamic_sealed_fill_rows: AtomicU64,
    tail_dynamic_sealed_direct_rows: AtomicU64,
    tail_dynamic_overlay_rows: AtomicU64,
    tail_dynamic_sealed_hit_rows: AtomicU64,
    tail_dynamic_sealed_requested_rows: AtomicU64,
    tail_poll_max_us: AtomicU64,
    read_async_spawn_to_poll_us: AtomicU64,
    read_blocking_queue_us: AtomicU64,
    errors: [AtomicU64; ErrorClass::COUNT],
    duration: Histogram,
    admission_wait: Histogram,
}

impl QueryMetrics {
    pub(in crate::query) fn mutation() -> Self {
        Self {
            owner: ReadOwner::Mutation,
            ..Self::default()
        }
    }

    pub(super) fn partition(&self, polls: u64, active: u64, longest: u64) {
        self.scan_polls.fetch_add(polls, Ordering::Relaxed);
        self.scan_service_ns.fetch_add(active, Ordering::Relaxed);
        self.scan_partition_max_ns
            .fetch_max(active, Ordering::Relaxed);
        self.scan_poll_max_ns.fetch_max(longest, Ordering::Relaxed);
    }

    pub(super) fn cpu_turns(&self, ns: u64) {
        self.cpu_turn_ns.fetch_add(ns, Ordering::Relaxed);
    }

    pub(super) fn slot_wait(&self, wait: Duration) {
        self.cpu_slot_wait_ns.fetch_add(
            u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }

    pub(super) fn record_selected(&self, files: usize) {
        self.scan_selected_files
            .fetch_add(files as u64, Ordering::Relaxed);
    }

    pub(super) fn record_base_task(&self, first: bool) {
        self.scan_tasks.fetch_add(1, Ordering::Relaxed);
        if first {
            self.scan_executed_files.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn record_tail_task(&self) {
        self.scan_tail_tasks.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn record_footer_init(&self) {
        self.scan_footer_inits.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn scan_file(&self) {
        self.scan_files.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn scan_bytes(&self, bytes: u64) {
        self.scan_bytes.fetch_add(bytes, Ordering::Relaxed);
    }

    pub(super) fn scan_open(&self, input: ScanInput) {
        let counter = match input {
            ScanInput::Base => &self.scan_base_opens,
            ScanInput::Patch | ScanInput::DynamicPatch => &self.scan_patch_opens,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn read_retry(&self) {
        self.query_read_retry_attempts
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn scan_segment_request(&self) {
        self.scan_segment_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn tail_chunk(&self) {
        self.tail_chunks.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn tail_stage1_survivors(&self, rows: u64) {
        self.tail_stage1_survivor_rows
            .fetch_add(rows, Ordering::Relaxed);
    }

    pub(super) fn tail_dynamic_extract(&self, work: &TailDynamicWork) {
        if work.raw_extract_rows != 0 {
            self.tail_dynamic_raw_extract_rows
                .fetch_add(work.raw_extract_rows, Ordering::Relaxed);
        }
        if work.sealed_fill_rows != 0 {
            self.tail_dynamic_sealed_fill_rows
                .fetch_add(work.sealed_fill_rows, Ordering::Relaxed);
        }
        if work.sealed_direct_rows != 0 {
            self.tail_dynamic_sealed_direct_rows
                .fetch_add(work.sealed_direct_rows, Ordering::Relaxed);
        }
        if work.overlay_rows != 0 {
            self.tail_dynamic_overlay_rows
                .fetch_add(work.overlay_rows, Ordering::Relaxed);
        }
        if work.sealed_hit_rows != 0 {
            self.tail_dynamic_sealed_hit_rows
                .fetch_add(work.sealed_hit_rows, Ordering::Relaxed);
        }
        if work.sealed_requested_rows != 0 {
            self.tail_dynamic_sealed_requested_rows
                .fetch_add(work.sealed_requested_rows, Ordering::Relaxed);
        }
    }

    pub(crate) fn tail_poll_us(&self, micros: u64) {
        self.tail_poll_max_us.fetch_max(micros, Ordering::Relaxed);
    }

    pub(crate) fn read_async_spawn_to_poll_us(&self, micros: u64) {
        self.read_async_spawn_to_poll_us
            .fetch_add(micros, Ordering::Relaxed);
    }

    pub(crate) fn read_blocking_queue_us(&self, micros: u64) {
        self.read_blocking_queue_us
            .fetch_add(micros, Ordering::Relaxed);
    }

    pub(crate) fn admitted(&self, wait: Duration) {
        self.admission_wait.record(wait);
    }

    pub(crate) fn finished(&self, elapsed: Duration, error: Option<ErrorClass>) {
        self.queries.fetch_add(1, Ordering::Relaxed);
        if let Some(class) = error {
            self.errors[class as usize].fetch_add(1, Ordering::Relaxed);
        }
        self.duration.record(elapsed);
    }

    pub(crate) fn sample(&self) -> ReadSample {
        let errors: [u64; ErrorClass::COUNT] =
            array::from_fn(|class| self.errors[class].load(Ordering::Relaxed));
        let dynamic = TailDynamicWork {
            raw_extract_rows: self.tail_dynamic_raw_extract_rows.load(Ordering::Relaxed),
            sealed_fill_rows: self.tail_dynamic_sealed_fill_rows.load(Ordering::Relaxed),
            sealed_direct_rows: self.tail_dynamic_sealed_direct_rows.load(Ordering::Relaxed),
            overlay_rows: self.tail_dynamic_overlay_rows.load(Ordering::Relaxed),
            sealed_hit_rows: self.tail_dynamic_sealed_hit_rows.load(Ordering::Relaxed),
            sealed_requested_rows: self
                .tail_dynamic_sealed_requested_rows
                .load(Ordering::Relaxed),
        };
        let scan_base_opens = self.scan_base_opens.load(Ordering::Relaxed);
        let scan_patch_opens = self.scan_patch_opens.load(Ordering::Relaxed);
        ReadSample {
            cpu_turn_ns: self.cpu_turn_ns.load(Ordering::Relaxed),
            cpu_slot_wait_ns: self.cpu_slot_wait_ns.load(Ordering::Relaxed),
            scan_polls: self.scan_polls.load(Ordering::Relaxed),
            scan_service_ns: self.scan_service_ns.load(Ordering::Relaxed),
            scan_partition_max_ns: self.scan_partition_max_ns.load(Ordering::Relaxed),
            scan_poll_max_ns: self.scan_poll_max_ns.load(Ordering::Relaxed),
            scan_selected_files: self.scan_selected_files.load(Ordering::Relaxed),
            scan_executed_files: self.scan_executed_files.load(Ordering::Relaxed),
            scan_tasks: self.scan_tasks.load(Ordering::Relaxed),
            scan_tail_tasks: self.scan_tail_tasks.load(Ordering::Relaxed),
            scan_footer_inits: self.scan_footer_inits.load(Ordering::Relaxed),
            scan_files: self.scan_files.load(Ordering::Relaxed),
            scan_bytes: self.scan_bytes.load(Ordering::Relaxed),
            scan_opens: scan_base_opens.wrapping_add(scan_patch_opens),
            scan_base_opens,
            scan_patch_opens,
            query_read_retry_attempts: self.query_read_retry_attempts.load(Ordering::Relaxed),
            scan_segment_requests: self.scan_segment_requests.load(Ordering::Relaxed),
            scan_crc_bytes: crate::storage::segment_checksum::crc_bytes(),
            tail_chunks: self.tail_chunks.load(Ordering::Relaxed),
            tail_stage1_survivor_rows: self.tail_stage1_survivor_rows.load(Ordering::Relaxed),
            tail_dynamic_extract_rows: dynamic.extracted(),
            tail_dynamic_raw_extract_rows: dynamic.raw_extract_rows,
            tail_dynamic_sealed_fill_rows: dynamic.sealed_fill_rows,
            tail_dynamic_sealed_direct_rows: dynamic.sealed_direct_rows,
            tail_dynamic_overlay_rows: dynamic.overlay_rows,
            tail_dynamic_sealed_hit_rows: dynamic.sealed_hit_rows,
            tail_dynamic_sealed_requested_rows: dynamic.sealed_requested_rows,
            tail_poll_max_us: self.tail_poll_max_us.load(Ordering::Relaxed),
            read_async_spawn_to_poll_us: self.read_async_spawn_to_poll_us.load(Ordering::Relaxed),
            read_blocking_queue_us: self.read_blocking_queue_us.load(Ordering::Relaxed),
            queries_total: self.queries.load(Ordering::Relaxed),
            query_errors: QueryErrorCounts {
                cancelled: errors[ErrorClass::Cancelled as usize],
                resource_exhausted: errors[ErrorClass::ResourceExhausted as usize],
                unavailable: errors[ErrorClass::Unavailable as usize],
                corruption: errors[ErrorClass::Corruption as usize],
                other: errors[ErrorClass::Other as usize],
            },
            query_duration: self.duration.sample(),
            admission_wait: self.admission_wait.sample(),
        }
    }
}

/// Cumulative read metrics of one table.
#[derive(Clone, Debug, PartialEq)]
pub struct ReadSample {
    /// Cumulative LAS turn time, measured as elapsed synchronous work.
    pub cpu_turn_ns: u64,
    /// Cumulative time queued for CPU slots through wake or cancellation.
    pub cpu_slot_wait_ns: u64,
    /// Synchronous scan partition polls.
    pub scan_polls: u64,
    /// Sum of scan partition poll time, excluding suspension.
    pub scan_service_ns: u64,
    /// Largest accumulated poll time for one scan partition since startup.
    pub scan_partition_max_ns: u64,
    /// Longest scan partition poll since startup.
    pub scan_poll_max_ns: u64,
    /// Base files selected before LIMIT scheduling.
    pub scan_selected_files: u64,
    /// Base inputs started, once across all ranges.
    pub scan_executed_files: u64,
    /// Base ranges and exact file groups started.
    pub scan_tasks: u64,
    /// Tail task groups started.
    pub scan_tail_tasks: u64,
    /// Successful scan footer initializations, excluding decoded cache seeding.
    pub scan_footer_inits: u64,
    /// Files first opened by scans, once per file per query.
    pub scan_files: u64,
    /// Verified segment and whole-object bytes returned to scans, from cache
    /// or origin. Whole objects count once per file per query; footers do not count.
    pub scan_bytes: u64,
    /// Object open attempts, including repeated Base and patch opens.
    pub scan_opens: u64,
    /// Open attempts on Base data objects.
    pub scan_base_opens: u64,
    /// Open attempts on dense and sparse patch objects.
    pub scan_patch_opens: u64,
    /// Number of segment requests processed by `FileSegments::request`.
    pub scan_segment_requests: u64,
    /// Repeated SQL read fetches, including verification rereads after corruption.
    pub query_read_retry_attempts: u64,
    /// Process-wide segment bytes verified by `VerifyingSource` CRC32C checks.
    pub scan_crc_bytes: u64,
    /// Number of tail row chunks evaluated in `tail::eval_chunk`.
    pub tail_chunks: u64,
    /// Total rows surviving stage-1 filter in `tail::eval_chunk`.
    pub tail_stage1_survivor_rows: u64,
    /// Total rows processed by virtual `Dynamic` extraction in `tail::eval_chunk`.
    pub tail_dynamic_extract_rows: u64,
    pub tail_dynamic_raw_extract_rows: u64,
    pub tail_dynamic_sealed_fill_rows: u64,
    pub tail_dynamic_sealed_direct_rows: u64,
    pub tail_dynamic_overlay_rows: u64,
    pub tail_dynamic_sealed_hit_rows: u64,
    pub tail_dynamic_sealed_requested_rows: u64,
    /// Maximum single-chunk evaluation latency in microseconds in `tail::scan`.
    pub tail_poll_max_us: u64,
    /// Cumulative dispatch delay from `read.spawn` to first poll in microseconds.
    pub read_async_spawn_to_poll_us: u64,
    /// Cumulative queue delay from `spawn_blocking` submission to entry in microseconds.
    pub read_blocking_queue_us: u64,
    /// `kivodb_queries_total`: registered queries that ended, successful or not.
    pub queries_total: u64,
    /// `kivodb_query_errors_total{error}`.
    pub query_errors: QueryErrorCounts,
    /// `kivodb_query_duration_seconds`: registration to release of the result stream.
    pub query_duration: HistogramSample,
    /// `kivodb_query_admission_wait_seconds`.
    pub admission_wait: HistogramSample,
}

/// Failed queries by error class.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct QueryErrorCounts {
    pub cancelled: u64,
    pub resource_exhausted: u64,
    pub unavailable: u64,
    pub corruption: u64,
    pub other: u64,
}

/// Cumulative cache byte counters for one database.
/// Index 0 is memory; index 1 is disk. Footer Rust values are not byte buffers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheSample {
    /// Cache mechanism work and resource gauges.
    pub work: CacheWorkSample,
    /// Segment and whole-object bytes supplied by each tier.
    pub hit_bytes: [u64; 2],
    /// Requested bytes not supplied by each tier, including invalid entries.
    pub miss_bytes: [u64; 2],
}

#[derive(Default)]
pub(in crate::query) struct CacheMetrics {
    hit: [AtomicU64; 2],
    miss: [AtomicU64; 2],
}

impl CacheMetrics {
    pub(in crate::query) fn hit(&self, tier: usize, bytes: u64) {
        self.hit[tier].fetch_add(bytes, Ordering::Relaxed);
    }

    pub(in crate::query) fn miss(&self, tier: usize, bytes: u64) {
        self.miss[tier].fetch_add(bytes, Ordering::Relaxed);
    }

    pub(in crate::query) fn sample(&self) -> CacheSample {
        CacheSample {
            work: CacheWorkSample::default(),
            hit_bytes: array::from_fn(|tier| self.hit[tier].load(Ordering::Relaxed)),
            miss_bytes: array::from_fn(|tier| self.miss[tier].load(Ordering::Relaxed)),
        }
    }
}

/// The owner of physical byte work, independent of SQL query metrics.
#[derive(Clone, Copy, Debug, Default)]
pub(in crate::query) enum ReadOwner {
    #[default]
    Sql,
    Mutation,
    Background,
}

/// Cache observation, cumulative except byte gauges. Phase order is mixed,
/// predicate, output. Owner order is SQL, mutation, background. Delivery order
/// is RAM, shared-flight/keeper, disk, origin. Unavailable gauges are None.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CacheWorkSample {
    #[cfg(test)]
    pub(crate) column_hits: u64,
    #[cfg(test)]
    pub(crate) decoded_payload_bytes: u64,
    #[cfg(test)]
    pub(crate) path_extraction_rows: u64,
    pub predicate_acquisitions: u64,
    pub skipped_blocks: u64,
    pub block_regroups: u64,
    pub packed_scans: u64,
    pub packed_rows: u64,
    pub column_fills: u64,
    /// Elected owners of clean or dense replacement columns.
    pub physical_column_fills: u64,
    /// Elected owners of sparse resolutions, excluding clean dependencies.
    pub resolved_column_fills: u64,
    pub column_joins: u64,
    pub fill_rows: [u64; 3],
    pub fill_us: [u64; 3],
    pub conversion_rows: [u64; 3],
    pub conversion_us: [u64; 3],
    pub wait_us: [u64; 3],
    pub delivery_bytes: [[u64; 4]; 3],
    pub crc_bytes: [u64; 3],
    /// Bytes submitted to whole-object authenticated decoders, including retries.
    /// This is not a claim about the decoder's internal SHA implementation.
    pub object_decode_bytes: [u64; 3],
    /// Whole-object digest bytes at untrusted delivery boundaries, by owner.
    pub hash_bytes: [u64; 3],
    /// Decoded backing in the live cache charge, including pinned evictions.
    pub decoded_charged_bytes: u64,
    pub resident_charged_bytes: u64,
    pub resident_capacity_bytes: u64,
    pub resident_indexed_bytes: Option<u64>,
    pub query_retained_bytes: Option<u64>,
    /// Device counters include framing/alignment and are not logical payload bytes.
    pub device_read_bytes: Option<u64>,
    pub device_write_bytes: Option<u64>,
    pub device_read_ios: Option<u64>,
    pub device_write_ios: Option<u64>,
    /// Foyer Evict, Replace, Remove, Clear events across all value classes.
    pub leave_events: Option<[u64; 4]>,
    /// Bytes, columns, tail, metadata; each row uses the event order above.
    pub leave_events_by_class: Option<[[u64; 4]; 4]>,
}
