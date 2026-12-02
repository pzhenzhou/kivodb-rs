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

/// Recorders of one table. A query records once, when its registration ends.
#[derive(Debug, Default)]
pub(crate) struct QueryMetrics {
    queries: AtomicU64,
    scan_files: AtomicU64,
    scan_bytes: AtomicU64,
    errors: [AtomicU64; ErrorClass::COUNT],
    duration: Histogram,
    admission_wait: Histogram,
}

impl QueryMetrics {
    pub(crate) fn scan_file(&self) {
        self.scan_files.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn scan_bytes(&self, bytes: u64) {
        self.scan_bytes.fetch_add(bytes, Ordering::Relaxed);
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
        ReadSample {
            scan_files: self.scan_files.load(Ordering::Relaxed),
            scan_bytes: self.scan_bytes.load(Ordering::Relaxed),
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
    /// Files first opened by scans, once per file per query.
    pub scan_files: u64,
    /// Verified segment and whole-object bytes returned to scans, from cache
    /// or origin. Whole objects count once per file per query; footers do not count.
    pub scan_bytes: u64,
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
            hit_bytes: array::from_fn(|tier| self.hit[tier].load(Ordering::Relaxed)),
            miss_bytes: array::from_fn(|tier| self.miss[tier].load(Ordering::Relaxed)),
        }
    }
}
