//! Immutable committed records and interval ownership, independent of writers.
use std::sync::{Arc, OnceLock};

use arrow_array::{
    Array, Int32Array, Int64Array, RecordBatch, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use imbl::Vector;

use crate::common::identity::{CommitSeq, TableHistory};
use crate::domain::error::EngineError;
use crate::domain::record::{CommitBody, CommitRecord};

/// Typed scalar bound value used for lazy Tail page pruning without depending on DataFusion.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BoundValue {
    Int32(i32),
    Int64(i64),
    UInt64(u64),
    TimestampMicros(i64),
}

/// Conservative per-column bounds covering all rows of one immutable `RawRecord` payload.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ColumnBounds {
    pub min: Option<BoundValue>,
    pub max: Option<BoundValue>,
}

/// Cached per-column scalar bounds for one `RawRecord` payload.
#[derive(Clone, Debug)]
pub(crate) struct TailBounds {
    pub columns: Vec<Option<ColumnBounds>>,
}

impl TailBounds {
    /// Merge conservative per-column bounds across multiple immutable payloads.
    pub(crate) fn merge<'a>(mut iter: impl Iterator<Item = &'a Self>) -> Option<Self> {
        let first = iter.next()?;
        let mut merged = first.columns.clone();
        for next in iter {
            if next.columns.len() != merged.len() {
                return None;
            }
            for (acc, incoming) in merged.iter_mut().zip(&next.columns) {
                *acc = match (*acc, *incoming) {
                    (Some(left), Some(right)) => Some(ColumnBounds {
                        min: merge_bound_opt(left.min, right.min, true),
                        max: merge_bound_opt(left.max, right.max, false),
                    }),
                    _ => None,
                };
            }
        }
        Some(Self { columns: merged })
    }
}

fn merge_bound_opt(
    left: Option<BoundValue>,
    right: Option<BoundValue>,
    take_min: bool,
) -> Option<BoundValue> {
    match (left, right) {
        (Some(a), Some(b)) => Some(merge_bound(a, b, take_min)?),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn merge_bound(left: BoundValue, right: BoundValue, take_min: bool) -> Option<BoundValue> {
    match (left, right) {
        (BoundValue::Int32(a), BoundValue::Int32(b)) => Some(BoundValue::Int32(if take_min {
            a.min(b)
        } else {
            a.max(b)
        })),
        (BoundValue::Int64(a), BoundValue::Int64(b)) => Some(BoundValue::Int64(if take_min {
            a.min(b)
        } else {
            a.max(b)
        })),
        (BoundValue::UInt64(a), BoundValue::UInt64(b)) => Some(BoundValue::UInt64(if take_min {
            a.min(b)
        } else {
            a.max(b)
        })),
        (BoundValue::TimestampMicros(a), BoundValue::TimestampMicros(b)) => {
            Some(BoundValue::TimestampMicros(if take_min {
                a.min(b)
            } else {
                a.max(b)
            }))
        }
        _ => None,
    }
}

/// A complete raw logical record; row order is the mutation-vector order.
#[derive(Debug)]
pub struct RawRecord {
    pub record: CommitRecord,
    pub(crate) q_workspace: u64,
    pub(crate) q_lease: Option<Arc<crate::resources::Lease>>,
    /// Fresh memory domain, including when this record is reconstructed from WAL.
    pub run: crate::common::identity::RunId,
    pub(crate) logical_bytes: u64,
    pub(crate) cumulative_bytes: u64,
    pub(crate) cumulative_mutations: u64,
    pub(crate) cumulative_remap: crate::domain::record::RemapDemand,
    pub(crate) cumulative_results: u64,
    pub(crate) retention: Arc<crate::storage::Retention>,
    pub(crate) committed_at: std::time::Instant,
    pub(crate) tail_bounds: OnceLock<TailBounds>,
}
/// A fixed, fully committed interval (after, through] in one history.
/// This is an ingestion consumer interface, not a query ReadView at Q.
#[derive(Clone)]
pub struct RunPin {
    /// Count full enumerations of this interval and its subintervals.
    #[cfg(test)]
    pub(crate) enumerations: Arc<std::sync::atomic::AtomicUsize>,
    pub(crate) reader: Option<Arc<ReaderLease>>,
    pub(crate) identity: TableHistory,
    pub(crate) after: u64,
    pub(crate) through: u64,
    /// Dense records for commits `after + 1 ..= through`; index = `CSN - after - 1`.
    pub(crate) records: Vector<Arc<RawRecord>>,
}
impl RunPin {
    /// Join adjacent intervals from the same history without copying records.
    pub(crate) fn extend(&self, next: &Self) -> Result<Self, EngineError> {
        if self.identity != next.identity || self.through != next.after {
            return Err(EngineError::Corruption {
                reason: "non-adjacent run pins".into(),
            });
        }
        let mut records = self.records.clone();
        records.append(next.records.clone());
        Ok(Self {
            #[cfg(test)]
            enumerations: self.enumerations.clone(),
            reader: self.reader.clone(),
            identity: self.identity.clone(),
            after: self.after,
            through: next.through,
            records,
        })
    }

    pub(crate) fn record(&self, csn: CommitSeq) -> Option<&Arc<RawRecord>> {
        if csn <= self.after || csn > self.through {
            return None;
        }
        self.records.get((csn - self.after - 1) as usize)
    }

    pub(crate) fn subinterval(&self, after: u64, through: u64) -> Result<Self, EngineError> {
        if after < self.after || through > self.through || after > through {
            return Err(EngineError::InvalidInput {
                reason: "invalid subinterval".into(),
            });
        }
        Ok(Self {
            #[cfg(test)]
            enumerations: self.enumerations.clone(),
            reader: self.reader.clone(),
            identity: self.identity.clone(),
            after,
            through,
            records: slice_records(&self.records, self.after, after, through),
        })
    }

    #[cfg(test)]
    pub(crate) fn from_records(
        identity: TableHistory,
        after: u64,
        records: impl IntoIterator<Item = Arc<RawRecord>>,
    ) -> Self {
        let records: Vector<_> = records.into_iter().collect();
        let through = after + records.len() as u64;
        Self {
            enumerations: Default::default(),
            reader: None,
            identity,
            after,
            through,
            records,
        }
    }

    /// History whose complete ingestion prefix owns this pin.
    pub fn identity(&self) -> &TableHistory {
        &self.identity
    }

    /// Exclusive lower and inclusive upper CSN bounds.
    pub fn interval(&self) -> (u64, u64) {
        (self.after, self.through)
    }

    /// Enumerate complete raw records without holding a publication lock.
    pub fn records(&self) -> impl Iterator<Item = &Arc<RawRecord>> {
        #[cfg(test)]
        self.enumerations
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.records.iter()
    }
}
impl RawRecord {
    pub(crate) fn logical_bytes(&self) -> u64 {
        self.logical_bytes
    }

    /// Lazily compute and cache conservative scalar column bounds for this payload.
    pub(crate) fn tail_bounds(&self) -> Option<&TailBounds> {
        let CommitBody::Data {
            payload: Some(payload),
            ..
        } = &self.record.body
        else {
            return None;
        };
        Some(
            self.tail_bounds
                .get_or_init(|| compute_tail_bounds(payload)),
        )
    }
}

fn compute_tail_bounds(batch: &RecordBatch) -> TailBounds {
    let columns = batch
        .columns()
        .iter()
        .map(|column| compute_column_bounds(column.as_ref()))
        .collect();
    TailBounds { columns }
}

impl ColumnBounds {
    pub(crate) fn include(&mut self, array: &dyn Array, index: usize) {
        if let Some(other) = compute_column_bounds(array.slice(index, 1).as_ref()) {
            self.min = merge_bound_opt(self.min, other.min, true);
            self.max = merge_bound_opt(self.max, other.max, false);
        }
    }
}

fn compute_column_bounds(array: &dyn Array) -> Option<ColumnBounds> {
    match array.data_type() {
        DataType::Int32 => {
            let values = array.as_any().downcast_ref::<Int32Array>()?;
            let (min, max) = min_max_ord(values.iter().flatten());
            Some(ColumnBounds {
                min: min.map(BoundValue::Int32),
                max: max.map(BoundValue::Int32),
            })
        }
        DataType::Int64 => {
            let values = array.as_any().downcast_ref::<Int64Array>()?;
            let (min, max) = min_max_ord(values.iter().flatten());
            Some(ColumnBounds {
                min: min.map(BoundValue::Int64),
                max: max.map(BoundValue::Int64),
            })
        }
        DataType::UInt64 => {
            let values = array.as_any().downcast_ref::<UInt64Array>()?;
            let (min, max) = min_max_ord(values.iter().flatten());
            Some(ColumnBounds {
                min: min.map(BoundValue::UInt64),
                max: max.map(BoundValue::UInt64),
            })
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(zone)) if zone.as_ref() == "UTC" => {
            let values = array.as_any().downcast_ref::<TimestampMicrosecondArray>()?;
            let (min, max) = min_max_ord(values.iter().flatten());
            Some(ColumnBounds {
                min: min.map(BoundValue::TimestampMicros),
                max: max.map(BoundValue::TimestampMicros),
            })
        }
        _ => None,
    }
}

fn min_max_ord<T: Ord + Copy>(mut iter: impl Iterator<Item = T>) -> (Option<T>, Option<T>) {
    let Some(first) = iter.next() else {
        return (None, None);
    };
    let mut min = first;
    let mut max = first;
    for value in iter {
        if value < min {
            min = value;
        }
        if value > max {
            max = value;
        }
    }
    (Some(min), Some(max))
}

/// Slice commits `(after, through]` from a dense vector starting at `base + 1` in `O(log n)`.
pub(crate) fn slice_records(
    records: &Vector<Arc<RawRecord>>,
    base: u64,
    after: u64,
    through: u64,
) -> Vector<Arc<RawRecord>> {
    let len = (through - after) as usize;
    if len == 0 {
        return Vector::new();
    }
    let offset = (after - base) as usize;
    let mut selected = records.clone();
    selected.slice(offset..(offset + len))
}

pub(crate) struct ReaderLease(Arc<std::sync::atomic::AtomicUsize>);
impl ReaderLease {
    pub fn new(count: Arc<std::sync::atomic::AtomicUsize>) -> Self {
        count.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Self(count)
    }
}
impl Drop for ReaderLease {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}
