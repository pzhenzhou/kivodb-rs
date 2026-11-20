//! Duration histogram with fixed exponential buckets. Recording is lock-free.
//!
//! Upper bounds are 1 µs × 2^k for k in 0..32 (1 µs to about 36 minutes),
//! plus a final +Inf bucket. The host converts a sample to Prometheus
//! cumulative `le` buckets.
use std::array;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

const BOUNDED_BUCKETS: usize = 32;

/// One shared recorder. Each bucket and the sum are independent counters.
#[derive(Debug)]
pub struct Histogram {
    counts: [AtomicU64; BOUNDED_BUCKETS + 1],
    sum_nanos: AtomicU64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            counts: array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
        }
    }
}

impl Histogram {
    pub fn record(&self, value: Duration) {
        let nanos = u64::try_from(value.as_nanos()).unwrap_or(u64::MAX);
        self.counts[bucket(nanos)].fetch_add(1, Ordering::Relaxed);
        self.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    /// Bucket counts are read one by one, so a sample taken during recording
    /// can lag the sum by in-flight observations.
    pub fn sample(&self) -> HistogramSample {
        let counts: Vec<u64> = self
            .counts
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .collect();
        HistogramSample {
            upper_bounds_seconds: (0..BOUNDED_BUCKETS)
                .map(|exponent| 1e-6 * f64::from(1u32 << exponent))
                .collect(),
            count: counts.iter().sum(),
            counts,
            sum_seconds: Duration::from_nanos(self.sum_nanos.load(Ordering::Relaxed)).as_secs_f64(),
        }
    }
}

/// Smallest k with value <= 1 µs × 2^k, or the +Inf bucket.
fn bucket(nanos: u64) -> usize {
    let micros = nanos.div_ceil(1_000);
    if micros <= 1 {
        return 0;
    }
    let exponent = (u64::BITS - (micros - 1).leading_zeros()) as usize;
    exponent.min(BOUNDED_BUCKETS)
}

/// A typed histogram reading.
#[derive(Clone, Debug, PartialEq)]
pub struct HistogramSample {
    /// Bucket upper bounds without the final +Inf bucket.
    pub upper_bounds_seconds: Vec<f64>,
    /// Per-bucket counts, not cumulative. The last entry is the +Inf bucket.
    pub counts: Vec<u64>,
    /// Number of observations: the sum of `counts`.
    pub count: u64,
    pub sum_seconds: f64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn values_land_in_the_smallest_covering_bucket() {
        let histogram = Histogram::default();
        for nanos in [0, 1_000, 1_001, 2_000, 3_000, 4_000, u64::MAX] {
            histogram.record(Duration::from_nanos(nanos));
        }
        let sample = histogram.sample();
        assert_eq!(sample.upper_bounds_seconds.len() + 1, sample.counts.len());
        assert_eq!(sample.counts.iter().sum::<u64>(), sample.count);
        assert_eq!(sample.count, 7);
        // 0 and 1 µs; 1.001 and 2 µs; 3 and 4 µs; u64::MAX ns overflows.
        assert_eq!(sample.counts[0], 2);
        assert_eq!(sample.counts[1], 2);
        assert_eq!(sample.counts[2], 2);
        assert_eq!(sample.counts[BOUNDED_BUCKETS], 1);
    }
}
