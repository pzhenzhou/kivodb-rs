//! Retry quota shared by every client of one store (HLD E4).
//!
//! A token bucket bounds the total retries during a wide object-store outage.
//! First attempts never consume tokens. The costs follow the AWS SDK
//! "standard" retry mode: a retry costs 5 tokens, a first-attempt success
//! returns 1 token, and a success after retries returns the cost of the
//! retry that succeeded.
use std::sync::atomic::{AtomicU32, Ordering};

/// Tokens in a full bucket.
pub(crate) const RETRY_QUOTA_TOKENS: u32 = 500;
const RETRY_COST: u32 = 5;
const SUCCESS_REFUND: u32 = 1;

/// One bucket. The bucket is lock-free.
#[derive(Debug)]
pub struct RetryQuota {
    tokens: AtomicU32,
    capacity: u32,
}

impl Default for RetryQuota {
    fn default() -> Self {
        Self::new(RETRY_QUOTA_TOKENS)
    }
}

impl RetryQuota {
    pub(crate) fn new(capacity: u32) -> Self {
        Self {
            tokens: AtomicU32::new(capacity),
            capacity,
        }
    }

    /// Take the tokens of one retry. `false` means no retry: the operation
    /// returns its last error.
    pub(crate) fn try_retry(&self) -> bool {
        self.tokens
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |tokens| {
                tokens.checked_sub(RETRY_COST)
            })
            .is_ok()
    }

    /// Return tokens after a successful operation.
    pub(crate) fn succeeded(&self, retried: bool) {
        let refund = if retried { RETRY_COST } else { SUCCESS_REFUND };
        // The closure always returns `Some`, so the update cannot fail.
        let _ = self
            .tokens
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |tokens| {
                Some(tokens.saturating_add(refund).min(self.capacity))
            });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_stop_when_the_bucket_is_empty_and_successes_refill_it() {
        let quota = RetryQuota::new(2 * RETRY_COST);
        assert!(quota.try_retry());
        assert!(quota.try_retry());
        assert!(!quota.try_retry());
        quota.succeeded(true);
        assert!(quota.try_retry());
        assert!(!quota.try_retry());
        for _ in 0..RETRY_COST {
            quota.succeeded(false);
        }
        assert!(quota.try_retry());
        // Refunds never exceed the capacity.
        for _ in 0..10 {
            quota.succeeded(true);
        }
        assert!(quota.try_retry());
        assert!(quota.try_retry());
        assert!(!quota.try_retry());
    }
}
