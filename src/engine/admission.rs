//! Instance-wide batch rate admission. This is not a memory or queue quota.

use std::sync::Arc;

use governor::clock::{Clock, MonotonicClock};
use governor::middleware::NoOpMiddleware;
use governor::state::{InMemoryState, NotKeyed};
use governor::{Quota, RateLimiter};

use super::api::EngineError;
use crate::common::config::{ConfigError, WriteConfig};

type DirectLimiter<C> =
    RateLimiter<NotKeyed, InMemoryState, C, NoOpMiddleware<<C as Clock>::Instant>>;

/// One direct limiter shared by all table handles in an instance.
///
/// Composition constructs this once and distributes clones. A clone shares the
/// existing rate state. Each successful check charges one batch, with no refund.
/// Lifecycle and basic row checks must precede it; operation ID allocation and
/// queue acceptance must follow it.
pub struct PutAdmission<C: Clock = MonotonicClock> {
    limiter: Option<Arc<DirectLimiter<C>>>,
}

impl<C: Clock> Clone for PutAdmission<C> {
    fn clone(&self) -> Self {
        Self {
            limiter: self.limiter.clone(),
        }
    }
}

impl PutAdmission {
    /// Use a monotonic process clock. The rate and burst both equal max_rps.
    pub fn new(config: &WriteConfig) -> Result<Self, ConfigError> {
        Self::with_clock(config, MonotonicClock)
    }
}

impl<C: Clock> PutAdmission<C> {
    /// Use an injected clock with the same rate policy as production.
    pub fn with_clock(config: &WriteConfig, clock: C) -> Result<Self, ConfigError> {
        let limiter = config.batch_rate()?.map(|rate| {
            Arc::new(RateLimiter::direct_with_clock(
                Quota::per_second(rate),
                clock,
            ))
        });
        Ok(Self { limiter })
    }

    /// Check immediately. Never sleep, allocate an operation ID, or reserve work.
    pub fn check(&self) -> Result<(), EngineError> {
        if let Some(limiter) = &self.limiter {
            limiter.check().map_err(|_| EngineError::RateLimited)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use governor::clock::FakeRelativeClock;

    use super::*;

    #[test]
    fn batch_policy_shares_state_and_zero_disables_it() {
        let clock = FakeRelativeClock::default();
        let config = WriteConfig {
            max_rps: 2,
            ..WriteConfig::default()
        };
        let first_table = PutAdmission::with_clock(&config, clock.clone()).unwrap();
        let second_table = first_table.clone();
        first_table.check().unwrap();
        second_table.check().unwrap();
        assert!(matches!(first_table.check(), Err(EngineError::RateLimited)));
        clock.advance(Duration::from_millis(500));
        second_table.check().unwrap();
        assert!(matches!(first_table.check(), Err(EngineError::RateLimited)));

        let disabled = PutAdmission::with_clock(&WriteConfig::default(), clock).unwrap();
        for _ in 0..3 {
            disabled.check().unwrap();
        }
        assert!(
            PutAdmission::new(&WriteConfig {
                max_rps: 1_000_000_001,
                ..config
            })
            .is_err()
        );
    }
}
