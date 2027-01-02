//! Scheduling state for one owner. A completed round keeps its error until success.
use std::time::{Duration, Instant};

use crate::common::config::CheckpointConfig;
use crate::domain::error::{EngineError, RetryClass};

/// Scheduling decision supplied by the publication owner. The retry lane
/// never consults or changes the CURRENT authority barrier.
#[derive(Clone, Copy)]
pub(super) enum ResolutionDisposition {
    RetryUnknown,
    Interrupted,
    Stopped,
    Local,
}

#[derive(Clone, Debug, Default)]
pub struct RetrySample {
    pub rounds: u64,
    pub attempts: usize,
    pub failure: Option<EngineError>,
    pub class: Option<RetryClass>,
    pub next_retry_in: Option<Duration>,
    pub failed_since: Option<Instant>,
}
enum RetryState {
    Active { next: Instant },
    Stopped,
    Interrupted,
}
pub(super) struct Retry {
    sample: RetrySample,
    state: RetryState,
    failures: u64,
}
impl Default for Retry {
    fn default() -> Self {
        Self {
            sample: RetrySample::default(),
            state: RetryState::Active {
                next: Instant::now(),
            },
            failures: 0,
        }
    }
}
impl Retry {
    pub fn ready(&self, now: Instant) -> bool {
        matches!(self.state, RetryState::Active {next} if now >= next)
    }

    pub fn expedite(&mut self, now: Instant) {
        if matches!(self.state, RetryState::Active { .. }) {
            self.resume_now(now);
        }
    }

    pub fn resume_interrupted(&mut self) {
        if matches!(self.state, RetryState::Interrupted) {
            self.resume_now(Instant::now());
        }
    }

    pub fn resume_now(&mut self, now: Instant) {
        self.state = RetryState::Active { next: now };
    }

    pub fn retry_after(&mut self, delay: Duration, now: Instant) {
        self.resume_now(now + delay);
    }

    pub fn defer_capacity(&mut self, error: EngineError, delay: Duration, now: Instant) {
        self.sample.failure = Some(error);

        self.sample.failed_since.get_or_insert(now);
        self.retry_after(delay, now);
    }

    pub fn active_failure(&self) -> Option<EngineError> {
        self.sample.failure.clone()
    }

    pub fn non_capacity_failure(&self) -> Option<EngineError> {
        self.sample
            .failure
            .clone()
            .filter(|e| e.retry_class() != RetryClass::Capacity)
    }

    pub fn is_any_exhausted(first: &Self, second: &Self) -> bool {
        (!matches!(first.state, RetryState::Active { .. })
            || !matches!(second.state, RetryState::Active { .. }))
            && (first.sample.failure.is_some() || second.sample.failure.is_some())
    }

    pub fn can_resume_gc(&self) -> Result<(), EngineError> {
        if let Some(error) = &self.sample.failure
            && !matches!(error, EngineError::Unsupported { .. })
            && !matches!(
                error.retry_class(),
                RetryClass::Capacity | RetryClass::Transient | RetryClass::PublicationUnknown
            )
        {
            return Err(error.clone());
        }
        Ok(())
    }

    pub fn should_wait_for_interval(
        &self,
        last: Option<Instant>,
        interval: Duration,
        now: Instant,
    ) -> bool {
        !self.ready(now)
            || (self.sample.failure.is_none()
                && last.is_some_and(|at| now.saturating_duration_since(at) < interval))
    }

    pub(super) fn fail_resolution(
        &mut self,
        disposition: ResolutionDisposition,
        error: EngineError,
        attempts: usize,
        cfg: &CheckpointConfig,
        now: Instant,
    ) {
        match disposition {
            ResolutionDisposition::RetryUnknown => {
                self.record_failure(error, attempts, Some(cfg), now)
            }
            ResolutionDisposition::Stopped => self.record_failure(error, attempts, None, now),
            ResolutionDisposition::Interrupted => self.interrupt(),
            ResolutionDisposition::Local => self.fail(error, attempts, cfg, now),
        }
    }

    fn interrupt(&mut self) {
        if !matches!(self.state, RetryState::Stopped) {
            self.state = RetryState::Interrupted;
        }
    }

    pub fn fail(
        &mut self,
        error: EngineError,
        attempts: usize,
        cfg: &CheckpointConfig,
        now: Instant,
    ) {
        let class = error.retry_class();
        // Lifecycle sealing stops future work. It is not a new maintenance
        // failure, and must not turn a successful install into a failed Close.
        if class == RetryClass::Lifecycle {
            self.interrupt();
            return;
        }
        let backoff = matches!(
            class,
            RetryClass::Transient | RetryClass::PublicationUnknown
        )
        .then_some(cfg);
        self.record_failure(error, attempts, backoff, now);
    }

    fn record_failure(
        &mut self,
        error: EngineError,
        attempts: usize,
        backoff: Option<&CheckpointConfig>,
        now: Instant,
    ) {
        self.sample.rounds = self.sample.rounds.saturating_add(1);
        self.sample.attempts = attempts;
        self.sample.failed_since.get_or_insert(now);
        self.sample.failure = Some(error);
        self.failures = self.failures.saturating_add(1);
        let Some(cfg) = backoff else {
            self.state = RetryState::Stopped;
            return;
        };
        let entropy = u64::from_le_bytes(
            *crate::common::identity::fresh_id()
                .as_bytes()
                .first_chunk::<8>()
                .unwrap_or(b"00000000"),
        );
        self.state = RetryState::Active {
            next: now + cfg.retry_delay(self.failures, entropy),
        };
    }

    pub fn success(&mut self) {
        self.sample.failure = None;
        self.sample.failed_since = None;
        self.failures = 0;
        self.resume_now(Instant::now());
    }

    pub fn snapshot(&self) -> RetrySample {
        let mut sample = self.sample.clone();
        sample.class = sample.failure.as_ref().map(EngineError::retry_class);
        if let RetryState::Active { next } = self.state {
            sample.next_retry_in = sample
                .failure
                .as_ref()
                .map(|_| next.saturating_duration_since(Instant::now()));
        }
        sample
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::object_store::ObjectError;
    #[test]
    fn single_rep_capacity_delay_survives_lifecycle_resume() {
        let mut retry = Retry::default();
        let now = Instant::now();
        let delay = Duration::from_secs(5);
        retry.fail(EngineError::Dropped, 1, &CheckpointConfig::default(), now);
        retry.defer_capacity(
            EngineError::ResourceExhausted {
                resource: "test capacity",
            },
            delay,
            now,
        );
        retry.resume_interrupted();
        assert!(!retry.ready(now + delay / 2));
        assert!(retry.ready(now + delay));
        assert_eq!(retry.snapshot().class, Some(RetryClass::Capacity));
        retry.success();
        assert!(retry.snapshot().class.is_none());
    }

    #[test]
    fn aborted_drop_restarts_only_lifecycle_interruptions() {
        let cfg = CheckpointConfig::default();
        let mut retry = Retry::default();
        retry.fail(EngineError::Dropped, 1, &cfg, Instant::now());
        assert!(!retry.ready(Instant::now()));
        retry.resume_interrupted();
        assert!(retry.ready(Instant::now()));
        retry.fail(
            EngineError::Corruption {
                reason: "identity".into(),
            },
            1,
            &cfg,
            Instant::now(),
        );
        retry.fail(EngineError::Dropped, 1, &cfg, Instant::now());
        retry.resume_interrupted();
        assert!(!retry.ready(Instant::now() + Duration::from_secs(60)));
    }
    #[test]
    fn completed_round_retains_failure_and_backoff_is_bounded() {
        let cfg = CheckpointConfig::default();
        let mut retry = Retry::default();
        let mut now = Instant::now();
        for _ in 0..100 {
            retry.fail(
                EngineError::Object(ObjectError::Transient("network".into())),
                3,
                &cfg,
                now,
            );
            assert!(!retry.ready(now));
            let RetryState::Active { next } = retry.state else {
                panic!()
            };
            assert!(next - now >= cfg.retry_interval);
            assert!(next - now <= cfg.retry_backoff_max);
            now = next;
            assert!(retry.ready(now));
            assert!(retry.sample.failure.is_some());
        }
        retry.success();
        assert!(retry.sample.failure.is_none());
        retry.fail(
            EngineError::Corruption {
                reason: "identity".into(),
            },
            1,
            &cfg,
            now,
        );
        assert!(!retry.ready(now + Duration::from_secs(10000)));
        assert_eq!(retry.snapshot().class, Some(RetryClass::Terminal));
    }
    #[test]
    fn configuration_and_unclassified_sources_do_not_enable_retries() {
        let mut cfg = CheckpointConfig::default();
        assert_eq!(cfg.retry_attempts, 3);
        let roundtrip: CheckpointConfig =
            serde_json::from_value(serde_json::to_value(&cfg).unwrap()).unwrap();
        assert_eq!(roundtrip, cfg);
        for value in [1, 128] {
            cfg.retry_attempts = value;
            cfg.validate().unwrap();
        }
        for value in [0, 129] {
            cfg.retry_attempts = value;
            assert!(cfg.validate().is_err());
        }
        cfg.retry_attempts = 3;
        cfg.retry_round_timeout = Duration::ZERO;
        assert!(cfg.validate().is_err());
        cfg.retry_round_timeout = Duration::from_secs(1);
        cfg.retry_backoff_max = cfg.retry_interval / 2;
        assert!(cfg.validate().is_err());
        for e in [
            EngineError::Object(ObjectError::OutcomeUnknown("unknown phase".into())),
            EngineError::Object(ObjectError::NotFound),
            EngineError::ComponentFailed {
                component: "test",
                reason: "unclassified".into(),
            },
            EngineError::WalMaintenance(std::sync::Arc::new(crate::wal::WalError::Failed)),
        ] {
            assert_eq!(e.retry_class(), RetryClass::Terminal);
        }
    }
}
