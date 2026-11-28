//! Ordered operation identities. Publication/history nonces use fresh_id unchanged.
//!
//! Wire spelling: `op1_<16 hex milliseconds>_<8 hex sequence>_<32 hex nonce>_<16 hex instance>`.
//! All digits are lowercase and fixed width. The generator serializes the
//! logical (millisecond, sequence) pair; rollback never reduces that pair.
//! Exhaustion fails without advancing state or waiting for the wall clock.
//! One process never reuses its instance counter, even if entropy repeats.
//! Across restarts uniqueness assumes independent OS CSPRNG output (128 bits).
//! For N instances its random collision probability is at most N*(N-1)/2^129.
//! This is probabilistic uniqueness, not persistent coordination. A detected
//! pending-ID collision fails admission with Conflict; retained duplicate IDs
//! remain corruption under RunStore's existing check. Never regenerate a WAL
//! record's identity or retry an accepted operation with a replacement identity.
//! Resolution continues to accept exact legacy opaque strings. Neither this
//! spelling nor lexical order determines revision or prepare completion order.
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::common::identity::OperationId;
use crate::domain::error::EngineError;

/// Consumer boundary injected by composition. Failure precedes WAL/revision work.
pub(crate) trait OperationIds: Send + Sync {
    fn generate(&self) -> Result<OperationId, EngineError>;
}
static INSTANCE: AtomicU64 = AtomicU64::new(0);
struct State {
    last: Option<(u64, u32)>,
}
pub(crate) struct TimeOrderedIds {
    nonce: [u8; 16],
    instance: u64,
    state: Mutex<State>,
    clock: Box<dyn Fn() -> Result<u64, EngineError> + Send + Sync>,
}
impl TimeOrderedIds {
    pub(crate) fn new() -> Result<Self, EngineError> {
        let mut nonce = [0; 16];
        getrandom::fill(&mut nonce).map_err(|e| EngineError::ComponentFailed {
            component: "operation ID entropy",
            reason: e.to_string(),
        })?;
        Self::with_clock(
            nonce,
            Box::new(|| {
                let ms = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_err(|e| EngineError::ComponentFailed {
                        component: "operation ID clock",
                        reason: e.to_string(),
                    })?
                    .as_millis();
                u64::try_from(ms).map_err(|_| EngineError::ResourceExhausted {
                    resource: "operation ID timestamp",
                })
            }),
        )
    }

    fn with_clock(
        nonce: [u8; 16],
        clock: Box<dyn Fn() -> Result<u64, EngineError> + Send + Sync>,
    ) -> Result<Self, EngineError> {
        let instance = INSTANCE
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| n.checked_add(1))
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "operation ID instances",
            })?;
        Ok(Self {
            nonce,
            instance,
            state: Mutex::new(State { last: None }),
            clock,
        })
    }
}
impl OperationIds for TimeOrderedIds {
    fn generate(&self) -> Result<OperationId, EngineError> {
        let wall = (self.clock)()?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "operation ID generator",
                reason: "poisoned state".into(),
            })?;
        let (time, sequence) = match state.last {
            None => (wall, 0),
            Some((last, _)) if wall > last => (wall, 0),
            Some((last, sequence)) => (
                last,
                sequence
                    .checked_add(1)
                    .ok_or(EngineError::ResourceExhausted {
                        resource: "operation ID same-tick sequence",
                    })?,
            ),
        };
        // Fixed-width lowercase hex preserves unsigned (time, sequence) byte order.
        let nonce = u128::from_be_bytes(self.nonce);
        let text = format!(
            "op1_{time:016x}_{sequence:08x}_{nonce:032x}_{:016x}",
            self.instance
        );
        let id = OperationId::new(text).map_err(super::input_shape::invalid)?;
        state.last = Some((time, sequence));
        Ok(id)
    }
}
#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    #[test]
    fn rollback_exhaustion_concurrency_and_instance_identity() {
        let clock = Arc::new(AtomicU64::new(100));
        let source = clock.clone();
        let ids = Arc::new(
            TimeOrderedIds::with_clock(
                [1; 16],
                Box::new(move || Ok(source.load(Ordering::Relaxed))),
            )
            .unwrap(),
        );
        let first = ids.generate().unwrap();
        clock.store(1, Ordering::Relaxed);
        let second = ids.generate().unwrap();
        assert!(first.as_str() < second.as_str());
        let mut workers = Vec::new();
        for _ in 0..4 {
            let ids = ids.clone();
            workers.push(std::thread::spawn(move || {
                (0..100)
                    .map(|_| ids.generate().unwrap().to_string())
                    .collect::<Vec<_>>()
            }));
        }
        let mut values = Vec::new();
        for worker in workers {
            let v = worker.join().unwrap();
            assert!(v.windows(2).all(|w| w[0] < w[1]));
            values.extend(v);
        }
        values.sort();
        values.dedup();
        assert_eq!(values.len(), 400);
        ids.state.lock().unwrap().last = Some((100, u32::MAX));
        assert!(matches!(
            ids.generate(),
            Err(EngineError::ResourceExhausted { .. })
        ));
        clock.store(101, Ordering::Relaxed);
        assert!(ids.generate().unwrap().as_str() > second.as_str());
        let other = TimeOrderedIds::with_clock([1; 16], Box::new(|| Ok(100))).unwrap();
        assert_ne!(other.generate().unwrap(), first);
        let restarted = TimeOrderedIds::with_clock([2; 16], Box::new(|| Ok(1))).unwrap();
        assert_ne!(restarted.generate().unwrap(), first);
        assert_eq!(
            OperationId::new("existing/opaque/ID".into())
                .unwrap()
                .as_str(),
            "existing/opaque/ID"
        );
    }
}
