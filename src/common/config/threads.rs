//! Worker allocation for the five runtime groups.
use std::thread;

use serde::{Deserialize, Serialize};

use super::ConfigError;

/// Blocking pool ceilings shared by runtime construction and transient budgets.
pub(crate) const INDEX_BLOCKING_THREADS: usize = 4;
pub(crate) const CHECKPOINT_BLOCKING_THREADS: usize = 2;
pub(crate) const MAINTENANCE_BLOCKING_THREADS: usize = 4;

/// Total async workers and the fraction reserved for reads.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ThreadConfig {
    /// Includes the reserved read workers, but excludes blocking I/O threads.
    pub total: usize,
    /// Fraction in [0, 1]. Read workers round down; writes receive the remainder.
    pub read_ratio: f64,
}

impl Default for ThreadConfig {
    fn default() -> Self {
        Self {
            total: thread::available_parallelism().map_or(5, |count| count.get().max(5)),
            read_ratio: 0.75,
        }
    }
}

/// Derived worker counts. Each group has at least one worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadGroups {
    pub read: usize,
    pub write: usize,
    pub index: usize,
    pub checkpoint: usize,
    pub maintenance: usize,
}

impl ThreadConfig {
    /// Reject invalid ratios and totals before allocating runtime resources.
    pub fn groups(&self) -> Result<ThreadGroups, ConfigError> {
        if self.total < 5 || !self.read_ratio.is_finite() || !(0.0..=1.0).contains(&self.read_ratio)
        {
            return Err(ConfigError::Message(
                "threads.total must be >= 5 and threads.read_ratio must be finite in [0, 1]".into(),
            ));
        }
        let foreground = self.total - 3;
        let read =
            ((foreground as f64 * self.read_ratio).floor() as usize).clamp(1, foreground - 1);
        Ok(ThreadGroups {
            read,
            write: foreground - read,
            index: 1,
            checkpoint: 1,
            maintenance: 1,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_worker_settings() {
        for total in 0..5 {
            assert!(
                ThreadConfig {
                    total,
                    read_ratio: 0.75
                }
                .groups()
                .is_err()
            );
        }
        for read_ratio in [-0.1, 1.1, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            assert!(
                ThreadConfig {
                    total: 8,
                    read_ratio
                }
                .groups()
                .is_err()
            );
        }
    }

    #[test]
    fn allocation_rounds_reads_down_and_preserves_total() {
        for total in 5..128 {
            for read_ratio in [0.0, 0.25, 0.5, 0.75, 1.0] {
                let groups = ThreadConfig { total, read_ratio }.groups().unwrap();
                assert_eq!(
                    groups.read
                        + groups.write
                        + groups.index
                        + groups.checkpoint
                        + groups.maintenance,
                    total
                );
                assert!(groups.read >= 1 && groups.write >= 1);
                assert_eq!(
                    (groups.index, groups.checkpoint, groups.maintenance),
                    (1, 1, 1)
                );
            }
        }
        assert_eq!(
            ThreadConfig {
                total: 10,
                read_ratio: 0.75
            }
            .groups()
            .unwrap(),
            ThreadGroups {
                read: 5,
                write: 2,
                index: 1,
                checkpoint: 1,
                maintenance: 1,
            }
        );
        assert!(ThreadConfig::default().total >= 5);
    }
}
