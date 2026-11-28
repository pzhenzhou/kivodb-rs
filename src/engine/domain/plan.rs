//! Exact identity of a rejected physical plan, with its original retained layout.
use std::any::Any;
use std::fmt;
use std::sync::Arc;

use super::layout::FileKey;
use super::layout::refs::FileState;

/// Opaque retention guard held by an `Entry` without coupling `domain` to `resources`.
pub(crate) struct LeaseGuard(#[allow(dead_code)] Arc<dyn Any + Send + Sync>);

impl LeaseGuard {
    pub(crate) fn new<T: Send + Sync + 'static>(lease: T) -> Self {
        Self(Arc::new(lease))
    }
}

impl fmt::Debug for LeaseGuard {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("LeaseGuard(..)")
    }
}

#[derive(Debug)]
pub(crate) struct Entry {
    pub key: FileKey,
    pub state: FileState,
    pub charge: u64,
    pub(crate) _lease: Option<LeaseGuard>,
}
impl Entry {
    pub fn rows(&self) -> u64 {
        self.state.data().row_count()
    }

    pub fn deleted(&self) -> u64 {
        self.state.deleted().cardinality()
    }

    pub fn live(&self) -> u64 {
        self.rows() - self.deleted()
    }

    pub fn bytes(&self) -> u64 {
        self.state.data().data().length()
    }

    pub fn live_bytes(&self) -> f64 {
        self.bytes() as f64 * self.live() as f64 / self.rows() as f64
    }

    pub fn bounds(&self) -> (&[u8], &[u8]) {
        self.state.data().cluster_bounds()
    }
}
impl PartialEq for Entry {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.state == other.state
    }
}
impl Eq for Entry {}
#[derive(Clone, Debug, PartialEq, Eq)]
/// Exact input, split and neighborhood identity of one attempt. The policy
/// configuration is fixed for the process, so it is not part of the identity.
pub struct PlanIdentity {
    pub inputs: Vec<FileKey>,
    pub cuts: Vec<Vec<u8>>,
    pub(crate) layout: Vec<Arc<Entry>>,
}
impl PlanIdentity {
    pub(crate) fn bytes(&self) -> u64 {
        // Layout entries retain their existing catalog leases. Charge only
        // the plan-owned keys, pointers and record/map storage here.
        (256 + self
            .inputs
            .iter()
            .map(|key| key.encoded().len() + 64)
            .sum::<usize>()
            + self.cuts.iter().map(|key| key.len() + 24).sum::<usize>()
            + self.layout.len() * std::mem::size_of::<Arc<Entry>>()) as u64
    }
}
