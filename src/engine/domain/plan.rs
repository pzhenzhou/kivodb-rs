//! Exact identity of a rejected physical plan, with its original retained layout.
use std::sync::Arc;

use super::layout::FileKey;
use super::layout::refs::FileState;

/// Opaque ownership retained by immutable values. It exposes no ledger operations.
pub(crate) trait RetainedResource: std::fmt::Debug + Send + Sync {}
impl<T: std::fmt::Debug + Send + Sync> RetainedResource for T {}

#[derive(Debug)]
pub(crate) struct Entry {
    pub key: FileKey,
    pub state: FileState,
    pub charge: u64,
    pub(crate) _lease: Option<Arc<dyn RetainedResource>>,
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
