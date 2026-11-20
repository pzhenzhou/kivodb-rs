//! Exact identity of a rejected physical plan, with its original retained layout.
use std::sync::Arc;

use super::layout::FileKey;
use super::layout::refs::FileState;
use crate::resources::Retained;

#[derive(Debug)]
pub(crate) struct Entry {
    pub key: FileKey,
    pub state: FileState,
    pub charge: u64,
    pub(crate) _lease: Option<Retained>,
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
