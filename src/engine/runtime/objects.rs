//! Object clients allocated once per database executor, then shared by its tables.
use std::sync::Arc;

use crate::object_store::{MetadataObjects, ObjectError};

/// Separate transport clients with one shared resource and shutdown domain.
/// Inject the matching client into readers that composition supplies separately.
pub struct RuntimeObjects<O> {
    pub write: Arc<O>,
    pub index: Arc<O>,
    pub checkpoint: Arc<O>,
    pub maintenance: Arc<O>,
}

impl<O> Clone for RuntimeObjects<O> {
    fn clone(&self) -> Self {
        Self {
            write: self.write.clone(),
            index: self.index.clone(),
            checkpoint: self.checkpoint.clone(),
            maintenance: self.maintenance.clone(),
        }
    }
}

impl<O: MetadataObjects> RuntimeObjects<O> {
    /// Reuse the supplied client for write work and create three siblings.
    pub fn new(write: Arc<O>) -> Result<Self, ObjectError> {
        Ok(Self {
            index: MetadataObjects::sibling(&write)?,
            checkpoint: MetadataObjects::sibling(&write)?,
            maintenance: MetadataObjects::sibling(&write)?,
            write,
        })
    }
}
