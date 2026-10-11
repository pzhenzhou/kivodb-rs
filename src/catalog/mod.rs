//! Table declarations and catalog publication responsibilities.

mod spec;

pub use spec::{ColumnSpec, TableSpec, ValueSpec};

mod contracts;
mod manager;
pub(crate) mod persistence;
pub use contracts::*;
pub use manager::{Catalog, CatalogCloseReport};

#[cfg(test)]
mod tests;
