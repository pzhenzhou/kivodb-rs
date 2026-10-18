//! Table declarations and catalog publication responsibilities.

mod layout;
mod spec;
pub use layout::PhysicalLayoutSpec;
pub use spec::{AnalyticsSpec, ColumnSpec, TableSpec, ValueSpec};

mod contracts;
mod manager;
pub(crate) mod persistence;
pub use contracts::*;
pub use manager::{Catalog, CatalogCloseReport};

#[cfg(test)]
mod tests;
