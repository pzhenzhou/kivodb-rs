//! Bounded loading and selection for immutable zonemap metadata.
pub use crate::format::zonemap::*;
mod load;
pub use load::{LoadMetrics, LoadRequest, load};
