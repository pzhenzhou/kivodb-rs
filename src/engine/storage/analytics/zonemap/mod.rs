//! Bounded loading and selection for immutable zonemap metadata.
pub use crate::format::zonemap::*;
mod cursor;
pub(crate) use cursor::{DirectoryCursor, Slice};
mod load;
pub(crate) use load::load_charged;
pub use load::{LoadMetrics, LoadRequest, load};
