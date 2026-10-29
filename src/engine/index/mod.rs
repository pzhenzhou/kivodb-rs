//! Write-side key encoding and index construction. Query execution is separate.

mod keys;
mod postings;

pub(crate) use keys::scalar_value;
pub use keys::{BoundKeys, EncodedKey, KeyCodec, KeyError, PrimaryRow, RowKeys};
pub use postings::{PostingDirectory, PostingDomain, PostingError, PostingPage};

#[cfg(test)]
mod tests;

pub(crate) mod snapshot;
pub use snapshot::{IndexSnapshot, MemPageId, MemRef, TailVersion};

pub mod base;

pub mod exact;
pub mod exact_source;

#[cfg(test)]
pub(crate) mod exact_tests;

pub(crate) mod pk_files;
