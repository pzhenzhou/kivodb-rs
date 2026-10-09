//! Protobuf entries and synchronous writes through the public backend API.
use raft_engine::{Engine, LogBatch, MessageExt};

use super::WalError;

// rust-protobuf 2.x output predates these rustc lints. Keep allowances local
// to generated code; handwritten WAL code uses the repository lint policy.
#[allow(
    renamed_and_removed_lints,
    unused_parens,
    mismatched_lifetime_syntaxes,
    clippy::all
)]
mod generated {
    include!(concat!(env!("OUT_DIR"), "/mod.rs"));
}
pub(super) use generated::entry::KivoWalEntry;

pub(super) struct Entries;
impl MessageExt for Entries {
    type Entry = KivoWalEntry;

    fn index(entry: &Self::Entry) -> u64 {
        entry.index
    }
}

pub(super) type Backend = Engine;

pub(super) fn error(operation: &'static str, source: raft_engine::Error) -> WalError {
    WalError::Backend {
        operation,
        source: Box::new(source),
    }
}

pub(super) fn write(engine: &Backend, batch: &mut LogBatch) -> Result<(), WalError> {
    // Upstream fsync failures panic. Do not catch them or permit continued
    // service without trustworthy local durability. Returned write errors
    // retain their source and are classified by the caller's operation phase.
    engine
        .write(batch, true)
        .map(|_| ())
        .map_err(|e| error("write", e))
}
