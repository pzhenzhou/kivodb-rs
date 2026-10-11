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

pub(super) type Backend = Engine<super::filesystem::MeasuredFs>;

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

/// raft-engine 0.4.2's thread-local entry cache keys only FileBlockHandle, not
/// Engine identity. Reusing a caller thread across stores can return another
/// store's block. One bounded read/purge lane per history isolates that cache.
/// The lane is joined before releasing the store's exclusive directory lock.
pub(super) struct ReadLane {
    sender: Option<std::sync::mpsc::SyncSender<ReadRequest>>,
    thread: Option<std::thread::JoinHandle<()>>,
}
enum ReadRequest {
    Entry {
        group: u64,
        revision: u64,
        reply: std::sync::mpsc::SyncSender<Result<Option<KivoWalEntry>, WalError>>,
    },
    Purge {
        reply: std::sync::mpsc::SyncSender<Result<(), WalError>>,
    },
}
impl ReadLane {
    pub fn new(engine: std::sync::Arc<Backend>) -> Result<Self, WalError> {
        let (sender, receiver) = std::sync::mpsc::sync_channel::<ReadRequest>(1);
        let thread = std::thread::Builder::new()
            .name("kivodb-wal-read".into())
            .spawn(move || {
                while let Ok(request) = receiver.recv() {
                    match request {
                        ReadRequest::Entry {
                            group,
                            revision,
                            reply,
                        } => {
                            let result = engine
                                .get_entry::<Entries>(group, revision)
                                .map_err(|e| error("read entry", e));
                            let _ = reply.send(result);
                        }
                        ReadRequest::Purge { reply } => {
                            let result = engine
                                .purge_expired_files()
                                .map(|_| ())
                                .map_err(|e| error("purge", e));
                            let _ = reply.send(result);
                        }
                    }
                }
            })
            .map_err(|e| WalError::Backend {
                operation: "start isolated WAL read lane",
                source: Box::new(e),
            })?;
        Ok(Self {
            sender: Some(sender),
            thread: Some(thread),
        })
    }

    pub fn purge(&self) -> Result<(), WalError> {
        let (reply, receiver) = std::sync::mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or(WalError::Closed)?
            .send(ReadRequest::Purge { reply })
            .map_err(|_| WalError::Failed)?;
        receiver.recv().map_err(|_| WalError::Failed)?
    }

    pub fn read(&self, group: u64, revision: u64) -> Result<Option<KivoWalEntry>, WalError> {
        let (reply, receiver) = std::sync::mpsc::sync_channel(1);
        self.sender
            .as_ref()
            .ok_or(WalError::Closed)?
            .send(ReadRequest::Entry {
                group,
                revision,
                reply,
            })
            .map_err(|_| WalError::Failed)?;
        receiver.recv().map_err(|_| WalError::Failed)?
    }
}
impl Drop for ReadLane {
    fn drop(&mut self) {
        self.sender.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}
