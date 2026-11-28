//! Streaming prefix merge. Tombstones suppress older shard entries.
use std::iter::Peekable;
use std::sync::Arc;
use std::vec::IntoIter;

use super::layer::Layer;
use super::shard::{Shard, Value};
use super::value::Files;
use crate::directory::{ExactEntries, ExactEntry};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;

type Entry = (Vec<u8>, Value);
struct Base<'a> {
    shards: &'a [Arc<Shard>],
    prefix: &'a [u8],
    entry_bytes: u64,
    shard: usize,
    after: Option<Vec<u8>>,
    buffer: IntoIter<Entry>,
    failed: bool,
}
impl Iterator for Base<'_> {
    type Item = Result<Entry, EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            if self.failed {
                return None;
            }
            if let Some(entry) = self.buffer.next() {
                return Some(Ok(entry));
            }
            let shard = self.shards.get(self.shard)?;
            match shard.scan_chunk(self.after.as_deref(), self.prefix, self.entry_bytes) {
                Ok(entries) if entries.is_empty() => {
                    self.shard += 1;
                    self.after = None;
                }
                Ok(entries) => {
                    self.after = entries.last().map(|(key, _)| key.clone());
                    self.buffer = entries.into_iter();
                }
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            }
        }
    }
}
type Source<'a> = Peekable<Box<dyn Iterator<Item = Result<Entry, EngineError>> + Send + 'a>>;
struct Scan<'a> {
    files: &'a Files,
    sources: Vec<Source<'a>>,
    entry_bytes: u64,
    failed: bool,
}
impl Iterator for Scan<'_> {
    type Item = Result<ExactEntry, EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.failed {
            return None;
        }
        loop {
            let mut smallest = None;
            for (index, source) in self.sources.iter_mut().enumerate() {
                match source.peek() {
                    Some(Err(_)) => {
                        self.failed = true;
                        return source.next().map(|result| result.map(|_| unreachable!()));
                    }
                    Some(Ok((key, _)))
                        if smallest
                            .as_ref()
                            .is_none_or(|(_, prior): &(usize, Vec<u8>)| key < prior) =>
                    {
                        smallest = Some((index, key.clone()));
                    }
                    _ => {}
                }
            }
            let (_, key) = smallest?;
            let mut winner = None;
            for source in &mut self.sources {
                if source.peek().is_some_and(|result| {
                    result
                        .as_ref()
                        .is_ok_and(|(candidate, _)| candidate == &key)
                }) {
                    winner = source.next();
                }
            }
            let (_, value) = match winner.expect("peeked source") {
                Ok(entry) => entry,
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let value = match self.files.decode(
                &value,
                self.entry_bytes
                    .saturating_sub((key.len() + size_of::<ExactEntry>()) as u64),
            ) {
                Ok(Some(value)) => value,
                Ok(None) => continue,
                Err(error) => {
                    self.failed = true;
                    return Some(Err(error));
                }
            };
            let bytes = key.len()
                + value.file.file_id().len()
                + value.file.cluster_min().len()
                + size_of::<ExactEntry>();
            if bytes as u64 > self.entry_bytes {
                self.failed = true;
                return Some(Err(EngineError::ResourceExhausted {
                    resource: "exact export entry",
                }));
            }
            return Some(EncodedKey::from_record(&key).map(|key| ExactEntry { key, value }));
        }
    }
}
pub(super) fn open<'a>(
    shards: &'a [Arc<Shard>],
    layers: impl IntoIterator<Item = &'a Layer>,
    files: &'a Files,
    prefix: &'a [u8],
    entry_bytes: u64,
) -> ExactEntries<'a> {
    let base = Base {
        shards,
        prefix,
        entry_bytes,
        shard: shards
            .partition_point(|shard| shard.lower.as_slice() <= prefix)
            .saturating_sub(1),
        after: None,
        buffer: Vec::new().into_iter(),
        failed: false,
    };
    let mut sources: Vec<Source<'a>> = vec![
        (Box::new(base) as Box<dyn Iterator<Item = Result<Entry, EngineError>> + Send>).peekable(),
    ];
    for layer in layers {
        let entries = layer.prefix(prefix).map(move |(key, value)| {
            if (key.len() + size_of::<Value>()) as u64 > entry_bytes {
                Err(EngineError::ResourceExhausted {
                    resource: "exact export entry",
                })
            } else {
                Ok((key.to_vec(), *value))
            }
        });
        sources.push(
            (Box::new(entries) as Box<dyn Iterator<Item = Result<Entry, EngineError>> + Send>)
                .peekable(),
        );
    }
    Box::new(Scan {
        files,
        sources,
        entry_bytes,
        failed: false,
    })
}
