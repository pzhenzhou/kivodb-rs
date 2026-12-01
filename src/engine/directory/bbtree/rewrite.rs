//! Selective immutable shard rewrite. Publication owns installation of the result.
use std::borrow::Cow;
use std::iter::{self, Peekable};
use std::path::Path;
use std::sync::Arc;

use super::budget::ExactResources;
use super::shard::{KeyLayout, Shard, Value};
use super::value;
use crate::common::config::EXACT_SHARD_ENTRIES;
use crate::domain::error::EngineError;

const MERGE_BELOW: usize = EXACT_SHARD_ENTRIES / 4;

/// Counts selected source shards and physical output work separately from reuse.
#[derive(Default, Debug)]
pub struct RewriteCounts {
    pub reused_shards: usize,
    pub rewritten_shards: usize,
    pub output_shards: usize,
    pub max_output_entries: usize,
    pub peak_writers: usize,
}

struct Group {
    start: usize,
    end: usize,
    entries: usize,
    layout: KeyLayout,
}
enum Work {
    Reuse(usize),
    Rewrite(Group),
}

pub(super) fn rewrite_shards<'a, K, I>(
    existing_shards: &[Arc<Shard>],
    directory: &Path,
    resources: &ExactResources,
    entries: impl Fn() -> Result<I, EngineError>,
    mut before_write: impl FnMut(usize) -> Result<(), EngineError>,
) -> Result<(Vec<Arc<Shard>>, RewriteCounts), EngineError>
where
    K: Into<Cow<'a, [u8]>> + AsRef<[u8]>,
    I: Iterator<Item = Result<(K, Value), EngineError>>,
{
    let maps = existing_shards
        .iter()
        .map(|shard| shard.open())
        .collect::<Result<Vec<_>, _>>()?;
    let mut changes = entries()?.peekable();
    let mut work = Vec::new();
    // The synthetic empty range accepts the first base's inserts.
    for index in 0..existing_shards.len().max(1) {
        let upper = existing_shards
            .get(index + 1)
            .map(|shard| shard.lower.as_slice());
        let has_change = match changes.peek() {
            Some(Ok((key, _))) => upper.is_none_or(|upper| key.as_ref() < upper),
            Some(Err(_)) => {
                if let Some(Err(err)) = changes.next() {
                    return Err(err);
                }
                unreachable!("peeked error")
            }
            None => false,
        };
        if !has_change {
            if index < maps.len() {
                work.push(Work::Reuse(index));
            }
            continue;
        }
        let base = maps
            .get(index)
            .into_iter()
            .flat_map(|map| map.iter().map(|(k, v)| (Cow::Borrowed(k), v)));
        let mut stream_err: Option<EngineError> = None;
        let updates = iter::from_fn(|| {
            if stream_err.is_some() {
                return None;
            }
            match changes.peek() {
                Some(Ok((key, _))) if upper.is_none_or(|upper| key.as_ref() < upper) => {
                    match changes.next() {
                        Some(Ok((k, v))) => Some((k.into(), v)),
                        Some(Err(e)) => {
                            stream_err = Some(e);
                            None
                        }
                        None => None,
                    }
                }
                Some(Err(_)) => {
                    if let Some(Err(err)) = changes.next() {
                        stream_err = Some(err);
                    }
                    None
                }
                _ => None,
            }
        });
        let mut group = Group {
            start: index,
            end: (index + 1).min(maps.len()),
            entries: 0,
            layout: KeyLayout::Fixed16,
        };
        for (key, _) in Merge::new(base, updates) {
            let key = key.as_ref();
            if key.is_empty() || key.len() > 65_536 {
                return Err(EngineError::InvalidInput {
                    reason: "exact shard key width".into(),
                });
            }
            group.entries = group
                .entries
                .checked_add(1)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "exact shard entries",
                })?;
            if key.len() != 16 {
                group.layout = KeyLayout::Variable;
            }
        }
        if let Some(err) = stream_err {
            return Err(err);
        }
        // Only adjacent ranges already selected for rewrite can merge.
        // A reused range is a barrier even when its neighbor becomes small.
        if let Some(Work::Rewrite(previous)) = work.last_mut()
            && previous.end == group.start
            && (previous.entries < MERGE_BELOW || group.entries < MERGE_BELOW)
            && previous.entries + group.entries <= EXACT_SHARD_ENTRIES
        {
            previous.end = group.end;
            previous.entries += group.entries;
            if group.layout == KeyLayout::Variable {
                previous.layout = KeyLayout::Variable;
            }
        } else {
            work.push(Work::Rewrite(group));
        }
    }
    let mut shards = Vec::new();
    let mut counts = RewriteCounts::default();
    let mut writers = 0;
    let mut changes = entries()?.peekable();
    for item in work {
        match item {
            Work::Reuse(index) => {
                shards.push(existing_shards[index].clone());
                counts.reused_shards += 1;
            }
            Work::Rewrite(group) => {
                counts.rewritten_shards += group.end - group.start;
                let upper = existing_shards
                    .get(group.end)
                    .map(|shard| shard.lower.as_slice());
                let base = maps[group.start..group.end]
                    .iter()
                    .flat_map(|map| map.iter().map(|(k, v)| (Cow::Borrowed(k), v)));
                let mut stream_err: Option<EngineError> = None;
                let updates = iter::from_fn(|| {
                    if stream_err.is_some() {
                        return None;
                    }
                    match changes.peek() {
                        Some(Ok((key, _))) if upper.is_none_or(|upper| key.as_ref() < upper) => {
                            match changes.next() {
                                Some(Ok((k, v))) => Some((k.into(), v)),
                                Some(Err(e)) => {
                                    stream_err = Some(e);
                                    None
                                }
                                None => None,
                            }
                        }
                        Some(Err(_)) => {
                            if let Some(Err(err)) = changes.next() {
                                stream_err = Some(err);
                            }
                            None
                        }
                        _ => None,
                    }
                });
                let mut merged = Merge::new(base, updates);
                let pieces = group.entries.div_ceil(EXACT_SHARD_ENTRIES);
                for piece in 0..pieces {
                    let entries =
                        group.entries / pieces + usize::from(piece < group.entries % pieces);
                    before_write(counts.output_shards)?;
                    writers += 1;
                    counts.peak_writers = counts.peak_writers.max(writers);
                    let output = resources.build_shard_stream(
                        directory,
                        group.layout,
                        merged.by_ref().take(entries),
                    );
                    writers -= 1;
                    shards.push(output?);
                    counts.output_shards += 1;
                    counts.max_output_entries = counts.max_output_entries.max(entries);
                }
                // Also consumes all tombstones for a range with no live output.
                if merged.next().is_some() {
                    return Err(EngineError::Corruption {
                        reason: "exact rewrite count changed".into(),
                    });
                }
                drop(merged);
                if let Some(err) = stream_err {
                    return Err(err);
                }
            }
        }
    }
    Ok((shards, counts))
}

/// Newer layer entries win; a tombstone consumes and hides an older base entry.
pub(super) struct Merge<B: Iterator, D: Iterator> {
    base: Peekable<B>,
    changes: Peekable<D>,
}
impl<B: Iterator, D: Iterator> Merge<B, D> {
    pub(super) fn new(base: B, changes: D) -> Self {
        Self {
            base: base.peekable(),
            changes: changes.peekable(),
        }
    }
}
impl<'a, B, D> Merge<B, D>
where
    B: Iterator<Item = (Cow<'a, [u8]>, Value)>,
    D: Iterator<Item = (Cow<'a, [u8]>, Value)>,
{
    pub(super) fn next_entry(&mut self) -> Option<(Cow<'a, [u8]>, Value)> {
        match (self.base.peek(), self.changes.peek()) {
            (Some((base, _)), Some((change, _))) if base.as_ref() < change.as_ref() => {
                self.base.next()
            }
            (Some((base, _)), Some((change, _))) => {
                if base.as_ref() == change.as_ref() {
                    self.base.next();
                }
                self.changes.next()
            }
            (Some(_), None) => self.base.next(),
            (None, _) => self.changes.next(),
        }
    }
}
impl<'a, B, D> Iterator for Merge<B, D>
where
    B: Iterator<Item = (Cow<'a, [u8]>, Value)>,
    D: Iterator<Item = (Cow<'a, [u8]>, Value)>,
{
    type Item = (Cow<'a, [u8]>, Value);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let next = self.next_entry()?;
            if !value::is_deleted(&next.1) {
                return Some(next);
            }
        }
    }
}
