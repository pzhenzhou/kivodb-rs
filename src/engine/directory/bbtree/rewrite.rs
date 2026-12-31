//! Selective immutable shard rewrite. Publication owns installation of the result.
use std::borrow::Cow;
use std::iter::{self, Peekable};
use std::path::Path;
use std::sync::Arc;

use super::budget::ExactResources;
use super::shard::{Shard, ShardLayout, Value};
use super::value;
use crate::common::config::EXACT_SHARD_ENTRIES;
use crate::domain::error::EngineError;

/// Counts selected source shards and physical output work separately from reuse.
#[derive(Default, Debug)]
pub struct RewriteCounts {
    pub reused_shards: usize,
    pub rewritten_shards: usize,
    pub output_shards: usize,
    pub max_output_entries: usize,
    pub peak_writers: usize,
}

/// Upper bounds for the pinned bbtree ascending file writer. Keep one
/// summary per output, without retaining keys or per-row offsets.
#[derive(Clone, Copy, Default, Debug)]
struct Shape {
    entries: usize,
    min: usize,
    max: usize,
    widths: u64,
}

impl Shape {
    fn single(width: usize) -> Self {
        Self {
            entries: 1,
            min: width,
            max: width,
            widths: width as u64,
        }
    }

    fn join(self, other: Self) -> Self {
        if self.entries == 0 {
            return other;
        }
        if other.entries == 0 {
            return self;
        }
        Self {
            entries: self.entries + other.entries,
            min: self.min.min(other.min),
            max: self.max.max(other.max),
            widths: self.widths + other.widths,
        }
    }

    fn layout(self) -> ShardLayout {
        ShardLayout::for_widths(self.min, self.max)
    }

    fn bytes(self) -> u64 {
        if self.entries == 0 {
            return 0;
        }
        let variable = self.layout() == ShardLayout::Variable;
        let page = 1024;
        if self.entries == 1 {
            // A single root leaf follows the 65-byte header.
            return 2113
                + if variable {
                    self.widths.div_ceil(1024) * 1024
                } else {
                    0
                };
        }
        // The first leaf lacks a separator head. Subsequent leaves carry
        // up to 20 fixed slots or 21 variable slots including that head.
        let leaves = (self.entries as u64 + 1).div_ceil(if variable { 21 } else { 20 });
        let heap = if !variable {
            0
        } else if self.max <= page {
            // The final leaf may be partial. Charge every leaf for a
            // full complement of the widest key in the piece.
            leaves * 21_u64.div_ceil((page / self.max) as u64) * page as u64
        } else {
            // Each key may skip the rest of its page. Each leaf ends
            // with at most one partial page.
            self.widths + (self.entries as u64 + leaves) * (page as u64 - 1)
        };
        // Root, header and alignment, then a conservative internal page
        // per six leaves (minimum non-root fanout seven).
        (3 + leaves + leaves.div_ceil(6)) * page as u64 + heap
    }

    fn fits(self, limit: u64) -> bool {
        self.entries <= EXACT_SHARD_ENTRIES && self.bytes() <= limit
    }
}

#[derive(Default)]
struct Plan {
    pieces: Vec<Shape>,
    // Keep a possible cut inside the previous piece to rebalance a
    // nonuniform tail without buffering widths or rereading the stream.
    previous: Option<(Shape, Shape)>,
    left: Shape,
    right: Shape,
}

impl Plan {
    fn push(&mut self, width: usize, limit: u64) -> Result<(), EngineError> {
        if !(1..=65_536).contains(&width) {
            return Err(EngineError::InvalidInput {
                reason: "exact shard key width".into(),
            });
        }
        let one = Shape::single(width);
        let current = self.left.join(self.right);
        if current.entries != 0 && !current.join(one).fits(limit) {
            self.pieces.push(current);
            self.previous = Some((self.left, self.right));
            self.left = Shape::default();
            self.right = Shape::default();
        }
        if self.left.bytes() < limit / 2 && self.left.entries < EXACT_SHARD_ENTRIES / 2 {
            self.left = self.left.join(one);
        } else {
            self.right = self.right.join(one);
        }
        Ok(())
    }

    fn finish(mut self, limit: u64) -> Vec<Shape> {
        let tail = self.left.join(self.right);
        if tail.entries == 0 {
            return self.pieces;
        }
        self.pieces.push(tail);
        if self.pieces.len() == 1 {
            return self.pieces;
        }
        let same_width = tail.min == tail.max
            && self
                .pieces
                .iter()
                .all(|p| p.min == tail.min && p.max == tail.max);
        if same_width {
            let count = self.pieces.len();
            let entries: usize = self.pieces.iter().map(|p| p.entries).sum();
            for (i, p) in self.pieces.iter_mut().enumerate() {
                p.entries = entries / count + usize::from(i < entries % count);
                p.widths = p.entries as u64 * p.max as u64;
            }
        } else if tail.bytes() < limit / 4
            && let Some((left, right)) = self.previous
            && left.entries != 0
            && right.entries != 0
            && right.join(tail).fits(limit)
        {
            let n = self.pieces.len();
            self.pieces[n - 2] = left;
            self.pieces[n - 1] = right.join(tail);
        }
        self.pieces
    }
}

struct Group {
    start: usize,
    end: usize,
    pieces: Vec<Shape>,
}

impl Group {
    fn merge(&mut self, next: &Self, limit: u64) -> bool {
        if self.end != next.start || self.pieces.len() > 1 || next.pieces.len() > 1 {
            return false;
        }
        let a = self.pieces.first().copied().unwrap_or_default();
        let b = next.pieces.first().copied().unwrap_or_default();
        let both = a.join(b);
        if a.bytes().min(b.bytes()) >= limit / 4 || !both.fits(limit) {
            return false;
        }
        self.end = next.end;
        self.pieces.clear();
        if both.entries > 0 {
            self.pieces.push(both);
        }
        true
    }
}
enum Work {
    Reuse(usize),
    Rewrite(Group),
}

fn plan_shards<'a, K>(
    existing_shards: &[Arc<Shard>],
    maps: &[super::shard::OpenedShard<'_>],
    entries: impl Iterator<Item = Result<(K, Value), EngineError>>,
    limit: u64,
    reuse: bool,
) -> Result<Vec<Work>, EngineError>
where
    K: Into<Cow<'a, [u8]>> + AsRef<[u8]>,
{
    let mut changes = entries.peekable();
    let mut work = Vec::new();
    // The synthetic empty range accepts the first base's inserts.
    for index in 0..existing_shards.len().max(1) {
        let upper = existing_shards
            .get(index + 1)
            .map(|shard| shard.lower_bound());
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
        if !has_change && reuse {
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
        let mut plan = Plan::default();
        for (key, _) in Merge::new(base, updates) {
            plan.push(key.len(), limit)?;
        }
        if let Some(err) = stream_err {
            return Err(err);
        }
        let group = Group {
            start: index,
            end: (index + 1).min(maps.len()),
            pieces: plan.finish(limit),
        };
        // Reused ranges are barriers, even beside a tiny rewritten range.
        if let Some(Work::Rewrite(previous)) = work.last_mut()
            && previous.merge(&group, limit)
        {
            continue;
        }
        work.push(Work::Rewrite(group));
    }
    Ok(work)
}

pub(super) fn rewrite_shards<'a, K, I>(
    existing_shards: &[Arc<Shard>],
    directory: &Path,
    resources: &ExactResources,
    index: Option<(&mut value::Files, super::persist::IndexBudget)>,
    entries: impl Fn() -> Result<I, EngineError>,
    mut before_write: impl FnMut(usize) -> Result<(), EngineError>,
) -> Result<(Vec<Arc<Shard>>, RewriteCounts), EngineError>
where
    K: Into<Cow<'a, [u8]>> + AsRef<[u8]>,
    I: Iterator<Item = Result<(K, Value), EngineError>>,
{
    let limit = resources.shard_limit;
    let maps = existing_shards
        .iter()
        .map(|shard| shard.open())
        .collect::<Result<Vec<_>, _>>()?;
    let mut work = plan_shards(existing_shards, &maps, entries()?, limit, true)?;
    let mut renumber = None;
    if let Some((files, budget)) = index {
        let mut shards = 0;
        let mut lower_bytes = 0;
        for item in &work {
            match item {
                Work::Reuse(i) => {
                    shards += 1;
                    lower_bytes = lower_bytes.max(existing_shards[*i].lower_bound().len());
                }
                Work::Rewrite(group) => {
                    shards += group.pieces.len();
                    for piece in &group.pieces {
                        lower_bytes = lower_bytes.max(piece.max);
                    }
                }
            }
        }
        if budget.needs_compaction(files, shards, lower_bytes)? {
            // A reused shard would still address the old dictionary.
            if work.iter().any(|item| matches!(item, Work::Reuse(_))) {
                work = plan_shards(existing_shards, &maps, entries()?, limit, false)?;
            }
            renumber = Some(files.renumber());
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
                    .map(|shard| shard.lower_bound());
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
                for piece in group.pieces {
                    let entries = piece.entries;
                    before_write(counts.output_shards)?;
                    writers += 1;
                    counts.peak_writers = counts.peak_writers.max(writers);
                    let rows = merged.by_ref().take(entries);
                    let output = if let Some(numbers) = &mut renumber {
                        let mut error = None;
                        let rows = rows.map_while(|(key, value)| match numbers.translate(value) {
                            Ok(value) => Some((key, value)),
                            Err(e) => {
                                error = Some(e);
                                None
                            }
                        });
                        let output = resources.build_shard_stream(directory, piece.layout(), rows);
                        if let Some(error) = error {
                            return Err(error);
                        }
                        output
                    } else {
                        resources.build_shard_stream(directory, piece.layout(), rows)
                    };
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
