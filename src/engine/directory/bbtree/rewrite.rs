//! Selective immutable shard rewrite. Publication owns installation of the result.
use std::iter::{self, Peekable};

use super::directory::BbtreeDirectory;
use super::shard::{KeyLayout, Shard, Value};
use super::value;
use crate::common::config::EXACT_SHARD_ENTRIES;
use crate::directory::{ExactMutation, Generation};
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

/// An unpublished candidate that pins new and reused files until its last owner drops.
#[must_use]
pub struct LocalRewrite {
    pub directory: BbtreeDirectory,
    pub counts: RewriteCounts,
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

impl BbtreeDirectory {
    /// Fold this pinned view's T/L0 into affected local shards. This method does
    /// not install a view, advance generation, or perform remote publication.
    pub fn rewrite(&self) -> Result<LocalRewrite, EngineError> {
        self.rewrite_with(|_| Ok(()))
    }

    // The hook injects a failure between completed output files in tests.
    pub(super) fn rewrite_with(
        &self,
        before_write: impl FnMut(usize) -> Result<(), EngineError>,
    ) -> Result<LocalRewrite, EngineError> {
        self.rewrite_entries(|| self.merged_layers(), before_write)
    }

    /// The checkpoint already owns and budgets the ordered mutations. Merge
    /// them directly when another in-memory layer cannot be admitted.
    pub(crate) fn rewrite_updated(
        &self,
        generation: Generation,
        mutations: &[ExactMutation],
    ) -> Result<LocalRewrite, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0)
            || mutations.windows(2).any(|pair| pair[0].key >= pair[1].key)
        {
            return Err(EngineError::Conflict {
                reason: "exact rewrite successor or ordering".into(),
            });
        }
        let mut files = self.files.clone();
        let entries = mutations
            .iter()
            .map(|mutation| {
                Ok((
                    mutation.key.as_bytes(),
                    files.encode(mutation.value.as_ref())?,
                ))
            })
            .collect::<Result<Vec<_>, EngineError>>()?;
        let mut output = self.rewrite_entries(
            || {
                let mut merged = Merge::new(self.merged_layers(), entries.iter().copied());
                iter::from_fn(move || merged.next_entry())
            },
            |_| Ok(()),
        )?;
        output.directory.files = files;
        output.directory.generation = generation;
        Ok(output)
    }

    fn rewrite_entries<'a, I: Iterator<Item = (&'a [u8], Value)>>(
        &'a self,
        entries: impl Fn() -> I,
        mut before_write: impl FnMut(usize) -> Result<(), EngineError>,
    ) -> Result<LocalRewrite, EngineError> {
        let maps = self
            .shards
            .iter()
            .map(|shard| shard.open())
            .collect::<Result<Vec<_>, _>>()?;
        let mut changes = entries().peekable();
        let mut work = Vec::new();
        // The synthetic empty range accepts the first base's inserts.
        for index in 0..self.shards.len().max(1) {
            let upper = self
                .shards
                .get(index + 1)
                .map(|shard| shard.lower.as_slice());
            if !changes
                .peek()
                .is_some_and(|(key, _)| upper.is_none_or(|upper| *key < upper))
            {
                if index < maps.len() {
                    work.push(Work::Reuse(index));
                }
                continue;
            }
            let base = maps.get(index).into_iter().flat_map(|map| map.iter());
            let updates = iter::from_fn(|| {
                changes.next_if(|(key, _)| upper.is_none_or(|upper| *key < upper))
            });
            let mut group = Group {
                start: index,
                end: (index + 1).min(maps.len()),
                entries: 0,
                layout: KeyLayout::Fixed16,
            };
            for (key, _) in Merge::new(base, updates) {
                if key.is_empty() || key.len() > 65_536 {
                    return Err(EngineError::InvalidInput {
                        reason: "exact shard key width".into(),
                    });
                }
                group.entries =
                    group
                        .entries
                        .checked_add(1)
                        .ok_or(EngineError::ResourceExhausted {
                            resource: "exact shard entries",
                        })?;
                if key.len() != 16 {
                    group.layout = KeyLayout::Variable;
                }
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
        let mut changes = entries().peekable();
        for item in work {
            match item {
                Work::Reuse(index) => {
                    shards.push(self.shards[index].clone());
                    counts.reused_shards += 1;
                }
                Work::Rewrite(group) => {
                    counts.rewritten_shards += group.end - group.start;
                    let upper = self
                        .shards
                        .get(group.end)
                        .map(|shard| shard.lower.as_slice());
                    let base = maps[group.start..group.end]
                        .iter()
                        .flat_map(|map| map.iter());
                    let updates = iter::from_fn(|| {
                        changes.next_if(|(key, _)| upper.is_none_or(|upper| *key < upper))
                    });
                    let mut merged = Merge::new(base, updates);
                    let pieces = group.entries.div_ceil(EXACT_SHARD_ENTRIES);
                    for piece in 0..pieces {
                        let entries =
                            group.entries / pieces + usize::from(piece < group.entries % pieces);
                        before_write(counts.output_shards)?;
                        writers += 1;
                        counts.peak_writers = counts.peak_writers.max(writers);
                        let output = Shard::build_stream(
                            &self.directory,
                            group.layout,
                            merged.by_ref().take(entries),
                            &self.resources.local_files,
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
                }
            }
        }
        Ok(LocalRewrite {
            directory: BbtreeDirectory {
                remote: self.remote.clone(),
                identity: self.identity.clone(),
                generation: self.generation,
                shards,
                tier: None,
                deltas: Vec::new(),
                files: self.files.clone(),
                resources: self.resources.clone(),
                directory: self.directory.clone(),
            },
            counts,
        })
    }
}

/// Newer layer entries win; a tombstone consumes and hides an older base entry.
struct Merge<B: Iterator, D: Iterator> {
    base: Peekable<B>,
    changes: Peekable<D>,
}
impl<B: Iterator, D: Iterator> Merge<B, D> {
    fn new(base: B, changes: D) -> Self {
        Self {
            base: base.peekable(),
            changes: changes.peekable(),
        }
    }
}
impl<'a, B, D> Merge<B, D>
where
    B: Iterator<Item = (&'a [u8], Value)>,
    D: Iterator<Item = (&'a [u8], Value)>,
{
    fn next_entry(&mut self) -> Option<(&'a [u8], Value)> {
        match (self.base.peek(), self.changes.peek()) {
            (Some((base, _)), Some((change, _))) if base < change => self.base.next(),
            (Some((base, _)), Some((change, _))) => {
                if base == change {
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
    B: Iterator<Item = (&'a [u8], Value)>,
    D: Iterator<Item = (&'a [u8], Value)>,
{
    type Item = (&'a [u8], Value);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let next = self.next_entry()?;
            if !value::is_deleted(&next.1) {
                return Some(next);
            }
        }
    }
}
