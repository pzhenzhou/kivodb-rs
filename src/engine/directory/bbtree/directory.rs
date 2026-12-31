//! Immutable shard/T/L0 views. Only the publication owner installs a candidate.
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::iter;
use std::path::PathBuf;
use std::sync::Arc;

use super::budget::{ExactResources, LayerKind, Reservation};
use super::layer::Layer;
use super::persist::{self, Remote, StoredShard};
#[cfg(test)]
use super::rewrite::Merge;
use super::rewrite::{RewriteCounts, rewrite_shards};
use super::shard::{KeyLayout, Shard, Value};
use super::value::Files;
use crate::common::config::{ArtifactCaps, EXACT_L0_LAYERS};
use crate::common::identity::TableHistory;
use crate::directory::{ExactDirectory, ExactEntries, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::key::EncodedKey;
use crate::format::ObjectRef;

/// An unpublished candidate that pins new and reused files until its last owner drops.
#[must_use]
pub struct LocalRewrite {
    pub directory: BbtreeDirectory,
    pub counts: RewriteCounts,
}

pub(super) struct ChargedLayer {
    pub map: Layer,
    _charge: Reservation,
}
/// A fixed complete view. Arc ownership pins every layer and local shard.
#[derive(Clone)]
pub struct BbtreeDirectory {
    pub(super) remote: Remote,
    pub(super) identity: TableHistory,
    pub(super) generation: Generation,
    pub(super) shards: Vec<Arc<Shard>>,
    pub(super) tier: Option<Arc<ChargedLayer>>,
    pub(super) deltas: Vec<Arc<ChargedLayer>>,
    pub(super) files: Files,
    pub(super) resources: Arc<ExactResources>,
    pub(super) directory: PathBuf,
}
impl BbtreeDirectory {
    pub fn empty(
        identity: TableHistory,
        generation: Generation,
        directory: PathBuf,
        resources: Arc<ExactResources>,
    ) -> Self {
        Self {
            remote: super::persist::Remote {
                snapshot_generation: generation.0,
                ..Default::default()
            },
            identity,
            generation,
            shards: Vec::new(),
            tier: None,
            deltas: Vec::new(),
            files: Files::default(),
            resources,
            directory,
        }
    }

    pub fn layer_counts(&self) -> (usize, usize) {
        (self.deltas.len(), usize::from(self.tier.is_some()))
    }

    /// Build the initial local shards. The caller has already chosen winners.
    /// Remote persistence and publication are deliberately separate operations.
    pub fn from_entries(
        identity: TableHistory,
        generation: Generation,
        directory: PathBuf,
        resources: Arc<ExactResources>,
        entries: &[ExactMutation],
    ) -> Result<Self, EngineError> {
        let mut view = Self::empty(identity, generation, directory, resources);
        if entries.windows(2).any(|pair| pair[0].key >= pair[1].key) {
            return Err(corrupt("exact initial keys must be strictly ordered"));
        }
        for mutation in entries {
            if mutation.value.is_none() {
                return Err(corrupt("tombstone in initial live shards"));
            }
            view.files.encode(mutation.value.as_ref())?;
        }
        let (shards, _) = rewrite_shards(
            &[],
            &view.directory,
            &view.resources,
            None,
            || {
                let mut files = view.files.clone();
                Ok(entries
                    .iter()
                    .map(move |m| Ok((m.key.as_bytes(), files.encode(m.value.as_ref())?))))
            },
            |_| Ok(()),
        )?;
        view.shards = shards;
        Ok(view)
    }

    fn build_layer<K, I>(
        &self,
        kind: LayerKind,
        checkpoint_reserve: u64,
        entries: impl Fn() -> Result<I, EngineError>,
    ) -> Result<Arc<ChargedLayer>, EngineError>
    where
        K: AsRef<[u8]>,
        I: Iterator<Item = Result<(K, Value), EngineError>>,
    {
        let mut count = 0u64;
        let mut key_bytes = 0u64;
        let mut fixed = true;
        for entry in entries()? {
            let (key, _) = entry?;
            let bytes = key.as_ref();
            count = count
                .checked_add(1)
                .ok_or_else(|| corrupt("exact layer count overflow"))?;
            key_bytes = key_bytes
                .checked_add(bytes.len() as u64)
                .ok_or_else(|| corrupt("exact key bytes overflow"))?;
            fixed &= bytes.len() == 16;
        }
        let layout = if fixed {
            KeyLayout::Fixed16
        } else {
            KeyLayout::Variable
        };
        let bound = Layer::build_bound(layout, count, key_bytes)?;
        let reservation =
            self.resources
                .reserve(&self.identity, bound, kind, checkpoint_reserve)?;
        let mut stream_err: Option<EngineError> = None;
        let mut iter = entries()?;
        let input = iter::from_fn(|| {
            if stream_err.is_some() {
                return None;
            }
            match iter.next() {
                Some(Ok(item)) => Some(item),
                Some(Err(err)) => {
                    stream_err = Some(err);
                    None
                }
                None => None,
            }
        });
        #[cfg(test)]
        let input = input.inspect(|_| {
            if kind == LayerKind::Tier {
                super::crash_tests::tier_entry();
            }
        });
        let map = Layer::build(layout, input);
        if let Some(err) = stream_err {
            return Err(err);
        }
        if map.construction_peak() > bound {
            return Err(corrupt(
                "exact construction allocation exceeded reservation",
            ));
        }
        reservation.finish(map.bytes(), map.construction_peak())?;
        Ok(Arc::new(ChargedLayer {
            map,
            _charge: reservation,
        }))
    }
}
impl ExactDirectory for BbtreeDirectory {
    fn identity(&self) -> &TableHistory {
        &self.identity
    }

    fn generation(&self) -> Generation {
        self.generation
    }

    fn lookup_batch(
        &self,
        keys: &[EncodedKey],
        output_bytes: u64,
    ) -> Result<Vec<Option<ExactLocation>>, EngineError> {
        let required = keys
            .len()
            .checked_mul(size_of::<Option<ExactLocation>>() + size_of::<Option<Value>>())
            .ok_or(EngineError::ResourceExhausted {
                resource: "exact PK results",
            })? as u64;
        if required > output_bytes
            || keys.len() > u32::MAX as usize
            || self.shards.len() > u32::MAX as usize
        {
            return Err(EngineError::ResourceExhausted {
                resource: "exact PK results",
            });
        }
        // Readers and indexers can share this view. Scratch belongs to one call.
        const STACK: usize = 32;
        let mut stack_values = [None; STACK];
        let mut stack_routes = [(0u32, 0u32); STACK];
        let (mut heap_values, mut heap_routes);
        let (values, routes) = if keys.len() <= STACK {
            (
                &mut stack_values[..keys.len()],
                &mut stack_routes[..keys.len()],
            )
        } else {
            heap_values = vec![None; keys.len()];
            heap_routes = vec![(0, 0); keys.len()];
            (heap_values.as_mut_slice(), heap_routes.as_mut_slice())
        };
        let mut routed = 0;
        for (index, key) in keys.iter().enumerate() {
            let value = self
                .deltas
                .iter()
                .rev()
                .find_map(|layer| layer.map.get(key.as_bytes()))
                .or_else(|| {
                    self.tier
                        .as_ref()
                        .and_then(|layer| layer.map.get(key.as_bytes()))
                });
            if let Some(value) = value {
                values[index] = Some(*value);
                continue;
            }
            let shard = self
                .shards
                .partition_point(|shard| shard.lower.as_slice() <= key.as_bytes());
            if shard > 0 {
                routes[routed] = ((shard - 1) as u32, index as u32);
                routed += 1;
            }
        }
        let routes = &mut routes[..routed];
        routes.sort_unstable_by_key(|&(shard, _)| shard);
        for group in routes.chunk_by(|a, b| a.0 == b.0) {
            self.shards[group[0].0 as usize].lookup_group(group, |i| keys[i].as_bytes(), values)?;
        }
        let mut remaining = output_bytes - required;
        let mut result = Vec::with_capacity(keys.len());
        for value in values {
            let location = value
                .as_ref()
                .map(|value| self.files.decode(value, remaining))
                .transpose()?
                .flatten();
            if let Some(location) = &location {
                let bytes =
                    (location.file.cluster_min().len() + location.file.file_id().len()) as u64;
                remaining = remaining
                    .checked_sub(bytes)
                    .ok_or(EngineError::ResourceExhausted {
                        resource: "exact PK results",
                    })?;
            }
            result.push(location);
        }
        Ok(result)
    }

    fn scan_prefix<'a>(&'a self, prefix: &'a [u8], entry_bytes: u64) -> ExactEntries<'a> {
        super::scan::open(
            &self.shards,
            self.tier
                .iter()
                .chain(self.deltas.iter())
                .map(|layer| &layer.map),
            &self.files,
            prefix,
            entry_bytes,
        )
    }

    fn batch_upsert(
        &self,
        generation: Generation,
        mutations: &[ExactMutation],
    ) -> Result<Arc<dyn ExactDirectory>, EngineError> {
        Ok(Arc::new(self.updated(generation, mutations)?))
    }
}

impl BbtreeDirectory {
    pub(crate) fn updated(
        &self,
        generation: Generation,
        mutations: &[ExactMutation],
    ) -> Result<Self, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(EngineError::Conflict {
                reason: "exact successor generation".into(),
            });
        }
        let mut files = self.files.clone();
        // Stable input order is reduced before physical sorting.
        let mut winners = BTreeMap::new();
        for mutation in mutations {
            winners.insert(
                mutation.key.as_bytes(),
                files.encode(mutation.value.as_ref())?,
            );
        }
        let delta = self.build_layer(LayerKind::Delta, 0, || {
            Ok(winners.iter().map(|(key, value)| Ok((*key, *value))))
        })?;
        let (tier, mut deltas) = if self.deltas.len() == EXACT_L0_LAYERS {
            // Merge only existing L0 into T; the incoming generation remains L0.
            (
                Some(self.build_layer(LayerKind::Tier, 0, || Ok(self.merged_layers().map(Ok)))?),
                Vec::new(),
            )
        } else {
            (self.tier.clone(), self.deltas.clone())
        };
        deltas.push(delta);
        Ok(Self {
            remote: self.remote.clone(),
            identity: self.identity.clone(),
            generation,
            shards: self.shards.clone(),
            tier,
            deltas,
            files,
            resources: self.resources.clone(),
            directory: self.directory.clone(),
        })
    }

    /// Stream strictly ordered, duplicate-free mutations into a new L0 delta
    /// without materializing all mutations in an intermediate map.
    pub(crate) fn updated_stream(
        &self,
        generation: Generation,
        checkpoint_reserve: u64,
        mutations: &crate::directory::change_run::PkChangeRun,
    ) -> Result<Self, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(EngineError::Conflict {
                reason: "exact successor generation".into(),
            });
        }
        let mut files = self.files.clone();
        for item in mutations.iter()? {
            let mutation = item?;
            let _ = files.encode(mutation.value.as_ref())?;
        }
        let delta = self.build_layer(LayerKind::Delta, checkpoint_reserve, || {
            let mut encoder = files.clone();
            Ok(mutations.iter()?.map(move |item| {
                let mutation = item?;
                let value = encoder.encode(mutation.value.as_ref())?;
                Ok((mutation.key.as_bytes().to_vec(), value))
            }))
        })?;
        let (tier, mut deltas) = if self.deltas.len() == EXACT_L0_LAYERS {
            (
                Some(self.build_layer(LayerKind::Tier, checkpoint_reserve, || {
                    Ok(self.merged_layers().map(Ok))
                })?),
                Vec::new(),
            )
        } else {
            (self.tier.clone(), self.deltas.clone())
        };
        deltas.push(delta);
        Ok(Self {
            remote: self.remote.clone(),
            identity: self.identity.clone(),
            generation,
            shards: self.shards.clone(),
            tier,
            deltas,
            files,
            resources: self.resources.clone(),
            directory: self.directory.clone(),
        })
    }

    pub(super) fn restored(
        identity: TableHistory,
        generation: Generation,
        directory: PathBuf,
        resources: Arc<ExactResources>,
        files: Files,
        restored_shards: Vec<(Arc<Shard>, Arc<ObjectRef>)>,
        mut remote: Remote,
    ) -> Self {
        let mut shards = Vec::with_capacity(restored_shards.len());
        let mut stored = Vec::with_capacity(restored_shards.len());
        for (local, object) in restored_shards {
            shards.push(local.clone());
            stored.push(StoredShard { local, object });
        }
        remote.shards = stored;
        Self {
            remote,
            identity,
            generation,
            shards,
            tier: None,
            deltas: Vec::new(),
            files,
            resources,
            directory,
        }
    }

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
        let (shards, counts) = rewrite_shards(
            &self.shards,
            &self.directory,
            &self.resources,
            None,
            || Ok(self.merged_layers().map(|(k, v)| Ok((Cow::Borrowed(k), v)))),
            before_write,
        )?;
        Ok(LocalRewrite {
            directory: Self {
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

    /// The checkpoint already owns and budgets the ordered mutations. Merge
    /// them directly when another in-memory layer cannot be admitted.
    #[cfg(test)]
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
        let (shards, counts) = rewrite_shards(
            &self.shards,
            &self.directory,
            &self.resources,
            None,
            || {
                let mut merged = Merge::new(
                    self.merged_layers().map(|(k, v)| (Cow::Borrowed(k), v)),
                    entries.iter().map(|(k, v)| (Cow::Borrowed(*k), *v)),
                );
                Ok(iter::from_fn(move || merged.next_entry().map(Ok)))
            },
            |_| Ok(()),
        )?;
        Ok(LocalRewrite {
            directory: Self {
                remote: self.remote.clone(),
                identity: self.identity.clone(),
                generation,
                shards,
                tier: None,
                deltas: Vec::new(),
                files,
                resources: self.resources.clone(),
                directory: self.directory.clone(),
            },
            counts,
        })
    }

    /// Stream strictly ordered mutations directly into shard rewrites without
    /// materializing all keys in memory.
    pub(crate) fn rewrite_updated_stream(
        &self,
        generation: Generation,
        mutations: &crate::directory::change_run::PkChangeRun,
        mut index: persist::IndexBudget,
    ) -> Result<LocalRewrite, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(EngineError::Conflict {
                reason: "exact rewrite successor".into(),
            });
        }
        let mut files = self.files.clone();
        for item in mutations.iter()? {
            let mutation = item?;
            let _ = files.encode(mutation.value.as_ref())?;
        }
        for object in self.remote.references() {
            index.object_bytes = index.object_bytes.max(object.object_bytes());
        }
        let source = files.clone();
        let (shards, counts) = rewrite_shards(
            &self.shards,
            &self.directory,
            &self.resources,
            Some((&mut files, index)),
            || {
                let mut encoder = source.clone();
                let mut stream = mutations.iter()?;
                let mut base = self
                    .merged_layers()
                    .map(|(k, v)| (Cow::Borrowed(k), v))
                    .peekable();
                let next_change = stream.next().transpose()?.map(|m| {
                    let v = encoder.encode(m.value.as_ref());
                    v.map(|v| (Cow::<[u8]>::Owned(m.key.as_bytes().to_vec()), v))
                });
                let mut next_change = next_change.transpose()?;
                Ok(iter::from_fn(move || {
                    match (base.peek(), next_change.as_ref()) {
                        (Some((b, _)), Some((c, _))) if b.as_ref() < c.as_ref() => {
                            base.next().map(Ok)
                        }
                        (Some((b, _)), Some((c, _))) => {
                            if b.as_ref() == c.as_ref() {
                                base.next();
                            }
                            let out = next_change.take();
                            match stream.next() {
                                Some(Ok(m)) => match encoder.encode(m.value.as_ref()) {
                                    Ok(v) => {
                                        next_change =
                                            Some((Cow::Owned(m.key.as_bytes().to_vec()), v));
                                    }
                                    Err(e) => return Some(Err(e)),
                                },
                                Some(Err(e)) => return Some(Err(e)),
                                None => {}
                            }
                            out.map(Ok)
                        }
                        (Some(_), None) => base.next().map(Ok),
                        (None, Some(_)) => {
                            let out = next_change.take();
                            match stream.next() {
                                Some(Ok(m)) => match encoder.encode(m.value.as_ref()) {
                                    Ok(v) => {
                                        next_change =
                                            Some((Cow::Owned(m.key.as_bytes().to_vec()), v));
                                    }
                                    Err(e) => return Some(Err(e)),
                                },
                                Some(Err(e)) => return Some(Err(e)),
                                None => {}
                            }
                            out.map(Ok)
                        }
                        (None, None) => None,
                    }
                }))
            },
            |_| Ok(()),
        )?;
        Ok(LocalRewrite {
            directory: Self {
                remote: self.remote.clone(),
                identity: self.identity.clone(),
                generation,
                shards,
                tier: None,
                deltas: Vec::new(),
                files,
                resources: self.resources.clone(),
                directory: self.directory.clone(),
            },
            counts,
        })
    }

    pub(crate) fn snapshot_bytes(
        &self,
        checkpoint: u64,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, EngineError> {
        persist::snapshot_bytes(
            &self.identity,
            self.generation,
            checkpoint,
            &self.remote.shards,
            &self.files,
            caps,
        )
    }

    #[cfg(test)]
    pub(crate) fn shard_payload(&self, index: usize) -> &[u8] {
        self.shards[index].bytes()
    }

    pub(crate) fn shard_mapping(&self, index: usize) -> super::MappedShard {
        super::MappedShard::new(self.shards[index].clone())
    }

    #[cfg(test)]
    pub(crate) fn test_multi_shard(path: &std::path::Path, shard_count: usize) -> Self {
        let resources = ExactResources::new(crate::common::config::ExactConfig::default()).unwrap();
        let identity = TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        };
        let mut dir = Self::empty(identity, Generation(1), path.into(), resources);
        let mut ordinal = 0_u64;
        for _ in 0..shard_count {
            let mut entries = Vec::with_capacity(8);
            for _ in 0..8 {
                let mut key = vec![1_u8, 3_u8];
                key.extend_from_slice(&ordinal.to_be_bytes());
                let loc = ExactLocation {
                    stamp: crate::common::identity::MutationStamp {
                        csn: 1,
                        mutation_ordinal: ordinal,
                    },
                    file: crate::format::page::FileKey::new(vec![0], "f0".into()).unwrap(),
                    ordinal,
                };
                entries.push((key, dir.files.encode(Some(&loc)).unwrap()));
                ordinal += 1;
            }
            dir.shards
                .push(dir.resources.build_shard(path, &entries).unwrap());
        }
        dir
    }

    pub(crate) fn shard_objects(&self) -> impl Iterator<Item = (usize, Option<Arc<ObjectRef>>)> {
        let known: HashMap<_, _> = self
            .remote
            .shards
            .iter()
            .map(|old| (Arc::as_ptr(&old.local) as usize, old.object.clone()))
            .collect();
        self.shards
            .iter()
            .enumerate()
            .map(move |(index, shard)| (index, known.get(&(Arc::as_ptr(shard) as usize)).cloned()))
    }

    pub(crate) fn bind_shards(&mut self, objects: Vec<Arc<ObjectRef>>) -> Result<(), EngineError> {
        if objects.len() != self.shards.len() {
            return Err(failure::corrupt("PK uploaded shard count"));
        }
        self.remote.shards = self
            .shards
            .iter()
            .cloned()
            .zip(objects)
            .map(|(local, object)| StoredShard { local, object })
            .collect();
        Ok(())
    }

    pub(in crate::directory) fn replay_limit(&self) -> u64 {
        self.resources.replay_limit()
    }

    pub(in crate::directory) fn snapshot_children(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.remote.shards.iter().map(|shard| &shard.object)
    }

    pub(in crate::directory) fn carried(&self) -> Result<Self, EngineError> {
        let parent = self.generation.0;
        let generation = parent
            .checked_add(1)
            .ok_or_else(|| failure::corrupt("PK generation exhausted"))?;
        let mut next = self.clone();
        next.generation = Generation(generation);
        let ranges = &mut next.remote.carried_generations;
        match ranges.last_mut() {
            Some((_, end)) if *end == parent => *end = generation,
            _ => ranges.push((generation, generation)),
        }
        Ok(next)
    }

    pub(in crate::directory) fn snapshot_uploaded(
        &mut self,
        index: Arc<ObjectRef>,
        delta: Arc<ObjectRef>,
    ) {
        self.remote.snapshot = Some(index);
        self.remote.snapshot_generation = self.generation.0;
        self.remote.deltas.clear();
        self.remote.carried_generations.clear();
        self.remote.covered_delta = Some(delta);
    }

    pub(in crate::directory) fn delta_uploaded(&mut self, delta: Arc<ObjectRef>) {
        self.remote.covered_delta = None;
        self.remote.deltas.push(delta);
    }

    pub(in crate::directory) fn remote_references(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.remote.references()
    }

    pub(in crate::directory) fn remote_snapshot(&self) -> Option<Arc<ObjectRef>> {
        self.remote.snapshot.clone()
    }

    pub(in crate::directory) fn remote_metadata(&self) -> &Remote {
        &self.remote
    }

    #[cfg(test)]
    pub(crate) fn remote_for_test(&self) -> &Remote {
        &self.remote
    }

    pub(super) fn merged_layers(&self) -> Merged<'_> {
        Merged {
            layers: self
                .tier
                .iter()
                .chain(self.deltas.iter())
                .map(|layer| layer.map.iter().peekable())
                .collect(),
        }
    }
}
type LayerIter<'a> =
    std::iter::Peekable<Box<dyn Iterator<Item = (&'a [u8], &'a Value)> + Send + 'a>>;
pub(super) struct Merged<'a> {
    layers: Vec<LayerIter<'a>>,
}
impl<'a> Iterator for Merged<'a> {
    type Item = (&'a [u8], Value);

    fn next(&mut self) -> Option<Self::Item> {
        let mut smallest: Option<&'a [u8]> = None;
        for layer in &mut self.layers {
            if let Some((key, _)) = layer.peek()
                && smallest.is_none_or(|smallest| *key < smallest)
            {
                smallest = Some(key);
            }
        }
        let key = smallest?;
        let mut value = None;
        for layer in &mut self.layers {
            if layer.peek().is_some_and(|(candidate, _)| *candidate == key) {
                value = layer.next().map(|(_, value)| *value);
            }
        }
        value.map(|value| (key, value))
    }
}
fn corrupt(reason: &str) -> EngineError {
    EngineError::Corruption {
        reason: reason.into(),
    }
}
