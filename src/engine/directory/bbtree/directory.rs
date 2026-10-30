//! Immutable shard/T/L0 views. Only the publication owner installs a candidate.
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use super::budget::{ExactResources, LayerKind, Reservation};
use super::layer::Layer;
use super::shard::{KeyLayout, Shard, Value};
use super::value::Files;
use crate::common::config::{EXACT_L0_LAYERS, EXACT_SHARD_ENTRIES};
use crate::common::identity::LogIdentity;
use crate::directory::{ExactDirectory, ExactEntries, ExactLocation, ExactMutation, Generation};
use crate::domain::error::EngineError;
use crate::domain::key::EncodedKey;

pub(super) struct ChargedLayer {
    pub map: Layer,
    _charge: Reservation,
}
/// A fixed complete view. Arc ownership pins every layer and local shard.
#[derive(Clone)]
pub struct BbtreeDirectory {
    pub(in crate::directory) remote: super::persist::Remote,
    pub(super) identity: LogIdentity,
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
        identity: LogIdentity,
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
        identity: LogIdentity,
        generation: Generation,
        directory: PathBuf,
        resources: Arc<ExactResources>,
        entries: &[ExactMutation],
    ) -> Result<Self, EngineError> {
        let mut view = Self::empty(identity, generation, directory, resources);
        if entries.windows(2).any(|pair| pair[0].key >= pair[1].key) {
            return Err(corrupt("exact initial keys must be strictly ordered"));
        }
        for chunk in entries.chunks(EXACT_SHARD_ENTRIES) {
            let mut encoded = Vec::with_capacity(chunk.len());
            for mutation in chunk {
                if mutation.value.is_none() {
                    return Err(corrupt("tombstone in initial live shards"));
                }
                encoded.push((
                    mutation.key.as_bytes().to_vec(),
                    view.files.encode(mutation.value.as_ref())?,
                ));
            }
            if let (Some(previous), Some((first, _))) = (view.shards.last(), encoded.first())
                && previous.lower.as_slice() >= first.as_slice()
            {
                return Err(corrupt("exact shard boundary order"));
            }
            view.shards.push(Shard::build(
                &view.directory,
                &encoded,
                &view.resources.local_files,
            )?);
        }
        Ok(view)
    }

    fn build_layer<'a, I: Iterator<Item = (&'a [u8], Value)>>(
        &self,
        kind: LayerKind,
        entries: impl Fn() -> I,
    ) -> Result<Arc<ChargedLayer>, EngineError> {
        let mut count = 0u64;
        let mut key_bytes = 0u64;
        let mut fixed = true;
        for (key, _) in entries() {
            count = count
                .checked_add(1)
                .ok_or_else(|| corrupt("exact layer count overflow"))?;
            key_bytes = key_bytes
                .checked_add(key.len() as u64)
                .ok_or_else(|| corrupt("exact key bytes overflow"))?;
            fixed &= key.len() == 16;
        }
        let layout = if fixed {
            KeyLayout::Fixed16
        } else {
            KeyLayout::Variable
        };
        let bound = Layer::build_bound(layout, count, key_bytes)?;
        let reservation = self.resources.reserve(&self.identity, bound, kind)?;
        let input = entries();
        #[cfg(test)]
        let input = input.inspect(|_| {
            if kind == LayerKind::Tier {
                super::crash_tests::tier_entry();
            }
        });
        let map = Layer::build(layout, input);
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
    fn identity(&self) -> &LogIdentity {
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
        if required > output_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "exact PK results",
            });
        }
        let mut values = vec![None; keys.len()];
        let mut pending: BTreeMap<usize, Vec<usize>> = BTreeMap::new();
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
                pending.entry(shard - 1).or_default().push(index);
            }
        }
        for (shard, positions) in pending {
            let keys: Vec<_> = positions
                .iter()
                .map(|position| keys[*position].as_bytes())
                .collect();
            for (position, value) in positions.into_iter().zip(self.shards[shard].lookup(&keys)?) {
                values[position] = value;
            }
        }
        let mut remaining = output_bytes - required;
        values
            .into_iter()
            .map(|value| {
                let location = value
                    .as_ref()
                    .map(|value| self.files.decode(value, remaining))
                    .transpose()?
                    .flatten();
                if let Some(location) = &location {
                    let bytes =
                        (location.file.cluster_min().len() + location.file.file_id().len()) as u64;
                    remaining =
                        remaining
                            .checked_sub(bytes)
                            .ok_or(EngineError::ResourceExhausted {
                                resource: "exact PK results",
                            })?;
                }
                Ok(location)
            })
            .collect()
    }

    fn scan_prefix<'a>(&'a self, prefix: &'a [u8], entry_bytes: u64) -> ExactEntries<'a> {
        super::scan::open(self, prefix, entry_bytes)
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
        let delta = self.build_layer(LayerKind::Delta, || {
            winners.iter().map(|(key, value)| (*key, *value))
        })?;
        let (tier, mut deltas) = if self.deltas.len() == EXACT_L0_LAYERS {
            // Merge only existing L0 into T; the incoming generation remains L0.
            (
                Some(self.build_layer(LayerKind::Tier, || self.merged_layers())?),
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
