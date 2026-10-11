//! Private ordered upserts and immutable, complete index generations.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use imbl::OrdMap;

use super::{EncodedKey, KeyCodec, PostingPage, RowKeys};
use crate::api::EngineError;
use crate::common::config::{SchemaLimits, WriteConfig};
use crate::common::identity::VersionStamp;
use crate::common::schema::{FieldPath, KeyId, TableDef};
use crate::wal::{MutationKind, RecordBody};
use crate::write::RunPin;

/// A memory location, meaningful only in the containing history. Never a file ordinal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MemRef {
    pub run: crate::common::identity::RunId,
    pub revision: u64,
    pub row: u64,
}
/// A page in a single raw revision's Arrow payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemPageId {
    pub run: crate::common::identity::RunId,
    pub revision: u64,
    pub page: u64,
}
#[derive(Clone, Debug)]
pub struct TailVersion {
    pub stamp: VersionStamp,
    pub kind: MutationKind,
    pub location: Option<MemRef>,
    pub keys: Option<Arc<RowKeys>>,
    rows: u64,
    cost: u64,
}
pub type OrderedRoot = OrdMap<(EncodedKey, EncodedKey), Arc<TailVersion>>;
pub type FieldRoot = OrdMap<EncodedKey, OrdMap<MemPageId, Arc<PostingPage>>>;

/// Immutable roots. All access paths describe the same complete revision prefix.
#[derive(Clone, Default)]
pub struct IndexSnapshot {
    pub(crate) primary: OrdMap<EncodedKey, Arc<TailVersion>>,
    ordered: OrdMap<KeyId, OrderedRoot>,
    aliases: BTreeMap<KeyId, KeyId>,
    fields: OrdMap<FieldPath, FieldRoot>,
    pub(crate) estimated_bytes: u64,
}
impl IndexSnapshot {
    pub(crate) fn empty(def: &TableDef) -> Self {
        let mut physical = BTreeMap::new();
        let mut aliases = BTreeMap::new();
        for key in def.keys() {
            let id = *physical.entry(key.fields.clone()).or_insert(key.id);
            aliases.insert(key.id, id);
        }
        // encode_row's timeline includes the full PK. Compare that exact tuple.
        let mut timeline = Vec::new();
        if let Some(id) = def.partition_key() {
            timeline.extend(
                def.keys()
                    .iter()
                    .find(|k| k.id == id)
                    .unwrap()
                    .fields
                    .clone(),
            );
        }
        for id in [def.sort_key(), def.primary_key()] {
            timeline.extend(
                def.keys()
                    .iter()
                    .find(|k| k.id == id)
                    .unwrap()
                    .fields
                    .clone(),
            );
        }
        aliases.insert(0, *physical.get(&timeline).unwrap_or(&0));
        let ordered = aliases.values().map(|id| (*id, OrdMap::new())).collect();
        Self {
            aliases,
            ordered,
            ..Self::default()
        }
    }

    pub fn primary(&self) -> &OrdMap<EncodedKey, Arc<TailVersion>> {
        &self.primary
    }

    pub fn ordered(&self, key: KeyId) -> Option<&OrderedRoot> {
        self.aliases.get(&key).and_then(|id| self.ordered.get(id))
    }

    pub fn physical_path(&self, key: KeyId) -> Option<KeyId> {
        self.aliases.get(&key).copied()
    }

    pub fn field(&self, path: &FieldPath) -> Option<&FieldRoot> {
        self.fields.get(path)
    }
}

type DirtyId = (FieldPath, EncodedKey, MemPageId);
struct Builder {
    roots: IndexSnapshot,
    dirty: HashMap<DirtyId, PostingPage>,
    work: u64,
    limit: u64,
}
impl Builder {
    fn charge(&mut self, bytes: u64) -> Result<(), EngineError> {
        self.work = self.work.saturating_add(bytes);
        if self.work > self.limit {
            return Err(EngineError::ResourceExhausted {
                resource: "index workspace",
            });
        }
        Ok(())
    }

    fn memberships(&mut self, version: &Arc<TailVersion>, insert: bool) -> Result<(), EngineError> {
        let Some(keys) = &version.keys else {
            return Ok(());
        };
        let location = version
            .location
            .ok_or_else(|| corrupt("missing memory location"))?;
        for (id, tuple) in keys
            .named
            .iter()
            .chain(std::iter::once(&(0, keys.timeline.clone())))
        {
            let physical = self.roots.aliases[id];
            // Aliases reuse the canonical tuple's physical root.
            if physical != *id {
                continue;
            }
            let root = self.roots.ordered.entry(physical).or_default();
            let key = (tuple.clone(), keys.primary.clone());
            if insert {
                root.insert(key, version.clone());
            } else {
                root.remove(&key);
            }
        }
        for (path, value) in &keys.fields {
            let page_id = MemPageId {
                run: location.run,
                revision: location.revision,
                page: location.row / 65_536,
            };
            let id = (path.clone(), value.clone(), page_id);
            if !self.dirty.contains_key(&id) {
                // One page copy per turn, including repeated replacements.
                let previous = self
                    .roots
                    .fields
                    .get(path)
                    .and_then(|f| f.get(value))
                    .and_then(|p| p.get(&page_id))
                    .cloned();
                self.charge(previous.as_ref().map_or(256, |p| {
                    (p.cardinality().saturating_mul(4) + 256).min(16_640)
                }))?;
                let page = match previous {
                    Some(page) => page.as_ref().clone(),
                    None => {
                        PostingPage::empty_for(version.rows, page_id.page).map_err(index_error)?
                    }
                };
                self.dirty.insert(id.clone(), page);
            }
            self.dirty
                .get_mut(&id)
                .unwrap()
                .set_member(location.row % 65_536, insert)
                .map_err(index_error)?;
        }
        Ok(())
    }

    fn finish(mut self) -> IndexSnapshot {
        for ((path, value, page_id), page) in self.dirty {
            let field = self.roots.fields.entry(path.clone()).or_default();
            let pages = field.entry(value.clone()).or_default();
            if page.cardinality() == 0 {
                pages.remove(&page_id);
            } else {
                pages.insert(page_id, Arc::new(page));
            }
            if pages.is_empty() {
                field.remove(&value);
            }
            if field.is_empty() {
                self.roots.fields.remove(&path);
            }
        }
        self.roots
    }
}
pub(crate) struct Built {
    pub roots: IndexSnapshot,
    pub through: u64,
    pub revisions: usize,
    pub rows: u64,
    pub bytes: u64,
    pub cpu: Duration,
    pub overrun: bool,
}
pub(crate) fn build(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
) -> Result<Built, EngineError> {
    build_mode(previous, def, pin, config, stopped, false)
}
#[cfg(test)]
pub(crate) fn build_reduced(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
) -> Result<Built, EngineError> {
    build_mode(previous, def, pin, config, || false, true)
}
fn build_mode(
    previous: &IndexSnapshot,
    def: &TableDef,
    pin: &RunPin,
    config: &WriteConfig,
    stopped: impl Fn() -> bool,
    reduce: bool,
) -> Result<Built, EngineError> {
    let start = Instant::now();
    let mut builder = Builder {
        roots: previous.clone(),
        dirty: HashMap::new(),
        work: previous.estimated_bytes,
        limit: config.index_workspace_bytes,
    };
    let codec = KeyCodec::new(&SchemaLimits::default());
    let mut through = pin.interval().0;
    let mut revisions = 0;
    let mut rows = 0;
    let mut bytes: u64 = 0;
    for raw in pin.records() {
        let record = &raw.record;
        if record.revision != through + 1 || record.schema_version != def.schema_version() {
            return Err(corrupt("index input revision/schema gap"));
        }
        let size = raw.logical_bytes();
        if revisions > 0
            && (revisions >= config.index_max_revisions
                || bytes.saturating_add(size) > config.index_max_input_bytes
                || start.elapsed() >= config.index_cpu_budget)
        {
            break;
        }
        builder.charge(size)?;
        if stopped() {
            return Err(EngineError::Closed);
        }
        match &record.body {
            RecordBody::Schema { definition } => {
                if serde_json::to_value(def).map_err(index_error)? != definition.definition {
                    return Err(corrupt("unsupported index schema transition"));
                }
            }
            RecordBody::Data {
                mutations, payload, ..
            } => {
                let bound = payload
                    .as_ref()
                    .map(|b| codec.bind(def, b))
                    .transpose()
                    .map_err(key_error)?;
                // Test-only candidate: one complete revision is a schema-compatible span.
                // Production always takes the sequential path. Every row is still validated.
                let mut finals = HashMap::new();
                if reduce {
                    for (ordinal, mutation) in mutations.iter().enumerate() {
                        builder.charge(mutation.primary_key.len() as u64 + 64)?;
                        finals.insert(mutation.primary_key.as_slice(), ordinal);
                    }
                }
                for (ordinal, mutation) in mutations.iter().enumerate() {
                    if ordinal % 256 == 0 && stopped() {
                        return Err(EngineError::Closed);
                    }
                    let stamp = VersionStamp {
                        revision: record.revision,
                        mutation_ordinal: ordinal as u64,
                    };
                    let primary = EncodedKey::from_record(&mutation.primary_key)?;
                    let keys = if mutation.kind == MutationKind::Put {
                        let key = bound
                            .as_ref()
                            .ok_or_else(|| corrupt("missing index payload"))?
                            .encode_row_bounded(
                                mutation
                                    .payload_row
                                    .ok_or_else(|| corrupt("missing payload ordinal"))?,
                                usize::try_from(builder.limit.saturating_sub(builder.work) / 8)
                                    .unwrap_or(usize::MAX),
                            )
                            .map_err(key_error)?;
                        if key.primary != primary {
                            return Err(corrupt("index PK differs from decided mutation"));
                        }
                        Some(Arc::new(key))
                    } else {
                        None
                    };
                    if builder
                        .roots
                        .primary
                        .get(&primary)
                        .is_some_and(|old| stamp <= old.stamp)
                    {
                        return Err(corrupt("non-increasing mutation stamp"));
                    }
                    rows += 1;
                    if reduce && finals.get(mutation.primary_key.as_slice()) != Some(&ordinal) {
                        continue;
                    }
                    let cost = 512
                        + mutation.primary_key.len() as u64 * 8
                        + keys.as_ref().map_or(0, |k| {
                            k.named
                                .iter()
                                .map(|(_, k)| k.as_bytes().len() as u64 * 8 + 256)
                                .sum::<u64>()
                                + k.fields
                                    .iter()
                                    .map(|(_, k)| k.as_bytes().len() as u64 * 8 + 256)
                                    .sum::<u64>()
                        });
                    builder.charge(cost)?;
                    if let Some(old) = builder.roots.primary.get(&primary).cloned() {
                        if stamp <= old.stamp {
                            return Err(corrupt("non-increasing mutation stamp"));
                        }
                        builder.memberships(&old, false)?;
                        builder.roots.estimated_bytes =
                            builder.roots.estimated_bytes.saturating_sub(old.cost);
                    }
                    builder.roots.estimated_bytes =
                        builder.roots.estimated_bytes.saturating_add(cost);
                    let version = Arc::new(TailVersion {
                        stamp,
                        kind: mutation.kind,
                        location: mutation.payload_row.map(|row| MemRef {
                            run: raw.run,
                            revision: record.revision,
                            row,
                        }),
                        keys,
                        rows: payload.as_ref().map_or(0, |b| b.num_rows() as u64),
                        cost,
                    });
                    builder.memberships(&version, true)?;
                    builder.roots.primary.insert(primary, version);
                }
            }
        }
        through = record.revision;
        revisions += 1;
        bytes = bytes.saturating_add(size);
    }
    let roots = builder.finish();
    let cpu = start.elapsed();
    Ok(Built {
        roots,
        through,
        revisions,
        rows,
        bytes,
        cpu,
        overrun: bytes > config.index_max_input_bytes || cpu > config.index_cpu_budget,
    })
}
fn corrupt(reason: &str) -> EngineError {
    EngineError::Corruption {
        reason: reason.into(),
    }
}
fn index_error(error: impl std::fmt::Display) -> EngineError {
    corrupt(&error.to_string())
}

fn key_error(error: super::KeyError) -> EngineError {
    match error {
        super::KeyError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "index key workspace",
        },
        super::KeyError::Unsupported(_) => EngineError::Unsupported {
            operation: "index key type",
        },
        error => index_error(error),
    }
}
