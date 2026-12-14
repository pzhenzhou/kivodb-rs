//! Permission-checked SQL templates. Only immutable logical state enters the cache.
mod template;

use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use foyer::{Cache, LruConfig};

pub(in crate::query) use self::template::Template;
use crate::common::identity::LogIdentity;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;

const ENTRIES: usize = 64;
const SQL_BYTES: usize = 16 * 1024;

#[derive(Eq, PartialEq)]
struct Key {
    identity: LogIdentity,
    fingerprint: [u8; 32],
    sql: String,
    hash: u64,
}

impl Hash for Key {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u64(self.hash);
    }
}

#[must_use]
pub(in crate::query) struct Borrow {
    pub template: Template,
    _charge: Charge,
}

#[must_use]
struct Charge {
    weight: usize,
    used: Arc<AtomicUsize>,
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.used.fetch_sub(self.weight, Ordering::Release);
    }
}

pub(in crate::query) struct Miss {
    key: Arc<Key>,
    generation: u64,
    pub(super) capacity: usize,
}

pub(in crate::query) enum Lookup {
    Hit(Arc<Borrow>),
    Miss(Miss),
    Bypass,
}

// A miss first asks foyer for a weighted entry. The query publishes its template
// only after retired templates have released their charges.
struct CachedPlan {
    key: Arc<Key>,
    weight: usize,
    value: OnceLock<Arc<Borrow>>,
}

struct TableRegistry {
    generation: u64,
    // Foyer selects victims. These references support table invalidation and
    // keep the plans alive until the publisher can drop them outside the lock.
    residents: Vec<Arc<CachedPlan>>,
}

struct Store {
    cache: Cache<Arc<Key>, Arc<CachedPlan>>,
    registry: Mutex<TableRegistry>,
    used: Arc<AtomicUsize>,
}

impl Store {
    fn lock(&self) -> Result<MutexGuard<'_, TableRegistry>, EngineError> {
        self.registry
            .lock()
            .map_err(|_| EngineError::ComponentFailed {
                component: "query plan cache",
                reason: "table registry lock poisoned".into(),
            })
    }
}

pub(in crate::query) struct PlanCache {
    hash: RandomState,
    store: Option<Store>,
}

impl PlanCache {
    pub(in crate::query) fn new(capacity: usize) -> Self {
        Self {
            hash: RandomState::new(),
            store: (capacity > 0).then(|| Store {
                cache: Cache::builder(capacity)
                    .with_shards(1)
                    .with_eviction_config(LruConfig {
                        high_priority_pool_ratio: 1.0,
                    })
                    .with_weighter(|_: &Arc<Key>, entry: &Arc<CachedPlan>| entry.weight)
                    .build(),
                registry: Mutex::new(TableRegistry {
                    generation: 0,
                    residents: Vec::with_capacity(ENTRIES),
                }),
                used: Arc::default(),
            }),
        }
    }

    pub(in crate::query) fn lookup(
        &self,
        table: &TableDef,
        sql: &str,
    ) -> Result<Lookup, EngineError> {
        let Some(store) = &self.store else {
            return Ok(Lookup::Bypass);
        };
        if sql.len() > SQL_BYTES {
            return Ok(Lookup::Bypass);
        }
        let key = Arc::new(Key {
            identity: table.identity().clone(),
            fingerprint: *table.fingerprint(),
            sql: sql.to_owned(),
            hash: self
                .hash
                .hash_one((table.identity(), table.fingerprint(), sql)),
        });
        let registry = store.lock()?;
        if let Some(entry) = store.cache.get(&key)
            && let Some(borrow) = entry.value().value.get()
        {
            return Ok(Lookup::Hit(borrow.clone()));
        }
        Ok(Lookup::Miss(Miss {
            key,
            generation: registry.generation,
            capacity: store.cache.capacity(),
        }))
    }

    pub(in crate::query) fn insert(
        &self,
        miss: Miss,
        template: Template,
        live: &dyn Fn() -> Result<(), EngineError>,
    ) -> Result<(), EngineError> {
        let Some(store) = &self.store else {
            return Ok(());
        };
        let capacity = store.cache.capacity();
        let key = miss.key;
        // A minimum charge per entry bounds the table registry at 64 residents.
        let weight = template
            .weight
            .saturating_add(key.sql.capacity())
            .saturating_add(key.identity.table_id.capacity())
            .saturating_add(key.identity.history_epoch.capacity())
            .saturating_add(512)
            .max(capacity.div_ceil(ENTRIES));
        if weight > capacity {
            return Ok(());
        }
        let entry = Arc::new(CachedPlan {
            key,
            weight,
            value: OnceLock::new(),
        });
        let mut victims = Vec::with_capacity(ENTRIES);
        let mut registry = store.lock()?;
        live()?;
        if registry.generation != miss.generation || store.cache.contains(&entry.key) {
            return Ok(());
        }
        drop(store.cache.insert(entry.key.clone(), entry.clone()));
        if store.cache.entries() <= registry.residents.len() {
            victims.extend(
                registry
                    .residents
                    .extract_if(.., |resident| !store.cache.contains(&resident.key)),
            );
        }
        registry.residents.push(entry.clone());
        if !victims.is_empty() {
            drop(registry);
            drop(victims);
            registry = store.lock()?;
        }
        // A second publisher or stop_table can win while victims are released.
        if !store
            .cache
            .get(&entry.key)
            .is_some_and(|resident| Arc::ptr_eq(resident.value(), &entry))
        {
            return Ok(());
        }
        let live = live();
        if live.is_ok()
            && registry.generation == miss.generation
            && store.used.load(Ordering::Acquire) <= capacity - weight
        {
            store.used.fetch_add(weight, Ordering::Relaxed);
            entry.value.get_or_init(|| {
                Arc::new(Borrow {
                    template,
                    _charge: Charge {
                        weight,
                        used: store.used.clone(),
                    },
                })
            });
        } else {
            store.cache.remove(&entry.key);
            registry
                .residents
                .retain(|resident| !Arc::ptr_eq(resident, &entry));
        }
        live
    }

    pub(in crate::query) fn stop_table(&self, identity: &LogIdentity) {
        let Some(store) = &self.store else { return };
        let mut victims = Vec::with_capacity(ENTRIES);
        if let Ok(mut registry) = store.lock() {
            registry.generation = registry
                .generation
                .checked_add(1)
                .expect("plan cache generation exhausted");
            victims.extend(registry.residents.extract_if(.., |resident| {
                if &resident.key.identity != identity {
                    return false;
                }
                store.cache.remove(&resident.key);
                true
            }));
        }
    }
}

#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct PlanningWork {
    pub(crate) state_builds: AtomicUsize,
    pub(crate) table_registrations: AtomicUsize,
    counts: [AtomicUsize; 4],
    pub(crate) grant: AtomicUsize,
    pub(crate) trace_tree: std::sync::atomic::AtomicBool,
    pub(crate) tree: Mutex<Vec<(String, usize)>>,
    pub(crate) legacy: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl PlanningWork {
    pub(in crate::query) fn record_tree(
        &self,
        plan: &dyn datafusion::physical_plan::ExecutionPlan,
    ) {
        if self.trace_tree.load(Ordering::Relaxed) {
            fn visit(
                plan: &dyn datafusion::physical_plan::ExecutionPlan,
                tree: &mut Vec<(String, usize)>,
            ) {
                tree.push((
                    plan.name().into(),
                    plan.properties().partitioning.partition_count(),
                ));
                for child in plan.children() {
                    visit(child.as_ref(), tree);
                }
            }
            let mut tree = Vec::new();
            visit(plan, &mut tree);
            *self.tree.lock().unwrap() = tree;
        }
    }

    pub(in crate::query) fn reference(&self) -> bool {
        self.legacy.load(Ordering::Relaxed)
    }

    pub(crate) fn counts(&self) -> [usize; 4] {
        self.counts.each_ref().map(|v| v.load(Ordering::Relaxed))
    }

    pub(in crate::query) fn parsed(&self) {
        self.counts[0].fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn optimized(&self) {
        self.counts[1].fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn built(&self) {
        self.counts[2].fetch_add(1, Ordering::Relaxed);
    }

    pub(in crate::query) fn selected(&self) {
        self.counts[3].fetch_add(1, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests;
