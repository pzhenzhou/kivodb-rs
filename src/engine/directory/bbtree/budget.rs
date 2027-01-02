//! Shared layer admission and largest-tier rewrite selection.
use std::collections::{BTreeMap, HashMap};
use std::path::Path;
use std::sync::{Arc, Mutex};

use super::local_files::LocalFiles;
use super::shard::{Shard, ShardLayout, Value};
use crate::common::config::{ExactConfig, KivoConfig};
use crate::common::identity::TableHistory;
use crate::domain::error::{EngineError, ResourceRejection};
use crate::format::ObjectRef;
use crate::resources::Ledger;
use crate::resources::volume::Volume;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum LayerKind {
    Delta,
    Tier,
}
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ReservationId(u64);
struct Charge {
    bytes: u64,
    construction_peak: u64,
    kind: LayerKind,
}
type HistoryCharges = BTreeMap<ReservationId, Charge>;
#[derive(Default)]
struct State {
    next: u64,
    histories: HashMap<Arc<TableHistory>, HistoryCharges>,
    peak: u64,
}
impl State {
    // u128 keeps a provisional over-limit reservation from overflowing before
    // admission rejects it, even when a configured limit is u64::MAX.
    fn usage(&self) -> u128 {
        let mut physical = 0u128;
        let mut deltas = 0u128;
        let mut current = 0u128;
        let mut rebuild = 0u128;
        for charges in self.histories.values() {
            for charge in charges.values() {
                physical += u128::from(charge.bytes);
                if charge.kind == LayerKind::Delta {
                    deltas += u128::from(charge.bytes);
                }
            }
            if let Some(tier) = charges
                .values()
                .rev()
                .find(|charge| charge.kind == LayerKind::Tier)
            {
                current += u128::from(tier.bytes);
                rebuild = rebuild.max(u128::from(tier.construction_peak));
            }
        }
        // Retained old copies consume the rebuild allowance. Both physical
        // retention and current layers plus their reserve must fit the limit.
        physical.max(deltas + current + rebuild)
    }

    fn target(&self) -> Option<Arc<TableHistory>> {
        self.histories
            .iter()
            .filter_map(|(history, charges)| {
                charges
                    .values()
                    .rev()
                    .find(|charge| charge.kind == LayerKind::Tier)
                    .map(|charge| (history, charge.bytes))
            })
            .max_by_key(|(_, bytes)| *bytes)
            .map(|(history, _)| history.clone())
    }
}
/// One service-wide context, shared by all histories. Old pins retain charges.
/// mmap pages are OS page cache and do not count toward the layer budget.
pub struct ExactResources {
    #[cfg(test)]
    pub(crate) replay_limit: std::sync::OnceLock<u64>,
    pub(super) shard_limit: u64,
    pub(super) config: ExactConfig,
    #[cfg(test)]
    pub(super) disk: Arc<Ledger>,
    pub(super) local_files: Arc<LocalFiles>,
    // This lock only changes counters. It never protects builders, I/O or maps.
    state: Mutex<State>,
}
impl ExactResources {
    const TARGET_BYTES: u64 = 24 << 20;

    #[cfg(test)]
    pub(crate) fn available_disk(&self) -> u64 {
        self.config.local_bytes - self.disk.used("exact local shards")
    }

    pub(in crate::directory) fn replay_limit(&self) -> u64 {
        #[cfg(test)]
        if let Some(&limit) = self.replay_limit.get() {
            return limit;
        }
        super::persist::MAX_REPLAY_BYTES
    }

    #[cfg(test)]
    pub(super) fn build_shard(
        &self,
        directory: &Path,
        entries: &[(Vec<u8>, Value)],
    ) -> Result<Arc<Shard>, EngineError> {
        Shard::build(directory, entries, &self.local_files)
    }

    pub(super) fn build_shard_stream<K: AsRef<[u8]>>(
        &self,
        directory: &Path,
        layout: ShardLayout,
        entries: impl Iterator<Item = (K, Value)>,
    ) -> Result<Arc<Shard>, EngineError> {
        Shard::build_stream(
            directory,
            layout,
            entries,
            &self.local_files,
            self.shard_limit,
        )
    }

    pub(super) fn restore_shard(
        &self,
        path: &Path,
        lower: Vec<u8>,
        layout: ShardLayout,
        object: &ObjectRef,
    ) -> Result<Option<Arc<Shard>>, EngineError> {
        Shard::restore(path, lower, layout, object, &self.local_files)
    }

    pub(super) fn download_shard(
        &self,
        directory: &Path,
        lower: Vec<u8>,
        layout: ShardLayout,
        object: &ObjectRef,
        bytes: &[u8],
    ) -> Result<Arc<Shard>, EngineError> {
        Shard::download(directory, lower, layout, object, bytes, &self.local_files)
    }

    pub fn new(config: ExactConfig) -> Result<Arc<Self>, EngineError> {
        Self::with_limit(config, Self::TARGET_BYTES)
    }

    #[cfg(test)]
    pub(crate) fn for_service(config: &KivoConfig) -> Result<Arc<Self>, EngineError> {
        Self::for_volume(config, None)
    }

    pub(crate) fn for_volume(
        config: &KivoConfig,
        volume: Option<Arc<Volume>>,
    ) -> Result<Arc<Self>, EngineError> {
        Self::construct(
            config.exact.clone(),
            Self::TARGET_BYTES.min(config.exact_limits().shard),
            volume,
        )
    }

    pub(crate) fn with_limit(
        config: ExactConfig,
        shard_limit: u64,
    ) -> Result<Arc<Self>, EngineError> {
        Self::construct(config, shard_limit, None)
    }

    fn construct(
        config: ExactConfig,
        shard_limit: u64,
        volume: Option<Arc<Volume>>,
    ) -> Result<Arc<Self>, EngineError> {
        config
            .validate()
            .map_err(|error| EngineError::InvalidInput {
                reason: error.to_string(),
            })?;
        let disk = Arc::new(Ledger::default());
        let local_files = LocalFiles::with_volume(disk.clone(), config.local_bytes, volume);
        Ok(Arc::new(Self {
            #[cfg(test)]
            replay_limit: std::sync::OnceLock::new(),
            shard_limit,
            config,
            #[cfg(test)]
            disk,
            local_files,
            state: Mutex::new(State::default()),
        }))
    }

    pub fn memory_bytes(&self) -> Result<u64, EngineError> {
        Ok(self.state.lock().map_err(|_| failed())?.usage() as u64)
    }

    pub fn peak_memory_bytes(&self) -> Result<u64, EngineError> {
        Ok(self.state.lock().map_err(|_| failed())?.peak)
    }

    pub fn rewrite_target(&self) -> Result<Option<TableHistory>, EngineError> {
        let history = self.state.lock().map_err(|_| failed())?.target();
        Ok(history.map(|history| (*history).clone()))
    }

    pub(super) fn reserve(
        self: &Arc<Self>,
        history: &TableHistory,
        bytes: u64,
        kind: LayerKind,
        checkpoint_reserve: u64,
    ) -> Result<Reservation, EngineError> {
        let history = Arc::new(history.clone());
        let mut state = self.state.lock().map_err(|_| failed())?;
        let before = state.usage();
        let target = state.target().unwrap_or_else(|| history.clone());
        let id = ReservationId(state.next);
        let next = state
            .next
            .checked_add(1)
            .ok_or(EngineError::ResourceExhausted {
                resource: "exact layer identities",
            })?;
        state.histories.entry(history.clone()).or_default().insert(
            id,
            Charge {
                bytes,
                construction_peak: bytes,
                kind,
            },
        );
        let usage = state.usage();
        let limit = self.config.memory_bytes.saturating_sub(checkpoint_reserve);
        if usage > u128::from(limit) {
            let charges = state.histories.get_mut(&history).expect("inserted history");
            charges.remove(&id);
            let removed = if charges.is_empty() {
                state.histories.remove_entry(&history)
            } else {
                None
            };
            drop(state);
            drop(removed);
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "exact memory layers",
                    history: Some((*target).clone()),
                    required: u64::try_from(usage.saturating_sub(before)).unwrap_or(u64::MAX),
                    available: limit.saturating_sub(before as u64),
                    limit,
                    phase: "exact largest-tier rewrite",
                },
            )));
        }
        state.next = next;
        state.peak = state.peak.max(usage as u64);
        drop(state);
        Ok(Reservation {
            owner: self.clone(),
            history,
            id,
        })
    }
}
#[must_use]
pub(super) struct Reservation {
    owner: Arc<ExactResources>,
    history: Arc<TableHistory>,
    id: ReservationId,
}
impl Reservation {
    /// Retain the observed construction peak for the next rebuild allowance.
    /// Chunk trees and allocator overhead can exceed the final live tree size.
    pub fn finish(&self, bytes: u64, construction_peak: u64) -> Result<(), EngineError> {
        let mut state = self.owner.state.lock().map_err(|_| failed())?;
        let charge = state
            .histories
            .get_mut(&self.history)
            .expect("live history")
            .get_mut(&self.id)
            .expect("live reservation");
        if bytes > construction_peak || construction_peak > charge.bytes {
            return Err(EngineError::Corruption {
                reason: "exact layer allocation exceeded reservation".into(),
            });
        }
        charge.bytes = bytes;
        charge.construction_peak = construction_peak;
        Ok(())
    }
}
impl Drop for Reservation {
    fn drop(&mut self) {
        // Poison fails all future admissions. Never inspect poisoned state.
        if let Ok(mut state) = self.owner.state.lock() {
            let charges = state
                .histories
                .get_mut(&self.history)
                .expect("live history");
            charges.remove(&self.id);
            let removed = if charges.is_empty() {
                state.histories.remove_entry(&self.history)
            } else {
                None
            };
            drop(state);
            drop(removed);
        }
    }
}
fn failed() -> EngineError {
    EngineError::ComponentFailed {
        component: "exact memory budget",
        reason: "poisoned accounting".into(),
    }
}

#[tokio::test(start_paused = true)]
async fn m9_s1a_exact_reserve_leaves_one_delta() {
    let cfg = ExactConfig::default();
    let bytes = cfg.memory_bytes;
    let pool = ExactResources::new(cfg).unwrap();
    let history = TableHistory {
        table_id: "a".into(),
        history_id: "h".into(),
    };
    let reserve = crate::common::config::EXACT_MIN_MEMORY_BYTES
        / crate::common::config::EXACT_L0_LAYERS as u64;
    let parked = pool
        .reserve(&history, bytes - reserve, LayerKind::Delta, reserve)
        .unwrap();
    assert!(
        pool.reserve(&history, 1, LayerKind::Delta, reserve)
            .is_err()
    );
    let cut = pool
        .reserve(&history, reserve, LayerKind::Delta, 0)
        .unwrap();
    assert_eq!(pool.memory_bytes().unwrap(), bytes);
    drop((parked, cut));
    assert_eq!(pool.memory_bytes().unwrap(), 0);
}
