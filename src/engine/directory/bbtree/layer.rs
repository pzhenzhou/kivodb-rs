//! Private bbtree memory layers. Published maps are never mutated.
use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bbtree::unsync::BBTreeMap;
use bbtree::{AllocError, Allocator, Auto, Global, WithInlineKey};

use super::shard::{KeyLayout, Value};
use crate::common::config::EXACT_L0_BATCH_ENTRIES;
use crate::domain::error::EngineError;

/// Counts actual node allocations; key payload bytes are counted by Layer.
/// Allocation failures retain upstream's process-OOM behavior. Quota rejection
/// must happen before construction, never by returning AllocError for a quota.
#[derive(Clone, Default)]
struct Counted(Arc<Allocation>);
#[derive(Default)]
struct Allocation {
    live: AtomicU64,
    peak: AtomicU64,
}
// SAFETY: delegates allocations and deallocations to the same Global allocator,
// preserving layout, zeroing and lifetime. Atomic bookkeeping cannot unwind.
unsafe impl Allocator for Counted {
    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<u8>, AllocError> {
        let pointer = Global.allocate_zeroed(layout)?;
        let live = self
            .0
            .live
            .fetch_add(layout.size() as u64, Ordering::Relaxed)
            + layout.size() as u64;
        self.0.peak.fetch_max(live, Ordering::Relaxed);
        Ok(pointer)
    }

    unsafe fn deallocate(&self, pointer: NonNull<u8>, layout: Layout) {
        // SAFETY: caller returns a still-live Global allocation with its layout.
        unsafe { Global.deallocate(pointer, layout) };
        self.0
            .live
            .fetch_sub(layout.size() as u64, Ordering::Relaxed);
    }
}
type Fixed = BBTreeMap<[u8; 16], Value, Auto, Counted>;
type Variable = BBTreeMap<Vec<u8>, Value, WithInlineKey, Counted>;
enum Map {
    Fixed(Fixed),
    Variable(Variable),
}
pub(super) struct Layer {
    map: Map,
    counted: Counted,
    key_bytes: u64,
}
impl Layer {
    /// Fixed-key dense construction reserves 54 B per entry plus 2 MiB.
    /// The measured peaks were 63,300,933 B / 1.2M entries and
    /// 194,154,886 B / 3.72M entries (at most 52.751 B per entry).
    /// The fixed margin covers chunk and partial-node overhead. Small maps
    /// retain the sparse insertion allowance; this is an empirical reservation,
    /// not a proof of upstream allocator behavior. Completion checks the peak.
    /// Variable keys retain the insertion bound plus all copied key payloads.
    pub fn build_bound(layout: KeyLayout, count: u64, key_bytes: u64) -> Result<u64, EngineError> {
        let chunk = EXACT_L0_BATCH_ENTRIES as u64;
        let (per_entry, extra) = match layout {
            KeyLayout::Fixed16 if count > chunk => (54, 2 << 20),
            KeyLayout::Fixed16 => (128, 0),
            KeyLayout::Variable => (192, key_bytes),
        };
        count
            .checked_mul(per_entry)
            .and_then(|bytes| bytes.checked_add(extra))
            .and_then(|bytes| bytes.checked_add(4096))
            .ok_or(EngineError::ResourceExhausted {
                resource: "exact layer construction",
            })
    }

    /// Input must be sorted and unique. The caller reserves `build_bound` first.
    /// Extend consumes bounded batches and never makes a full input Vec.
    pub fn build<K: AsRef<[u8]>>(
        layout: KeyLayout,
        entries: impl Iterator<Item = (K, Value)>,
    ) -> Self {
        let counted = Counted::default();
        let mut key_bytes = 0;
        let map = if layout == KeyLayout::Fixed16 {
            let map = dense(
                entries.map(|(key, value)| {
                    (key.as_ref().try_into().expect("checked fixed key"), value)
                }),
                || Fixed::new_in(counted.clone()),
            );
            Map::Fixed(map)
        } else {
            let map = dense(
                entries.map(|(key, value)| {
                    let bytes = key.as_ref();
                    key_bytes += bytes.len() as u64;
                    (bytes.to_vec(), value)
                }),
                || Variable::with_strategy_in(WithInlineKey, counted.clone()),
            );
            Map::Variable(map)
        };
        Self {
            map,
            counted,
            key_bytes,
        }
    }

    pub fn bytes(&self) -> u64 {
        self.counted.0.live.load(Ordering::Relaxed) + self.key_bytes
    }

    pub fn construction_peak(&self) -> u64 {
        self.counted.0.peak.load(Ordering::Relaxed) + self.key_bytes
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        match &self.map {
            Map::Fixed(map) => map.len(),
            Map::Variable(map) => map.len(),
        }
    }

    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        match &self.map {
            Map::Fixed(map) => <&[u8; 16]>::try_from(key).ok().and_then(|key| map.get(key)),
            Map::Variable(map) => map.get(key),
        }
    }

    pub fn prefix<'a>(
        &'a self,
        prefix: &'a [u8],
    ) -> Box<dyn Iterator<Item = (&'a [u8], &'a Value)> + Send + 'a> {
        use std::ops::Bound;
        match &self.map {
            Map::Fixed(map) => {
                if prefix.len() > 16 {
                    return Box::new(std::iter::empty());
                }
                let mut lower = [0; 16];
                lower[..prefix.len()].copy_from_slice(prefix);
                Box::new(
                    map.range(lower..)
                        .take_while(move |(key, _)| key.starts_with(prefix))
                        .map(|(key, value)| (key.as_slice(), value)),
                )
            }
            Map::Variable(map) => Box::new(
                map.range::<[u8], _>((Bound::Included(prefix), Bound::Unbounded))
                    .take_while(move |(key, _)| key.starts_with(prefix))
                    .map(|(key, value)| (key.as_slice(), value)),
            ),
        }
    }

    pub fn iter(&self) -> Box<dyn Iterator<Item = (&[u8], &Value)> + Send + '_> {
        match &self.map {
            Map::Fixed(map) => Box::new(map.iter().map(|(key, value)| (key.as_slice(), value))),
            Map::Variable(map) => Box::new(map.iter().map(|(key, value)| (key.as_slice(), value))),
        }
    }
}

/// Public append consumes its inputs and frees exhausted pages during the merge.
/// Binary carries keep total work O(n log(n / chunk)) without a full input Vec.
fn dense<K: Ord, S: bbtree::InlineKeyStrategy<K>>(
    mut entries: impl Iterator<Item = (K, Value)>,
    new: impl Fn() -> BBTreeMap<K, Value, S, Counted>,
) -> BBTreeMap<K, Value, S, Counted> {
    let mut levels: Vec<Option<BBTreeMap<K, Value, S, Counted>>> = Vec::new();
    loop {
        let mut chunk = new();
        chunk.extend(entries.by_ref().take(EXACT_L0_BATCH_ENTRIES));
        if chunk.is_empty() {
            break;
        }
        let mut level = 0;
        loop {
            if level == levels.len() {
                levels.push(Some(chunk));
                break;
            }
            if let Some(mut prior) = levels[level].take() {
                prior.append(&mut chunk);
                chunk = prior;
                level += 1;
            } else {
                levels[level] = Some(chunk);
                break;
            }
        }
    }
    let mut result = new();
    for mut chunk in levels.into_iter().flatten() {
        result.append(&mut chunk);
    }
    result
}
