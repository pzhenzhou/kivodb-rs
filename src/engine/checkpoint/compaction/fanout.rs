//! Closed key intervals and open gaps. Encoded keys are compared, never subtracted.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::catalog::Entry;
use crate::domain::error::EngineError;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Bounds {
    pub min: Vec<u8>,
    pub max: Vec<u8>,
}
impl Bounds {
    pub fn contains(&self, key: &[u8]) -> bool {
        self.min.as_slice() <= key && key <= self.max.as_slice()
    }

    pub fn of(entry: &Entry) -> Self {
        let (min, max) = entry.bounds();
        Self {
            min: min.to_vec(),
            max: max.to_vec(),
        }
    }
}
#[derive(Clone, Debug)]
pub(crate) struct Segment {
    pub bounds: Bounds,
    pub point: bool,
    pub fanout: usize,
    pub weight: f64,
}
#[derive(Default)]
struct Event {
    starts: usize,
    ends: usize,
}

pub(crate) fn scan(
    files: &[Arc<Entry>],
    max_boundaries: usize,
) -> Result<Vec<Segment>, EngineError> {
    scan_with(files, &[], max_boundaries)
}
pub(crate) fn scan_with(
    files: &[Arc<Entry>],
    cuts: &[Vec<u8>],
    max_boundaries: usize,
) -> Result<Vec<Segment>, EngineError> {
    let mut events: BTreeMap<Vec<u8>, Event> = BTreeMap::new();
    for cut in cuts {
        events.entry(cut.clone()).or_default();
    }
    if events.len() > max_boundaries {
        return Err(EngineError::ResourceExhausted {
            resource: "compaction boundaries",
        });
    }
    for file in files.iter().filter(|f| f.live() > 0) {
        let (min, max) = file.bounds();
        events.entry(min.to_vec()).or_default().starts += 1;
        events.entry(max.to_vec()).or_default().ends += 1;
        if events.len() > max_boundaries {
            return Err(EngineError::ResourceExhausted {
                resource: "compaction boundaries",
            });
        }
    }
    let events: Vec<_> = events.into_iter().collect();
    let mut result = Vec::with_capacity(events.len().saturating_mul(2));
    let mut count = 0;
    for (index, (key, event)) in events.iter().enumerate() {
        count += event.starts;
        result.push(Segment {
            bounds: Bounds {
                min: key.clone(),
                max: key.clone(),
            },
            point: true,
            fanout: count,
            weight: 0.0,
        });
        count -= event.ends;
        if let Some((next, _)) = events.get(index + 1) {
            result.push(Segment {
                bounds: Bounds {
                    min: key.clone(),
                    max: next.clone(),
                },
                point: false,
                fanout: count,
                weight: 0.0,
            });
        }
    }
    // Endpoint ranks give every covered point and open interval one segment.
    // Difference accumulation avoids one file scan for every segment.
    let mut differences = vec![0.0; result.len() + 1];
    for file in files.iter().filter(|f| f.live() > 0) {
        let (min, max) = file.bounds();
        let first = events.partition_point(|(key, _)| key.as_slice() < min) * 2;
        let last = events.partition_point(|(key, _)| key.as_slice() < max) * 2;
        let weight = file.live() as f64 / (last - first + 1) as f64;
        differences[first] += weight;
        differences[last + 1] -= weight;
    }
    let mut weight = 0.0;
    for (segment, delta) in result.iter_mut().zip(differences) {
        weight += delta;
        segment.weight = weight.max(0.0);
    }
    Ok(result)
}

pub(crate) fn gaps(inputs: &[Arc<Entry>], files: &[Arc<Entry>]) -> Vec<Bounds> {
    let mut live: Vec<_> = inputs.iter().filter(|f| f.live() > 0).collect();
    live.sort_by(|a, b| a.bounds().0.cmp(b.bounds().0));
    let Some(first) = live.first() else {
        return Vec::new();
    };
    let mut end = first.bounds().1;
    let mut protected = Vec::new();
    for file in live.iter().skip(1) {
        let (min, max) = file.bounds();
        if min > end
            && files.iter().any(|other| {
                other.live() > 0
                    && !inputs.iter().any(|input| input.key == other.key)
                    && other.bounds().0 < min
                    && other.bounds().1 > end
            })
        {
            protected.push(Bounds {
                min: end.to_vec(),
                max: min.to_vec(),
            });
        }
        end = end.max(max);
    }
    protected
}

/// Only a warning cell covered by multiple selected inputs loses fanout.
/// Every closed interval intersection includes an endpoint.
pub(super) fn relieves_warning(inputs: &[Arc<Entry>], catalog: &[Segment], warn: usize) -> bool {
    catalog.iter().any(|cell| {
        cell.point
            && cell.fanout >= warn
            && inputs
                .iter()
                .filter(|file| {
                    file.live() > 0
                        && file.bounds().0 <= cell.bounds.min.as_slice()
                        && cell.bounds.min.as_slice() <= file.bounds().1
                })
                .nth(1)
                .is_some()
    })
}

/// The common interval is closed, even when it consists of a single endpoint.
pub(super) fn intersection(inputs: &[Arc<Entry>]) -> Option<Bounds> {
    let min = inputs.iter().map(|f| f.bounds().0).max()?;
    let max = inputs.iter().map(|f| f.bounds().1).min()?;
    (min <= max).then(|| Bounds {
        min: min.to_vec(),
        max: max.to_vec(),
    })
}

/// Earliest finish maximizes the number of disjoint closed intervals.
pub(super) fn witnesses(
    inputs: &[Arc<Entry>],
    files: &[Arc<Entry>],
    common: &Bounds,
) -> Vec<Bounds> {
    let left = inputs
        .iter()
        .map(|f| f.bounds().0)
        .min()
        .expect("intersection");
    let right = inputs
        .iter()
        .map(|f| f.bounds().1)
        .max()
        .expect("intersection");
    let mut external: Vec<_> = files
        .iter()
        .filter(|f| {
            let (min, max) = f.bounds();
            f.live() > 0
                && left <= min
                && max <= right
                && (max < common.min.as_slice() || min > common.max.as_slice())
        })
        .collect();
    external.sort_by(|a, b| {
        a.bounds()
            .1
            .cmp(b.bounds().1)
            .then_with(|| a.bounds().0.cmp(b.bounds().0))
    });
    let mut result = Vec::new();
    for file in external {
        if result
            .last()
            .is_none_or(|prev: &Bounds| prev.max.as_slice() < file.bounds().0)
        {
            result.push(Bounds::of(file));
        }
    }
    result
}

pub(super) fn separated(outputs: &[Bounds], witnesses: &[Bounds]) -> bool {
    outputs.iter().all(|out| {
        witnesses
            .iter()
            .filter(|w| w.min <= out.max && out.min <= w.max)
            .count()
            <= witnesses.len().div_ceil(2)
    })
}
