//! Literal Dynamic member identities, ordered effects and admission certificates.
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::sync::Arc;

use super::error::EngineError;
use super::failure;
use crate::common::config::DynamicLimits;

pub(crate) const MAX_EDITS: usize = 64;
const MAX_BYTES: usize = 4096;

fn limit() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "Dynamic path shape",
    }
}
fn invalid() -> EngineError {
    EngineError::InvalidInput {
        reason: "invalid Dynamic member path".into(),
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub(crate) struct CanonicalPath(Arc<[u8]>);
impl CanonicalPath {
    pub(crate) fn new(parts: Vec<String>, depth: usize) -> Result<Self, EngineError> {
        if parts.is_empty() || parts.len() > depth.min(64) {
            return Err(invalid());
        }
        let len = parts
            .iter()
            .try_fold(2usize, |n, k| n.checked_add(4)?.checked_add(k.len()))
            .ok_or_else(invalid)?;
        if len > MAX_BYTES {
            return Err(invalid());
        }
        let mut encoded = Vec::with_capacity(len);
        encoded.extend_from_slice(&(parts.len() as u16).to_le_bytes());
        for key in parts {
            encoded.extend_from_slice(&(key.len() as u32).to_le_bytes());
            encoded.extend_from_slice(key.as_bytes());
        }
        Ok(Self(encoded.into()))
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, EngineError> {
        let bad = || failure::corrupt("Dynamic path encoding");
        if !(6..=MAX_BYTES).contains(&bytes.len()) {
            return Err(bad());
        }
        let mut input = bytes;
        let depth = u16::from_le_bytes(
            input
                .split_off(..2)
                .ok_or_else(bad)?
                .try_into()
                .map_err(|_| bad())?,
        );
        if !(1..=64).contains(&depth) {
            return Err(bad());
        }
        for _ in 0..depth {
            let len = u32::from_le_bytes(
                input
                    .split_off(..4)
                    .ok_or_else(bad)?
                    .try_into()
                    .map_err(|_| bad())?,
            ) as usize;
            std::str::from_utf8(input.split_off(..len).ok_or_else(bad)?).map_err(|_| bad())?;
        }
        if !input.is_empty() {
            return Err(bad());
        }
        Ok(Self(bytes.into()))
    }

    pub(crate) fn encoded(&self) -> &[u8] {
        &self.0
    }

    pub(crate) fn depth(&self) -> usize {
        self.0[0] as usize
    }

    pub(crate) fn segments(&self) -> impl Iterator<Item = &str> {
        let mut raw = &self.0[2..];
        (0..self.depth()).map(move |_| {
            let len = u32::from_le_bytes(
                raw.split_off(..4)
                    .expect("validated path")
                    .try_into()
                    .expect("four bytes"),
            ) as usize;
            std::str::from_utf8(raw.split_off(..len).expect("validated path"))
                .expect("validated UTF-8")
        })
    }

    pub(crate) fn overlaps(&self, other: &Self) -> bool {
        self.0[2..].starts_with(&other.0[2..]) || other.0[2..].starts_with(&self.0[2..])
    }
}
impl Ord for CanonicalPath {
    fn cmp(&self, other: &Self) -> Ordering {
        self.segments().cmp(other.segments())
    }
}
impl PartialOrd for CanonicalPath {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
pub(crate) fn disjoint(paths: &[CanonicalPath]) -> bool {
    (1..=MAX_EDITS).contains(&paths.len())
        && paths
            .windows(2)
            .all(|p| p[0] < p[1] && !p[0].overlaps(&p[1]))
}

#[derive(Clone, Copy, Debug, Default, Ord, PartialOrd, Eq, PartialEq)]
pub(crate) struct Stamp(pub u64, pub u32);
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Cell<T> {
    pub stamp: Stamp,
    pub last_set: Stamp,
    pub value: Option<T>,
}
impl<T: Clone> Cell<T> {
    pub(crate) fn new(stamp: Stamp, value: Option<T>) -> Self {
        Self {
            stamp,
            last_set: if value.is_some() {
                stamp
            } else {
                Stamp::default()
            },
            value,
        }
    }

    pub(crate) fn fold(&mut self, other: &Self) {
        if other.stamp > self.stamp {
            self.stamp = other.stamp;
            self.value.clone_from(&other.value);
        }
        self.last_set = self.last_set.max(other.last_set);
    }
}

#[derive(Clone, Copy)]
pub(crate) enum Action<T> {
    Ensure,
    Set(T),
    Unset,
}
type Event<'a, T> = (Stamp, Vec<&'a str>, Action<&'a T>);

/// A surviving Unset must still reproduce prior object creation. Sort
/// ensures before destructive actions for each matched occurrence.
pub(crate) fn actions<T>(
    cells: &BTreeMap<CanonicalPath, Cell<T>>,
    root: Stamp,
) -> Vec<Event<'_, T>> {
    let mut events = Vec::new();
    for (path, cell) in cells {
        if cell.stamp <= root {
            continue;
        }
        let parts: Vec<_> = path.segments().collect();
        if cell.last_set > root {
            for n in 0..parts.len() {
                events.push((cell.last_set, parts[..n].to_vec(), Action::Ensure));
            }
        }
        events.push((
            cell.stamp,
            parts,
            cell.value.as_ref().map_or(Action::Unset, Action::Set),
        ));
    }
    events.sort_unstable_by(|a, b| {
        a.0.cmp(&b.0)
            .then_with(|| matches!(b.2, Action::Ensure).cmp(&matches!(a.2, Action::Ensure)))
            .then_with(|| a.1.cmp(&b.1))
    });
    events.dedup_by(|a, b| {
        a.0 == b.0 && a.1 == b.1 && matches!(a.2, Action::Ensure) && matches!(b.2, Action::Ensure)
    });
    events
}

/// Nodes, depth, field count, name bytes, longest scalar and scalar bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Shape(pub [u64; 6]);
impl Shape {
    pub(crate) fn join(self, other: Self) -> Self {
        Self(std::array::from_fn(|i| self.0[i].max(other.0[i])))
    }

    pub(crate) fn combine(mut self, other: Self) -> Result<Self, EngineError> {
        for (i, n) in self.0.iter_mut().enumerate() {
            *n = if matches!(i, 1 | 4) {
                (*n).max(other.0[i])
            } else {
                n.checked_add(other.0[i]).ok_or_else(limit)?
            };
        }
        Ok(self)
    }

    pub(crate) fn at(self, path: &CanonicalPath) -> Result<Self, EngineError> {
        let d = path.depth() as u64;
        let names = path.encoded().len() as u64 - 2 - 4 * d;
        let mut shape = self.combine(Self([d, 0, d, names, 0, 0]))?;
        shape.0[1] = shape.0[1].checked_add(d).ok_or_else(limit)?;
        Ok(shape)
    }

    pub(crate) fn certificate(
        self,
        raw: u64,
        limits: &DynamicLimits,
    ) -> Result<[u64; 7], EngineError> {
        let [n, d, f, k, l, s] = self.0;
        if n == 0
            || n > limits.max_nodes as u64
            || d > limits.max_depth as u64
            || f > limits.max_fields as u64
            || k > limits.max_name_bytes as u64
            || l > limits.max_scalar_bytes as u64
        {
            return Err(limit());
        }
        let framing = 32 * u128::from(n) + 8 * u128::from(f) + u128::from(k);
        let bytes = framing + u128::from(s) + 32;
        let width = bytes.max(u128::from(raw));
        if width + framing + 64 > limits.max_output_bytes.min(i32::MAX as usize) as u128 {
            return Err(limit());
        }
        Ok([n, d, f, k, l, s, width as u64])
    }
}
/// Matched ordinals and one commit certificate. The ordered Set columns live
/// in the record payload. A false action flag denotes an Unset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathEffect {
    pub(crate) field: u64,
    pub(crate) edits: Vec<(CanonicalPath, bool)>,
    pub(crate) ordinals: Vec<u32>,
    pub(crate) bound: Option<[u64; 7]>,
}

impl PathEffect {
    pub(crate) fn retained(&self) -> u64 {
        (16 + size_of::<Self>()
            + self.ordinals.capacity() * 4
            + self.edits.capacity() * size_of::<(CanonicalPath, bool)>()
            + self
                .edits
                .iter()
                .map(|(p, _)| 16 + p.encoded().len())
                .sum::<usize>()) as u64
    }
}

#[cfg(test)]
mod tests;
