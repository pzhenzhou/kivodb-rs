use super::*;
/// Only changed partitions materialize rows. The caller uploads Build items and
/// preserves every Reuse identity when freezing the next manifest.
pub enum Change {
    Reuse(StoredShard),
    Build(Shard),
}
impl Change {
    pub(super) fn shard(&self) -> &Shard {
        match self {
            Self::Reuse(stored) => &stored.shard,
            Self::Build(shard) => shard,
        }
    }
}
impl Directory {
    pub fn update(
        &self,
        layout: &Layout,
        entries: Vec<Entry>,
        removed: &[String],
        max_rows: usize,
        key_cap: usize,
    ) -> Result<Vec<Change>, FormatError> {
        if max_rows < 2 {
            return Err(FormatError::ResourceExhausted("zonemap shard rows"));
        }
        let mut changes: BTreeMap<usize, Vec<Entry>> = BTreeMap::new();
        let mut replaced = removed.iter().cloned().collect::<HashSet<_>>();
        let mut input_ids = HashSet::new();
        for id in removed {
            let position = self.position(id).ok_or_else(bad)?;
            changes.entry(position.shard).or_default();
        }
        for entry in entries {
            let id = entry.file.file_id();
            if !input_ids.insert(id.to_owned()) {
                return Err(bad());
            }
            replaced.insert(id.to_owned());
            if let Some(position) = self.position(id) {
                changes.entry(position.shard).or_default();
            }
            let key = (entry.file.cluster_bounds().0, id);
            let destination = self
                .shards
                .partition_point(|shard| {
                    // Directory construction validated these typed columns.
                    let start = (
                        shard.shard.lower().expect("validated lower").value(0),
                        shard.shard.ids().expect("validated IDs").value(0),
                    );
                    start <= key
                })
                .saturating_sub(1);
            changes.entry(destination).or_default().push(entry);
        }
        let mut result = Vec::new();
        for index in 0..self.shards.len().max(usize::from(!changes.is_empty())) {
            if let Some(mut entries) = changes.remove(&index) {
                if let Some(old) = self.shards.get(index) {
                    for row in 0..old.shard.len() {
                        if !replaced.contains(old.shard.ids()?.value(row)) {
                            entries.push(old.shard.entry(layout, row, key_cap)?);
                        }
                    }
                }
                entries.sort_by(|left, right| {
                    (left.file.cluster_bounds().0, left.file.file_id())
                        .cmp(&(right.file.cluster_bounds().0, right.file.file_id()))
                });
                split(layout, &entries, max_rows, &mut result)?;
            } else {
                let old = &self.shards[index];
                result.push(Change::Reuse(StoredShard {
                    object: old.object.clone(),
                    shard: old.shard.clone(),
                }));
            }
        }
        let minimum = (max_rows / 4).max(1);
        let mut index = 0;
        while result.len() > 1 && index < result.len() {
            if result[index].shard().len() >= minimum {
                index += 1;
                continue;
            }
            let first = if index + 1 == result.len() {
                index - 1
            } else {
                index
            };
            let mut entries = Vec::new();
            for change in &result[first..first + 2] {
                for row in 0..change.shard().len() {
                    entries.push(change.shard().entry(layout, row, key_cap)?);
                }
            }
            let mut merged = Vec::new();
            split(layout, &entries, max_rows, &mut merged)?;
            result.splice(first..first + 2, merged);
            index = first + 1;
        }
        Ok(result)
    }
}
fn split(
    layout: &Layout,
    entries: &[Entry],
    max_rows: usize,
    result: &mut Vec<Change>,
) -> Result<(), FormatError> {
    if entries.is_empty() {
        return Ok(());
    }
    if entries.len() <= max_rows {
        result.push(Change::Build(Shard::build(layout, entries)?));
        return Ok(());
    }
    let middle = entries.len() / 2;
    split(layout, &entries[..middle], max_rows, result)?;
    split(layout, &entries[middle..], max_rows, result)
}

impl Shard {
    /// Split only on an actual wire-size refusal. Rebuild compact children
    /// so neither persistent lease retains the original oversized buffers.
    pub(crate) fn bisect(
        &self,
        layout: &Layout,
        key_cap: usize,
    ) -> Result<[Shard; 2], FormatError> {
        let mid = self.len() / 2;
        let child = |range: std::ops::Range<usize>| {
            let entries = range
                .map(|n| self.entry(layout, n, key_cap))
                .collect::<Result<Vec<_>, _>>()?;
            Self::build(layout, &entries)
        };
        Ok([child(0..mid)?, child(mid..self.len())?])
    }
}
