//! Keep the first cut that can fill either checkpoint budget.
use std::collections::VecDeque;

use super::Table;
use crate::domain::error::EngineError;
use crate::visibility::ReadView;
use crate::write::failed;
use crate::write::lanes::CheckpointAnchor;

pub(super) struct Prepared {
    pub epoch: u64,
    pub remaining: VecDeque<CheckpointAnchor>,
}

pub(super) fn capture(table: &Table, view: &ReadView) -> Result<Prepared, EngineError> {
    let cfg = &table.service.config.checkpoint;
    let mut remaining = VecDeque::with_capacity(cfg.max_anchors);
    let target = view.checkpoint();
    let small_tail = (view.roots().primary().len() as u64) < cfg.batch_rows;
    let publication = table.publication.lock().map_err(|_| failed())?;
    let runs = &publication.runs;
    let bytes = runs.prefix_bytes(target);
    let mutations = runs.prefix_mutations(target);
    // A prefix cannot contain more distinct keys than its mutations or
    // the whole tail. Keep byte-full cuts even for hot-key overwrites.
    let kept = publication.index.anchors.iter().skip_while(|cut| {
        let q = cut.queryable;
        q <= target
            || (q <= view.queryable()
                && runs.prefix_bytes(q) - bytes < cfg.batch_bytes
                && (small_tail || runs.prefix_mutations(q) - mutations < cfg.batch_rows))
    });
    remaining.extend(kept.cloned());
    Ok(Prepared {
        epoch: publication.index.anchor_epoch,
        remaining,
    })
}

#[cfg(test)]
mod tests {
    #[test]
    fn cut_never_pins_an_index_generation() {
        assert_eq!(
            size_of::<crate::write::lanes::CheckpointAnchor>(),
            size_of::<u64>()
        );
    }
}
