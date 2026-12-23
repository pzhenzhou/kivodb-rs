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
    let target = view.checkpoint_csn();
    let publication = table.publication.lock().map_err(|_| failed())?;
    let runs = &publication.runs;
    let bytes = runs.prefix_bytes(target);
    let mutations = runs.prefix_mutations(target);
    // Base assignments do not enter the primary map. Count all WAL mutations.
    let kept = publication.index.anchors.iter().skip_while(|cut| {
        let q = cut.indexed_csn;
        q <= target
            || (q <= view.indexed_csn()
                && runs.prefix_bytes(q) - bytes < cfg.batch_bytes
                && runs.prefix_mutations(q) - mutations < cfg.batch_rows)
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
