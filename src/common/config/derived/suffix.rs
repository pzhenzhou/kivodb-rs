//! Shared admission limits for immutable index handoffs.
use crate::common::config::{TreeBuildConfig, WriteConfig};

/// Bounds for the same generation at admission and at installation.
const SCRATCH: u64 = 1_567_744;
const ROOT: u64 = 65_536;
const KEY: u64 = 167;
const FILE: u64 = 972;
const REVISION: u64 = 226;
const REVISION_MIN: u64 = 4096;
const FILE_LIMIT: u64 = 25_007;

pub(crate) fn handoff_bytes(keys: u64, files: u64, revisions: u64) -> u64 {
    ROOT.saturating_add(KEY.saturating_mul(keys))
        .saturating_add(FILE.saturating_mul(files))
        .saturating_add(REVISION.saturating_mul(revisions))
}

pub(crate) struct SuffixLimits {
    pub global: u64,
    pub history: u64,
}

impl SuffixLimits {
    pub(crate) fn lookup_width(
        write: &WriteConfig,
        tree: &TreeBuildConfig,
        max_key_bytes: usize,
    ) -> usize {
        let bytes = (max_key_bytes as u64)
            .saturating_mul(7)
            .saturating_add(17488 + 1280);
        tree.keys_per_chunk
            .min(((write.index_workspace_bytes / 8).min(8 << 20) / bytes) as usize)
    }

    pub(crate) fn derive(w: &WriteConfig, logs: usize) -> Self {
        let r = w.index_retained_global_bytes;
        // Each open history needs one root. Allow every revision to carry a
        // distinct live page even if few primary keys survive.
        let room = w
            .index_handoff_pool_bytes
            .saturating_sub(w.index_handoff_bytes)
            .saturating_sub((logs as u64).saturating_mul(ROOT))
            .saturating_sub(REVISION * (r / REVISION_MIN));
        let scaled = (u128::from(r) * 400000 / (480 << 20)) as u64;
        let global = scaled.min(room / (KEY + FILE));
        let available = (w.index_handoff_bytes.saturating_sub(SCRATCH) / 2)
            .saturating_sub(handoff_bytes(0, 0, w.index_retained_bytes / REVISION_MIN));
        // For small domains, one file per key is the tighter bound.
        let history =
            (available / (KEY + FILE)).max(available.saturating_sub(FILE * FILE_LIMIT) / KEY);
        SuffixLimits { global, history }
    }
}

#[test]
fn single_rep_handoff_matches_capacity_model() {
    // Independent integer model outputs from the locked and reduced profiles.
    for (mib, history, global, margin) in [
        (64, 28_312, 53_333, 200),
        (480, 1_190_203, 400_000, 30),
        (960, 2_530_845, 800_000, 322),
    ] {
        let r = mib << 20;
        let h = r + ROOT;
        let write = WriteConfig {
            index_retained_global_bytes: r,
            index_retained_bytes: r,
            index_handoff_bytes: h,
            index_handoff_pool_bytes: h + r + 32 * ROOT,
            ..WriteConfig::default()
        };
        let cap = SuffixLimits::derive(&write, 32);
        assert_eq!((cap.history, cap.global), (history, global));
        let bytes = handoff_bytes(history, history.min(FILE_LIMIT), r / REVISION_MIN);
        assert_eq!(h - 2 * bytes - SCRATCH, margin);
        assert!(
            2 * handoff_bytes(history + 1, (history + 1).min(FILE_LIMIT), r / REVISION_MIN)
                + SCRATCH
                > h
        );
    }
}
