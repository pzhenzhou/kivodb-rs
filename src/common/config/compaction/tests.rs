use super::*;
use crate::common::config::KivoConfig;

#[test]
fn output_capacity_is_independent_and_reports_both_dimensions() {
    let mut config = KivoConfig::default();
    config.compaction.target_rows = config.checkpoint.rows_per_file;
    config.compaction.target_bytes = config.checkpoint.max_object_bytes as u64;
    let equal = config.maintenance_limits().unwrap();
    assert!(!equal.compaction_has_growth_capacity);
    config.compaction.target_rows *= 2;
    assert!(
        !config
            .maintenance_limits()
            .unwrap()
            .compaction_has_growth_capacity
    );
    config.compaction.target_bytes *= 2;
    let larger = config.maintenance_limits().unwrap();
    assert!(larger.compaction_has_growth_capacity);
    assert_eq!(larger.artifact.max_rows, equal.artifact.max_rows);
    assert_eq!(
        larger.artifact.max_file_bytes,
        equal.artifact.max_file_bytes
    );
    assert_eq!(
        larger.compaction_artifact.max_rows,
        config.compaction.target_rows
    );
    assert_eq!(
        larger.compaction_artifact.max_file_bytes as u64,
        config.compaction.target_bytes
    );
    assert_eq!(
        larger.compaction_writer.target_bytes,
        config.compaction.target_bytes
    );
    assert_eq!(
        larger.compaction_writer.file_bytes,
        config.compaction.target_bytes
    );
    config.compaction.target_rows /= 2;
    assert!(
        !config
            .maintenance_limits()
            .unwrap()
            .compaction_has_growth_capacity
    );
}

#[test]
fn output_targets_reject_encoder_overflow_without_truncation() {
    let mut config = KivoConfig::default();
    config.compaction.target_bytes = config.analytics_write.file_bytes * 9 / 10;
    config.maintenance_limits().unwrap();
    config.compaction.target_bytes += 1;
    assert!(config.maintenance_limits().is_err());
    config.compaction.target_bytes = 16 << 20;
    config.analytics_write.file_bytes = 16 << 20;
    config.analytics_write.target_bytes = 16 << 20;
    // Flush's per-writer cap is not the independent compaction encoder cap.
    config.maintenance_limits().unwrap();
    config.analytics_write = Default::default();
    config.compaction.target_rows = config.dynamic.max_rows;
    config.maintenance_limits().unwrap();
    config.compaction.target_rows += 1;
    assert!(config.maintenance_limits().is_err());
    config.compaction.target_rows = 1;
    config.dynamic.max_rows = 1;
    config.maintenance_limits().unwrap();
    config.compaction.target_bytes = u64::MAX;
    assert!(config.maintenance_limits().is_err());
}

#[test]
fn selection_and_budget_boundaries_are_validated() {
    let mut config = CompactionConfig::default();
    for value in [0, 1, config.max_inputs + 1] {
        config.merge_base = value;
        assert!(config.validate().is_err());
    }
    config.merge_base = config.max_inputs;
    config.validate().unwrap();
    config.merge_base = 2;
    for value in [0, 1, config.max_inputs + 1] {
        config.fan_in = value;
        assert!(config.validate().is_err());
    }
    config.fan_in = config.max_inputs;
    config.validate().unwrap();
    config.min_budget_bytes = config.input_bytes;
    config.validate().unwrap();
    config.min_budget_bytes += 1;
    assert!(config.validate().is_err());
    config.min_budget_bytes = 0;
    assert!(config.validate().is_err());
    config = CompactionConfig::default();
    for gain in [0.0, -0.1, f64::NAN, f64::INFINITY] {
        config.min_read_gain = gain;
        assert!(config.validate().is_err());
    }
    config = CompactionConfig::default();
    config.quiet_after = Duration::ZERO;
    assert!(config.validate().is_err());
    config = CompactionConfig::default();
    config.io_budget_window = Duration::MAX;
    assert!(config.validate().is_err());
}

#[test]
fn gc_persistence_bounds_cover_decode_and_reject_overflow() {
    let mut config = GcConfig::default();
    config.validate().unwrap();
    for limit in [0, 4095, usize::MAX] {
        config.persistence.snapshot_bytes = limit;
        assert!(config.validate().is_err());
    }
    config.persistence = GcPersistenceConfig::default();
    config.persistence.snapshot_decoded_bytes = config.persistence.snapshot_bytes as u64 * 32;
    assert!(config.validate().is_err());
    config.persistence.snapshot_decoded_bytes += 4096;
    config.validate().unwrap();
    config.persistence.pack_read_bytes = u64::MAX;
    assert!(config.validate().is_err());
}

#[test]
fn compaction_packing_does_not_grant_encoded_growth() {
    let mut config = KivoConfig::default();
    config.compaction.target_bytes = 16 << 20;
    config.analytics_write.target_bytes = 128 << 20;
    assert_eq!(config.compaction_canonical_target(), 128 << 20);
    config.analytics_write.input_bytes = 64 << 20;
    assert_eq!(config.compaction_canonical_target(), 64 << 20);
    config.analytics_write.scratch_bytes = 48 << 20;
    assert_eq!(config.compaction_canonical_target(), 24 << 20);
    config.analytics_write.target_bytes = 8 << 20;
    assert_eq!(config.compaction_canonical_target(), 16 << 20);
}
