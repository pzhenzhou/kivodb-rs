//! Fixed analytics transport sizes. These do not activate the new format.
pub const ANALYTICS_DATA_MAX_BYTES: u64 = 256 << 20;
pub const INTEGRITY_BLOCK_BYTES: u64 = 256 << 10;

/// One directory node's owned decoded content plus Arc, bounds and root metadata.
pub fn index_node_charge(decoded_page_cap: u64) -> Result<u64, ConfigError> {
    decoded_page_cap
        .checked_add(4096)
        .filter(|_| decoded_page_cap > 0)
        .ok_or_else(|| ConfigError::Message("invalid index node charge".into()))
}

use super::ConfigError;

/// Independent file/transport capacities. Composition must reserve these in
/// the unified resource owner before using them; this value grants no lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnalyticsIoLimits {
    pub data_target_bytes: u64,
    pub data_max_bytes: u64,
    pub upload_bytes: u64,
    pub metadata_max_bytes: u64,
    pub range_request_bytes: u64,
    pub range_inflight_bytes: u64,
    pub range_requests: u32,
    pub maintenance_range_bytes: u64,
    pub maintenance_range_requests: u32,
}
impl Default for AnalyticsIoLimits {
    fn default() -> Self {
        Self {
            data_target_bytes: 128 << 20,
            data_max_bytes: ANALYTICS_DATA_MAX_BYTES,
            upload_bytes: ANALYTICS_DATA_MAX_BYTES,
            metadata_max_bytes: 1 << 20,
            range_request_bytes: 8 << 20,
            range_inflight_bytes: 64 << 20,
            range_requests: 16,
            maintenance_range_bytes: 16 << 20,
            maintenance_range_requests: 2,
        }
    }
}
impl AnalyticsIoLimits {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.data_target_bytes == 0
            || self.data_target_bytes > self.data_max_bytes
            || self.data_max_bytes > ANALYTICS_DATA_MAX_BYTES
            || self.upload_bytes < self.data_max_bytes
            || self.upload_bytes > ANALYTICS_DATA_MAX_BYTES
            || self.metadata_max_bytes == 0
            || self.metadata_max_bytes > self.upload_bytes
            || self.range_request_bytes < INTEGRITY_BLOCK_BYTES
            || self.range_request_bytes > 8 << 20
            || self.maintenance_range_bytes < 16 << 20
            || self.maintenance_range_bytes > self.range_inflight_bytes
            || self.maintenance_range_requests < 2
            || self.maintenance_range_requests > self.range_requests
            || self.range_requests > 128
        {
            return Err(ConfigError::Message(
                "invalid analytics I/O capacities".into(),
            ));
        }
        Ok(())
    }
}

/// Capacity relation for a history's install handoff. R includes every allowed
/// Tail node, including accepted reservations and old snapshots. The caller
/// must derive R from the actual node cost model before enabling maintenance.
pub fn validate_analytics_handoff(
    retained_limit: u64,
    root_overhead: u64,
    handoff_bytes: u64,
) -> Result<(), ConfigError> {
    let required = retained_limit
        .checked_add(root_overhead)
        .ok_or_else(|| ConfigError::Message("analytics handoff size overflow".into()))?;
    if retained_limit == 0 || root_overhead == 0 || handoff_bytes < required {
        return Err(ConfigError::Message(
            "analytics handoff must cover R plus root overhead".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_range_and_handoff_are_independent_capacities() {
        AnalyticsIoLimits::default().validate().unwrap();
        for limits in [
            AnalyticsIoLimits {
                upload_bytes: (256 << 20) - 1,
                ..Default::default()
            },
            AnalyticsIoLimits {
                data_max_bytes: (256 << 20) + 1,
                ..Default::default()
            },
            AnalyticsIoLimits {
                range_request_bytes: (8 << 20) + 1,
                ..Default::default()
            },
            AnalyticsIoLimits {
                maintenance_range_requests: 1,
                ..Default::default()
            },
            AnalyticsIoLimits {
                range_inflight_bytes: (16 << 20) - 1,
                ..Default::default()
            },
        ] {
            assert!(limits.validate().is_err());
        }
        assert!(validate_analytics_handoff(1024, 64, 1088).is_ok());
        assert!(validate_analytics_handoff(1024, 64, 1087).is_err());
        assert!(validate_analytics_handoff(u64::MAX, 1, u64::MAX).is_err());
        assert!(validate_analytics_handoff(0, 64, 1088).is_err());
    }
}
