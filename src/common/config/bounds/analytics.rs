//! Candidate analytics format parameters. These do not activate a storage format.

use serde::{Deserialize, Serialize};

/// Maximum physical depth verified with the pinned Vortex flat strategy.
pub const MAX_ANALYTICS_DATA_DEPTH: u16 = 16;

use config::ConfigError;

/// Encoded and decoded allocation caps are independent quantities.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArtifactCaps {
    #[serde(with = "super::decimal")]
    pub encoded: u64,
    #[serde(with = "super::decimal")]
    pub decoded: u64,
}

/// Immutable per-history format limits, once approved and persisted by an owner.
/// Each history retains the limits used to encode its files.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyticsFormatLimits {
    /// Verified physical Arrow depth for the initial flat writer.
    #[serde(with = "super::decimal")]
    pub data_depth: u16,
    /// Physical Arrow nodes, including system and Variant storage children.
    #[serde(with = "super::decimal")]
    pub data_nodes: u32,
    pub directory_page: ArtifactCaps,
    pub selection_page: ArtifactCaps,
    pub result_segment: ArtifactCaps,
    pub file_descriptor: ArtifactCaps,
    /// Complete zonemap index, shard, or per-manifest deletion table.
    pub zonemap: ArtifactCaps,
    pub schema: ArtifactCaps,
    pub manifest: ArtifactCaps,
    #[serde(with = "super::decimal")]
    pub pack_bytes: u64,
    #[serde(with = "super::decimal")]
    pub pack_pages: u32,
    /// IPC schema message and leading file framing, separate from the footer.
    #[serde(with = "super::decimal")]
    pub pack_header_bytes: u64,
    pub pack_footer: ArtifactCaps,
    /// Target fill in basis points (10000 = 100%). Hard caps always take precedence.
    #[serde(with = "super::decimal")]
    pub ordinary_fill_bps: u16,
    #[serde(with = "super::decimal")]
    pub right_edge_fill_bps: u16,
}

impl AnalyticsFormatLimits {
    /// Deterministic correctness profile. This is not a production recommendation
    /// or evidence that every page/schema/value fits these caps.
    pub fn correctness_profile() -> Self {
        Self::reader_limits()
    }

    /// Maximum supported analytics-1 profile, including graph reads where
    /// GC has an object identity but no live table definition.
    pub(crate) fn reader_limits() -> Self {
        let page = ArtifactCaps {
            encoded: 256 << 10,
            decoded: 1 << 20,
        };
        Self {
            data_depth: MAX_ANALYTICS_DATA_DEPTH,
            data_nodes: 4096,
            directory_page: page,
            selection_page: page,
            result_segment: ArtifactCaps {
                encoded: 4 << 20,
                decoded: 16 << 20,
            },
            file_descriptor: page,
            zonemap: ArtifactCaps {
                encoded: 8 << 20,
                decoded: 32 << 20,
            },
            schema: ArtifactCaps {
                encoded: 1 << 20,
                decoded: 4 << 20,
            },
            manifest: ArtifactCaps {
                encoded: 1 << 20,
                decoded: 4 << 20,
            },
            pack_bytes: 16 << 20,
            pack_pages: 64,
            pack_header_bytes: 256 << 10,
            pack_footer: ArtifactCaps {
                encoded: 256 << 10,
                decoded: 1 << 20,
            },
            ordinary_fill_bps: 5000,
            right_edge_fill_bps: 9500,
        }
    }

    /// Validate parameter arithmetic, not entry representability. Schema-aware
    /// IPC bounds must separately prove that required leaf/internal pages fit.
    pub fn validate(&self) -> Result<(), ConfigError> {
        let caps = [
            self.directory_page,
            self.selection_page,
            self.result_segment,
            self.file_descriptor,
            self.zonemap,
            self.schema,
            self.manifest,
            self.pack_footer,
        ];
        if self.data_nodes == 0
            || self.data_nodes > 4096
            || !(1..=MAX_ANALYTICS_DATA_DEPTH).contains(&self.data_depth)
            || caps.iter().any(|c| {
                c.encoded == 0
                    || c.decoded == 0
                    || c.encoded > i32::MAX as u64
                    || c.decoded > i32::MAX as u64
            })
            || self.pack_bytes == 0
            || self.pack_bytes > 256 << 20
            || self.pack_header_bytes == 0
            || self.pack_header_bytes > self.pack_bytes
            || self.pack_pages == 0
            || self.pack_pages > 65536
            || self.ordinary_fill_bps == 0
            || self.right_edge_fill_bps > 10000
            || self.ordinary_fill_bps > self.right_edge_fill_bps
        {
            return Err(ConfigError::Message(
                "invalid analytics format limits".into(),
            ));
        }
        // Schema/footer bytes and file framing are charged independently of a
        // page. A page-count cap is not a promise that all maximum pages fit.
        let minimum = self
            .directory_page
            .encoded
            .max(self.selection_page.encoded)
            .checked_add(self.pack_footer.encoded)
            .and_then(|n| n.checked_add(self.pack_header_bytes))
            .and_then(|n| n.checked_add(16))
            .ok_or_else(|| ConfigError::Message("analytics pack bound overflow".into()))?;
        if minimum > self.pack_bytes {
            return Err(ConfigError::Message(
                "analytics pack cannot hold one maximum page and footer".into(),
            ));
        }
        Ok(())
    }

    /// Largest encoded bound of one control artifact or pack. A writer whose
    /// file cap is lower cannot encode every artifact that a publication needs.
    pub fn max_artifact_bytes(&self) -> u64 {
        [
            self.directory_page,
            self.selection_page,
            self.result_segment,
            self.file_descriptor,
            self.zonemap,
            self.schema,
            self.manifest,
            self.pack_footer,
        ]
        .iter()
        .map(|caps| caps.encoded)
        .fold(self.pack_bytes, u64::max)
    }

    /// Target only; the builder must also respect hard limits and minimum child
    /// counts. It must prove right-edge ordering before selecting that target.
    pub fn fill_target_bytes(&self, right_edge: bool) -> Result<u64, ConfigError> {
        self.validate()?;
        let bps = if right_edge {
            self.right_edge_fill_bps
        } else {
            self.ordinary_fill_bps
        };
        self.directory_page
            .encoded
            .checked_mul(u64::from(bps))
            .map(|n| n / 10000)
            .ok_or_else(|| ConfigError::Message("analytics fill bound overflow".into()))
    }
}

impl AnalyticsFormatLimits {
    /// Reopening needs capacity for every persisted bound. Fill targets belong
    /// to the history and are not replaced with this process's preferred values.
    pub fn supports(&self, persisted: &Self) -> Result<bool, ConfigError> {
        self.validate()?;
        persisted.validate()?;
        let local = [
            self.directory_page,
            self.selection_page,
            self.result_segment,
            self.file_descriptor,
            self.zonemap,
            self.schema,
            self.manifest,
            self.pack_footer,
        ];
        let remote = [
            persisted.directory_page,
            persisted.selection_page,
            persisted.result_segment,
            persisted.file_descriptor,
            persisted.zonemap,
            persisted.schema,
            persisted.manifest,
            persisted.pack_footer,
        ];
        Ok(local
            .iter()
            .zip(remote)
            .all(|(a, b)| a.encoded >= b.encoded && a.decoded >= b.decoded)
            && self.data_depth >= persisted.data_depth
            && self.data_nodes >= persisted.data_nodes
            && self.pack_bytes >= persisted.pack_bytes
            && self.pack_pages >= persisted.pack_pages
            && self.pack_header_bytes >= persisted.pack_header_bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn supported_history_checks_both_zonemap_limits() {
        let available = AnalyticsFormatLimits::correctness_profile();
        let mut stored = available.clone();
        stored.zonemap.encoded += 1;
        assert!(!available.supports(&stored).unwrap());
        stored = available.clone();
        stored.zonemap.decoded += 1;
        assert!(!available.supports(&stored).unwrap());
    }

    #[test]
    fn correctness_parameters_and_fill_bounds_are_explicit() {
        let limits = AnalyticsFormatLimits::correctness_profile();
        limits.validate().unwrap();
        assert_eq!(limits.fill_target_bytes(false).unwrap(), 131072);
        assert_eq!(limits.fill_target_bytes(true).unwrap(), 249036);
        for (ordinary, right) in [(0, 9500), (9500, 5000), (5000, 10001)] {
            let limits = AnalyticsFormatLimits {
                ordinary_fill_bps: ordinary,
                right_edge_fill_bps: right,
                ..limits.clone()
            };
            assert!(limits.validate().is_err());
        }
    }

    #[test]
    fn invalid_pack_and_allocation_caps_are_rejected() {
        let mut limits = AnalyticsFormatLimits::correctness_profile();
        limits.pack_bytes = limits.directory_page.encoded;
        assert!(limits.validate().is_err());
        limits = AnalyticsFormatLimits::correctness_profile();
        limits.pack_pages = 0;
        assert!(limits.validate().is_err());
        limits = AnalyticsFormatLimits::correctness_profile();
        limits.pack_footer.decoded = u64::MAX;
        assert!(limits.validate().is_err());
    }
}
