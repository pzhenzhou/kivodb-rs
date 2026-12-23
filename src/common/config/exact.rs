//! Global bounds for immutable exact-directory layers and local shard files.
use super::{ANALYTICS_DATA_MAX_BYTES, ArtifactCaps, ConfigError};

pub const EXACT_SHARD_ENTRIES: usize = 1_000_000;
pub const EXACT_L0_LAYERS: usize = 3;
pub const EXACT_L0_BATCH_ENTRIES: usize = 32_768;
/// Admission allowance for three bounded fixed-key delta builds.
pub const EXACT_MIN_MEMORY_BYTES: u64 =
    EXACT_L0_LAYERS as u64 * (EXACT_L0_BATCH_ENTRIES as u64 * 128 + 4096);

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ExactConfig {
    pub memory_bytes: u64,
    pub local_bytes: u64,
}
impl Default for ExactConfig {
    fn default() -> Self {
        Self {
            memory_bytes: 512_000_000,
            local_bytes: 8 << 30,
        }
    }
}
impl ExactConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.memory_bytes < EXACT_MIN_MEMORY_BYTES || self.local_bytes == 0 {
            return Err(ConfigError::Message(
                "invalid exact-directory memory or disk limit".into(),
            ));
        }
        Ok(())
    }
}

/// A minimum IPC envelope for metadata, schema and a small batch. Larger
/// rows still have to pass the format's measured shape check.
const MIN_PK_IPC_ENCODED_BYTES: u64 = 64 << 10;

pub(crate) struct ExactLimits {
    pub read_ipc: ArtifactCaps,
    pub write_ipc: ArtifactCaps,
    pub shard: u64,
}

impl ExactLimits {
    pub(super) fn derive(object: usize, maintenance: u64) -> Self {
        let object = object as u64;
        let encoded = object.min(maintenance / 4);
        Self {
            // Legacy objects pay their actual body and page reservations together.
            read_ipc: ArtifactCaps {
                encoded: object.min(maintenance),
                decoded: maintenance,
            },
            write_ipc: ArtifactCaps {
                encoded,
                decoded: (encoded * 3).min(maintenance - encoded),
            },
            // Raw shard downloads require one body and no IPC workspace.
            shard: object.min(ANALYTICS_DATA_MAX_BYTES).min(maintenance),
        }
    }

    pub(super) fn validate(&self) -> Result<(), ConfigError> {
        if self.write_ipc.encoded < MIN_PK_IPC_ENCODED_BYTES {
            return Err(ConfigError::Message(
                "exact PK recovery requires a 64 KiB object cap and 256 KiB maintenance workspace"
                    .into(),
            ));
        }
        Ok(())
    }
}
