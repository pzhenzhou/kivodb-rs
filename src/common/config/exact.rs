//! Global bounds for immutable exact-directory layers and local shard files.
use super::ConfigError;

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
