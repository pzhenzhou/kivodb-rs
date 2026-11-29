//! Bounds for private directory construction. Values are correctness defaults.
use super::ConfigError;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TreeBuildConfig {
    pub workspace_bytes: u64,
    pub global_workspace_bytes: u64,
    pub workers: u64,
    pub keys_per_chunk: usize,
    pub pages_per_read: usize,
}
impl Default for TreeBuildConfig {
    fn default() -> Self {
        Self {
            workspace_bytes: 64 << 20,
            global_workspace_bytes: 128 << 20,
            workers: 2,
            keys_per_chunk: 256,
            pages_per_read: 16,
        }
    }
}
impl TreeBuildConfig {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.workspace_bytes == 0
            || self.global_workspace_bytes < self.workspace_bytes
            || self.workers == 0
            || self.keys_per_chunk == 0
            || self.keys_per_chunk > 4096
            || self.pages_per_read == 0
            || self.pages_per_read > 128
        {
            return Err(ConfigError::Message("invalid tree build bounds".into()));
        }
        Ok(())
    }
}
