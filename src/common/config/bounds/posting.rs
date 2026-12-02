//! Bounds for the standard Roaring payload inside one posting page.

use config::ConfigError;

#[derive(Clone, Debug)]
pub struct PostingLimits {
    pub max_payload_bytes: usize,
}
impl Default for PostingLimits {
    fn default() -> Self {
        Self {
            max_payload_bytes: 131_104,
        }
    }
}
impl PostingLimits {
    pub fn validate(&self) -> Result<(), ConfigError> {
        if !(8..=131_104).contains(&self.max_payload_bytes) {
            return Err(ConfigError::Message(
                "posting payload limit must be in 8..=131104".into(),
            ));
        }
        Ok(())
    }
}
