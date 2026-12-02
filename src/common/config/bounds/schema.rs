//! Limits for schema compilation and typed key encoding.

/// Internal format and input limits. They do not impose a tail-memory quota.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaLimits {
    pub max_definition_bytes: usize,
    pub max_depth: usize,
    pub max_fields: usize,
    pub max_keys: usize,
    pub max_key_fields: usize,
    pub max_key_bytes: usize,
}

impl Default for SchemaLimits {
    fn default() -> Self {
        Self {
            max_definition_bytes: 1 << 20,
            max_depth: 64,
            max_fields: 4096,
            max_keys: 1024,
            max_key_fields: 256,
            max_key_bytes: 1 << 20,
        }
    }
}

impl SchemaLimits {
    /// A logical nesting level uses several JSON objects and arrays. Keep the
    /// parser bound separate from the business type depth and below a fixed cap.
    pub(crate) fn json_depth(&self) -> Result<usize, config::ConfigError> {
        if !(1..=64).contains(&self.max_depth) {
            return Err(config::ConfigError::Message(
                "schema max_depth must be in 1..=64".into(),
            ));
        }
        Ok(self.max_depth * 4 + 16)
    }
}
