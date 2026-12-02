//! Codec-provided linear bounds; configuration owns effective schema limits.
use config::ConfigError;

use super::{AnalyticsFormatLimits, SchemaLimits};

/// A proved upper bound `fixed + key_copies * maximum_tuple_bytes` for a
/// mandatory page shape. Fixed charges include worst-case alignment padding.
#[derive(Clone, Copy, Debug)]
pub struct TuplePageBudget {
    pub fixed_encoded: u64,
    pub fixed_decoded: u64,
    pub key_copies: u64,
    pub decoded_key_copies: u64,
}
impl AnalyticsFormatLimits {
    /// Derive the shared input limit from mandatory leaf and four-child pages.
    /// The codec supplies costs; it does not choose a separate input key limit.
    pub fn derive_schema_limits(
        &self,
        pages: &[TuplePageBudget],
    ) -> Result<SchemaLimits, ConfigError> {
        self.validate()?;
        if pages.is_empty() {
            return Err(ConfigError::Message("missing tuple page bounds".into()));
        }
        let mut key = i32::MAX as u64;
        for page in pages {
            if page.key_copies == 0 || page.decoded_key_copies == 0 {
                return Err(ConfigError::Message("missing tuple charge".into()));
            }
            let encoded = self.directory_page.encoded.checked_sub(page.fixed_encoded);
            let decoded = self.directory_page.decoded.checked_sub(page.fixed_decoded);
            let available = encoded
                .zip(decoded)
                .map(|(a, b)| (a / page.key_copies).min(b / page.decoded_key_copies))
                .filter(|n| *n != 0)
                .ok_or_else(|| {
                    ConfigError::Message("minimum directory page does not fit".into())
                })?;
            key = key.min(available);
        }
        Ok(SchemaLimits {
            max_definition_bytes: self.schema.encoded as usize,
            max_depth: usize::from(self.data_depth),
            max_key_bytes: key as usize,
            ..SchemaLimits::default()
        })
    }
}
