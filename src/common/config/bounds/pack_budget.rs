//! Checked byte accounting for a homogeneous IPC pack before writer allocation.
use config::ConfigError;

use super::AnalyticsFormatLimits;

/// The caller obtains header/footer bounds from the schema and IPC codec.
/// A successful reservation does not confirm upload or create a PageRef.
#[derive(Clone, Debug)]
pub struct PackBudget {
    limits: AnalyticsFormatLimits,
    bytes: u64,
    pages: u32,
}
impl PackBudget {
    pub fn new(
        limits: &AnalyticsFormatLimits,
        header_bytes: u64,
        footer_bytes: u64,
        footer_decoded: u64,
    ) -> Result<Self, ConfigError> {
        limits.validate()?;
        if header_bytes > limits.pack_header_bytes
            || footer_bytes > limits.pack_footer.encoded
            || footer_decoded > limits.pack_footer.decoded
        {
            return Err(ConfigError::Message("IPC pack metadata limit".into()));
        }
        let bytes = header_bytes
            .checked_add(footer_bytes)
            .and_then(|n| n.checked_add(16))
            .filter(|n| *n <= limits.pack_bytes)
            .ok_or_else(|| ConfigError::Message("IPC pack framing limit".into()))?;
        Ok(Self {
            limits: limits.clone(),
            bytes,
            pages: 0,
        })
    }

    /// Refusal leaves accounting unchanged. Pack sealing is the caller's choice.
    pub fn reserve_page(&mut self, encoded: u64, decoded: u64) -> Result<(), ConfigError> {
        if encoded == 0
            || decoded == 0
            || encoded > self.limits.directory_page.encoded
            || decoded > self.limits.directory_page.decoded
            || self.pages >= self.limits.pack_pages
        {
            return Err(ConfigError::Message("IPC pack page limit".into()));
        }
        let bytes = self
            .bytes
            .checked_add(encoded)
            .filter(|n| *n <= self.limits.pack_bytes)
            .ok_or_else(|| ConfigError::Message("IPC pack byte limit".into()))?;
        self.bytes = bytes;
        self.pages += 1;
        Ok(())
    }

    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn pages(&self) -> u32 {
        self.pages
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refused_page_preserves_pack_accounting() {
        let limits = AnalyticsFormatLimits::correctness_profile();
        let mut budget = PackBudget::new(
            &limits,
            limits.pack_header_bytes,
            limits.pack_footer.encoded,
            limits.pack_footer.decoded,
        )
        .unwrap();
        while budget
            .reserve_page(limits.directory_page.encoded, limits.directory_page.decoded)
            .is_ok()
        {}
        assert!(budget.pages() > 0);
        assert!(budget.bytes() <= limits.pack_bytes);
        let before = (budget.bytes(), budget.pages());
        assert!(budget.reserve_page(u64::MAX, 1).is_err());
        assert_eq!((budget.bytes(), budget.pages()), before);
        assert!(PackBudget::new(&limits, limits.pack_header_bytes + 1, 1, 1).is_err());
        assert!(PackBudget::new(&limits, 1, 1, limits.pack_footer.decoded + 1).is_err());
        let mut two = limits;
        two.pack_pages = 2;
        let mut budget = PackBudget::new(&two, 64, 64, 64).unwrap();
        budget.reserve_page(64, 64).unwrap();
        budget.reserve_page(64, 64).unwrap();
        assert!(budget.reserve_page(64, 64).is_err());
    }
}
