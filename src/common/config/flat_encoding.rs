//! Structural accounting for the restricted single-chunk Vortex 0.88 experiment.
//! Source derivation and scope: docs/index-flat-write-bound.md.
//! These values do not describe the default compression strategy or process RSS.
use super::ConfigError;

/// Experiment capacities. Scratch excludes the caller's input and file output.
#[derive(Clone, Copy, Debug)]
pub struct FlatWriteLimits {
    pub file_bytes: u64,
    pub scratch_bytes: u64,
    pub footer_bytes: u64,
}

impl FlatWriteLimits {
    #[cfg(test)]
    pub fn correctness_profile() -> Self {
        Self {
            file_bytes: 256 << 20,
            scratch_bytes: 256 << 20,
            footer_bytes: 64 << 20,
        }
    }

    pub fn admits(self, bound: FlatEncodingBound) -> bool {
        bound.file_bytes <= self.file_bytes
            && bound.scratch_bytes <= self.scratch_bytes
            && bound.footer_bytes <= self.footer_bytes
    }
}

/// Arrow buffers already owned by the caller remain a separate resource lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FlatEncodingBound {
    pub file_bytes: u64,
    pub scratch_bytes: u64,
    pub footer_bytes: u64,
    pub serialization_bytes: u64,
    pub canonical_nodes: u64,
}
impl FlatEncodingBound {
    /// `schema_bytes` bounds the complete IPC schema before serialization. `nodes` counts physical
    /// Arrow children, including Variant storage. Only the audited canonical scalar,
    /// Struct/List and unshredded Variant imports are covered. No dictionaries,
    /// views, run-end encoding, compression plugins or precomputed statistics.
    /// This test prototype does not itself acquire or enforce resource reservations.
    pub fn derive(
        input_bytes: u64,
        nodes: u64,
        schema_bytes: u64,
        depth: u64,
    ) -> Result<Self, ConfigError> {
        fn add(a: u64, b: u64) -> Result<u64, ConfigError> {
            a.checked_add(b)
                .ok_or_else(|| ConfigError::Message("flat encoding bound overflow".into()))
        }
        fn mul(a: u64, b: u64) -> Result<u64, ConfigError> {
            a.checked_mul(b)
                .ok_or_else(|| ConfigError::Message("flat encoding bound overflow".into()))
        }
        if nodes == 0 || depth > u64::from(super::MAX_ANALYTICS_DATA_DEPTH) || schema_bytes == 0 {
            return Err(ConfigError::Message("invalid flat encoding shape".into()));
        }
        // A canonical Arrow node needs at most its data node, an offsets node,
        // a validity node and one extension/storage wrapper. Add the file root.
        let canonical_nodes = add(mul(nodes, 4)?, 4)?;
        // Account for fixed node/vtable/child/buffer vectors. Nested type/name
        // metadata can be repeated once at every ancestor, hence depth + 1.
        let type_metadata = mul(schema_bytes, add(depth, 1)?)?;
        let serialization_bytes = add(
            4096,
            add(mul(canonical_nodes, 256)?, mul(type_metadata, 2)?)?,
        )?;
        // One data segment. Include the optional inline array node twice,
        // the DType, exact Arrow schema segment and fixed postscript/framing.
        let footer_bytes = add(
            4096,
            add(mul(serialization_bytes, 2)?, mul(schema_bytes, 5)?)?,
        )?;
        // Buffer alignment is at most 64 for the audited Arrow scalar imports.
        // Four buffers per canonical node is conservative for this type set.
        let padding = mul(canonical_nodes, 4 * 63)?;
        let file_bytes = add(
            add(add(input_bytes, mul(canonical_nodes, 128)?)?, padding)?,
            add(serialization_bytes, footer_bytes)?,
        )?;
        // Worst case retains the original and one normalized copy of buffers.
        // Two live FlatBuffer builders/copies use <= 8 times the metadata
        // bound including doubling growth; node/control allocations use 1 KiB
        // per canonical node. The drain adapter uses a 64 KiB copy and the
        // Tokio file adapter can retain a second copy of that chunk.
        // Output and caller input are charged separately.
        let scratch_bytes = add(
            add(input_bytes, 128 << 10)?,
            add(
                add(
                    mul(canonical_nodes, 1024)?,
                    mul(mul(nodes, 256)?, add(depth, 1)?)?,
                )?,
                mul(add(serialization_bytes, footer_bytes)?, 8)?,
            )?,
        )?;
        Ok(Self {
            file_bytes,
            scratch_bytes,
            footer_bytes,
            serialization_bytes,
            canonical_nodes,
        })
    }
}
