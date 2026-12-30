//! Stable named-key Bloom encoding shared by checkpoint writers and queries.
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::{FormatError, ObjectKind, ObjectRef};
use crate::object_store;

/// Correctness defaults. The binary filter records its actual size and hash count.
const ANALYTICS_BLOOM_BITS_PER_ROW: u64 = 10;
const ANALYTICS_BLOOM_HASHES: u32 = 7;

/// File-bound filters use a versioned library bit layout and stable typed-key
/// hashes. Rust's Hash trait and randomized default seeds never define the wire.
#[cfg(test)]
pub(crate) fn encode(
    rows: u64,
    keys: impl IntoIterator<Item = Result<Vec<u8>, EngineError>>,
    cap: u64,
) -> Result<Vec<u8>, EngineError> {
    encode_with(rows, cap, |insert| {
        for key in keys {
            insert(&key?);
        }
        Ok(())
    })
}

/// Zero-allocation streaming Bloom encoder using a caller-supplied callback.
pub(crate) fn encode_with(
    rows: u64,
    cap: u64,
    feed: impl FnOnce(&mut dyn FnMut(&[u8])) -> Result<(), EngineError>,
) -> Result<Vec<u8>, EngineError> {
    let bits = rows
        .checked_mul(ANALYTICS_BLOOM_BITS_PER_ROW)
        .ok_or_else(|| failure::corrupt("Bloom size overflow"))?
        .max(512);
    failure::bound(
        "file Bloom bytes",
        bits.div_ceil(512).saturating_mul(64).saturating_add(24),
        cap,
    )?;
    let mut filter = fastbloom::BloomFilter::with_num_bits(bits as usize)
        .seed(&0)
        .hashes(ANALYTICS_BLOOM_HASHES);
    let mut insert = |key: &[u8]| {
        filter.insert_hash(Bloom::hash_key(key));
    };
    feed(&mut insert)?;
    let mut bytes = b"KIVOBL01".to_vec();
    bytes.extend_from_slice(&filter.num_hashes().to_le_bytes());
    bytes.extend_from_slice(&(filter.as_slice().len() as u64).to_le_bytes());
    for word in filter.as_slice() {
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    failure::bound("file Bloom bytes", bytes.len() as u64, cap)?;
    Ok(bytes)
}

/// A validated KIVOBL01 filter. A hit proves only possible membership.
#[derive(Debug)]
pub(crate) struct Bloom(fastbloom::BloomFilter);

impl Bloom {
    #[cfg(test)]
    pub(crate) fn decode(bytes: &[u8], object: &ObjectRef) -> Result<Self, FormatError> {
        if &object_store::digest(bytes) != object.digest() {
            return Err(FormatError::Corruption("file Bloom digest"));
        }
        Self::decode_authenticated(bytes, object)
    }

    /// The caller has verified the whole-object digest at its delivery boundary.
    pub(crate) fn decode_authenticated(
        bytes: &[u8],
        object: &ObjectRef,
    ) -> Result<Self, FormatError> {
        let bad = || FormatError::Corruption("file Bloom");
        if object.kind() != ObjectKind::Bloom
            || bytes.len() as u64 != object.length()
            || bytes.len() < 20
            || &bytes[..8] != b"KIVOBL01"
        {
            return Err(bad());
        }
        let hashes = u32::from_le_bytes(bytes[8..12].try_into().map_err(|_| bad())?);
        let words = u64::from_le_bytes(bytes[12..20].try_into().map_err(|_| bad())?);
        if hashes != ANALYTICS_BLOOM_HASHES
            || words == 0
            || words
                .checked_mul(8)
                .and_then(|length| length.checked_add(20))
                != Some(object.length())
        {
            return Err(bad());
        }
        let words = bytes[20..]
            .chunks_exact(8)
            .map(|word| word.try_into().map(u64::from_le_bytes).map_err(|_| bad()))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self(
            fastbloom::BloomFilter::from_vec(words)
                .seed(&0)
                .hashes(hashes),
        ))
    }

    pub(crate) fn hash_key(key: &[u8]) -> u64 {
        let digest = object_store::digest(key);
        let mut prefix = [0; 8];
        prefix.copy_from_slice(&digest[..8]);
        u64::from_le_bytes(prefix)
    }

    pub(crate) fn may_contain_hash(&self, hash: u64) -> bool {
        self.0.contains_hash(hash)
    }

    #[cfg(test)]
    pub(crate) fn may_contain(&self, key: &[u8]) -> bool {
        self.may_contain_hash(Self::hash_key(key))
    }

    pub(crate) fn memory_bytes(&self) -> usize {
        std::mem::size_of_val(self.0.as_slice())
    }
}

use crate::domain::path::CanonicalPath;

/// Exact keys and proper prefixes use separate tags so siblings can stay clean.
fn path_hashes(field: u64, path: &CanonicalPath, insert: bool, mut visit: impl FnMut(u64)) {
    let mut input = Vec::with_capacity(13 + path.encoded().len());
    input.extend_from_slice(b"KRP5");
    input.extend_from_slice(&field.to_le_bytes());
    input.extend_from_slice(&[0; 3]);
    for (i, key) in path.segments().enumerate() {
        input.extend_from_slice(&(key.len() as u32).to_le_bytes());
        input.extend_from_slice(key.as_bytes());
        input[13] = (i + 1) as u8;
        let full = i + 1 == path.depth();
        input[12] = u8::from(insert && !full);
        visit(Bloom::hash_key(&input));
        if full && !insert {
            input[12] = 1;
            visit(Bloom::hash_key(&input));
        }
    }
}

pub(crate) fn include_path(words: &mut [u64; 4], field: u64, path: &CanonicalPath) {
    let mut filter = fastbloom::BloomFilter::from_vec(words.to_vec())
        .seed(&0)
        .hashes(4);
    path_hashes(field, path, true, |h| {
        filter.insert_hash(h);
    });
    words.copy_from_slice(filter.as_slice());
}

pub(crate) fn overlaps(words: [u64; 4], field: u64, path: &CanonicalPath) -> bool {
    let filter = fastbloom::BloomFilter::from_vec(words.to_vec())
        .seed(&0)
        .hashes(4);
    let mut hit = false;
    path_hashes(field, path, false, |h| hit |= filter.contains_hash(h));
    hit
}
