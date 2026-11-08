//! Read cache of one database (HLD part 6, E7).
//!
//! The cache holds Vortex segments, Vortex footers and whole small objects
//! (deletion selections, bloom objects) under one byte-weighted capacity. It
//! is not authoritative: a lookup that misses reads the object (6.5). Entries
//! need no invalidation, because an `ObjectRef` pins immutable content.
//!
//! This cache stores no entries yet, so every lookup misses. The store is
//! where these rules apply:
//!
//! - A segment enters the store only after its CRC32C matches (E7 rule 2).
//! - A stored segment is verified again before it is returned. A mismatch
//!   removes the entry and is a miss (E7 rule 1, R3).
//! - `FileSegments` reads a segment again once, directly from the object and
//!   not through the cache, when S3 bytes fail verification (E7 rule 3).
use std::future::Future;
use std::sync::Arc;

use datafusion::execution::memory_pool::MemoryReservation;
use futures_util::FutureExt;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::ByteBuffer;
use vortex::file::{Footer, SegmentSpec};
use vortex::io::VortexReadAt;
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

use super::error::to_vortex;
use super::objects::FileReader;
use super::registry::Registration;
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::storage::analytics::ObjectRef;

/// One key space for every cached object (6.3).
#[expect(
    dead_code,
    reason = "the cache store hashes keys; this cache stores no entries yet"
)]
enum CacheKey {
    Segment {
        object: Arc<ObjectRef>,
        segment: SegmentId,
    },
    Footer {
        object: Arc<ObjectRef>,
    },
    Object {
        object: Arc<ObjectRef>,
    },
}

enum CacheValue {
    Bytes(ByteBuffer),
    Footer(Footer),
}

/// The read cache. Lookups and admissions take no lock that query code holds.
#[derive(Default)]
pub(super) struct ReadCache {}

impl ReadCache {
    fn lookup(&self, _key: &CacheKey) -> Option<CacheValue> {
        None
    }

    fn admit(&self, _key: CacheKey, _value: CacheValue) {}

    /// The footer of a data object, if cached.
    pub(super) fn footer(&self, object: &Arc<ObjectRef>) -> Option<Footer> {
        match self.lookup(&CacheKey::Footer {
            object: object.clone(),
        }) {
            Some(CacheValue::Footer(footer)) => Some(footer),
            _ => None,
        }
    }

    pub(super) fn put_footer(&self, object: &Arc<ObjectRef>, footer: Footer) {
        self.admit(
            CacheKey::Footer {
                object: object.clone(),
            },
            CacheValue::Footer(footer),
        );
    }

    /// A whole small object: a cached copy, or `fetch` on a miss.
    pub(super) async fn object<Fetch>(
        &self,
        object: &Arc<ObjectRef>,
        fetch: impl FnOnce() -> Fetch,
    ) -> Result<ByteBuffer, EngineError>
    where
        Fetch: Future<Output = Result<bytes::Bytes, EngineError>>,
    {
        let key = CacheKey::Object {
            object: object.clone(),
        };
        if let Some(CacheValue::Bytes(bytes)) = self.lookup(&key) {
            return Ok(bytes);
        }
        let bytes = ByteBuffer::from(fetch().await?);
        self.admit(key, CacheValue::Bytes(bytes.clone()));
        Ok(bytes)
    }

    /// The segment view of one opened data object.
    pub(super) fn file(self: &Arc<Self>, object: Arc<ObjectRef>) -> FileSegmentCache {
        FileSegmentCache {
            cache: self.clone(),
            object,
        }
    }
}

/// The segments of one opened data object.
#[derive(Clone)]
pub(super) struct FileSegmentCache {
    cache: Arc<ReadCache>,
    object: Arc<ObjectRef>,
}

impl FileSegmentCache {
    fn key(&self, segment: SegmentId) -> CacheKey {
        CacheKey::Segment {
            object: self.object.clone(),
            segment,
        }
    }

    fn get(&self, segment: SegmentId) -> Option<ByteBuffer> {
        match self.cache.lookup(&self.key(segment)) {
            Some(CacheValue::Bytes(bytes)) => Some(bytes),
            _ => None,
        }
    }

    fn put(&self, segment: SegmentId, bytes: ByteBuffer) {
        self.cache
            .admit(self.key(segment), CacheValue::Bytes(bytes));
    }
}

/// The segment source of a query file (6.2). It sits between the root
/// layout's `VerifyingSource` and Vortex's own source, which coalesces reads
/// through `FileReader`. KivoDB owns this position, so the cache and the
/// re-read of E7 do not depend on Vortex internals.
pub(super) struct FileSegments {
    cache: FileSegmentCache,
    inner: Arc<dyn SegmentSource>,
    direct: FileReader,
    segments: Arc<[SegmentSpec]>,
    checksums: Arc<[u32]>,
    charge: Arc<MemoryReservation>,
    registration: Arc<Registration>,
}

impl FileSegments {
    pub(super) fn new(
        cache: FileSegmentCache,
        inner: Arc<dyn SegmentSource>,
        direct: FileReader,
        segments: Arc<[SegmentSpec]>,
        checksums: Arc<[u32]>,
        charge: Arc<MemoryReservation>,
        registration: Arc<Registration>,
    ) -> Self {
        Self {
            cache,
            inner,
            direct,
            segments,
            checksums,
            charge,
            registration,
        }
    }
}

impl SegmentSource for FileSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let cached = self.cache.get(id);
        let inner = self.inner.clone();
        let direct = self.direct.clone();
        let cache = self.cache.clone();
        let spec = self.segments.get(*id as usize).copied();
        let expected = self.checksums.get(*id as usize).copied();
        let charge = self.charge.clone();
        let registration = self.registration.clone();
        async move {
            let corrupt = |message: &str| {
                to_vortex(failure::corrupt(format!(
                    "data object {} segment {id}: {message}",
                    cache.object.key(),
                )))
            };
            let spec = spec.ok_or_else(|| corrupt("missing segment specification"))?;
            let expected = expected.ok_or_else(|| corrupt("missing CRC32C"))?;
            let valid = |bytes: &ByteBuffer| {
                bytes.len() == spec.length as usize && crc32c::crc32c(bytes.as_slice()) == expected
            };
            // The cache has no storage yet. Only verified bytes are admitted.
            let bytes = if let Some(bytes) = cached.filter(&valid) {
                bytes
            } else {
                let first = inner.request(id).await?;
                let bytes = first
                    .as_host_opt()
                    .ok_or_else(|| corrupt("not in host memory"))?;
                if valid(bytes) {
                    bytes.clone()
                } else {
                    // Bypass the shared segment future: it retains the first bytes.
                    let reread = direct
                        .read_at(spec.offset, spec.length as usize, spec.alignment)
                        .await?;
                    let bytes = reread
                        .as_host_opt()
                        .ok_or_else(|| corrupt("not in host memory"))?;
                    if !valid(bytes) {
                        return Err(corrupt("CRC32C mismatch after one re-read"));
                    }
                    bytes.clone()
                }
            };
            charge.try_grow(bytes.len()).map_err(|_| {
                to_vortex(EngineError::ResourceExhausted {
                    resource: "query memory",
                })
            })?;
            cache.put(id, bytes.clone());
            registration.metrics().scan_segment(bytes.len());
            Ok(BufferHandle::new_host(bytes))
        }
        .boxed()
    }
}
