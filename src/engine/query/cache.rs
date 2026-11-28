//! Read cache of one database (HLD part 6, E7).
//!
//! The cache holds Vortex segments, Vortex footers and whole small objects
//! (deletion selections, bloom objects) under one byte-weighted capacity. It
//! is not authoritative: a lookup that misses reads the object (6.5). Entries
//! need no invalidation, because an `ObjectRef` pins immutable content.
//!
//! Origin bytes enter the cache only after verification. Foyer owns cache
//! integrity; format decoders still validate every read. `FileSegments`
//! bypasses Vortex's shared source for the one origin reread allowed by E7.
mod flight;
mod store;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::execution::memory_pool::MemoryReservation;
use futures_util::FutureExt;
use tokio::runtime::Handle;
use tokio::time::Instant;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::file::{Footer, SegmentSpec};
use vortex::layout::segments::{SegmentFuture, SegmentId, SegmentSource};

use self::flight::Flights;
use self::store::{CacheValue, Store, StoreKey};
use super::error::{from_vortex, to_vortex};
use super::objects::{FileReader, QueryReads, range_error};
use super::registry::Registration;
use super::sample::{CacheMetrics, CacheSample};
use crate::common::config::{AnalyticsFormatLimits, KivoConfig};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::FormatError;
use crate::format::row_selection::{Domain, DomainKind, SelectionPage};
use crate::format::zonemap::selection;
use crate::storage::analytics::{ByteRange, FileState, ObjectRef, SelectionMode};

/// One key space for every cached object (6.3).
enum CacheKey<'a> {
    Segment {
        object: &'a ObjectRef,
        segment: SegmentId,
    },
    Footer {
        object: &'a ObjectRef,
    },
    Object {
        object: &'a ObjectRef,
    },
}

impl CacheKey<'_> {
    fn stored(&self) -> StoreKey {
        match self {
            Self::Segment { object, segment } => StoreKey::new(object, 1, **segment),
            Self::Footer { object } => StoreKey::new(object, 2, 0),
            Self::Object { object } => StoreKey::new(object, 3, 0),
        }
    }
}

#[derive(Clone, Copy)]
enum BytesSource {
    Cache,
    Origin,
}

struct CachedRange<'a> {
    key: StoreKey,
    length: u64,
    identity: &'a str,
    alignment: Alignment,
}

/// One database owns the tiers, byte metrics and origin-read elections.
pub(super) struct ReadCache {
    store: Store,
    flights: Flights<ByteBuffer>,
    footer_flights: Flights<Footer>,
    metrics: CacheMetrics,
}

impl ReadCache {
    pub(super) fn new(config: &KivoConfig, read: Handle) -> Self {
        Self {
            store: Store::new(config, read),
            flights: Flights::default(),
            footer_flights: Flights::default(),
            metrics: CacheMetrics::default(),
        }
    }

    /// Create the cache structure and start disk-tier recovery (6.5).
    pub(super) async fn open(&self) -> Result<(), EngineError> {
        self.store.open().await
    }

    #[cfg(test)]
    pub(super) async fn ready(&self) {
        self.store.ready().await;
    }

    pub(super) async fn close(&self) {
        self.store.close().await;
    }

    pub(super) fn sample(&self) -> CacheSample {
        self.metrics.sample()
    }

    /// Footers are Rust values and never enter the disk tier.
    pub(super) fn footer(&self, object: &Arc<ObjectRef>) -> Option<Footer> {
        match self.store.memory(&CacheKey::Footer { object }.stored()) {
            Some(CacheValue::Footer(footer)) => Some(footer),
            _ => None,
        }
    }

    pub(super) fn put_footer(&self, object: &Arc<ObjectRef>, footer: Footer) {
        self.store.admit(
            CacheKey::Footer { object }.stored(),
            CacheValue::Footer(footer),
        );
    }

    /// Coalesce footer opens while the elected query owns the object read.
    pub(super) async fn open_footer<F: Future<Output = Result<Footer, EngineError>>>(
        &self,
        object: &Arc<ObjectRef>,
        registration: &Registration,
        fetch: impl FnOnce() -> F,
    ) -> Result<Footer, EngineError> {
        if let Some(footer) = self.footer(object) {
            return Ok(footer);
        }
        self.footer_flights
            .read(
                CacheKey::Footer { object }.stored(),
                registration,
                || async {
                    if let Some(footer) = self.footer(object) {
                        return Ok(footer);
                    }
                    let footer = fetch().await?;
                    self.put_footer(object, footer.clone());
                    Ok(footer)
                },
            )
            .await
    }

    /// Only the supplied decoder authenticates whole-object bytes.
    pub(super) async fn object<T, F: Future<Output = Result<ByteBuffer, EngineError>>>(
        &self,
        object: &Arc<ObjectRef>,
        reads: &QueryReads,
        fetch: impl Fn(Instant) -> F,
        mut decode: impl FnMut(&ByteBuffer) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        self.read(
            CachedRange {
                key: CacheKey::Object { object }.stored(),
                length: object.length(),
                identity: object.key(),
                alignment: Alignment::none(),
            },
            reads,
            fetch,
            |bytes, _| decode(bytes),
        )
        .await
    }

    async fn read<T, F: Future<Output = Result<ByteBuffer, EngineError>>>(
        &self,
        range: CachedRange<'_>,
        reads: &QueryReads,
        fetch: impl Fn(Instant) -> F,
        mut decode: impl FnMut(&ByteBuffer, BytesSource) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let CachedRange {
            key,
            length,
            identity,
            alignment,
        } = range;
        for tier in 0..2 {
            let cached = if tier == 0 {
                self.store.memory(&key)
            } else {
                self.store.disk(&key).await
            };
            if let Some(CacheValue::Bytes(bytes)) = cached {
                let bytes = bytes.aligned(alignment);
                let value = decode(&bytes, BytesSource::Cache)?;
                if tier == 1 {
                    self.store.admit(key, CacheValue::Bytes(bytes.clone()));
                }
                self.metrics.hit(tier, bytes.len() as u64);
                return Ok(value);
            }
            self.metrics.miss(tier, length);
        }
        let mut decoded = None;
        let bytes = self
            .flights
            .read(key, &reads.registration, || async {
                // Another reader can finish between our lookup and this election.
                if let Some(CacheValue::Bytes(bytes)) = self.store.memory(&key) {
                    let bytes = bytes.aligned(alignment);
                    decoded = Some(decode(&bytes, BytesSource::Cache)?);
                    self.metrics.hit(0, bytes.len() as u64);
                    return Ok(bytes);
                }
                let deadline = reads.deadline();
                let (bytes, value) = reads
                    .retry
                    .verified(
                        &reads.registration,
                        identity,
                        deadline,
                        || fetch(deadline),
                        |bytes| {
                            let bytes = bytes.aligned(alignment);
                            let value = decode(&bytes, BytesSource::Origin)?;
                            Ok((bytes, value))
                        },
                    )
                    .await?;
                decoded = Some(value);
                self.store.admit(key, CacheValue::Bytes(bytes.clone()));
                Ok(bytes)
            })
            .await?;
        match decoded {
            Some(value) => Ok(value),
            None => decode(&bytes, BytesSource::Cache),
        }
    }

    pub(super) fn file(self: &Arc<Self>, object: Arc<ObjectRef>) -> FileSegmentCache {
        FileSegmentCache {
            cache: self.clone(),
            object,
        }
    }
}

#[derive(Clone)]
pub(super) struct FileSegmentCache {
    cache: Arc<ReadCache>,
    object: Arc<ObjectRef>,
}

/// The segment source of a query file (6.2). It sits between the root
/// layout's `VerifyingSource` and Vortex's own source, which coalesces reads
/// through `FileReader`. KivoDB owns this position, so the cache and the
/// re-read of E7 do not depend on Vortex internals.
pub(super) struct FileSegments {
    cache: FileSegmentCache,
    inner: Arc<dyn SegmentSource>,
    direct: FileReader,
    reads: QueryReads,
    segments: Arc<[SegmentSpec]>,
    checksums: Arc<[u32]>,
    charge: Arc<MemoryReservation>,
}

impl FileSegments {
    pub(super) fn new(
        cache: FileSegmentCache,
        inner: Arc<dyn SegmentSource>,
        direct: FileReader,
        reads: QueryReads,
        segments: Arc<[SegmentSpec]>,
        checksums: Arc<[u32]>,
        charge: Arc<MemoryReservation>,
    ) -> Self {
        Self {
            cache,
            inner,
            direct,
            reads,
            segments,
            checksums,
            charge,
        }
    }
}

impl SegmentSource for FileSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let inner = self.inner.clone();
        let direct = self.direct.clone();
        let reads = self.reads.clone();
        let cache = self.cache.clone();
        let spec = self.segments.get(*id as usize).copied();
        let expected = self.checksums.get(*id as usize).copied();
        let charge = self.charge.clone();
        let registration = self.reads.registration.clone();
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
            let attempts = AtomicUsize::new(0);
            let key = CacheKey::Segment {
                object: &cache.object,
                segment: id,
            }
            .stored();
            let identity = format!("data object {} segment {id}", cache.object.key());
            let read = cache.cache.read(
                CachedRange {
                    key,
                    length: u64::from(spec.length),
                    identity: &identity,
                    alignment: spec.alignment,
                },
                &reads,
                |deadline| {
                    let attempts = &attempts;
                    let direct = &direct;
                    let inner = &inner;
                    async move {
                        let buffer = if attempts.fetch_add(1, Ordering::Relaxed) == 0 {
                            inner.request(id).await
                        } else {
                            // Vortex shares only an in-progress future. Bypass it for E7
                            // so an overlapping request cannot supply the first bad bytes.
                            direct
                                .positioned(
                                    spec.offset,
                                    spec.length as usize,
                                    spec.alignment,
                                    Some(deadline),
                                )
                                .await
                        }
                        .map_err(from_vortex)?;
                        buffer
                            .as_host_opt()
                            .cloned()
                            .ok_or_else(|| failure::corrupt("segment not in host memory"))
                    }
                },
                |bytes, source| {
                    if matches!(source, BytesSource::Cache) || valid(bytes) {
                        Ok(bytes.clone())
                    } else {
                        Err(failure::corrupt("CRC32C mismatch"))
                    }
                },
            );
            let bytes = tokio::select! {
                biased;
                _ = registration.cancelled() => return Err(to_vortex(EngineError::Cancelled)),
                result = read => result.map_err(to_vortex)?,
            };
            charge.try_grow(bytes.len()).map_err(|_| {
                to_vortex(EngineError::ResourceExhausted {
                    resource: "query memory",
                })
            })?;
            registration.record_scan_bytes(bytes.len() as u64);
            Ok(BufferHandle::new_host(bytes))
        }
        .boxed()
    }
}

/// Persistent deletion pages of a file, decoded together through the cache.
pub(super) struct FileDeletions {
    cache: Arc<ReadCache>,
    reads: QueryReads,
}

impl FileDeletions {
    pub(super) fn new(cache: Arc<ReadCache>, reads: QueryReads) -> Self {
        Self { cache, reads }
    }

    pub(super) async fn pages(
        &self,
        file: &FileState,
        format: &AnalyticsFormatLimits,
    ) -> Result<BTreeMap<u64, SelectionPage>, EngineError> {
        let SelectionMode::Flat(object) = file.deleted().mode() else {
            return Ok(BTreeMap::new());
        };
        let range = ByteRange::new(0, object.length(), object.length()).map_err(range_error)?;
        let (table, history, id, rows) = file.deleted().domain();
        let domain = Domain::new(
            table.into(),
            history.into(),
            DomainKind::File(id.into()),
            rows,
        )
        .map_err(failure::corrupt)?;
        let pages = self
            .cache
            .object(
                object,
                &self.reads,
                |deadline| async move {
                    self.reads
                        .once(object, range, deadline)
                        .await
                        .map(ByteBuffer::from)
                },
                |bytes| {
                    selection::decode(
                        bytes::Bytes::copy_from_slice(bytes.as_slice()),
                        object,
                        &domain,
                        format.selection_page,
                        format.zonemap,
                    )
                    .map_err(|error| match error {
                        FormatError::ResourceExhausted(resource) => {
                            EngineError::ResourceExhausted { resource }
                        }
                        FormatError::Unsupported(operation) => {
                            EngineError::Unsupported { operation }
                        }
                        FormatError::Conflict(reason) => EngineError::Conflict {
                            reason: reason.into(),
                        },
                        FormatError::Corruption(reason) => failure::corrupt(reason),
                    })
                },
            )
            .await?;
        if pages.values().map(SelectionPage::cardinality).sum::<u64>()
            != file.deleted().cardinality()
        {
            return Err(failure::corrupt("selection cardinality"));
        }
        self.reads.registration.record_scan_bytes(object.length());
        Ok(pages)
    }
}
