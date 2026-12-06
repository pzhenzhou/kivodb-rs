//! Read cache of one database.
//!
//! Arrow blocks and decoded metadata share the resident byte budget. The
//! optional local disk tier stores verified compressed bytes. The pinned
//! object remains authoritative after an eviction or a corrupt disk read.
mod block;
pub(in crate::query) mod columns;
mod entry;
mod flight;
mod metadata;
pub(in crate::query) mod resident;
mod store;
pub(in crate::query) mod strings;
pub(in crate::query) mod tail_block;
pub(in crate::query) const BLOCK_ROWS: usize = 8192;
pub(crate) use metadata::Metadata;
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
use vortex::scan::selection::Selection;

use self::flight::Flights;
use self::store::{CacheValue, Store, StoreKey};
use super::error::{from_datafusion, from_vortex, to_vortex};
use super::objects::{FileReader, QueryReads, range_error};
use super::registry::Registration;
use super::sample::{CacheMetrics, CacheSample};
use crate::common::config::{AnalyticsFormatLimits, KivoConfig};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::format::row_selection::{Domain, DomainKind, SelectionPage};
use crate::format::zonemap::bloom::Bloom;
use crate::format::zonemap::selection;
use crate::format::{FormatError, SelectionPayload};
use crate::storage::analytics::{ByteRange, FileState, ObjectRef, SelectionMode};
use crate::storage::segment_checksum;

/// Cached parsed footer together with its extracted per-segment CRC32C table.
#[derive(Clone, Debug)]
pub(super) struct CachedFooter {
    pub footer: Footer,
    pub checksums: Arc<[u32]>,
    pub(super) credit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
}

/// One key space for every cached object.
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
    SelectionPages {
        object: &'a ObjectRef,
    },
    Bloom {
        object: &'a ObjectRef,
    },
    Visible {
        object: &'a ObjectRef,
    },
}

impl CacheKey<'_> {
    fn stored(&self) -> StoreKey {
        match self {
            Self::Segment { object, segment } => StoreKey::new(object, 1, **segment),
            Self::Footer { object } => StoreKey::new(object, 2, 0),
            Self::Object { object } => StoreKey::new(object, 3, 0),
            Self::SelectionPages { object } => StoreKey::new(object, 4, 0),
            Self::Visible { object } => StoreKey::new(object, 5, 0),
            Self::Bloom { object } => StoreKey::new(object, 6, 0),
        }
    }
}

#[derive(Clone, Copy)]
enum BytesSource {
    VerifiedFlight,
    DiskCache,
    Origin,
}

struct CachedRange<'a> {
    key: StoreKey,
    length: u64,
    identity: &'a str,
    alignment: Alignment,
}

/// One database owns the tiers, byte metrics and origin-read elections.
pub(crate) struct ReadCache {
    pub(in crate::query) resident: Arc<resident::ResidentCache>,
    columns: Arc<columns::ColumnCache>,
    store: Store,
    flights: Flights<ByteBuffer>,
    footer_flights: Flights<CachedFooter>,
    selection_flights: Flights<Arc<Metadata<BTreeMap<u64, SelectionPage>>>>,
    metrics: CacheMetrics,
    #[cfg(test)]
    bloom_decodes: AtomicUsize,
}

impl ReadCache {
    pub(crate) fn retire_data(&self, objects: &[([u8; 32], u64)]) {
        let retired: std::collections::HashSet<_> = objects.iter().copied().collect();
        self.resident.retire(|key| match key {
            resident::Key::Column(column) => retired.contains(&(column.digest, column.length)),
            resident::Key::Metadata(key) => retired.contains(&key.identity()),
            _ => false,
        });
    }

    pub(super) fn new(config: &KivoConfig, read: Handle) -> Self {
        let (_, index, buffers) = config.query.cache.disk_limits();
        let resident = resident::ResidentCache::new(
            config.query.cache.memory_bytes as usize - index - buffers,
        );
        Self {
            columns: columns::ColumnCache::shared(resident.clone()),
            store: Store::new(config, read, resident.clone()),
            resident,
            flights: Flights::default(),
            footer_flights: Flights::default(),
            selection_flights: Flights::default(),
            metrics: CacheMetrics::default(),
            #[cfg(test)]
            bloom_decodes: AtomicUsize::new(0),
        }
    }

    pub(in crate::query) fn decoded_for(
        &self,
        output: &arrow_schema::Schema,
    ) -> Option<&Arc<columns::ColumnCache>> {
        (self.columns.entry_limit != 0 && !output.fields().is_empty()).then_some(&self.columns)
    }

    /// Create the cache structure and start disk-tier recovery.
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
    pub(super) fn footer(&self, object: &Arc<ObjectRef>) -> Option<CachedFooter> {
        match self.store.memory(&CacheKey::Footer { object }.stored()) {
            Some(CacheValue::Footer(cached)) => Some(cached),
            _ => None,
        }
    }

    pub(super) fn put_footer(
        &self,
        object: &Arc<ObjectRef>,
        mut cached: CachedFooter,
    ) -> CachedFooter {
        let bytes = cached.footer.approx_byte_size().map_or(usize::MAX, |n| {
            n.saturating_add(cached.checksums.len() * size_of::<u32>())
        });
        cached.credit = self.resident.claim(bytes).map(Arc::new);
        if cached.credit.is_some() {
            self.store.admit(
                CacheKey::Footer { object }.stored(),
                CacheValue::Footer(cached.clone()),
            );
        }
        cached
    }

    /// Cached visible-row selection for a persistent `SelectionMode::Flat` object
    /// with no overlay or `(Q, I]` delta (`None` inside means no visible rows).
    pub(super) fn visible(
        &self,
        object: &Arc<ObjectRef>,
    ) -> Option<Arc<Metadata<Option<Selection>>>> {
        match self.store.memory(&CacheKey::Visible { object }.stored()) {
            Some(CacheValue::Visible { selection, .. }) => {
                self.metrics.hit(0, object.length());
                Some(selection)
            }
            _ => None,
        }
    }

    pub(super) fn put_visible(
        &self,
        object: &Arc<ObjectRef>,
        selection: Option<Selection>,
        bytes: usize,
    ) -> Arc<Metadata<Option<Selection>>> {
        let selection = Metadata::new(selection, self.resident.claim(bytes));
        if selection.resident() {
            self.store.admit(
                CacheKey::Visible { object }.stored(),
                CacheValue::Visible {
                    selection: selection.clone(),
                    bytes,
                },
            );
        }
        selection
    }

    fn selection_pages(
        &self,
        object: &Arc<ObjectRef>,
    ) -> Option<Arc<Metadata<BTreeMap<u64, SelectionPage>>>> {
        match self
            .store
            .memory(&CacheKey::SelectionPages { object }.stored())
        {
            Some(CacheValue::SelectionPages { pages, .. }) => {
                self.metrics.hit(0, object.length());
                Some(pages)
            }
            _ => None,
        }
    }

    fn put_selection_pages(
        &self,
        object: &Arc<ObjectRef>,
        decoded: BTreeMap<u64, SelectionPage>,
    ) -> Arc<Metadata<BTreeMap<u64, SelectionPage>>> {
        let bytes = selection_pages_bytes(&decoded);
        let pages = Metadata::new(decoded, self.resident.claim(bytes));
        if pages.resident() {
            self.store.admit(
                CacheKey::SelectionPages { object }.stored(),
                CacheValue::SelectionPages {
                    pages: pages.clone(),
                    bytes,
                },
            );
        }
        pages
    }

    /// Coalesce footer opens while the elected query owns the object read.
    pub(super) async fn open_footer<F: Future<Output = Result<CachedFooter, EngineError>>>(
        &self,
        object: &Arc<ObjectRef>,
        registration: &Registration,
        fetch: impl FnOnce() -> F,
    ) -> Result<CachedFooter, EngineError> {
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
                    Ok(self.put_footer(object, footer))
                },
            )
            .await
    }

    #[cfg(test)]
    pub(crate) fn bloom_decodes(&self) -> usize {
        self.bloom_decodes.load(Ordering::Relaxed)
    }

    /// Pin a verified filter against the query reservation, including on a decoded cache hit.
    pub(super) async fn bloom(
        &self,
        object: &Arc<ObjectRef>,
        reads: &QueryReads,
        charge: &MemoryReservation,
    ) -> Result<
        (
            Arc<Metadata<Bloom>>,
            Option<crate::query::memory::pins::LogicalPin>,
        ),
        EngineError,
    > {
        if object.kind() != crate::format::ObjectKind::Bloom {
            return Err(failure::corrupt("file Bloom"));
        }
        let key = CacheKey::Bloom { object }.stored();
        if let Some(CacheValue::Bloom { bloom, .. }) = self.store.memory(&key) {
            let pin = bloom.pin(reads.registration.memory(), None)?;
            self.metrics.hit(0, object.length());
            return Ok((bloom, pin));
        }
        let length =
            usize::try_from(object.length()).map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        charge.try_grow(length).map_err(from_datafusion)?;
        let range =
            ByteRange::new(0, object.length(), object.length()).map_err(failure::corrupt)?;
        let bloom = self
            .object(
                object,
                reads,
                |deadline| async move {
                    reads
                        .once(object, range, deadline)
                        .await
                        .map(ByteBuffer::from)
                },
                |bytes| {
                    // Raw bytes coexist with the decoded words. A verification retry
                    // reuses this reservation.
                    if charge.size() == length {
                        charge.try_grow(length).map_err(from_datafusion)?;
                    }
                    #[cfg(test)]
                    self.bloom_decodes.fetch_add(1, Ordering::Relaxed);
                    Bloom::decode(bytes.as_slice(), object).map_err(failure::corrupt)
                },
            )
            .await?;
        charge.shrink(charge.size() - bloom.memory_bytes());
        let bytes = size_of::<Bloom>() + bloom.memory_bytes();
        let permit = self.resident.claim(bloom.memory_bytes());
        let bloom = Metadata::new(bloom, permit);
        if bloom.resident() {
            self.store.admit(
                key,
                CacheValue::Bloom {
                    bloom: bloom.clone(),
                    bytes,
                },
            );
        }
        let pin = bloom.pin(reads.registration.memory(), Some(charge))?;
        Ok((bloom, pin))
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
        if let Some(CacheValue::Bytes(bytes)) = self.store.disk(&key).await {
            let bytes = bytes.aligned(alignment);
            match decode(&bytes, BytesSource::DiskCache) {
                Ok(value) => {
                    self.metrics.hit(1, bytes.len() as u64);
                    return Ok(value);
                }
                Err(EngineError::Corruption { .. }) => self.store.remove(&key),
                Err(error) => return Err(error),
            }
        }
        self.metrics.miss(1, length);
        let mut decoded = None;
        let bytes = self
            .flights
            .read(key, &reads.registration, || async {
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
            None => decode(&bytes, BytesSource::VerifiedFlight),
        }
    }

    pub(super) fn file(self: &Arc<Self>, object: Arc<ObjectRef>) -> FileSegmentCache {
        FileSegmentCache {
            cache: self.clone(),
            object,
        }
    }

    /// Best-effort cache warm-up after an immutable upload is confirmed by object
    /// storage. Every cached entry copies into an independent aligned buffer so
    /// Foyer never retains the multi-MB upload buffer or its resource lease.
    pub(super) async fn warm_uploaded(
        self: &Arc<Self>,
        object: Arc<ObjectRef>,
        kind: crate::storage::analytics::ObjectKind,
        bytes: crate::object_store::ObjectBytes,
        deadline: Option<Instant>,
    ) {
        if !self.store.is_warmable() || deadline.is_some_and(|end| Instant::now() >= end) {
            return;
        }
        match kind {
            crate::storage::analytics::ObjectKind::Bloom
            | crate::storage::analytics::ObjectKind::Selection => {
                self.store.write_bytes(
                    CacheKey::Object { object: &object }.stored(),
                    bytes.as_slice(),
                );
            }
            crate::storage::analytics::ObjectKind::Data => {
                self.warm_data_object(object, bytes, deadline).await;
            }
            _ => {}
        }
    }

    async fn warm_data_object(
        self: &Arc<Self>,
        object: Arc<ObjectRef>,
        bytes: crate::object_store::ObjectBytes,
        deadline: Option<Instant>,
    ) {
        use vortex::file::OpenOptionsSessionExt;
        use vortex::io::runtime::tokio::TokioRuntime;

        let session = segment_checksum::vortex_session_preverified(TokioRuntime::current());
        let opened = match session
            .open_options()
            .with_file_size(bytes.len() as u64)
            .open_read(CopyingReadAt(bytes.clone()))
            .await
        {
            Ok(opened) => opened,
            Err(error) => {
                log::debug!(
                    target: "kivodb::query::cache",
                    object = object.key(),
                    error:display = error;
                    "skipping write-through warm-up for unreadable Vortex data object"
                );
                return;
            }
        };
        let checksums = match segment_checksum::checksums(&opened) {
            Ok(checksums) => checksums,
            Err(error) => {
                log::debug!(
                    target: "kivodb::query::cache",
                    object = object.key(),
                    error:display = error;
                    "skipping write-through warm-up for data object without checksums"
                );
                return;
            }
        };
        let footer = opened.footer().clone();
        drop(opened);
        let segments = footer.segment_map().clone();
        let cache = self.clone();
        let _ = tokio::task::spawn_blocking(move || {
            let raw = bytes.as_slice();
            for (index, spec) in segments.iter().enumerate() {
                if deadline.is_some_and(|end| Instant::now() >= end) {
                    return;
                }
                let Some(&expected) = checksums.get(index) else {
                    return;
                };
                let Ok(start) = usize::try_from(spec.offset) else {
                    return;
                };
                let Some(end) = start.checked_add(spec.length as usize) else {
                    return;
                };
                let Some(slice) = raw.get(start..end) else {
                    return;
                };
                if !segment_checksum::verify_segment(slice, expected) {
                    return;
                }
                cache.store.write_bytes(
                    CacheKey::Segment {
                        object: &object,
                        segment: SegmentId::from(index as u32),
                    }
                    .stored(),
                    slice,
                );
            }
            if deadline.is_none_or(|end| Instant::now() < end) {
                cache.put_footer(
                    &object,
                    CachedFooter {
                        footer,
                        checksums,
                        credit: None,
                    },
                );
            }
        })
        .await;
    }
}

/// Narrow `ObjectCacheWarm` adapter owning an `Arc<ReadCache>` so streaming
/// warm-up can move the cache handle into `spawn_blocking`.
pub(super) struct CacheWarmer(pub(super) Arc<ReadCache>);

impl crate::storage::analytics::file_write::ObjectCacheWarm for CacheWarmer {
    fn warm(
        &self,
        object: Arc<ObjectRef>,
        kind: crate::storage::analytics::ObjectKind,
        bytes: crate::object_store::ObjectBytes,
        deadline: Option<Instant>,
    ) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        Box::pin(self.0.warm_uploaded(object, kind, bytes, deadline))
    }
}

/// In-memory `VortexReadAt` adapter that copies every requested range into an
/// independent aligned `ByteBuffer` so the parsed `Footer` never pins the
/// caller's full upload buffer.
#[derive(Clone)]
struct CopyingReadAt(crate::object_store::ObjectBytes);

impl vortex::io::VortexReadAt for CopyingReadAt {
    fn concurrency(&self) -> usize {
        1
    }

    fn size(&self) -> futures_util::future::BoxFuture<'static, vortex::error::VortexResult<u64>> {
        let len = self.0.len() as u64;
        Box::pin(async move { Ok(len) })
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> futures_util::future::BoxFuture<'static, vortex::error::VortexResult<BufferHandle>> {
        let bytes = self.0.clone();
        Box::pin(async move {
            let start = usize::try_from(offset)
                .map_err(|_| vortex::error::vortex_err!("footer offset overflow"))?;
            let end = start
                .checked_add(length)
                .ok_or_else(|| vortex::error::vortex_err!("footer range overflow"))?;
            let slice = bytes
                .as_slice()
                .get(start..end)
                .ok_or_else(|| vortex::error::vortex_err!("footer range out of bounds"))?;
            Ok(BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                slice, alignment,
            )))
        })
    }
}

#[derive(Clone)]
pub(super) struct FileSegmentCache {
    cache: Arc<ReadCache>,
    object: Arc<ObjectRef>,
}

/// The segment source of a query file. It sits between the root
/// layout's `VerifyingSource` and Vortex's own source, which coalesces reads
/// through `FileReader`. KivoDB owns this position, so the cache and the
/// retry after a checksum failure do not depend on Vortex internals.
pub(super) struct FileSegments {
    cache: FileSegmentCache,
    inner: Arc<dyn SegmentSource>,
    direct: FileReader,
    reads: QueryReads,
    _footer: Option<Arc<CachedFooter>>,
    segments: Arc<[SegmentSpec]>,
    checksums: Arc<[u32]>,
    charge: Arc<MemoryReservation>,
}

impl FileSegments {
    pub(super) fn for_footer(
        cache: FileSegmentCache,
        inner: Arc<dyn SegmentSource>,
        direct: FileReader,
        reads: QueryReads,
        footer: Arc<CachedFooter>,
        charge: Arc<MemoryReservation>,
    ) -> Self {
        let mut source = Self::new(
            cache,
            inner,
            direct,
            reads,
            footer.footer.segment_map().clone(),
            footer.checksums.clone(),
            charge,
        );
        source._footer = Some(footer);
        source
    }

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
            _footer: None,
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
        registration.record_scan_segment_request();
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
                bytes.len() == spec.length as usize
                    && segment_checksum::verify_segment(bytes.as_slice(), expected)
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
                            // Vortex shares only an in-progress future. Bypass it on retry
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
                    if matches!(source, BytesSource::VerifiedFlight) || valid(bytes) {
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

    pub(in crate::query) fn memory(
        &self,
    ) -> &Arc<dyn datafusion::execution::memory_pool::MemoryPool> {
        self.reads.registration.memory()
    }

    pub(super) async fn pages(
        &self,
        file: &FileState,
        format: &AnalyticsFormatLimits,
    ) -> Result<Arc<Metadata<BTreeMap<u64, SelectionPage>>>, EngineError> {
        let SelectionMode::Flat(object) = file.deleted().mode() else {
            return Ok(Arc::default());
        };
        if let Some(pages) = self.cache.selection_pages(object) {
            if pages.values().map(SelectionPage::cardinality).sum::<u64>()
                != file.deleted().cardinality()
            {
                return Err(failure::corrupt("selection cardinality"));
            }
            self.reads.registration.record_scan_bytes(object.length());
            return Ok(pages);
        }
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
        let pages = self.cache.put_selection_pages(object, pages);
        self.reads.registration.record_scan_bytes(object.length());
        Ok(pages)
    }
}

/// Parameters for a cached persistent-deletion decode through `ReadCache`.
pub(crate) struct SelectionLoad<'a> {
    pub object: &'a Arc<ObjectRef>,
    pub domain: &'a Domain,
    pub page_limits: crate::common::config::ArtifactCaps,
    pub caps: crate::common::config::ArtifactCaps,
    pub deadline: Instant,
}

impl ReadCache {
    /// Load decoded persistent deletion pages through Tier 0 (`SelectionPages`
    /// and `Object`), Tier 1 (`Object`), or a coalesced origin miss on the
    /// caller's object client.
    pub(crate) async fn load_selection_pages<
        F: Future<Output = Result<bytes::Bytes, EngineError>>,
    >(
        &self,
        load: SelectionLoad<'_>,
        expired: fn() -> EngineError,
        fetch: impl FnOnce() -> F,
    ) -> Result<Arc<Metadata<BTreeMap<u64, SelectionPage>>>, EngineError> {
        let SelectionLoad {
            object,
            domain,
            page_limits,
            caps,
            deadline,
        } = load;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        if let Some(pages) = self.selection_pages(object) {
            if selection_pages_bytes(&pages) as u64 <= caps.decoded {
                return Ok(pages);
            }
            return Err(EngineError::ResourceExhausted {
                resource: "selection pages",
            });
        }
        let object_key = CacheKey::Object { object }.stored();
        let disk = tokio::time::timeout_at(deadline, self.store.disk(&object_key))
            .await
            .map_err(|_| expired())?;
        if let Some(CacheValue::Bytes(raw)) = disk {
            match decode_selection(raw.as_slice(), object, domain, page_limits, caps) {
                Ok(decoded) => {
                    self.metrics.hit(1, raw.len() as u64);
                    let pages = self.put_selection_pages(object, decoded);
                    return Ok(pages);
                }
                Err(EngineError::Corruption { .. }) => {
                    self.store.remove(&object_key);
                    self.metrics.miss(1, object.length());
                }
                Err(error) => return Err(error),
            }
        } else {
            self.metrics.miss(1, object.length());
        }
        let selection_key = CacheKey::SelectionPages { object }.stored();
        self.selection_flights
            .read_until(selection_key, deadline, expired, || async {
                if let Some(pages) = self.selection_pages(object) {
                    if selection_pages_bytes(&pages) as u64 <= caps.decoded {
                        return Ok(pages);
                    }
                    return Err(EngineError::ResourceExhausted {
                        resource: "selection pages",
                    });
                }
                let raw = fetch().await?;
                let pages = decode_selection(raw.as_ref(), object, domain, page_limits, caps)?;
                self.store.write_bytes(object_key, raw.as_ref());
                Ok(self.put_selection_pages(object, pages))
            })
            .await
    }
}

fn decode_selection(
    raw: &[u8],
    object: &ObjectRef,
    domain: &Domain,
    page_limits: crate::common::config::ArtifactCaps,
    caps: crate::common::config::ArtifactCaps,
) -> Result<BTreeMap<u64, SelectionPage>, EngineError> {
    selection::decode(
        bytes::Bytes::copy_from_slice(raw),
        object,
        domain,
        page_limits,
        caps,
    )
    .map_err(|error| match error {
        FormatError::ResourceExhausted(resource) => EngineError::ResourceExhausted { resource },
        FormatError::Unsupported(operation) => EngineError::Unsupported { operation },
        FormatError::Conflict(reason) => EngineError::Conflict {
            reason: reason.into(),
        },
        FormatError::Corruption(reason) => failure::corrupt(reason),
    })
}

/// Approximate heap bytes retained by decoded persistent deletion pages.
pub(in crate::query) fn selection_pages_bytes(pages: &BTreeMap<u64, SelectionPage>) -> usize {
    let entries: usize = pages
        .values()
        .map(|page| match page.payload() {
            SelectionPayload::All => 0,
            SelectionPayload::Ranges(values) => values.capacity() * size_of::<(u32, u32)>(),
            SelectionPayload::Positions(values) => values.capacity() * size_of::<u16>(),
            SelectionPayload::Bitmap(values) => values.capacity(),
        })
        .sum();
    entries + pages.len() * (size_of::<u64>() + size_of::<SelectionPage>()) + 64
}
