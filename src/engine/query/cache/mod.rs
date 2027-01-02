//! Read cache of one database.
//!
//! Arrow blocks and decoded metadata share the resident byte budget. The
//! optional local disk tier stores verified compressed bytes. The pinned
//! object remains authoritative after an eviction or a corrupt disk read.
mod block;
pub(in crate::query) mod columns;
mod delivery;
mod entry;
mod flight;
mod metadata;
pub(in crate::query) mod observation;
pub(in crate::query) use delivery::{InitialSegments, ResidentSegments};
mod verified;
pub use crate::query::sample::CacheWorkSample;
use crate::query::sample::ReadOwner;
pub(in crate::query) mod store;
pub(in crate::query) mod strings;
pub(in crate::query) mod tail_block;
pub(in crate::query) const BLOCK_ROWS: usize = 8192;
use delivery::CopyingReadAt;
pub(crate) use metadata::Metadata;
#[cfg(test)]
pub(crate) mod tests;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::execution::memory_pool::{MemoryPool, MemoryReservation};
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
use self::verified::SharedBytes;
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
use crate::query::memory::pins::{BufferPins, LogicalPin};
use crate::resources::volume::Volume;
use crate::storage::analytics::{ByteRange, FileState, ObjectRef, SelectionMode};
use crate::storage::segment_checksum;

/// Cached parsed footer together with its extracted per-segment CRC32C table.
#[derive(Clone, Debug)]
pub(super) struct CachedFooter {
    pub footer: Footer,
    pub checksums: Arc<[u32]>,
    pub(super) bytes: usize,
    pub(super) pins: Option<Arc<BufferPins>>,
    pub(super) _pin: Option<LogicalPin>,
}

impl CachedFooter {
    fn borrow(mut self, pool: &Arc<dyn MemoryPool>) -> Result<Self, EngineError> {
        self._pin = self
            .pins
            .as_ref()
            .map(|pins| pins.acquire(pool))
            .transpose()
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        Ok(self)
    }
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
    Verified,
    DiskCache,
    Origin,
}

struct CachedRange<'a> {
    key: StoreKey,
    length: u64,
    identity: &'a str,
    alignment: Alignment,
}

/// Only the query that supplied the budget or cancellation owns this failure.
pub(in crate::query) fn query_local(error: &EngineError) -> bool {
    matches!(
        error,
        EngineError::Cancelled
            | EngineError::ResourceExhausted {
                resource: "query memory"
            }
    )
}

/// One database owns the tiers, byte metrics and origin-read elections.
pub(crate) struct ReadCache {
    columns: Arc<columns::ColumnCache>,
    pub(in crate::query) store: Arc<Store>,
    flights: Flights<SharedBytes>,
    footer_flights: Flights<CachedFooter>,
    selection_flights: Flights<Arc<Metadata<BTreeMap<u64, SelectionPage>>>>,
    metrics: CacheMetrics,
    work: observation::CacheWork,
    #[cfg(test)]
    bloom_decodes: AtomicUsize,
    #[cfg(test)]
    pub(crate) warmer: crate::runtime::probe::Pause,
}

impl ReadCache {
    pub(in crate::query) fn column_fill(
        &self,
        phase: observation::ColumnPhase,
    ) -> observation::WorkTimer<'_> {
        self.work.fill(phase)
    }

    /// Observe only physical rows whose copied backing was admitted to the fill.
    pub(in crate::query) fn append_column(
        &self,
        column: &mut block::PhysicalColumn,
        array: &arrow_array::ArrayRef,
        phase: observation::ColumnPhase,
        limit: usize,
    ) -> Result<bool, EngineError> {
        let appended = column.append(array, limit.min(self.store.entry_limit()))?;
        if appended {
            self.work.filled(phase, array.len());
        }
        Ok(appended)
    }

    pub(in crate::query) fn column_conversion(
        &self,
        phase: observation::ColumnPhase,
        rows: usize,
    ) -> observation::WorkTimer<'_> {
        self.work.conversion(phase, rows)
    }

    pub(in crate::query) fn column_wait(
        &self,
        phase: observation::ColumnPhase,
    ) -> observation::WorkTimer<'_> {
        self.work.wait(phase)
    }

    fn record_crc(&self, owner: ReadOwner, bytes: usize) {
        self.work.crc(owner, bytes);
    }

    #[cfg(test)]
    pub(super) fn new(config: &KivoConfig, read: Handle) -> Self {
        Self::with_volume(config, read, None)
    }

    pub(super) fn with_volume(
        config: &KivoConfig,
        read: Handle,
        volume: Option<Arc<Volume>>,
    ) -> Self {
        let store = Store::new(config, read, volume);
        Self {
            columns: columns::ColumnCache::shared(store.clone()),
            store,
            flights: Flights::default(),
            footer_flights: Flights::default(),
            selection_flights: Flights::default(),
            metrics: CacheMetrics::default(),
            work: observation::CacheWork::default(),
            #[cfg(test)]
            bloom_decodes: AtomicUsize::new(0),
            #[cfg(test)]
            warmer: Default::default(),
        }
    }

    pub(in crate::query) fn decoded_for(
        &self,
        output: &arrow_schema::Schema,
    ) -> Option<&Arc<columns::ColumnCache>> {
        (self.store.tiers().is_some()
            && self.columns.entry_limit != 0
            && !output.fields().is_empty())
        .then_some(&self.columns)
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
        let mut sample = self.metrics.sample();
        sample.work = self.work.sample();
        self.store.observe(&mut sample.work);
        sample
    }

    // The caller has reserved the encoded and decoded page through the
    // last retained cursor frame. A cache hit still requires exact binding.
    pub(super) fn directory_page(
        &self,
        reference: &crate::format::PageRef,
    ) -> Option<crate::format::page::VerifiedPage> {
        let offset = u32::try_from(reference.range().offset()).ok()?;
        let key = StoreKey::new(reference.pack().object(), 7, offset);
        let CacheValue::Directory(cached) = self.store.memory(&key)? else {
            return None;
        };
        if cached.reference().as_ref() != reference {
            return None;
        }

        Some((**cached).clone())
    }

    pub(super) fn admit_directory_page(&self, page: &crate::format::page::VerifiedPage) {
        let reference = page.reference();
        let Ok(offset) = u32::try_from(reference.range().offset()) else {
            return;
        };
        let key = StoreKey::new(reference.pack().object(), 7, offset);
        let bytes = reference
            .decoded_bytes()
            .saturating_add(reference.range().length());
        let cached = Metadata::new(page.clone(), bytes as usize, self.store.backing.clone());
        self.store.admit(key, CacheValue::Directory(cached));
    }

    /// Footers are Rust values and never enter the disk tier.
    pub(super) fn footer(
        &self,
        object: &Arc<ObjectRef>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<CachedFooter>, EngineError> {
        match self.store.memory(&CacheKey::Footer { object }.stored()) {
            Some(CacheValue::Footer(cached)) => cached.borrow(pool).map(Some),
            _ => Ok(None),
        }
    }

    pub(super) fn put_footer(
        &self,
        object: &Arc<ObjectRef>,
        mut cached: CachedFooter,
    ) -> CachedFooter {
        let bytes = cached
            .footer
            .approx_byte_size()
            .unwrap_or(object.length() as usize)
            .saturating_add(cached.footer.segment_map().len() * size_of::<SegmentSpec>())
            .saturating_add(cached.checksums.len() * size_of::<u32>())
            .saturating_add(size_of::<CachedFooter>() + size_of::<BufferPins>() + 64);
        cached.bytes = bytes;
        cached.pins = Some(Arc::new(BufferPins::new(bytes, self.store.backing.clone())));
        self.store.admit(
            CacheKey::Footer { object }.stored(),
            CacheValue::Footer(cached.clone()),
        );
        cached
    }

    /// Cached visible-row selection for a persistent `SelectionMode::Flat` object
    /// with no overlay or `(Q, I]` delta (`None` inside means no visible rows).
    pub(super) fn visible(
        &self,
        object: &Arc<ObjectRef>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Option<Arc<Metadata<Option<Selection>>>>, EngineError> {
        match self.store.memory(&CacheKey::Visible { object }.stored()) {
            Some(CacheValue::Visible(selection)) => {
                self.metrics.hit(0, object.length());
                selection.borrow(pool).map(Some)
            }
            _ => Ok(None),
        }
    }

    pub(super) fn put_visible(
        &self,
        object: &Arc<ObjectRef>,
        selection: Option<Selection>,
        bytes: usize,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<Arc<Metadata<Option<Selection>>>, EngineError> {
        let selection = Metadata::new(selection, bytes, self.store.backing.clone());
        {
            self.store.admit(
                CacheKey::Visible { object }.stored(),
                CacheValue::Visible(selection.clone()),
            );
        }
        selection.borrow(pool)
    }

    fn selection_pages(
        &self,
        object: &Arc<ObjectRef>,
    ) -> Option<Arc<Metadata<BTreeMap<u64, SelectionPage>>>> {
        match self
            .store
            .memory(&CacheKey::SelectionPages { object }.stored())
        {
            Some(CacheValue::SelectionPages(pages)) => {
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
        let pages = Metadata::new(decoded, bytes, self.store.backing.clone());
        {
            self.store.admit(
                CacheKey::SelectionPages { object }.stored(),
                CacheValue::SelectionPages(pages.clone()),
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
        if let Some(footer) = self.footer(object, registration.memory())? {
            return Ok(footer);
        }
        self.footer_flights
            .read(
                CacheKey::Footer { object }.stored(),
                registration,
                || async {
                    if let Some(footer) = self.footer(object, registration.memory())? {
                        return Ok(footer);
                    }
                    let footer = fetch().await?;
                    self.put_footer(object, footer)
                        .borrow(registration.memory())
                },
            )
            .await?
            .borrow(registration.memory())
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
        if let Some(CacheValue::Bloom(bloom)) = self.store.memory(&key) {
            let bloom = bloom.borrow(reads.registration.memory())?;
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
                    Bloom::decode_authenticated(bytes.as_slice(), object).map_err(failure::corrupt)
                },
            )
            .await?;
        charge.shrink(charge.size() - bloom.memory_bytes());
        let bytes = size_of::<Bloom>() + bloom.memory_bytes();
        let bloom = Metadata::new(bloom, bytes, self.store.backing.clone());
        {
            self.store.admit(key, CacheValue::Bloom(bloom.clone()));
        }
        let pin = bloom.pin(reads.registration.memory(), Some(charge))?;
        Ok((bloom.borrow(reads.registration.memory())?, pin))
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
                if bytes.len() as u64 == object.length()
                    && &crate::object_store::digest(bytes.as_slice()) == object.digest()
                {
                    self.work.hash(ReadOwner::Background, bytes.len());
                    self.admit_verified(
                        CacheKey::Object { object: &object }.stored(),
                        bytes.as_slice(),
                        Alignment::none(),
                    );
                }
            }
            crate::storage::analytics::ObjectKind::Data => {
                #[cfg(test)]
                self.warmer.wait().await;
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
                cache.work.crc(ReadOwner::Background, slice.len());
                if !segment_checksum::verify_segment(slice, expected) {
                    return;
                }
                cache.admit_verified(
                    CacheKey::Segment {
                        object: &object,
                        segment: SegmentId::from(index as u32),
                    }
                    .stored(),
                    slice,
                    spec.alignment,
                );
            }
            if deadline.is_none_or(|end| Instant::now() < end) {
                cache.put_footer(
                    &object,
                    CachedFooter {
                        footer,
                        checksums,
                        bytes: 0,
                        pins: None,
                        _pin: None,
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
    suffix: Option<Arc<InitialSegments>>,
    segments: Arc<[SegmentSpec]>,
    checksums: Arc<[u32]>,
    _charge: Arc<MemoryReservation>,
}

impl FileSegments {
    pub(super) fn for_footer(
        cache: FileSegmentCache,
        inner: Arc<dyn SegmentSource>,
        direct: FileReader,
        reads: QueryReads,
        footer: Arc<CachedFooter>,
        charge: Arc<MemoryReservation>,
        suffix: Option<Arc<InitialSegments>>,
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
        source.suffix = suffix;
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
            suffix: None,
            segments,
            checksums,
            _charge: charge,
        }
    }
}

impl SegmentSource for FileSegments {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let inner = self.inner.clone();
        // Register missing patch segments together before the first demand.
        // Vortex cancels an unpolled request on a cache hit.
        let mut first = Some(if let Some(suffix) = &self.suffix {
            match suffix.requested(id) {
                Ok(Some(bytes)) => {
                    futures_util::future::ready(Ok(BufferHandle::new_host(bytes))).boxed()
                }
                Ok(None) => inner.request(id),
                Err(e) => futures_util::future::ready(Err(e)).boxed(),
            }
        } else {
            async move { inner.request(id).await }.boxed()
        });
        let direct = self.direct.clone();
        let reads = self.reads.clone();
        let cache = self.cache.clone();
        let spec = self.segments.get(*id as usize).copied();
        let expected = self.checksums.get(*id as usize).copied();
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
                if bytes.len() != spec.length as usize {
                    return false;
                }
                cache
                    .cache
                    .record_crc(registration.read_owner(), bytes.len());
                segment_checksum::verify_segment(bytes.as_slice(), expected)
            };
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
                    let first = first.take();
                    let direct = &direct;
                    async move {
                        let buffer = if let Some(request) = first {
                            request.await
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
                    if matches!(source, BytesSource::Verified) || valid(bytes) {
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
            return pages.borrow(self.memory());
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
                    selection::decode_authenticated(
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
                        e @ FormatError::ComponentFailed(_) => crate::format::format_error(e),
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
        let pages = self
            .cache
            .put_selection_pages(object, pages)
            .borrow(self.memory())?;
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
    pub lease: crate::resources::Retained,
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
            lease,
        } = load;
        if Instant::now() >= deadline {
            return Err(expired());
        }
        if let Some(pages) = self.selection_pages(object) {
            if selection_pages_bytes(&pages) as u64 <= caps.decoded {
                return Ok(pages.retain(lease.clone()));
            }
            return Err(EngineError::ResourceExhausted {
                resource: "selection pages",
            });
        }
        let object_key = CacheKey::Object { object }.stored();
        let selection_key = CacheKey::SelectionPages { object }.stored();
        let pages = self
            .selection_flights
            .read_until(selection_key, deadline, expired, || async {
                if let Some(pages) = self.selection_pages(object) {
                    if selection_pages_bytes(&pages) as u64 > caps.decoded {
                        return Err(EngineError::ResourceExhausted {
                            resource: "selection pages",
                        });
                    }
                    return Ok(pages.retain(lease.clone()));
                }
                let cached = match self.store.memory(&object_key) {
                    Some(value) => Some(value),
                    None => tokio::time::timeout_at(
                        deadline,
                        self.store.disk(&object_key, object.length()),
                    )
                    .await
                    .map_err(|_| expired())?,
                };
                if let Some(value) = cached {
                    let decoded = match &value {
                        CacheValue::Verified(raw) => decode_selection_authenticated(
                            raw.bytes().as_slice(),
                            object,
                            domain,
                            page_limits,
                            caps,
                        ),
                        CacheValue::Bytes(raw) => {
                            self.work.hash(ReadOwner::Background, raw.len());
                            decode_selection(raw.as_slice(), object, domain, page_limits, caps)
                        }
                        _ => Err(failure::corrupt("selection cache value")),
                    };
                    match decoded {
                        Ok(decoded) => {
                            if let CacheValue::Bytes(raw) = value {
                                self.metrics.hit(1, raw.len() as u64);
                                self.work.delivery(
                                    ReadOwner::Background,
                                    observation::Delivery::Disk,
                                    raw.len(),
                                );
                                self.admit_verified(object_key, raw.as_slice(), Alignment::none());
                            }
                            return Ok(self
                                .put_selection_pages(object, decoded)
                                .retain(lease.clone()));
                        }
                        Err(EngineError::Corruption { .. }) => self.store.remove(&object_key),
                        Err(error) => return Err(error),
                    }
                }
                self.metrics.miss(1, object.length());
                let raw = fetch().await?;
                self.work.hash(ReadOwner::Background, raw.len());
                let pages = decode_selection(raw.as_ref(), object, domain, page_limits, caps)?;
                self.admit_verified(object_key, raw.as_ref(), Alignment::none());
                Ok(self
                    .put_selection_pages(object, pages)
                    .retain(lease.clone()))
            })
            .await?;
        Ok(pages.retain(lease))
    }
}

fn decode_selection(
    raw: &[u8],
    object: &ObjectRef,
    domain: &Domain,
    page_limits: crate::common::config::ArtifactCaps,
    caps: crate::common::config::ArtifactCaps,
) -> Result<BTreeMap<u64, SelectionPage>, EngineError> {
    if raw.len() as u64 != object.length() || &crate::object_store::digest(raw) != object.digest() {
        return Err(failure::corrupt("selection object digest"));
    }
    decode_selection_authenticated(raw, object, domain, page_limits, caps)
}

fn decode_selection_authenticated(
    raw: &[u8],
    object: &ObjectRef,
    domain: &Domain,
    page_limits: crate::common::config::ArtifactCaps,
    caps: crate::common::config::ArtifactCaps,
) -> Result<BTreeMap<u64, SelectionPage>, EngineError> {
    selection::decode_authenticated(
        bytes::Bytes::copy_from_slice(raw),
        object,
        domain,
        page_limits,
        caps,
    )
    .map_err(|error| match error {
        FormatError::ResourceExhausted(resource) => EngineError::ResourceExhausted { resource },
        FormatError::Unsupported(operation) => EngineError::Unsupported { operation },
        e @ FormatError::ComponentFailed(_) => crate::format::format_error(e),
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
