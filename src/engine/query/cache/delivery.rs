//! Verified byte delivery. Flights owns requests; foyer owns resident entries.
use std::future::Future;
use std::sync::{Arc, Mutex};

use datafusion::execution::memory_pool::MemoryReservation;
use futures_util::future::BoxFuture;
use tokio::time::Instant;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexResult, vortex_err};
use vortex::file::Footer;
use vortex::layout::segments::{SegmentCache, SegmentFuture, SegmentId, SegmentSource};

use super::store::{CacheValue, StoreKey};
use super::verified::VerifiedBytes;
use super::{BytesSource, CacheKey, CachedRange, ReadCache, observation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::objects::QueryReads;
use crate::storage::analytics::ObjectRef;
use crate::storage::segment_checksum;

impl ReadCache {
    /// Maintenance owns its workspace. A miss never starts a query cache load.
    pub(crate) fn peek_footer(&self, object: &ObjectRef) -> Option<(Footer, Arc<[u32]>)> {
        match self.store.memory(&CacheKey::Footer { object }.stored())? {
            CacheValue::Footer(cached) => Some((cached.footer, cached.checksums)),
            _ => None,
        }
    }

    /// Copy verified bytes before releasing the resident backing. No query pin escapes.
    pub(crate) fn peek_verified_segment(
        &self,
        object: &ObjectRef,
        segment: SegmentId,
        alignment: Alignment,
    ) -> Option<ByteBuffer> {
        let key = CacheKey::Segment { object, segment }.stored();
        match self.store.memory(&key)? {
            CacheValue::Verified(value) => Some(ByteBuffer::copy_from_aligned(
                value.bytes().as_slice(),
                alignment,
            )),
            _ => None,
        }
    }

    /// Only the supplied decoder authenticates whole-object bytes.
    pub(in crate::query) async fn object<T, F: Future<Output = Result<ByteBuffer, EngineError>>>(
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
            |bytes, source| {
                if !matches!(source, BytesSource::Verified) {
                    self.work.hash(reads.registration.read_owner(), bytes.len());
                    if bytes.len() as u64 != object.length()
                        || &crate::object_store::digest(bytes.as_slice()) != object.digest()
                    {
                        return Err(failure::corrupt("cached object identity"));
                    }
                }
                self.work
                    .object_decode(reads.registration.read_owner(), bytes.len());
                decode(bytes)
            },
        )
        .await
    }

    pub(super) async fn read<T, F: Future<Output = Result<ByteBuffer, EngineError>>>(
        &self,
        range: CachedRange<'_>,
        reads: &QueryReads,
        mut fetch: impl FnMut(Instant) -> F,
        mut decode: impl FnMut(&ByteBuffer, BytesSource) -> Result<T, EngineError>,
    ) -> Result<T, EngineError> {
        let CachedRange {
            key,
            length,
            identity,
            alignment,
        } = range;
        let pool = reads.registration.memory();
        let owner = reads.registration.read_owner();
        if let Some(CacheValue::Verified(bytes)) = self.store.memory(&key) {
            let bytes = bytes.borrow(pool)?.aligned(alignment);
            self.metrics.hit(0, bytes.len() as u64);
            self.work
                .delivery(owner, observation::Delivery::Ram, bytes.len());
            return decode(&bytes, BytesSource::Verified);
        }
        let mut decoded = None;
        let mut loaded = false;
        let shared = self
            .flights
            .read(key, &reads.registration, || async {
                loaded = true;
                // Recheck after election. A preceding loader may have published RAM.
                if let Some(CacheValue::Verified(bytes)) = self.store.memory(&key) {
                    self.metrics.hit(0, bytes.bytes().len() as u64);
                    self.work
                        .delivery(owner, observation::Delivery::Ram, bytes.bytes().len());
                    return bytes.shared(pool);
                }
                if let Some(value) = self.store.disk(&key, length).await {
                    match value {
                        CacheValue::Verified(bytes) => {
                            // A keeper piece retains the verification proof from admission.
                            let shared = bytes.shared(pool)?;
                            self.store.admit(key, CacheValue::Verified(bytes));
                            self.work.delivery(
                                owner,
                                observation::Delivery::Shared,
                                shared.value.bytes().len(),
                            );
                            return Ok(shared);
                        }
                        CacheValue::Bytes(bytes) => {
                            match VerifiedBytes::decode(
                                &bytes,
                                alignment,
                                pool,
                                self.store.backing.clone(),
                                |bytes| decode(bytes, BytesSource::DiskCache),
                            ) {
                                Ok(read) => {
                                    let length = bytes.len();
                                    decoded = Some(read.value);
                                    self.store.admit(
                                        key,
                                        CacheValue::Verified(read.delivery.value.clone()),
                                    );
                                    self.metrics.hit(1, length as u64);
                                    self.work
                                        .delivery(owner, observation::Delivery::Disk, length);
                                    return Ok(read.delivery);
                                }
                                Err(EngineError::Corruption { .. }) => self.store.remove(&key),
                                Err(error) => return Err(error),
                            }
                        }
                        _ => self.store.remove(&key),
                    }
                }
                self.metrics.miss(1, length);
                let deadline = reads.deadline();
                let bytes = reads
                    .retry
                    .verified(
                        &reads.registration,
                        identity,
                        deadline,
                        || fetch(deadline),
                        |bytes| {
                            let read = VerifiedBytes::decode(
                                &bytes,
                                alignment,
                                pool,
                                self.store.backing.clone(),
                                |bytes| decode(bytes, BytesSource::Origin),
                            )?;
                            decoded = Some(read.value);
                            Ok(read.delivery)
                        },
                    )
                    .await?;
                self.work.delivery(
                    owner,
                    observation::Delivery::Origin,
                    bytes.value.bytes().len(),
                );
                self.store
                    .admit(key, CacheValue::Verified(bytes.value.clone()));
                Ok(bytes)
            })
            .await?;
        if !loaded {
            self.work.delivery(
                owner,
                observation::Delivery::Shared,
                shared.value.bytes().len(),
            );
        }
        match decoded {
            Some(value) => Ok(value),
            None => {
                let bytes = shared.value.borrow(pool)?.aligned(alignment);
                decode(&bytes, BytesSource::Verified)
            }
        }
    }

    pub(super) fn admit_verified(&self, key: StoreKey, bytes: &[u8], alignment: Alignment) {
        if self.store.can_admit_bytes(&key, bytes.len()) {
            self.store.admit(
                key,
                CacheValue::Verified(VerifiedBytes::copy_verified(
                    bytes,
                    alignment,
                    self.store.backing.clone(),
                )),
            );
        }
    }
}

/// In-memory `VortexReadAt` adapter that copies every requested range into an
/// independent aligned `ByteBuffer` so the parsed `Footer` never pins the
/// caller's full upload buffer.
#[derive(Clone)]
pub(super) struct CopyingReadAt(pub(super) crate::object_store::ObjectBytes);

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

/// Installed on the initial open only. A refused reservation just loses a hint.
pub(in crate::query) struct InitialSegments {
    buffers: Mutex<Vec<(SegmentId, ByteBuffer)>>,
    detach: bool,
    charge: MemoryReservation,
}

impl InitialSegments {
    pub(in crate::query) fn new(charge: MemoryReservation, detach: bool) -> Self {
        Self {
            detach,
            buffers: Mutex::default(),
            charge,
        }
    }

    pub(super) fn requested(&self, id: SegmentId) -> VortexResult<Option<ByteBuffer>> {
        let mut buffers = self
            .buffers
            .lock()
            .map_err(|_| vortex_err!("initial segments poisoned"))?;
        Ok(buffers
            .iter()
            .position(|(key, _)| *key == id)
            .map(|i| buffers.swap_remove(i).1))
    }

    fn take(&self) -> VortexResult<Vec<(SegmentId, ByteBuffer)>> {
        let mut buffers = self
            .buffers
            .lock()
            .map_err(|_| vortex_err!("initial segments poisoned"))?;
        Ok(std::mem::take(&mut *buffers))
    }
}

impl ReadCache {
    pub(in crate::query) fn admit_initial(
        &self,
        initial: &InitialSegments,
        object: &ObjectRef,
        footer: &Footer,
        checksums: &[u32],
        reads: &QueryReads,
    ) -> VortexResult<()> {
        // A single block cannot benefit from block pruning. Keep payload
        // admission demand-driven for these files and small patch objects.
        if footer.layout().row_count() <= super::BLOCK_ROWS as u64 {
            return Ok(());
        }
        let buffers = initial.take()?;
        for (segment, bytes) in buffers {
            let index = *segment as usize;
            let Some(spec) = footer.segment_map().get(index) else {
                continue;
            };
            let Some(&expected) = checksums.get(index) else {
                continue;
            };
            if bytes.len() != spec.length as usize {
                continue;
            }
            let key = CacheKey::Segment { object, segment }.stored();
            if !self.store.can_admit_bytes(&key, bytes.len()) {
                continue;
            }
            self.record_crc(reads.registration.read_owner(), bytes.len());
            if segment_checksum::verify_segment(bytes.as_slice(), expected) {
                self.admit_verified(key, bytes.as_slice(), spec.alignment);
            }
        }
        Ok(())
    }
}

impl SegmentCache for InitialSegments {
    fn get<'a, 'b>(&'a self, _: SegmentId) -> BoxFuture<'b, VortexResult<Option<ByteBuffer>>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async { Ok(None) })
    }

    fn put<'a, 'b>(&'a self, id: SegmentId, buffer: ByteBuffer) -> BoxFuture<'b, VortexResult<()>>
    where
        'a: 'b,
        Self: 'b,
    {
        Box::pin(async move {
            if self
                .charge
                .try_grow(buffer.len().saturating_add(256))
                .is_ok()
            {
                // A retained slice could pin the uncharged rest of the suffix.
                let buffer = if self.detach {
                    ByteBuffer::copy_from_aligned(buffer.as_slice(), buffer.alignment())
                } else {
                    buffer
                };
                self.buffers
                    .lock()
                    .map_err(|_| vortex_err!("initial segments poisoned"))?
                    .push((id, buffer));
            }
            Ok(())
        })
    }
}

/// Never start a flight, disk read or origin request for a pruning hint.
pub(in crate::query) struct ResidentSegments {
    pub cache: Arc<ReadCache>,
    pub object: Arc<ObjectRef>,
    pub footer: Footer,
    pub reads: QueryReads,
}

impl SegmentSource for ResidentSegments {
    fn request(&self, segment: SegmentId) -> SegmentFuture {
        let bytes = self
            .footer
            .segment_map()
            .get(*segment as usize)
            .and_then(|spec| {
                self.cache
                    .resident_segment(&self.object, segment, spec, &self.reads)
            });
        Box::pin(async move {
            bytes
                .map(BufferHandle::new_host)
                .ok_or_else(|| vortex_err!("pruning segment unavailable"))
        })
    }
}

impl ReadCache {
    fn resident_segment(
        &self,
        object: &ObjectRef,
        segment: SegmentId,
        spec: &vortex::file::SegmentSpec,
        reads: &QueryReads,
    ) -> Option<ByteBuffer> {
        let key = CacheKey::Segment { object, segment }.stored();
        let CacheValue::Verified(value) = self.store.memory(&key)? else {
            return None;
        };
        let bytes = value.borrow(reads.registration.memory()).ok()?;
        (bytes.len() == spec.length as usize).then(|| bytes.aligned(spec.alignment))
    }
}
