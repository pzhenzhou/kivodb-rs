//! Verified byte delivery. Flights owns requests; foyer owns resident entries.
use std::future::Future;
use std::sync::Arc;

use tokio::time::Instant;
use vortex::buffer::{Alignment, ByteBuffer};

use super::store::{CacheValue, StoreKey};
use super::verified::VerifiedBytes;
use super::{BytesSource, CacheKey, CachedRange, ReadCache, observation};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::objects::QueryReads;
use crate::storage::analytics::ObjectRef;

impl ReadCache {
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
        fetch: impl Fn(Instant) -> F,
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
