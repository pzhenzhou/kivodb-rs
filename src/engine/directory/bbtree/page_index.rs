//! The local page-reuse index is derived from the authenticated snapshot.
//! Each fixed record stores a logical page digest and descriptor boundaries.
use std::sync::Arc;

use bytes::Bytes;

use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::format::ObjectRef;
use crate::resources::projection::Writer;

const WIDTH: usize = 48;
#[derive(Clone, Default)]
pub(crate) struct Pages {
    index: Bytes,
    objects: Bytes,
    bytes: u64,
}

pub(super) struct PageWriter {
    index: Writer,
    objects: Writer,
    names: Writer,
    bytes: u64,
}

impl PageWriter {
    pub(super) fn new(
        create: impl Fn() -> Result<Writer, EngineError>,
    ) -> Result<Self, EngineError> {
        Ok(Self {
            index: create()?,
            objects: create()?,
            names: create()?,
            bytes: 0,
        })
    }

    pub(super) fn push(&mut self, digest: [u8; 32], object: &ObjectRef) -> Result<(), EngineError> {
        self.names
            .push(&crate::object_store::digest(object.key().as_bytes()))?;
        self.index.push(&digest)?;
        self.index.push(&self.objects.len.to_le_bytes())?;
        self.objects
            .push(&serde_json::to_vec(object).map_err(corrupt)?)?;
        self.index.push(&self.objects.len.to_le_bytes())?;
        self.bytes = self
            .bytes
            .checked_add(object.length())
            .ok_or_else(|| corrupt("PK index length overflow"))?;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Pages, EngineError> {
        self.names.seal(|bytes| {
            let names = bytes.as_chunks_mut::<32>().0;
            names.sort_unstable();
            if names.windows(2).any(|w| w[0] == w[1]) {
                return Err(corrupt("duplicate PK index page name"));
            }
            Ok(())
        })?;
        let index = self.index.seal(|bytes| {
            let records = bytes.as_chunks_mut::<WIDTH>().0;
            records.sort_unstable();
            if records.windows(2).any(|w| w[0][..32] == w[1][..32]) {
                return Err(corrupt("duplicate PK index page"));
            }
            Ok(())
        })?;
        Ok(Pages {
            index,
            objects: self.objects.seal(|_| Ok(()))?,
            bytes: self.bytes,
        })
    }
}

impl Pages {
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.index.len() / WIDTH
    }

    pub(super) fn bytes(&self) -> u64 {
        self.bytes
    }

    fn read(&self, record: &[u8; WIDTH]) -> Result<Arc<ObjectRef>, EngineError> {
        let start = u64::from_le_bytes(record[32..40].try_into().expect("page offset")) as usize;
        let end = u64::from_le_bytes(record[40..].try_into().expect("page end")) as usize;
        serde_json::from_slice(&self.objects[start..end])
            .map(Arc::new)
            .map_err(corrupt)
    }

    pub(crate) fn iter(
        &self,
    ) -> impl Iterator<Item = Result<([u8; 32], Arc<ObjectRef>), EngineError>> + '_ {
        self.index.as_chunks::<WIDTH>().0.iter().map(|record| {
            Ok((
                record[..32].try_into().expect("page digest"),
                self.read(record)?,
            ))
        })
    }

    fn find(&self, digest: &[u8; 32]) -> Option<&[u8; WIDTH]> {
        let entries = self.index.as_chunks::<WIDTH>().0;
        entries
            .binary_search_by(|r| r[..32].cmp(digest))
            .ok()
            .map(|i| &entries[i])
    }

    pub(crate) fn contains_key(&self, digest: &[u8; 32]) -> bool {
        self.find(digest).is_some()
    }

    pub(super) fn get(&self, digest: &[u8; 32]) -> Result<Option<Arc<ObjectRef>>, EngineError> {
        self.find(digest)
            .map(|record| self.read(record))
            .transpose()
    }
}
