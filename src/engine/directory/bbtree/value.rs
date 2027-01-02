//! Fixed value layout and immutable file-key dictionary shared by layers.

use bytes::Bytes;

use super::shard::Value;
use crate::common::identity::MutationStamp;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::object_store::digest;
use crate::resources::projection::Writer;

// The durable dictionary is sorted by stable number. A second local index
// orders the same entries by file key for new assignments. Only additions
// in the bounded delta chain live in the write-side map.
#[derive(Clone, Default)]
pub(super) struct Files {
    base: Mapped,
    keys: imbl::Vector<FileKey>,
    numbers: imbl::OrdMap<FileKey, u64>,
    first: u64,
}

#[derive(Clone, Default)]
struct Mapped {
    records: Bytes,
    data: Bytes,
    index: Bytes,
}

pub(super) struct Builder {
    records: Writer,
    data: Writer,
    index: Writer,
    next: u64,
}
fn at(bytes: &[u8], i: usize) -> u64 {
    u64::from_le_bytes(
        bytes[i * 8..][..8]
            .try_into()
            .expect("fixed dictionary record"),
    )
}

impl Builder {
    pub(super) fn new(
        create: impl Fn() -> Result<Writer, EngineError>,
    ) -> Result<Self, EngineError> {
        Ok(Self {
            records: create()?,
            data: create()?,
            index: create()?,
            next: 0,
        })
    }

    pub(super) fn push(&mut self, number: u64, key: &FileKey) -> Result<(), EngineError> {
        if number < self.next {
            return Err(corrupt());
        }
        self.next = number.checked_add(1).ok_or_else(corrupt)?;
        let start = self.data.len;
        self.data.push(key.cluster_min())?;
        let mid = self.data.len;
        self.data.push(key.file_id().as_bytes())?;
        self.index.push(&digest(&key.directory_key()))?;
        self.index.push(&(self.records.len / 32).to_le_bytes())?;
        for field in [number, start, mid, self.data.len] {
            self.records.push(&field.to_le_bytes())?;
        }
        Ok(())
    }

    pub(super) fn finish(self) -> Result<Files, EngineError> {
        let index = self.index.seal(|bytes| {
            let records = bytes.as_chunks_mut::<40>().0;
            records.sort_unstable();
            if records
                .windows(2)
                .any(|pair| pair[0][..32] == pair[1][..32])
            {
                return Err(corrupt());
            }
            Ok(())
        })?;
        Ok(Files {
            base: Mapped {
                index,
                records: self.records.seal(|_| Ok(()))?,
                data: self.data.seal(|_| Ok(()))?,
            },
            first: self.next,
            ..Files::default()
        })
    }
}

impl Mapped {
    fn records(&self) -> &[[u8; 32]] {
        self.records.as_chunks::<32>().0
    }

    fn entry(&self, record: &[u8; 32]) -> (u64, &[u8], &[u8]) {
        let mid = at(record, 2) as usize;
        (
            at(record, 0),
            &self.data[at(record, 1) as usize..mid],
            &self.data[mid..at(record, 3) as usize],
        )
    }

    fn lookup(&self, key: &FileKey) -> Result<Option<u64>, EngineError> {
        if self.index.is_empty() {
            return Ok(None);
        }
        let entries = self.index.as_chunks::<40>().0;
        let hash = digest(&key.directory_key());
        let Ok(i) = entries.binary_search_by(|r| r[..32].cmp(&hash)) else {
            return Ok(None);
        };
        let (n, cluster, id) = self.entry(&self.records()[at(&entries[i], 4) as usize]);
        if cluster != key.cluster_min() || id != key.file_id().as_bytes() {
            return Err(corrupt());
        }
        Ok(Some(n))
    }
}
impl Files {
    #[cfg(test)]
    pub(super) fn pending(&self) -> usize {
        self.keys.len()
    }

    pub(super) fn len(&self) -> usize {
        self.base.records().len() + self.keys.len()
    }

    pub(super) fn entry(&self, i: usize) -> (u64, &[u8], &[u8]) {
        let base = self.base.records();
        if i < base.len() {
            return self.base.entry(&base[i]);
        }
        let offset = i - base.len();
        let key = &self.keys[offset];
        (
            self.first + offset as u64,
            key.cluster_min(),
            key.file_id().as_bytes(),
        )
    }

    fn key(&self, number: u64) -> Result<FileKey, EngineError> {
        if number >= self.first {
            return self
                .keys
                .get((number - self.first) as usize)
                .cloned()
                .ok_or_else(corrupt);
        }
        let records = self.base.records();
        let i = records
            .binary_search_by_key(&number, |r| at(r, 0))
            .map_err(|_| corrupt())?;
        let (_, cluster, id) = self.base.entry(&records[i]);
        FileKey::new(
            cluster.to_vec(),
            String::from_utf8(id.to_vec()).map_err(|_| corrupt())?,
        )
        .map_err(|_| corrupt())
    }

    fn intern(&mut self, file: &FileKey) -> Result<u64, EngineError> {
        if let Some(&number) = self.numbers.get(file) {
            return Ok(number);
        }
        if let Some(n) = self.base.lookup(file)? {
            return Ok(n);
        }
        let number = self
            .first
            .checked_add(self.keys.len() as u64)
            .ok_or_else(corrupt)?;
        self.keys.push_back(file.clone());
        self.numbers.insert(file.clone(), number);
        Ok(number)
    }

    pub(super) fn snapshot_columns(
        &self,
        shard_count: usize,
        range: std::ops::Range<usize>,
    ) -> (
        usize,
        arrow_array::ArrayRef,
        arrow_array::ArrayRef,
        arrow_array::ArrayRef,
    ) {
        use std::sync::Arc;

        use arrow_array::builder::{BinaryBuilder, StringBuilder, UInt64Builder};
        let mut numbers = UInt64Builder::new();
        let mut clusters = BinaryBuilder::new();
        let mut ids = StringBuilder::new();
        for _ in 0..shard_count {
            numbers.append_null();
            clusters.append_null();
            ids.append_null();
        }
        for i in range.clone() {
            let (n, cluster, id) = self.entry(i);
            numbers.append_value(n);
            clusters.append_value(cluster);
            ids.append_value(std::str::from_utf8(id).expect("validated file ID"));
        }
        (
            range.len(),
            Arc::new(numbers.finish()),
            Arc::new(clusters.finish()),
            Arc::new(ids.finish()),
        )
    }

    pub(super) fn freeze(
        &mut self,
        create: impl Fn() -> Result<Writer, EngineError>,
        prior: usize,
        live: impl Fn(&FileKey) -> bool,
    ) -> Result<(), EngineError> {
        if self.len() == 0 {
            return Ok(());
        }
        let mut builder = Builder::new(create)?;
        for i in 0..self.len() {
            let number = self.entry(i).0;
            let key = self.key(number)?;
            if i >= prior || live(&key) {
                builder.push(number, &key)?;
            }
        }
        *self = builder.finish()?;
        Ok(())
    }

    pub fn encode(&mut self, location: Option<&ExactLocation>) -> Result<Value, EngineError> {
        let mut bytes = [0; 32];
        let Some(location) = location else {
            bytes[24..].fill(255);
            return Ok(bytes);
        };
        if location.ordinal == u64::MAX {
            return Err(corrupt());
        }
        let number = self.intern(&location.file)?;
        bytes[..8].copy_from_slice(&location.stamp.csn.to_le_bytes());
        bytes[8..16].copy_from_slice(&location.stamp.mutation_ordinal.to_le_bytes());
        bytes[16..24].copy_from_slice(&number.to_le_bytes());
        bytes[24..32].copy_from_slice(&location.ordinal.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode(
        &self,
        bytes: &Value,
        payload_bytes: u64,
    ) -> Result<Option<ExactLocation>, EngineError> {
        if is_deleted(bytes) {
            if bytes[..24] != [0; 24] {
                return Err(corrupt());
            }
            return Ok(None);
        }
        let number = u64::from_le_bytes(bytes[16..24].try_into().expect("fixed value field"));
        let file = self.key(number)?;
        if (file.cluster_min().len() + file.file_id().len()) as u64 > payload_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "exact file-key output",
            });
        }
        Ok(Some(ExactLocation {
            stamp: MutationStamp {
                csn: u64::from_le_bytes(bytes[..8].try_into().expect("fixed value field")),
                mutation_ordinal: u64::from_le_bytes(
                    bytes[8..16].try_into().expect("fixed value field"),
                ),
            },
            file,
            ordinal: u64::from_le_bytes(bytes[24..32].try_into().expect("fixed value field")),
        }))
    }
}
fn corrupt() -> EngineError {
    EngineError::Corruption {
        reason: "exact value encoding or file dictionary".into(),
    }
}

/// Memory-layer tombstones suppress the same key in an older shard.
pub(super) fn is_deleted(value: &Value) -> bool {
    value[24..] == [255; 8]
}
