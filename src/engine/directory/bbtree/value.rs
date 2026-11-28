//! Fixed value layout and immutable file-key dictionary shared by layers.
use super::shard::Value;
use crate::common::identity::VersionStamp;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;

#[derive(Clone, Default)]
pub(super) struct Files {
    keys: imbl::Vector<FileKey>,
    numbers: imbl::OrdMap<FileKey, u32>,
}
impl Files {
    pub(super) fn snapshot_columns(
        &self,
        shard_count: usize,
    ) -> (
        usize,
        arrow_array::ArrayRef,
        arrow_array::ArrayRef,
        arrow_array::ArrayRef,
    ) {
        use std::sync::Arc;

        use arrow_array::{BinaryArray, StringArray, UInt64Array};

        let numbers = Arc::new(UInt64Array::from_iter(
            (0..shard_count)
                .map(|_| None)
                .chain(self.keys.iter().enumerate().map(|(n, _)| Some(n as u64))),
        ));
        let cluster_mins = Arc::new(BinaryArray::from_iter(
            (0..shard_count)
                .map(|_| None)
                .chain(self.keys.iter().map(|file| Some(file.cluster_min()))),
        ));
        let file_ids = Arc::new(StringArray::from_iter(
            (0..shard_count)
                .map(|_| None)
                .chain(self.keys.iter().map(|file| Some(file.file_id()))),
        ));
        (self.keys.len(), numbers, cluster_mins, file_ids)
    }

    pub(super) fn restore(keys: Vec<FileKey>) -> Result<Self, EngineError> {
        let mut files = Self::default();
        for key in keys {
            if files.numbers.contains_key(&key) {
                return Err(corrupt());
            }
            let number = u32::try_from(files.keys.len()).map_err(|_| corrupt())?;
            files.numbers.insert(key.clone(), number);
            files.keys.push_back(key);
        }
        Ok(files)
    }

    pub fn encode(&mut self, location: Option<&ExactLocation>) -> Result<Value, EngineError> {
        let mut bytes = [0; 32];
        let Some(location) = location else {
            bytes[28] = 1;
            return Ok(bytes);
        };
        let number = if let Some(number) = self.numbers.get(&location.file) {
            *number
        } else {
            let number =
                u32::try_from(self.keys.len()).map_err(|_| EngineError::ResourceExhausted {
                    resource: "exact file dictionary",
                })?;
            self.keys.push_back(location.file.clone());
            self.numbers.insert(location.file.clone(), number);
            number
        };
        bytes[..8].copy_from_slice(&location.stamp.revision.to_le_bytes());
        bytes[8..16].copy_from_slice(&location.stamp.mutation_ordinal.to_le_bytes());
        bytes[16..20].copy_from_slice(&number.to_le_bytes());
        bytes[20..28].copy_from_slice(&location.ordinal.to_le_bytes());
        Ok(bytes)
    }

    pub fn decode(
        &self,
        bytes: &Value,
        payload_bytes: u64,
    ) -> Result<Option<ExactLocation>, EngineError> {
        if bytes[29..] != [0; 3] || bytes[28] > 1 {
            return Err(corrupt());
        }
        if bytes[28] == 1 {
            return Ok(None);
        }
        let number = u32::from_le_bytes(bytes[16..20].try_into().expect("fixed value field"));
        let file = self.keys.get(number as usize).ok_or_else(corrupt)?;
        if (file.cluster_min().len() + file.file_id().len()) as u64 > payload_bytes {
            return Err(EngineError::ResourceExhausted {
                resource: "exact file-key output",
            });
        }
        Ok(Some(ExactLocation {
            stamp: VersionStamp {
                revision: u64::from_le_bytes(bytes[..8].try_into().expect("fixed value field")),
                mutation_ordinal: u64::from_le_bytes(
                    bytes[8..16].try_into().expect("fixed value field"),
                ),
            },
            file: file.clone(),
            ordinal: u64::from_le_bytes(bytes[20..28].try_into().expect("fixed value field")),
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
    value[28] == 1
}
