//! Disk-charged private scratch files for immutable local indexes.
use std::fs::File;
use std::io::{BufWriter, Write};
use std::sync::Arc;

use bytes::Bytes;

use super::{Lease, Retained};
use crate::domain::error::EngineError;
use crate::domain::failure;

pub(crate) struct Writer {
    output: BufWriter<File>,
    lease: Arc<Lease>,
    owner: Retained,
    pub len: u64,
    capacity: u64,
}

struct Mapping {
    bytes: memmap2::Mmap,
    _owner: Retained,
}
impl AsRef<[u8]> for Mapping {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

impl Writer {
    pub(crate) fn new(file: File, lease: Arc<Lease>, owner: Retained) -> Self {
        Self {
            output: BufWriter::new(file),
            lease,
            owner,
            len: 0,
            capacity: 0,
        }
    }

    pub(crate) fn push(&mut self, bytes: &[u8]) -> Result<(), EngineError> {
        let end = self
            .len
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| failure::corrupt("local projection offset"))?;
        if end > self.capacity {
            let next = end.saturating_add(16383) & !16383;
            let next = if next >= end
                && self
                    .lease
                    .resize("exact local shards", next, "local projection")
                    .is_ok()
            {
                next
            } else {
                self.lease
                    .resize("exact local shards", end, "local projection")?;
                end
            };
            self.capacity = next;
        }
        self.output.write_all(bytes).map_err(io)?;
        self.len = end;
        Ok(())
    }

    pub(crate) fn seal(
        mut self,
        finish: impl FnOnce(&mut [u8]) -> Result<(), EngineError>,
    ) -> Result<Bytes, EngineError> {
        if self.len == 0 {
            return Ok(Bytes::new());
        }
        self.output.flush().map_err(io)?;
        // SAFETY: the file is private, create_new and single-writer. No
        // mutable reference survives finish. Unlink never truncates the file.
        let mut map = unsafe { memmap2::MmapMut::map_mut(self.output.get_ref()) }.map_err(io)?;
        drop(self.output);
        finish(&mut map)?;
        self.lease
            .resize("exact local shards", self.len, "local projection")?;
        Ok(Bytes::from_owner(Mapping {
            bytes: map.make_read_only().map_err(io)?,
            _owner: self.owner,
        }))
    }
}
fn io(error: std::io::Error) -> EngineError {
    EngineError::ComponentFailed {
        component: "local projection",
        reason: error.to_string(),
    }
}
