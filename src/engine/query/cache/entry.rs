//! Content identity and serialization for immutable cache entries.
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;

use foyer::{Code, Error, ErrorKind};
use vortex::buffer::ByteBuffer;
use vortex::scan::selection::Selection;

use crate::format::row_selection::SelectionPage;
use crate::format::zonemap::bloom::Bloom;
use crate::storage::analytics::ObjectRef;
/// Fixed content identity; object paths and version tokens do not affect reuse.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct StoreKey {
    sha256: [u8; 32],
    length: u64,
    kind: u8,
    segment: u32,
}

impl StoreKey {
    pub(super) fn identity(self) -> ([u8; 32], u64) {
        (self.sha256, self.length)
    }

    pub(super) fn new(object: &ObjectRef, kind: u8, segment: u32) -> Self {
        Self {
            sha256: *object.digest(),
            length: object.length(),
            kind,
            segment,
        }
    }
}

impl Code for StoreKey {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        writer.write_all(&self.sha256).map_err(Error::io_error)?;
        self.length.encode(writer)?;
        self.kind.encode(writer)?;
        self.segment.encode(writer)
    }

    fn decode(reader: &mut impl Read) -> foyer::Result<Self> {
        let mut sha256 = [0; 32];
        reader.read_exact(&mut sha256).map_err(Error::io_error)?;
        Ok(Self {
            sha256,
            length: u64::decode(reader)?,
            kind: u8::decode(reader)?,
            segment: u32::decode(reader)?,
        })
    }

    fn estimated_size(&self) -> usize {
        45
    }
}

#[derive(Clone, Debug)]
pub(in crate::query) enum CacheValue {
    Bytes(ByteBuffer),
    Footer(super::CachedFooter),
    Bloom {
        bloom: Arc<super::Metadata<Bloom>>,
        bytes: usize,
    },
    SelectionPages {
        pages: Arc<super::Metadata<BTreeMap<u64, SelectionPage>>>,
        bytes: usize,
    },
    Visible {
        selection: Arc<super::Metadata<Option<Selection>>>,
        bytes: usize,
    },
}

impl CacheValue {
    pub(super) fn weight(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Footer(cached) => cached.credit.as_ref().map_or(0, |p| p.num_permits()),
            Self::Bloom { bytes, .. }
            | Self::SelectionPages { bytes, .. }
            | Self::Visible { bytes, .. } => *bytes,
        }
    }
}

impl Code for CacheValue {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        match self {
            Self::Bytes(bytes) => writer.write_all(bytes.as_slice()).map_err(Error::io_error),
            Self::Footer(_)
            | Self::Bloom { .. }
            | Self::SelectionPages { .. }
            | Self::Visible { .. } => {
                Err(Error::new(ErrorKind::Unsupported, "value is memory-only"))
            }
        }
    }

    fn decode(reader: &mut impl Read) -> foyer::Result<Self> {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).map_err(Error::io_error)?;
        Ok(Self::Bytes(ByteBuffer::from(bytes)))
    }

    fn estimated_size(&self) -> usize {
        self.weight()
    }
}
