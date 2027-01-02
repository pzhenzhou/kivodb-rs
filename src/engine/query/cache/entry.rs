//! Content identity and serialization for immutable cache entries.
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::sync::Arc;

use foyer::{Code, Error, ErrorKind};
use vortex::buffer::ByteBuffer;
use vortex::scan::selection::Selection;

use super::block::{ColumnKey, PhysicalColumn};
use super::tail_block::{SealedTailBlock, TailBlockKey, TailField};
use super::verified::VerifiedBytes;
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

/// Disjoint immutable resident identities. Only stored byte keys are persisted.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) enum CacheKey {
    Stored(StoreKey),
    Column(Arc<ColumnKey>),
    Tail(TailBlockKey),
    TailPath(TailBlockKey, TailField),
}

impl CacheKey {
    pub(super) fn weight(&self) -> usize {
        let owned = match self {
            Self::Column(key) => key.resident_bytes(),
            Self::Tail(key) => key.owned_bytes(),
            Self::TailPath(key, field) => {
                key.owned_bytes()
                    + field.path.capacity() * size_of::<String>()
                    + field.path.iter().map(String::capacity).sum::<usize>()
                    + field.target.size()
            }
            _ => 0,
        };
        size_of::<Self>() + owned + 256
    }
}

impl Code for CacheKey {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        match self {
            Self::Stored(key) => {
                1_u8.encode(writer)?;
                key.encode(writer)
            }
            _ => Err(Error::new(ErrorKind::Unsupported, "key is memory-only")),
        }
    }

    fn decode(reader: &mut impl Read) -> foyer::Result<Self> {
        if u8::decode(reader)? != 1 {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "unsupported cache key version",
            ));
        }
        Ok(Self::Stored(StoreKey::decode(reader)?))
    }

    fn estimated_size(&self) -> usize {
        46
    }
}

#[derive(Clone, Debug)]
pub(in crate::query) enum CacheValue {
    Bytes(ByteBuffer),
    Verified(Arc<VerifiedBytes>),
    Column(Arc<PhysicalColumn>),
    Tail(Arc<SealedTailBlock>),
    Footer(super::CachedFooter),
    Bloom(Arc<super::Metadata<Bloom>>),
    Directory(Arc<super::Metadata<crate::format::page::VerifiedPage>>),
    SelectionPages(Arc<super::Metadata<BTreeMap<u64, SelectionPage>>>),
    Visible(Arc<super::Metadata<Option<Selection>>>),
}

impl CacheValue {
    pub(super) fn weight(&self) -> usize {
        match self {
            Self::Bytes(bytes) => bytes.len(),
            Self::Verified(bytes) => VerifiedBytes::weight_for(bytes.bytes().len()),
            Self::Column(column) => column.weight(),
            Self::Tail(tail) => tail.weight(),
            Self::Footer(cached) => cached.bytes,
            Self::Bloom(value) => value.weight(),
            Self::Directory(value) => value.weight(),
            Self::SelectionPages(value) => value.weight(),
            Self::Visible(value) => value.weight(),
        }
    }
}

impl Code for CacheValue {
    fn encode(&self, writer: &mut impl Write) -> foyer::Result<()> {
        match self {
            Self::Bytes(bytes) => writer.write_all(bytes.as_slice()).map_err(Error::io_error),
            Self::Verified(bytes) => writer
                .write_all(bytes.bytes().as_slice())
                .map_err(Error::io_error),
            Self::Column(_)
            | Self::Tail(_)
            | Self::Footer(_)
            | Self::Directory(_)
            | Self::Bloom(_)
            | Self::SelectionPages(_)
            | Self::Visible(_) => Err(Error::new(ErrorKind::Unsupported, "value is memory-only")),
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
