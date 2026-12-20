//! Immutable identity and row map for one slice of a sealed Tail window.
use std::ops::Deref;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryPool;

use crate::common::identity::{CommitSeq, RunId, TableHistory};
use crate::common::schema::FieldId;
use crate::domain::error::EngineError;
use crate::query::memory::pins::{BufferPins, LogicalPin};
use crate::storage::runs::{ColumnBounds, TailBounds};

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct TailBlockKey {
    pub identity: TableHistory,
    pub anchor_run: RunId,
    pub block_index: u64,
    pub row_block: u64,
}

impl TailBlockKey {
    pub(super) fn owned_bytes(&self) -> usize {
        self.identity.table_id.capacity() + self.identity.history_id.capacity()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct TailField {
    pub source: FieldId,
    pub path: Vec<String>,
    pub target: DataType,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::query) struct RevisionSpan {
    pub csn: CommitSeq,
    pub run: RunId,
    pub start_row: u32,
    pub source_start: u64,
    pub len: u32,
}

#[derive(Debug)]
pub(in crate::query) struct SealedTailBlock {
    pub key: TailBlockKey,
    pub bounds: TailBounds,
    pub spans: Box<[RevisionSpan]>,
    pub rows: usize,
    pub columns: usize,
    pub pins: Option<BufferPins>,
}

impl SealedTailBlock {
    pub(in crate::query) fn weight(&self) -> usize {
        self.spans.len() * size_of::<RevisionSpan>()
            + size_of::<Self>()
            + 512
            + self.key.owned_bytes()
            + self.bounds.columns.capacity() * size_of::<Option<ColumnBounds>>()
    }

    pub(in crate::query) fn borrow(
        self: &Arc<Self>,
        pool: &Arc<dyn MemoryPool>,
    ) -> Result<BorrowedTail, EngineError> {
        let pin = self
            .pins
            .as_ref()
            .ok_or(EngineError::ResourceExhausted {
                resource: "Tail block pin",
            })?
            .acquire(pool)
            .map_err(|_| EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        Ok(BorrowedTail {
            block: self.clone(),
            _pin: pin,
        })
    }
}

#[derive(Clone)]
#[must_use]
pub(in crate::query) struct BorrowedTail {
    block: Arc<SealedTailBlock>,
    _pin: LogicalPin,
}

impl Deref for BorrowedTail {
    type Target = SealedTailBlock;

    fn deref(&self) -> &SealedTailBlock {
        &self.block
    }
}
