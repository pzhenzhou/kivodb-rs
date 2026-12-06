//! Immutable identity and row map for one slice of a sealed Tail window.
use std::sync::Arc;

use arrow_schema::DataType;
use tokio::sync::OwnedSemaphorePermit;

use crate::common::identity::{LogIdentity, RunId};
use crate::common::schema::FieldId;
use crate::storage::runs::TailBounds;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct TailBlockKey {
    pub identity: LogIdentity,
    pub anchor_run: RunId,
    pub block_index: u64,
    pub row_block: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(in crate::query) struct TailField {
    pub source: FieldId,
    pub path: Vec<String>,
    pub target: DataType,
}

#[derive(Clone, Copy, Debug)]
pub(in crate::query) struct RevisionSpan {
    pub revision: u64,
    pub run: RunId,
    pub start_row: u32,
    pub source_start: u64,
    pub len: u32,
}

pub(in crate::query) struct SealedTailBlock {
    pub key: TailBlockKey,
    pub bounds: TailBounds,
    pub spans: Box<[RevisionSpan]>,
    pub rows: usize,
    pub columns: usize,
    pub _credit: Option<Arc<OwnedSemaphorePermit>>,
}
