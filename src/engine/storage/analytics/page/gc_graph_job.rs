//! Durable object jobs within a root transition. Markers and graph effects
//! must commit together; these records alone do not authorize graph changes.
use arrow_array::{Array, StringArray, StructArray, UInt8Array, UInt64Array};
use arrow_schema::{DataType, Field};

use super::arrays::Cell;
use super::gc_graph::{self, EdgeOrdinal};
use super::gc_work::{self, IdentityColumns};
use super::values;
use crate::object_store::ObjectIdentity;
use crate::storage::analytics::{FormatError, IDENTITY_CAP};

/// Identity shared by the bounded jobs of one root transition.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransitionId(String);
impl TransitionId {
    /// Reject empty, oversized, or control-character identities.
    pub fn new(value: String) -> Result<Self, FormatError> {
        if value.is_empty() || value.len() > IDENTITY_CAP || value.chars().any(char::is_control) {
            return Err(FormatError::Corruption("GC graph transition identity"));
        }
        Ok(Self(value))
    }
}

/// Distinguishes separate contributions to a shared object in one transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JobOrdinal(pub u64);

/// Last committed chunk within one job. Zero means no count change committed.
/// The graph owner checks increment overflow before admitting another chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChunkSequence(pub u64);

/// Direction of the reference change. This is not a deletion state.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum JobPhase {
    Add = 1,
    Remove = 2,
}
impl TryFrom<u8> for JobPhase {
    type Error = FormatError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Add),
            2 => Ok(Self::Remove),
            _ => Err(FormatError::Unsupported("GC graph job phase")),
        }
    }
}

/// One unfinished object job. Completed jobs are removed, not tombstoned.
/// The graph owner serializes chunks and conditions each update on the prior
/// record. A positive applied_chunk means this object's count change committed;
/// later chunks continue child work without applying that count change again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphJobRecord {
    pub transition: TransitionId,
    pub job: JobOrdinal,
    pub phase: JobPhase,
    /// Root whose change scheduled the job.
    pub root: ObjectIdentity,
    /// Replaced root retained until all required addition work is complete.
    /// An identity is not a protection handle; the owner retains that handle.
    pub retained_root: Option<ObjectIdentity>,
    /// Exact object whose reference change and child sequence this job handles.
    pub object: ObjectIdentity,
    /// First child edge whose contribution has not committed in this job.
    pub next_edge: EdgeOrdinal,
    /// Together with transition and job, identifies the last applied operation.
    pub applied_chunk: ChunkSequence,
}
impl GraphJobRecord {
    /// Length-delimited transition bytes followed by a big-endian job ordinal.
    pub fn key(&self) -> Vec<u8> {
        let transition = self.transition.0.as_bytes();
        let mut key = Vec::with_capacity(2 + transition.len() + 8);
        key.extend_from_slice(&(transition.len() as u16).to_be_bytes());
        key.extend_from_slice(transition);
        key.extend_from_slice(&self.job.0.to_be_bytes());
        key
    }

    pub(super) fn validate(&self, key: &[u8]) -> Result<(), FormatError> {
        if key != self.key() {
            return Err(FormatError::Corruption("GC graph job key binding"));
        }
        if self.applied_chunk.0 == 0 && self.next_edge.0 != 0 {
            return Err(FormatError::Corruption("GC graph job unapplied cursor"));
        }
        let identities = [
            Some(&self.root),
            Some(&self.object),
            self.retained_root.as_ref(),
        ];
        for identity in identities.into_iter().flatten() {
            gc_graph::validate_identity(identity)?;
            if identities
                .into_iter()
                .flatten()
                .any(|other| other.key == identity.key && other != identity)
            {
                return Err(FormatError::Corruption("GC graph job conflicting identity"));
            }
        }
        Ok(())
    }

    pub(super) fn object_bytes(&self) -> usize {
        [
            Some(&self.root),
            Some(&self.object),
            self.retained_root.as_ref(),
        ]
        .into_iter()
        .flatten()
        .map(gc_graph::identity_bytes)
        .max()
        .unwrap_or(0)
    }

    pub(super) fn cells(&self) -> Vec<Cell> {
        vec![
            Cell::Text(self.transition.0.clone()),
            Cell::U(self.job.0),
            Cell::U(self.phase as u64),
            gc_graph::identity_cell(&self.root),
            self.retained_root
                .as_ref()
                .map_or(Cell::Null, gc_graph::identity_cell),
            gc_graph::identity_cell(&self.object),
            Cell::U(self.next_edge.0),
            Cell::U(self.applied_chunk.0),
        ]
    }
}

pub(crate) fn fields() -> Vec<Field> {
    vec![
        Field::new("transition", DataType::Utf8, false),
        Field::new("job", DataType::UInt64, false),
        Field::new("phase", DataType::UInt8, false),
        Field::new("root", gc_work::identity_type(), false),
        Field::new("retained_root", gc_work::identity_type(), true),
        Field::new("object", gc_work::identity_type(), false),
        Field::new("next_edge", DataType::UInt64, false),
        Field::new("applied_chunk", DataType::UInt64, false),
    ]
}

pub(super) struct Columns<'a> {
    transition: &'a StringArray,
    job: &'a UInt64Array,
    phase: &'a UInt8Array,
    root: IdentityColumns<'a>,
    retained: &'a StructArray,
    retained_root: IdentityColumns<'a>,
    object: IdentityColumns<'a>,
    next_edge: &'a UInt64Array,
    applied_chunk: &'a UInt64Array,
}
impl<'a> Columns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        let retained = values::column(columns, 5, false)?;
        Ok(Self {
            transition: values::column(columns, 1, true)?,
            job: values::column(columns, 2, true)?,
            phase: values::column(columns, 3, true)?,
            root: IdentityColumns::new(values::column(columns, 4, true)?)?,
            retained,
            retained_root: IdentityColumns::new(retained)?,
            object: IdentityColumns::new(values::column(columns, 6, true)?)?,
            next_edge: values::column(columns, 7, true)?,
            applied_chunk: values::column(columns, 8, true)?,
        })
    }

    pub(super) fn get(&self, row: usize) -> Result<GraphJobRecord, FormatError> {
        Ok(GraphJobRecord {
            transition: TransitionId::new(self.transition.value(row).into())?,
            job: JobOrdinal(self.job.value(row)),
            phase: JobPhase::try_from(self.phase.value(row))?,
            root: gc_graph::identity(&self.root, row)?,
            retained_root: if self.retained.is_null(row) {
                None
            } else {
                Some(gc_graph::identity(&self.retained_root, row)?)
            },
            object: gc_graph::identity(&self.object, row)?,
            next_edge: EdgeOrdinal(self.next_edge.value(row)),
            applied_chunk: ChunkSequence(self.applied_chunk.value(row)),
        })
    }
}
