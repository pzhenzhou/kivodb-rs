//! Typed unfinished GC tasks in the existing bounded Arrow IPC COW tree.
//! A record describes responsibility; it never supplies deletion authority.
use arrow_array::{Array, FixedSizeBinaryArray, StringArray, StructArray, UInt8Array, UInt64Array};
use arrow_schema::{DataType, Field};

use super::arrays::Cell;
use super::values;
use crate::object_store::{ListedObject, ObjectIdentity, ObjectKey, ObjectVersion};
use crate::storage::analytics::{FormatError, OBJECT_STRING_CAP};

/// Only durable states are encoded. Reservation and active I/O are local states.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WorkState {
    Discovered = 1,
    Protected = 2,
    DeleteIntent = 3,
    Unknown = 4,
    CompletionPending = 5,
    Paused = 6,
}
impl TryFrom<u8> for WorkState {
    type Error = FormatError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            1 => Ok(Self::Discovered),
            2 => Ok(Self::Protected),
            3 => Ok(Self::DeleteIntent),
            4 => Ok(Self::Unknown),
            5 => Ok(Self::CompletionPending),
            6 => Ok(Self::Paused),
            _ => Err(FormatError::Unsupported("GC work state")),
        }
    }
}

/// Manifest-relative position committed atomically with work admission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CandidateOrdinal(pub u64);

/// A manifest source or a sweep source. Sweep IDs are local to the GC root.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WorkSource {
    Manifest {
        manifest: ObjectIdentity,
        ordinal: CandidateOrdinal,
    },
    Sweep {
        sweep_id: u64,
    },
}

/// One exact unfinished identity. The key is the object's UTF-8 key bytes.
/// Immutable key ownership permits one version per key; a conflicting version
/// must be rejected by the update owner, never overwritten as a new task.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkRecord {
    pub object: ListedObject,
    pub sha256: Option<[u8; 32]>,
    pub source: WorkSource,
    pub state: WorkState,
    pub attempts: u64,
    /// Absolute Unix milliseconds, so a process restart does not reset backoff.
    pub retry_at_ms: u64,
    /// Bounded domain code. Diagnostic strings are not persisted per object.
    pub error_code: u64,
}

pub(crate) fn fields() -> Vec<Field> {
    vec![
        Field::new("object", identity_type(), false),
        Field::new("source_kind", DataType::UInt8, false),
        Field::new("source", identity_type(), true),
        Field::new("source_position", DataType::UInt64, false),
        Field::new("state", DataType::UInt8, false),
        Field::new("attempts", DataType::UInt64, false),
        Field::new("retry_at_ms", DataType::UInt64, false),
        Field::new("error_code", DataType::UInt64, false),
    ]
}
pub(super) fn identity_type() -> DataType {
    DataType::Struct(
        vec![
            Field::new("key", DataType::Utf8, false),
            Field::new("version", DataType::Utf8, false),
            Field::new("length", DataType::UInt64, false),
            Field::new("sha256", DataType::FixedSizeBinary(32), true),
        ]
        .into(),
    )
}
pub(super) fn identity_cells(object: &ListedObject, digest: Option<[u8; 32]>) -> Cell {
    Cell::Fields(vec![
        Cell::Text(object.key.as_str().into()),
        Cell::Text(object.version.0.clone()),
        Cell::U(object.length),
        digest.map_or(Cell::Null, |digest| Cell::Bytes(digest.to_vec())),
    ])
}
fn valid_identity(object: &ListedObject) -> Result<(), FormatError> {
    if object.version.0.is_empty() || object.version.0.len() > OBJECT_STRING_CAP {
        return Err(FormatError::Corruption("GC object version"));
    }
    Ok(())
}
impl WorkRecord {
    pub(super) fn validate(&self, key: &[u8]) -> Result<(), FormatError> {
        valid_identity(&self.object)?;
        if key != self.object.key.as_str().as_bytes()
            || !(self
                .object
                .key
                .as_str()
                .starts_with("rust-analytics-1/checkpoint/")
                || self
                    .object
                    .key
                    .as_str()
                    .starts_with("rust-analytics-1/pack/"))
        {
            return Err(FormatError::Corruption("GC work key scope"));
        }
        match &self.source {
            WorkSource::Manifest { manifest, .. } => {
                valid_identity(&ListedObject {
                    key: manifest.key.clone(),
                    version: manifest.version.clone(),
                    length: manifest.length,
                })?;
                if !manifest
                    .key
                    .as_str()
                    .starts_with("rust-analytics-1/checkpoint/")
                {
                    return Err(FormatError::Corruption("GC manifest source scope"));
                }
            }
            WorkSource::Sweep { sweep_id: 0 } => {
                return Err(FormatError::Corruption("GC sweep identity"));
            }
            WorkSource::Sweep { .. } => {}
        }
        Ok(())
    }

    pub(super) fn object_bytes(&self) -> usize {
        let own = self
            .object
            .key
            .as_str()
            .len()
            .max(self.object.version.0.len());
        match &self.source {
            WorkSource::Manifest { manifest, .. } => own
                .max(manifest.key.as_str().len())
                .max(manifest.version.0.len()),
            WorkSource::Sweep { .. } => own,
        }
    }

    pub(super) fn cells(&self) -> Vec<Cell> {
        let (kind, source, position) = match &self.source {
            WorkSource::Manifest { manifest, ordinal } => (
                1,
                identity_cells(
                    &ListedObject {
                        key: manifest.key.clone(),
                        version: manifest.version.clone(),
                        length: manifest.length,
                    },
                    Some(manifest.sha256),
                ),
                ordinal.0,
            ),
            WorkSource::Sweep { sweep_id } => (2, Cell::Null, *sweep_id),
        };
        vec![
            identity_cells(&self.object, self.sha256),
            Cell::U(kind),
            source,
            Cell::U(position),
            Cell::U(self.state as u64),
            Cell::U(self.attempts),
            Cell::U(self.retry_at_ms),
            Cell::U(self.error_code),
        ]
    }
}

pub(super) struct IdentityColumns<'a> {
    key: &'a StringArray,
    version: &'a StringArray,
    length: &'a UInt64Array,
    digest: &'a FixedSizeBinaryArray,
}
impl<'a> IdentityColumns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        Ok(Self {
            key: values::column(columns, 0, true)?,
            version: values::column(columns, 1, true)?,
            length: values::column(columns, 2, true)?,
            digest: values::column(columns, 3, false)?,
        })
    }

    pub(super) fn object(&self, row: usize) -> Result<ListedObject, FormatError> {
        let object = ListedObject {
            key: ObjectKey::new(self.key.value(row))
                .map_err(|_| FormatError::Corruption("GC object key"))?,
            version: ObjectVersion(self.version.value(row).into()),
            length: self.length.value(row),
        };
        valid_identity(&object)?;
        Ok(object)
    }

    pub(super) fn digest(&self, row: usize) -> Result<Option<[u8; 32]>, FormatError> {
        if self.digest.is_null(row) {
            Ok(None)
        } else {
            values::hash_at(self.digest, row).map(Some)
        }
    }
}

pub(super) struct Columns<'a> {
    object: IdentityColumns<'a>,
    source: IdentityColumns<'a>,
    source_validity: &'a StructArray,
    source_kind: &'a UInt8Array,
    source_position: &'a UInt64Array,
    state: &'a UInt8Array,
    attempts: &'a UInt64Array,
    retry_at: &'a UInt64Array,
    error: &'a UInt64Array,
}
impl<'a> Columns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        let object: &StructArray = values::column(columns, 1, true)?;
        let source: &StructArray = values::column(columns, 3, false)?;
        Ok(Self {
            object: IdentityColumns::new(object)?,
            source: IdentityColumns::new(source)?,
            source_validity: source,
            source_kind: values::column(columns, 2, true)?,
            source_position: values::column(columns, 4, true)?,
            state: values::column(columns, 5, true)?,
            attempts: values::column(columns, 6, true)?,
            retry_at: values::column(columns, 7, true)?,
            error: values::column(columns, 8, true)?,
        })
    }

    pub(super) fn get(&self, row: usize) -> Result<WorkRecord, FormatError> {
        let source = match self.source_kind.value(row) {
            1 if !self.source_validity.is_null(row) => {
                let object = self.source.object(row)?;
                WorkSource::Manifest {
                    manifest: ObjectIdentity {
                        key: object.key,
                        version: object.version,
                        length: object.length,
                        sha256: self
                            .source
                            .digest(row)?
                            .ok_or(FormatError::Corruption("GC source digest"))?,
                    },
                    ordinal: CandidateOrdinal(self.source_position.value(row)),
                }
            }
            2 if self.source_validity.is_null(row) => WorkSource::Sweep {
                sweep_id: self.source_position.value(row),
            },
            _ => return Err(FormatError::Corruption("GC source kind or nullability")),
        };
        Ok(WorkRecord {
            object: self.object.object(row)?,
            sha256: self.object.digest(row)?,
            source,
            state: WorkState::try_from(self.state.value(row))?,
            attempts: self.attempts.value(row),
            retry_at_ms: self.retry_at.value(row),
            error_code: self.error.value(row),
        })
    }
}
