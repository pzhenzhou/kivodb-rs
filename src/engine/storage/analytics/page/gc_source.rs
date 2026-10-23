//! Durable retirement-import positions. A cursor is not deletion authority.
use arrow_array::{Array, StringArray, StructArray, UInt64Array};
use arrow_schema::{DataType, Field};

use super::arrays::Cell;
use super::gc_work::{self, CandidateOrdinal, IdentityColumns};
use super::values;
use crate::common::identity::LogIdentity;
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::storage::analytics::{FormatError, OBJECT_STRING_CAP};

/// A fixed newest-first traversal of one authenticated history lineage.
/// The importer must validate lineage and generations before advancing it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Traversal {
    pub target_head: ObjectIdentity,
    pub current: ObjectIdentity,
    pub next_parent: Option<ObjectIdentity>,
    pub next_candidate: CandidateOrdinal,
}

/// One history's durable position. None in completed_through means that no
/// prefix has been imported. An idle traversal does not prove bootstrap safety.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SourceRecord {
    pub history: LogIdentity,
    pub completed_through: Option<ObjectIdentity>,
    pub traversal: Option<Traversal>,
}

impl SourceRecord {
    /// Canonical byte-order key: big-endian table length, table, then history.
    /// The table length prevents ambiguous concatenations of history identities.
    pub fn key(&self) -> Result<Vec<u8>, FormatError> {
        let table = self.history.table_id.as_bytes();
        let history = self.history.history_epoch.as_bytes();
        if table.is_empty() || history.is_empty() || table.len() > 256 || history.len() > 256 {
            return Err(FormatError::Corruption("GC source history"));
        }
        let mut key = Vec::with_capacity(2 + table.len() + history.len());
        key.extend_from_slice(&(table.len() as u16).to_be_bytes());
        key.extend_from_slice(table);
        key.extend_from_slice(history);
        Ok(key)
    }

    pub(super) fn validate(&self, key: &[u8]) -> Result<(), FormatError> {
        if key != self.key()? {
            return Err(FormatError::Corruption("GC source key binding"));
        }
        for identity in self.identities() {
            if !identity
                .key
                .as_str()
                .starts_with("rust-analytics-1/checkpoint/")
                || identity.version.0.is_empty()
                || identity.version.0.len() > OBJECT_STRING_CAP
                || identity.length == 0
            {
                return Err(FormatError::Corruption("GC source manifest identity"));
            }
            if self
                .identities()
                .any(|other| other.key == identity.key && other != identity)
            {
                return Err(FormatError::Corruption(
                    "GC source conflicting immutable identity",
                ));
            }
        }
        if let Some(active) = &self.traversal
            && (self.completed_through.as_ref().is_some_and(|completed| {
                completed.key == active.current.key || completed.key == active.target_head.key
            }) || active.next_parent.as_ref().is_some_and(|parent| {
                parent.key == active.current.key || parent.key == active.target_head.key
            }))
        {
            return Err(FormatError::Corruption(
                "GC source traversal cycle or completed boundary",
            ));
        }
        Ok(())
    }

    fn identities(&self) -> impl Iterator<Item = &ObjectIdentity> {
        self.completed_through
            .iter()
            .chain(self.traversal.iter().flat_map(|active| {
                [&active.target_head, &active.current]
                    .into_iter()
                    .chain(active.next_parent.iter())
            }))
    }

    pub(super) fn object_bytes(&self) -> usize {
        self.identities().fold(0, |bound, object| {
            bound
                .max(object.key.as_str().len())
                .max(object.version.0.len())
        })
    }

    pub(super) fn cells(&self) -> Vec<Cell> {
        vec![
            Cell::Text(self.history.table_id.clone()),
            Cell::Text(self.history.history_epoch.clone()),
            optional_identity(self.completed_through.as_ref()),
            self.traversal.as_ref().map_or(Cell::Null, |active| {
                Cell::Fields(vec![
                    identity_cell(&active.target_head),
                    identity_cell(&active.current),
                    optional_identity(active.next_parent.as_ref()),
                    Cell::U(active.next_candidate.0),
                ])
            }),
        ]
    }
}

fn identity_cell(identity: &ObjectIdentity) -> Cell {
    gc_work::identity_cells(
        &ListedObject {
            key: identity.key.clone(),
            version: identity.version.clone(),
            length: identity.length,
        },
        Some(identity.sha256),
    )
}
fn optional_identity(identity: Option<&ObjectIdentity>) -> Cell {
    identity.map_or(Cell::Null, identity_cell)
}
pub(crate) fn fields() -> Vec<Field> {
    vec![
        Field::new("table", DataType::Utf8, false),
        Field::new("history", DataType::Utf8, false),
        Field::new("completed_through", gc_work::identity_type(), true),
        Field::new(
            "traversal",
            DataType::Struct(
                vec![
                    Field::new("target_head", gc_work::identity_type(), false),
                    Field::new("current", gc_work::identity_type(), false),
                    Field::new("next_parent", gc_work::identity_type(), true),
                    Field::new("next_candidate", DataType::UInt64, false),
                ]
                .into(),
            ),
            true,
        ),
    ]
}

struct ManifestColumn<'a> {
    validity: &'a StructArray,
    identity: IdentityColumns<'a>,
}
impl<'a> ManifestColumn<'a> {
    fn new(columns: &'a StructArray, index: usize, required: bool) -> Result<Self, FormatError> {
        let validity = values::column(columns, index, required)?;
        Ok(Self {
            validity,
            identity: IdentityColumns::new(validity)?,
        })
    }

    fn get(&self, row: usize) -> Result<ObjectIdentity, FormatError> {
        if self.validity.is_null(row) {
            return Err(FormatError::Corruption("missing GC source manifest"));
        }
        let object = self.identity.object(row)?;
        Ok(ObjectIdentity {
            key: object.key,
            version: object.version,
            length: object.length,
            sha256: self
                .identity
                .digest(row)?
                .ok_or(FormatError::Corruption("GC source manifest digest"))?,
        })
    }

    fn optional(&self, row: usize) -> Result<Option<ObjectIdentity>, FormatError> {
        if self.validity.is_null(row) {
            Ok(None)
        } else {
            self.get(row).map(Some)
        }
    }
}

pub(super) struct Columns<'a> {
    table: &'a StringArray,
    history: &'a StringArray,
    completed: ManifestColumn<'a>,
    active: &'a StructArray,
    target: ManifestColumn<'a>,
    current: ManifestColumn<'a>,
    parent: ManifestColumn<'a>,
    ordinal: &'a UInt64Array,
}
impl<'a> Columns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        let active = values::column(columns, 4, false)?;
        Ok(Self {
            table: values::column(columns, 1, true)?,
            history: values::column(columns, 2, true)?,
            completed: ManifestColumn::new(columns, 3, false)?,
            active,
            target: ManifestColumn::new(active, 0, true)?,
            current: ManifestColumn::new(active, 1, true)?,
            parent: ManifestColumn::new(active, 2, false)?,
            ordinal: values::column(active, 3, true)?,
        })
    }

    pub(super) fn get(&self, row: usize) -> Result<SourceRecord, FormatError> {
        Ok(SourceRecord {
            history: LogIdentity {
                table_id: self.table.value(row).into(),
                history_epoch: self.history.value(row).into(),
            },
            completed_through: self.completed.optional(row)?,
            traversal: if self.active.is_null(row) {
                None
            } else {
                Some(Traversal {
                    target_head: self.target.get(row)?,
                    current: self.current.get(row)?,
                    next_parent: self.parent.optional(row)?,
                    next_candidate: CandidateOrdinal(self.ordinal.value(row)),
                })
            },
        })
    }
}
