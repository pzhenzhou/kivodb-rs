//! Persisted graph nodes and individually addressable authenticated child edges.
//! These records do not prove reachability. The graph owner validates coverage,
//! cycles, immutable identities, and count transitions across records.
use arrow_array::{Array, StructArray, UInt8Array, UInt64Array};
use arrow_schema::{DataType, Field};

use super::arrays::Cell;
use super::gc_work::{self, IdentityColumns};
use super::values;
use crate::object_store::{ListedObject, ObjectIdentity};
use crate::storage::analytics::{FormatError, OBJECT_STRING_CAP};

/// Zero-based position in one exact object's authenticated child sequence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EdgeOrdinal(pub u64);

/// A stored prefix is not a complete child set, including an empty prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Coverage {
    /// Edges before `next` are stored; end-of-stream is not yet proved.
    Prefix { next: EdgeOrdinal },
    /// The graph owner proved end-of-stream after this many edges.
    Complete { edges: u64 },
}

/// Persisted reference counts and child coverage for one exact object.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    /// Number of live parent objects, not number of root handles.
    pub incoming: u64,
    /// Direct root references, separate from incoming parent objects.
    pub roots: u64,
    /// Coverage alone does not prove that the current root capture is complete.
    pub coverage: Coverage,
}

/// Node metadata or one owning child edge in the same graph tree.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GraphValue {
    Node(Node),
    Edge {
        ordinal: EdgeOrdinal,
        child: ObjectIdentity,
    },
}

/// One node or one edge. Edges occupy separate tree rows so a large child set
/// can span bounded pages without an unbounded list in one record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphRecord {
    /// Node identity, or parent identity for an edge row.
    pub object: ObjectIdentity,
    pub value: GraphValue,
}

impl GraphRecord {
    /// Length-delimited key and version, then a node/edge tag and edge ordinal.
    /// Unsigned lexical order puts the node before its edges in ordinal order.
    /// Length and digest remain in the value; the owner must reject conflicting
    /// identities for the same immutable key before applying an update.
    pub fn key(&self) -> Result<Vec<u8>, FormatError> {
        validate_identity(&self.object)?;
        let object = self.object.key.as_str().as_bytes();
        let version = self.object.version.0.as_bytes();
        let mut key = Vec::with_capacity(4 + object.len() + version.len() + 9);
        key.extend_from_slice(&(object.len() as u16).to_be_bytes());
        key.extend_from_slice(object);
        key.extend_from_slice(&(version.len() as u16).to_be_bytes());
        key.extend_from_slice(version);
        match &self.value {
            GraphValue::Node(_) => key.push(0),
            GraphValue::Edge { ordinal, .. } => {
                key.push(1);
                key.extend_from_slice(&ordinal.0.to_be_bytes());
            }
        }
        Ok(key)
    }

    pub(super) fn validate(&self, key: &[u8]) -> Result<(), FormatError> {
        if key != self.key()? {
            return Err(FormatError::Corruption("GC graph key binding"));
        }
        match &self.value {
            GraphValue::Node(node) => {
                node.incoming
                    .checked_add(node.roots)
                    .ok_or(FormatError::Corruption("GC graph reference count overflow"))?;
            }
            GraphValue::Edge { ordinal, child } => {
                validate_identity(child)?;
                if child.key == self.object.key || ordinal.0 == u64::MAX {
                    return Err(FormatError::Corruption("GC graph self edge or ordinal"));
                }
            }
        }
        Ok(())
    }

    pub(super) fn object_bytes(&self) -> usize {
        let own = identity_bytes(&self.object);
        match &self.value {
            GraphValue::Node(_) => own,
            GraphValue::Edge { child, .. } => own.max(identity_bytes(child)),
        }
    }

    pub(super) fn cells(&self) -> Vec<Cell> {
        let mut cells = vec![identity_cell(&self.object)];
        match &self.value {
            GraphValue::Node(node) => {
                let (kind, count) = match node.coverage {
                    Coverage::Prefix { next } => (1, next.0),
                    Coverage::Complete { edges } => (2, edges),
                };
                cells.push(Cell::Fields(vec![
                    Cell::U(node.incoming),
                    Cell::U(node.roots),
                    Cell::U(kind),
                    Cell::U(count),
                ]));
                cells.push(Cell::Null);
            }
            GraphValue::Edge { ordinal, child } => {
                cells.push(Cell::Null);
                cells.push(Cell::Fields(vec![Cell::U(ordinal.0), identity_cell(child)]));
            }
        }
        cells
    }
}

pub(super) fn validate_identity(identity: &ObjectIdentity) -> Result<(), FormatError> {
    let key = identity.key.as_str();
    if !(key.starts_with("rust-analytics-1/checkpoint/")
        || key.starts_with("rust-analytics-1/pack/"))
        || key.len() > OBJECT_STRING_CAP
        || identity.version.0.is_empty()
        || identity.version.0.len() > OBJECT_STRING_CAP
        || identity.length == 0
    {
        return Err(FormatError::Corruption("GC graph object identity"));
    }
    Ok(())
}

pub(super) fn identity_bytes(identity: &ObjectIdentity) -> usize {
    identity.key.as_str().len().max(identity.version.0.len())
}

pub(super) fn identity_cell(identity: &ObjectIdentity) -> Cell {
    gc_work::identity_cells(
        &ListedObject {
            key: identity.key.clone(),
            version: identity.version.clone(),
            length: identity.length,
        },
        Some(identity.sha256),
    )
}

pub(crate) fn fields() -> Vec<Field> {
    vec![
        Field::new("object", gc_work::identity_type(), false),
        Field::new(
            "node",
            DataType::Struct(
                vec![
                    Field::new("incoming", DataType::UInt64, false),
                    Field::new("roots", DataType::UInt64, false),
                    Field::new("coverage", DataType::UInt8, false),
                    Field::new("edges", DataType::UInt64, false),
                ]
                .into(),
            ),
            true,
        ),
        Field::new(
            "edge",
            DataType::Struct(
                vec![
                    Field::new("ordinal", DataType::UInt64, false),
                    Field::new("child", gc_work::identity_type(), false),
                ]
                .into(),
            ),
            true,
        ),
    ]
}

pub(super) struct Columns<'a> {
    object: IdentityColumns<'a>,
    node: &'a StructArray,
    incoming: &'a UInt64Array,
    roots: &'a UInt64Array,
    coverage: &'a UInt8Array,
    edges: &'a UInt64Array,
    edge: &'a StructArray,
    ordinal: &'a UInt64Array,
    child: IdentityColumns<'a>,
}
impl<'a> Columns<'a> {
    pub(super) fn new(columns: &'a StructArray) -> Result<Self, FormatError> {
        let node = values::column(columns, 2, false)?;
        let edge = values::column(columns, 3, false)?;
        Ok(Self {
            object: IdentityColumns::new(values::column(columns, 1, true)?)?,
            node,
            incoming: values::column(node, 0, true)?,
            roots: values::column(node, 1, true)?,
            coverage: values::column(node, 2, true)?,
            edges: values::column(node, 3, true)?,
            edge,
            ordinal: values::column(edge, 0, true)?,
            child: IdentityColumns::new(values::column(edge, 1, true)?)?,
        })
    }

    pub(super) fn get(&self, row: usize) -> Result<GraphRecord, FormatError> {
        let value = match (self.node.is_null(row), self.edge.is_null(row)) {
            (false, true) => GraphValue::Node(Node {
                incoming: self.incoming.value(row),
                roots: self.roots.value(row),
                coverage: match self.coverage.value(row) {
                    1 => Coverage::Prefix {
                        next: EdgeOrdinal(self.edges.value(row)),
                    },
                    2 => Coverage::Complete {
                        edges: self.edges.value(row),
                    },
                    _ => return Err(FormatError::Unsupported("GC graph coverage")),
                },
            }),
            (true, false) => GraphValue::Edge {
                ordinal: EdgeOrdinal(self.ordinal.value(row)),
                child: identity(&self.child, row)?,
            },
            _ => return Err(FormatError::Corruption("GC graph node/edge nullability")),
        };
        Ok(GraphRecord {
            object: identity(&self.object, row)?,
            value,
        })
    }
}

pub(super) fn identity(
    columns: &IdentityColumns<'_>,
    row: usize,
) -> Result<ObjectIdentity, FormatError> {
    let object = columns.object(row)?;
    Ok(ObjectIdentity {
        key: object.key,
        version: object.version,
        length: object.length,
        sha256: columns
            .digest(row)?
            .ok_or(FormatError::Corruption("GC graph digest"))?,
    })
}
