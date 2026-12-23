//! Compiled physical ordering. This does not alter logical or WAL key identity.

use super::{FieldPath, KeyId, TableDef};
use crate::common::identity::TableHistory;

/// Immutable layout compiled by Catalog from declared key fields.
///
/// A layout is separate from a TableDef until the analytics format can persist
/// and recover both atomically. Constructing it does not enable a new writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PhysicalLayout {
    pub(crate) identity: TableHistory,
    pub(crate) schema_fingerprint: [u8; 32],
    pub(crate) cluster: Vec<FieldPath>,
    pub(crate) primary: Vec<FieldPath>,
    pub(crate) bloom_keys: Vec<KeyId>,
}

impl PhysicalLayout {
    /// Reject accidental use with another history or schema binding.
    pub fn matches(&self, table: &TableDef) -> bool {
        self.identity == *table.identity() && self.schema_fingerprint == *table.fingerprint()
    }

    /// Complete sort tuple, including any missing primary-key tie breakers.
    pub fn cluster_fields(&self) -> &[FieldPath] {
        &self.cluster
    }

    /// Permutation of the full logical PK: partition, PK sort members, remainder.
    pub fn primary_fields(&self) -> &[FieldPath] {
        &self.primary
    }

    /// Explicit complete named keys selected for file Bloom filters.
    pub fn bloom_keys(&self) -> &[KeyId] {
        &self.bloom_keys
    }

    /// Physical layout version, independent of logical schema version.
    pub fn version(&self) -> u32 {
        1
    }
}

/// Persisted comparator control metadata. Its digest is bound into IPC schemas.
/// The ordered fields include their logical types; names are not field identity.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct Comparator {
    codec_version: String,
    schema_fingerprint: String,
    ordering: &'static str,
    fields: Vec<ComparatorField>,
}
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
struct ComparatorField {
    path: Vec<String>,
    logical_type: &'static str,
    precision: Option<String>,
    scale: Option<String>,
}
impl Comparator {
    /// SHA-256 over canonical struct-field-order JSON control metadata.
    /// This never serializes records or encoded tuple contents as JSON.
    pub fn identity(&self) -> Result<[u8; 32], super::SchemaError> {
        use sha2::{Digest, Sha256};
        let bytes = serde_json::to_vec(self).map_err(|e| super::invalid(e.to_string()))?;
        let mut hash = Sha256::new();
        hash.update(b"kivodb.analytics-comparator/1\0");
        hash.update(bytes);
        Ok(hash.finalize().into())
    }
}
impl PhysicalLayout {
    /// Bind the complete PK permutation to its typed comparator.
    pub fn primary_comparator(&self, table: &TableDef) -> Result<Comparator, super::SchemaError> {
        self.comparator(table, &self.primary)
    }

    /// Bind the full clustering tuple, including primary-key tie breakers.
    pub fn cluster_comparator(&self, table: &TableDef) -> Result<Comparator, super::SchemaError> {
        self.comparator(table, &self.cluster)
    }

    fn comparator(
        &self,
        table: &TableDef,
        paths: &[FieldPath],
    ) -> Result<Comparator, super::SchemaError> {
        if !self.matches(table) {
            return Err(super::invalid("layout schema or history binding"));
        }
        Ok(Comparator {
            codec_version: "1".into(),
            schema_fingerprint: table
                .fingerprint()
                .iter()
                .map(|b| format!("{b:02x}"))
                .collect(),
            ordering: "unsigned-lexicographic-ascending",
            fields: paths
                .iter()
                .map(|path| {
                    let (field, _) = table.resolve(path)?;
                    use super::LogicalType as L;
                    let (logical_type, precision, scale) = match &field.logical_type {
                        L::Bool => ("bool", None, None),
                        L::Int32 => ("int32", None, None),
                        L::Int64 => ("int64", None, None),
                        L::Uint64 => ("uint64", None, None),
                        L::Utf8 => ("utf8", None, None),
                        L::Binary => ("binary", None, None),
                        L::Timestamp => ("timestamp", None, None),
                        L::Decimal { precision, scale } => (
                            "decimal",
                            Some(precision.to_string()),
                            Some(scale.to_string()),
                        ),
                        _ => return Err(super::invalid("unsupported comparator type")),
                    };
                    Ok(ComparatorField {
                        path: path.0.iter().map(ToString::to_string).collect(),
                        logical_type,
                        precision,
                        scale,
                    })
                })
                .collect::<Result<_, super::SchemaError>>()?,
        })
    }
}

impl PhysicalLayout {
    /// Rebind persisted stable paths without resolving display names. The caller
    /// authenticates the containing history metadata before invoking this method.
    pub fn restore(
        table: &TableDef,
        cluster: Vec<FieldPath>,
        primary: Vec<FieldPath>,
        bloom_keys: Vec<KeyId>,
    ) -> Result<Self, super::SchemaError> {
        use std::collections::HashSet;
        let pk = &table
            .key(table.primary_key())
            .ok_or_else(|| super::invalid("missing PK"))?
            .fields;
        let mut expected = Vec::new();
        let mut append = |fields: &[FieldPath]| {
            for path in fields {
                if !expected.contains(path) {
                    expected.push(path.clone());
                }
            }
        };
        if let Some(partition) = table.partition_key() {
            append(
                &table
                    .key(partition)
                    .ok_or_else(|| super::invalid("missing partition"))?
                    .fields,
            );
        }
        let sort = &table
            .key(table.sort_key())
            .ok_or_else(|| super::invalid("missing sort"))?
            .fields;
        append(
            &sort
                .iter()
                .filter(|path| pk.contains(path))
                .cloned()
                .collect::<Vec<_>>(),
        );
        append(pk);
        if primary != expected {
            return Err(super::invalid("persisted PK permutation"));
        }
        let declared: HashSet<_> = table.keys().iter().flat_map(|key| &key.fields).collect();
        let mut seen = HashSet::new();
        for path in &cluster {
            if !declared.contains(path) || !seen.insert(path) {
                return Err(super::invalid("persisted cluster path"));
            }
            let (field, nullable) = table.resolve(path)?;
            if nullable || !field.logical_type.is_key_type() {
                return Err(super::invalid("persisted cluster type"));
            }
        }
        if pk.iter().any(|path| !seen.contains(path)) {
            return Err(super::invalid("missing cluster PK tie breaker"));
        }
        let mut minimum = 1usize;
        for path in &cluster {
            use super::LogicalType as L;
            let (field, _) = table.resolve(path)?;
            let width = match field.logical_type {
                L::Bool => 2,
                L::Int32 => 5,
                L::Int64 | L::Uint64 | L::Timestamp => 9,
                L::Decimal { .. } => 17,
                L::Utf8 | L::Binary => 3,
                _ => return Err(super::invalid("persisted cluster type")),
            };
            minimum = minimum
                .checked_add(width)
                .ok_or_else(|| super::invalid("cluster size overflow"))?;
        }
        if minimum > table.limits().max_key_bytes {
            return Err(super::invalid("minimum cluster tuple exceeds limit"));
        }
        let mut seen = HashSet::new();
        if bloom_keys
            .iter()
            .any(|id| table.key(*id).is_none() || !seen.insert(*id))
        {
            return Err(super::invalid("persisted Bloom key"));
        }
        Ok(Self {
            identity: table.identity().clone(),
            schema_fingerprint: *table.fingerprint(),
            cluster,
            primary,
            bloom_keys,
        })
    }
}
