//! Immutable business schema values. This module owns no catalog or runtime state.

mod layout;
use std::collections::HashSet;
use std::ops::RangeInclusive;

pub use layout::{Comparator, PhysicalLayout};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::common::config::SchemaLimits;
use crate::common::identity::LogIdentity;

/// A stable, nonzero field identity within one table.
pub type FieldId = u64;
/// A stable named-key identity. Zero is reserved for the implicit timeline.
pub type KeyId = u64;

/// Stable field identities traversed through Struct parents.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct FieldPath(pub Vec<FieldId>);

/// Logical types are independent of Arrow and file encoding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum LogicalType {
    Bool,
    Int32,
    Int64,
    Uint64,
    Float64,
    Utf8,
    Binary,
    /// Signed microseconds since the Unix epoch in UTC, within
    /// [`LogicalType::TIMESTAMP_MICROS`].
    Timestamp,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Struct {
        fields: Vec<Field>,
    },
    List {
        element: Box<LogicalType>,
        element_nullable: bool,
    },
    Json,
    /// Observed value fields are not catalog field identities.
    Dynamic,
}

impl LogicalType {
    /// The domain of a `Timestamp` value in microseconds:
    /// -9999-01-02T01:59:59Z through 9999-12-30T22:00:00.999999Z. Put rejects
    /// values outside it. The bounds are the jiff `Timestamp` range, which the
    /// Vortex timestamp extension enforces when it writes file statistics; a
    /// wider domain would accept values that no checkpoint can store.
    pub const TIMESTAMP_MICROS: RangeInclusive<i64> =
        -377_705_023_201_000_000..=253_402_207_200_999_999;

    /// Whether the type has the project's ordered scalar key semantics.
    pub fn is_key_type(&self) -> bool {
        matches!(
            self,
            Self::Bool
                | Self::Int32
                | Self::Int64
                | Self::Uint64
                | Self::Utf8
                | Self::Binary
                | Self::Timestamp
                | Self::Decimal { .. }
        )
    }
}

/// An immutable field when borrowed from a compiled definition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    pub id: FieldId,
    pub name: String,
    pub logical_type: LogicalType,
    pub nullable: bool,
}

/// A named access path. Field order is significant; repeated paths are invalid.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyDef {
    pub id: KeyId,
    pub name: String,
    pub fields: Vec<FieldPath>,
}

/// The catalog declaration for the reserved value column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ValueMode {
    #[default]
    Dynamic,
    Nested,
}

/// Matchable schema and declaration failures. Storage callers classify bad
/// persisted definitions as corruption instead of treating them as absence.
#[derive(Debug, Error)]
pub enum SchemaError {
    #[error("invalid schema: {0}")]
    InvalidInput(String),
    #[error("unsupported schema type: {0}")]
    Unsupported(String),
    #[error("unsupported schema definition format: {0}")]
    UnsupportedVersion(u32),
    #[error("schema {resource} limit exceeded ({limit})")]
    ResourceExhausted {
        resource: &'static str,
        limit: usize,
    },
    #[error("invalid schema encoding: {0}")]
    Encoding(#[from] serde_json::Error),
}

pub(crate) fn invalid(reason: impl Into<String>) -> SchemaError {
    SchemaError::InvalidInput(reason.into())
}

pub(crate) fn limit(resource: &'static str, size: usize, max: usize) -> Result<(), SchemaError> {
    if size > max {
        return Err(SchemaError::ResourceExhausted {
            resource,
            limit: max,
        });
    }
    Ok(())
}

/// Persisted input to a definition. Only validation can publish a TableDef.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Definition {
    pub format_version: u32,
    pub identity: LogIdentity,
    pub name: String,
    pub definition_version: u64,
    pub schema_version: u64,
    pub fields: Vec<Field>,
    pub keys: Vec<KeyDef>,
    pub primary_key: KeyId,
    pub partition_key: Option<KeyId>,
    pub sort_key: KeyId,
    pub value_mode: ValueMode,
    pub fingerprint: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history_format: Option<serde_json::Value>,
}

/// A validated immutable table definition. Clones own their field trees.
/// Share it through Arc in runtime state; no method mutates a published definition.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct TableDef(Definition, #[serde(skip)] SchemaLimits);

impl TableDef {
    pub(crate) fn definition(&self) -> Definition {
        self.0.clone()
    }

    pub(crate) fn new(definition: Definition, limits: &SchemaLimits) -> Result<Self, SchemaError> {
        limits.json_depth().map_err(|e| invalid(e.to_string()))?;
        let mut effective = limits.clone();
        if let Some(control) = &definition.history_format {
            let format_limits: crate::common::config::AnalyticsFormatLimits =
                serde_json::from_value(
                    control
                        .get("payload")
                        .and_then(|p| p.get("limits"))
                        .cloned()
                        .ok_or_else(|| invalid("missing history limits"))?,
                )?;
            let derived = Self::analytics_schema_limits(&format_limits)?;
            effective.max_key_bytes = effective.max_key_bytes.min(derived.max_key_bytes);
        }
        let table = Self(definition, effective);
        table.validate(limits)?;
        table.validate_analytics_format()?;
        table.encode(limits)?;
        Ok(table)
    }

    /// Encode the independent Rust definition format under its byte limit.
    pub fn encode(&self, limits: &SchemaLimits) -> Result<Vec<u8>, SchemaError> {
        let bytes = serde_json::to_vec(self)?;
        limit("definition bytes", bytes.len(), limits.max_definition_bytes)?;
        Ok(bytes)
    }

    /// Decode a bounded definition and validate all identities and key paths.
    pub fn decode(bytes: &[u8], limits: &SchemaLimits) -> Result<Self, SchemaError> {
        limit("definition bytes", bytes.len(), limits.max_definition_bytes)?;
        Self::new(decode_json(bytes, limits)?, limits)
    }

    /// Validated compilation limits shared by preparation, indexes and storage.
    /// Immutable control metadata published with this definition by Catalog.
    pub fn history_format_control(&self) -> Option<&serde_json::Value> {
        self.0.history_format.as_ref()
    }

    pub(crate) fn with_history_control(
        mut self,
        control: serde_json::Value,
    ) -> Result<Self, SchemaError> {
        self.0.history_format = Some(control);
        self.encode(&self.1)?;
        Ok(self)
    }

    pub fn limits(&self) -> &SchemaLimits {
        &self.1
    }

    pub fn identity(&self) -> &LogIdentity {
        &self.0.identity
    }

    pub fn name(&self) -> &str {
        &self.0.name
    }

    pub fn schema_version(&self) -> u64 {
        self.0.schema_version
    }

    pub fn fields(&self) -> &[Field] {
        &self.0.fields
    }

    pub fn keys(&self) -> &[KeyDef] {
        &self.0.keys
    }

    pub fn value_mode(&self) -> ValueMode {
        self.0.value_mode
    }

    pub fn fingerprint(&self) -> &[u8; 32] {
        &self.0.fingerprint
    }

    pub fn primary_key(&self) -> KeyId {
        self.0.primary_key
    }

    pub fn partition_key(&self) -> Option<KeyId> {
        self.0.partition_key
    }

    pub fn sort_key(&self) -> KeyId {
        self.0.sort_key
    }

    pub fn key(&self, id: KeyId) -> Option<&KeyDef> {
        self.0.keys.iter().find(|key| key.id == id)
    }

    /// Resolve stable identities, including nullability of every parent.
    pub fn resolve(&self, path: &FieldPath) -> Result<(&Field, bool), SchemaError> {
        let mut fields = self.fields();
        let mut nullable = false;
        for (index, id) in path.0.iter().enumerate() {
            let field = fields
                .iter()
                .find(|field| field.id == *id)
                .ok_or_else(|| invalid("field path is absent"))?;
            nullable |= field.nullable;
            if index + 1 == path.0.len() {
                return Ok((field, nullable));
            }
            let LogicalType::Struct { fields: children } = &field.logical_type else {
                return Err(invalid("field path parent is not a struct"));
            };
            fields = children;
        }
        Err(invalid("empty field path"))
    }

    fn validate(&self, limits: &SchemaLimits) -> Result<(), SchemaError> {
        let def = &self.0;
        if def.format_version != 1 {
            return Err(SchemaError::UnsupportedVersion(def.format_version));
        }
        limit(
            "identity bytes",
            def.identity.table_id.len(),
            limits.max_definition_bytes,
        )?;
        limit(
            "identity bytes",
            def.identity.history_epoch.len(),
            limits.max_definition_bytes,
        )?;
        limit("name bytes", def.name.len(), 63)?;
        if def.identity.table_id.is_empty()
            || def.identity.history_epoch.is_empty()
            || def.name.is_empty()
            || def.definition_version == 0
            || def.schema_version == 0
        {
            return Err(invalid("empty identity or zero version"));
        }
        let mut ids = HashSet::new();
        validate_fields(&def.fields, &mut ids, 0, limits)?;
        let value = def
            .fields
            .last()
            .ok_or_else(|| invalid("missing value field"))?;
        if value.name != "value"
            || !matches!(
                (def.value_mode, &value.logical_type),
                (ValueMode::Dynamic, LogicalType::Dynamic)
                    | (ValueMode::Nested, LogicalType::Struct { .. })
            )
        {
            return Err(invalid("value mode and field disagree"));
        }
        limit("keys", def.keys.len(), limits.max_keys)?;
        let mut key_ids = HashSet::new();
        let mut names = HashSet::new();
        for key in &def.keys {
            limit("name bytes", key.name.len(), 63)?;
            if key.id == 0
                || !key_ids.insert(key.id)
                || key.name.is_empty()
                || !names.insert(&key.name)
                || key.fields.is_empty()
            {
                return Err(invalid("empty or duplicate key identity"));
            }
            limit("key fields", key.fields.len(), limits.max_key_fields)?;
            let mut seen = HashSet::new();
            for path in &key.fields {
                let (field, nullable) = self.resolve(path)?;
                if nullable || !field.logical_type.is_key_type() || !seen.insert(field.id) {
                    return Err(invalid(
                        "keys require distinct nonnullable ordered scalar fields",
                    ));
                }
            }
        }
        // Even an empty variable-width key has framing and type tags. Reject
        // schemas whose smallest legal complete key can never fit the codec.
        for key in &def.keys {
            let mut minimum = 1usize;
            for path in &key.fields {
                let (field, _) = self.resolve(path)?;
                let width = match field.logical_type {
                    LogicalType::Bool => 2,
                    LogicalType::Int32 => 5,
                    LogicalType::Int64 | LogicalType::Uint64 | LogicalType::Timestamp => 9,
                    LogicalType::Decimal { .. } => 17,
                    LogicalType::Utf8 | LogicalType::Binary => 3,
                    _ => return Err(invalid("unsupported key type")),
                };
                minimum = minimum
                    .checked_add(width)
                    .ok_or_else(|| invalid("key size overflow"))?;
            }
            limit("minimum key bytes", minimum, limits.max_key_bytes)?;
        }
        let primary = self
            .key(def.primary_key)
            .ok_or_else(|| invalid("unknown primary key"))?;
        self.key(def.sort_key)
            .ok_or_else(|| invalid("unknown sort key"))?;
        if let Some(partition) = def.partition_key {
            let partition = self
                .key(partition)
                .ok_or_else(|| invalid("unknown partition key"))?;
            if partition
                .fields
                .iter()
                .any(|path| !primary.fields.contains(path))
            {
                return Err(invalid("partition key must be a primary-key subset"));
            }
        }
        Ok(())
    }
}

fn validate_fields(
    fields: &[Field],
    ids: &mut HashSet<FieldId>,
    depth: usize,
    limits: &SchemaLimits,
) -> Result<(), SchemaError> {
    if fields.is_empty() {
        return Err(invalid("struct requires fields"));
    }
    let mut names = HashSet::new();
    for field in fields {
        limit("name bytes", field.name.len(), 63)?;
        if matches!(field.logical_type, LogicalType::Dynamic)
            && (depth != 0 || field.name != "value")
        {
            return Err(invalid("Dynamic is reserved for the table value root"));
        }
        if field.id == 0
            || !ids.insert(field.id)
            || field.name.trim().is_empty()
            || !names.insert(&field.name)
        {
            return Err(invalid("duplicate or empty field identity"));
        }
        limit("fields", ids.len(), limits.max_fields)?;
        validate_type(&field.logical_type, ids, depth, limits)?;
    }
    Ok(())
}

/// Check the schema wire-depth budget before recursive Serde decoding. This
/// scan only bounds nesting; Serde remains responsible for the JSON grammar.
pub(crate) fn decode_json<T: serde::de::DeserializeOwned>(
    bytes: &[u8],
    limits: &SchemaLimits,
) -> Result<T, SchemaError> {
    limit("definition bytes", bytes.len(), limits.max_definition_bytes)?;
    let max = limits.json_depth().map_err(|e| invalid(e.to_string()))?;
    let (mut depth, mut quoted, mut escaped) = (0usize, false, false);
    for byte in bytes {
        if quoted {
            if escaped {
                escaped = false;
            } else if *byte == b'\\' {
                escaped = true;
            } else if *byte == b'"' {
                quoted = false;
            }
        } else {
            match byte {
                b'"' => quoted = true,
                b'{' | b'[' => {
                    depth += 1;
                    limit("JSON depth", depth, max)?;
                }
                b'}' | b']' => depth = depth.saturating_sub(1),
                _ => {}
            }
        }
    }
    let mut decoder = serde_json::Deserializer::from_slice(bytes);
    decoder.disable_recursion_limit();
    let value = T::deserialize(&mut decoder)?;
    decoder.end()?;
    Ok(value)
}

fn validate_type(
    ty: &LogicalType,
    ids: &mut HashSet<FieldId>,
    depth: usize,
    limits: &SchemaLimits,
) -> Result<(), SchemaError> {
    limit("depth", depth + 1, limits.max_depth)?;
    match ty {
        LogicalType::Dynamic if depth != 0 => {
            Err(invalid("Dynamic is reserved for the table value root"))
        }
        LogicalType::Decimal { precision, scale }
            if *precision == 0 || *precision > 38 || scale > precision =>
        {
            Err(invalid(
                "decimal requires precision 1..38 and scale 0..precision",
            ))
        }
        LogicalType::Struct { fields } => validate_fields(fields, ids, depth + 1, limits),
        LogicalType::List { element, .. } => validate_type(element, ids, depth + 1, limits),
        _ => Ok(()),
    }
}
