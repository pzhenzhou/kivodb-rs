//! Compile user declarations into stable, immutable business definitions.

use std::collections::{BTreeMap, HashSet};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::common::config::SchemaLimits;
use crate::common::identity::TableHistory;
use crate::common::schema::{
    Definition, Field, FieldPath, KeyDef, KeyId, LogicalType, SchemaError, TableDef, ValueMode,
    invalid, limit,
};

/// A declared column type. Lists use `element`; structs use named `fields`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ColumnSpec {
    #[serde(rename = "type")]
    pub type_name: String,
    pub nullable: bool,
    pub precision: u8,
    pub scale: u8,
    #[serde(deserialize_with = "unique_map")]
    pub fields: BTreeMap<String, ColumnSpec>,
    pub element: Option<Box<ColumnSpec>>,
}

/// The reserved value column can be Dynamic or a declared nested tree.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct ValueSpec {
    pub mode: ValueMode,
    pub nullable: bool,
    #[serde(deserialize_with = "unique_map")]
    pub fields: BTreeMap<String, ColumnSpec>,
}

/// User-facing table declaration. Compilation has no storage or DDL side effects.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct TableSpec {
    /// Optional physical settings. Omission selects the default analytics format.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub analytics: Option<AnalyticsSpec>,
    pub name: String,
    #[serde(deserialize_with = "unique_map")]
    pub columns: BTreeMap<String, ColumnSpec>,
    #[serde(deserialize_with = "unique_map")]
    pub keys: BTreeMap<String, Vec<String>>,
    pub primary_key: String,
    pub partition_key: Option<String>,
    pub sort_key: Option<String>,
    pub value: ValueSpec,
}

/// Physical choices are immutable for the lifetime of a history.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AnalyticsSpec {
    pub layout: super::PhysicalLayoutSpec,
    pub limits: crate::common::config::AnalyticsFormatLimits,
}

fn unique_map<'de, D, V>(deserializer: D) -> Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct Visitor<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Visitor<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a map without duplicate names")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> Result<Self::Value, A::Error> {
            let mut out = BTreeMap::new();
            while let Some((name, value)) = map.next_entry()? {
                if out.insert(name, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate declaration name"));
                }
            }
            Ok(out)
        }
    }
    deserializer.deserialize_map(Visitor(std::marker::PhantomData))
}

fn name(input: &str) -> Result<String, SchemaError> {
    let name = input.to_ascii_lowercase();
    if name.is_empty()
        || name.len() > 63
        || name.starts_with("__")
        || name.starts_with("_vkv_")
        || !name
            .bytes()
            .enumerate()
            .all(|(i, c)| c == b'_' || c.is_ascii_lowercase() || (i > 0 && c.is_ascii_digit()))
    {
        return Err(invalid("invalid or reserved declaration name"));
    }
    Ok(name)
}

impl TableSpec {
    /// Read one bounded JSON declaration. Duplicate and unknown fields are errors.
    /// CLI-specific formats belong to the command layer.
    pub fn decode_json(bytes: &[u8], limits: &SchemaLimits) -> Result<Self, SchemaError> {
        limit("definition bytes", bytes.len(), limits.max_definition_bytes)?;
        crate::common::schema::decode_json(bytes, limits)
    }

    /// Resolve declared key names to their deterministic compiled KeyIDs.
    /// Rejects unknown, invalid, or duplicate normalized key names.
    pub fn resolve_key_ids(
        &self,
        names: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Vec<KeyId>, SchemaError> {
        let mut normalized = BTreeMap::new();
        for key_name in self.keys.keys() {
            let key = name(key_name)?;
            if normalized.insert(key, ()).is_some() {
                return Err(invalid("duplicate normalized key name"));
            }
        }
        let ids: BTreeMap<String, KeyId> = normalized
            .into_keys()
            .enumerate()
            .map(|(index, key_name)| (key_name, index as KeyId + 1))
            .collect();
        let mut resolved = Vec::new();
        let mut seen = HashSet::new();
        for raw in names {
            let raw = raw.as_ref();
            let normalized_name = name(raw)?;
            let id = *ids
                .get(&normalized_name)
                .ok_or_else(|| invalid(format!("unknown key name `{raw}`")))?;
            if !seen.insert(id) {
                return Err(invalid(format!("duplicate key name `{raw}`")));
            }
            resolved.push(id);
        }
        Ok(resolved)
    }

    /// Assign deterministic field/key IDs under the supplied fresh history.
    /// Catalog owns identity allocation and publication; this only compiles input.
    pub fn compile(
        mut self,
        identity: TableHistory,
        limits: &SchemaLimits,
    ) -> Result<TableDef, SchemaError> {
        let analytics = self.analytics.get_or_insert_with(|| AnalyticsSpec {
            layout: super::PhysicalLayoutSpec::default(),
            limits: crate::common::config::AnalyticsFormatLimits::correctness_profile(),
        });
        if let Some(paths) = &mut analytics.layout.cluster_by {
            for path in paths {
                path.make_ascii_lowercase();
            }
        }
        let mut effective = limits.clone();
        {
            effective.max_key_bytes = effective
                .max_key_bytes
                .min(crate::format::HistoryFormat::schema_limits(&analytics.limits)?.max_key_bytes);
        }
        let limits = &effective;
        limits.json_depth().map_err(|e| invalid(e.to_string()))?;
        self.name = name(&self.name)?;
        self.primary_key = name(&self.primary_key)?;
        self.partition_key = self
            .partition_key
            .filter(|v| !v.is_empty())
            .map(|v| name(&v))
            .transpose()?;
        self.sort_key = Some(name(
            self.sort_key
                .as_deref()
                .filter(|v| !v.is_empty())
                .unwrap_or(&self.primary_key),
        )?);
        let mut count = 0;
        self.columns = normalize_fields(self.columns, 0, &mut count, limits)?;
        if self.columns.contains_key("value") {
            return Err(invalid("column value is reserved"));
        }
        match self.value.mode {
            ValueMode::Dynamic if !self.value.fields.is_empty() => {
                return Err(invalid("dynamic value cannot declare fields"));
            }
            ValueMode::Nested => {
                self.value.fields = normalize_fields(self.value.fields, 1, &mut count, limits)?
            }
            _ => {}
        }
        // The implicit value root is a real stable field.
        limit("fields", count + 1, limits.max_fields)?;
        limit("keys", self.keys.len(), limits.max_keys)?;
        let mut normalized_keys = BTreeMap::new();
        for (key, columns) in self.keys {
            limit("key fields", columns.len(), limits.max_key_fields)?;
            let columns = columns
                .iter()
                .map(|column| name(column))
                .collect::<Result<Vec<_>, _>>()?;
            if normalized_keys.insert(name(&key)?, columns).is_some() {
                return Err(invalid("duplicate normalized key name"));
            }
        }
        self.keys = normalized_keys;
        let canonical = serde_json::to_vec(&self)?;
        limit(
            "definition bytes",
            canonical.len(),
            limits.max_definition_bytes,
        )?;
        let fingerprint = Sha256::digest(&canonical).into();

        let mut next_id = 0;
        let mut fields = self
            .columns
            .iter()
            .map(|(name, column)| compile_field(name, column, &mut next_id))
            .collect::<Result<Vec<_>, _>>()?;
        let value_id = allocate(&mut next_id)?;
        let value_type = match self.value.mode {
            ValueMode::Dynamic => LogicalType::Dynamic,
            ValueMode::Nested => LogicalType::Struct {
                fields: self
                    .value
                    .fields
                    .iter()
                    .map(|(name, column)| compile_field(name, column, &mut next_id))
                    .collect::<Result<_, _>>()?,
            },
        };
        fields.push(Field {
            id: value_id,
            name: "value".into(),
            logical_type: value_type,
            nullable: self.value.nullable,
        });

        let lookup: BTreeMap<_, _> = fields
            .iter()
            .map(|field| (field.name.as_str(), field.id))
            .collect();
        let mut keys = Vec::with_capacity(self.keys.len());
        for (index, (key_name, columns)) in self.keys.iter().enumerate() {
            let mut paths = Vec::with_capacity(columns.len());
            for column in columns {
                if column == "value" {
                    return Err(invalid("value cannot be a key column"));
                }
                let id = *lookup
                    .get(column.as_str())
                    .ok_or_else(|| invalid("unknown key column"))?;
                paths.push(FieldPath(vec![id]));
            }
            keys.push(KeyDef {
                id: index as u64 + 1,
                name: key_name.clone(),
                fields: paths,
            });
        }
        let key_id = |name: &str| {
            keys.iter()
                .find(|key| key.name == name)
                .map(|key| key.id)
                .ok_or_else(|| invalid("unknown key role"))
        };
        let primary_key = key_id(&self.primary_key)?;
        let partition_key = self.partition_key.as_deref().map(key_id).transpose()?;
        let sort_key = key_id(self.sort_key.as_deref().unwrap_or(&self.primary_key))?;
        let table = TableDef::new(
            Definition {
                format_version: 1,
                identity,
                name: self.name,
                definition_version: 1,
                schema_version: 1,
                fields,
                keys,
                primary_key,
                partition_key,
                sort_key,
                value_mode: self.value.mode,
                fingerprint,
                history_format: None,
            },
            limits,
        )?;
        let analytics = self
            .analytics
            .expect("effective analytics set before fingerprint");
        let layout = analytics.layout.compile(&table)?;
        crate::format::HistoryFormat::bind_table(table, layout, analytics.limits)
    }
}

fn normalize_fields(
    fields: BTreeMap<String, ColumnSpec>,
    depth: usize,
    count: &mut usize,
    limits: &SchemaLimits,
) -> Result<BTreeMap<String, ColumnSpec>, SchemaError> {
    let mut normalized = BTreeMap::new();
    for (field, mut column) in fields {
        *count = count
            .checked_add(1)
            .ok_or_else(|| invalid("field count overflow"))?;
        limit("fields", *count, limits.max_fields)?;
        normalize_column(&mut column, depth, count, limits)?;
        if normalized.insert(name(&field)?, column).is_some() {
            return Err(invalid("duplicate normalized field name"));
        }
    }
    Ok(normalized)
}

fn normalize_column(
    column: &mut ColumnSpec,
    depth: usize,
    count: &mut usize,
    limits: &SchemaLimits,
) -> Result<(), SchemaError> {
    limit("depth", depth + 1, limits.max_depth)?;
    column.type_name.make_ascii_lowercase();
    if column.type_name == "dynamic" {
        return Err(invalid("use value.mode to declare dynamic values"));
    }
    if column.type_name != "decimal" && (column.precision != 0 || column.scale != 0) {
        return Err(invalid("decimal parameters require decimal type"));
    }
    if column.type_name != "struct" && !column.fields.is_empty() {
        return Err(invalid("fields require struct type"));
    }
    if column.type_name != "list" && column.element.is_some() {
        return Err(invalid("element requires list type"));
    }
    column.fields = normalize_fields(std::mem::take(&mut column.fields), depth + 1, count, limits)?;
    if let Some(element) = &mut column.element {
        normalize_column(element, depth + 1, count, limits)?;
    }
    Ok(())
}

fn allocate(next: &mut u64) -> Result<u64, SchemaError> {
    *next = next
        .checked_add(1)
        .ok_or_else(|| invalid("field identity overflow"))?;
    Ok(*next)
}

fn compile_field(name: &str, column: &ColumnSpec, next: &mut u64) -> Result<Field, SchemaError> {
    Ok(Field {
        id: allocate(next)?,
        name: name.into(),
        logical_type: compile_type(column, next)?,
        nullable: column.nullable,
    })
}

fn compile_type(column: &ColumnSpec, next: &mut u64) -> Result<LogicalType, SchemaError> {
    Ok(match column.type_name.as_str() {
        "bool" => LogicalType::Bool,
        "int32" => LogicalType::Int32,
        "int64" => LogicalType::Int64,
        "uint64" => LogicalType::Uint64,
        "float64" => LogicalType::Float64,
        "utf8" => LogicalType::Utf8,
        "binary" => LogicalType::Binary,
        "timestamp_us_utc" => LogicalType::Timestamp,
        "decimal" => LogicalType::Decimal {
            precision: column.precision,
            scale: column.scale,
        },
        "json" => LogicalType::Json,
        "struct" => LogicalType::Struct {
            fields: column
                .fields
                .iter()
                .map(|(name, child)| compile_field(name, child, next))
                .collect::<Result<_, _>>()?,
        },
        "list" => {
            let element = column
                .element
                .as_deref()
                .ok_or_else(|| invalid("list requires element type"))?;
            LogicalType::List {
                element: Box::new(compile_type(element, next)?),
                element_nullable: element.nullable,
            }
        }
        other => return Err(SchemaError::Unsupported(other.into())),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> TableSpec {
        TableSpec::decode_json(
            br#"{
            "name":"EVENTS", "columns":{"id":{"type":"uint64"},"time":{"type":"timestamp_us_utc"}},
            "keys":{"identity":["id"],"timeline":["time","id"]},
            "primary_key":"identity", "sort_key":"timeline",
            "value":{"mode":"nested","fields":{"message":{"type":"utf8","nullable":true}}}
        }"#,
            &SchemaLimits::default(),
        )
        .unwrap()
    }

    fn identity() -> TableHistory {
        TableHistory {
            table_id: "table".into(),
            history_id: "history".into(),
        }
    }

    #[test]
    fn compilation_normalizes_and_preserves_stable_paths() {
        let limits = SchemaLimits::default();
        let mut input = spec();
        // Separate catalog names can share the same physical ordered path.
        input.keys.insert("same_identity".into(), vec!["id".into()]);
        let definition = input.clone().compile(identity(), &limits).unwrap();
        assert_eq!(definition.name(), "events");
        assert_eq!(definition.fields()[0].id, 1);
        assert_eq!(definition.fields()[1].id, 2);
        let timeline = definition.key(definition.sort_key()).unwrap();
        assert_eq!(
            timeline.fields,
            vec![FieldPath(vec![2]), FieldPath(vec![1])]
        );
        assert_eq!(definition.keys()[0].fields, definition.keys()[1].fields);
        assert_ne!(definition.keys()[0].id, definition.keys()[1].id);
        input.name = "events".into();
        assert_eq!(
            definition.fingerprint(),
            input.compile(identity(), &limits).unwrap().fingerprint()
        );
        let bytes = serde_json::to_vec(&definition).unwrap();
        assert_eq!(
            crate::format::HistoryFormat::decode_table(&bytes, &limits).unwrap(),
            definition
        );

        // A declared type level occupies several JSON levels. Every accepted
        // definition must decode again under the same limits.
        let mut nested = ColumnSpec {
            type_name: "utf8".into(),
            ..ColumnSpec::default()
        };
        for _ in 0..usize::from(crate::common::config::MAX_ANALYTICS_DATA_DEPTH - 2) {
            nested = ColumnSpec {
                type_name: "struct".into(),
                fields: BTreeMap::from([("child".into(), nested)]),
                ..ColumnSpec::default()
            };
        }
        let mut input = spec();
        input.value.fields = BTreeMap::from([("root".into(), nested)]);
        let definition = input.clone().compile(identity(), &limits).unwrap();
        let bytes = definition.encode(&limits).unwrap();
        assert_eq!(
            crate::format::HistoryFormat::decode_table(&bytes, &limits).unwrap(),
            definition
        );
        let mut too_deep = input;
        let child = too_deep.value.fields.remove("root").unwrap();
        too_deep.value.fields.insert(
            "root".into(),
            ColumnSpec {
                type_name: "struct".into(),
                fields: BTreeMap::from([("child".into(), child)]),
                ..ColumnSpec::default()
            },
        );
        assert!(too_deep.compile(identity(), &limits).is_err());
    }

    #[test]
    fn invalid_key_declarations_fail_compilation() {
        let limits = SchemaLimits::default();
        let mut input = spec();
        input.partition_key = Some("timeline".into());
        assert!(matches!(
            input.compile(identity(), &limits),
            Err(SchemaError::InvalidInput(_))
        ));
        let mut input = spec();
        input.columns.get_mut("id").unwrap().nullable = true;
        assert!(matches!(
            input.compile(identity(), &limits),
            Err(SchemaError::InvalidInput(_))
        ));
        let mut input = spec();
        input.columns.get_mut("id").unwrap().type_name = "float64".into();
        assert!(matches!(
            input.compile(identity(), &limits),
            Err(SchemaError::InvalidInput(_))
        ));
        let mut input = spec();
        input.columns.insert(
            "ID".into(),
            ColumnSpec {
                type_name: "uint64".into(),
                ..ColumnSpec::default()
            },
        );
        assert!(matches!(
            input.compile(identity(), &limits),
            Err(SchemaError::InvalidInput(_))
        ));
    }
}
