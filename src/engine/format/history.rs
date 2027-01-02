//! Bounded control metadata for immutable per-history physical choices.
//! This envelope contains no rows, keys, selections, or original result records.
use serde::{Deserialize, Serialize};

use super::{FormatError, derive_schema_limits};
use crate::common::config::{AnalyticsFormatLimits, SchemaLimits};
use crate::common::schema::{FieldPath, PhysicalLayout, TableDef, decode_json};

const MAX_BYTES: usize = 64 << 10;

#[derive(Clone, Debug)]
pub struct HistoryFormat {
    layout: PhysicalLayout,
    limits: AnalyticsFormatLimits,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Envelope {
    format: String,
    version: String,
    kind: String,
    table_id: String,
    history: String,
    payload: Payload,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Payload {
    schema: String,
    layout_version: String,
    cluster: Vec<Vec<String>>,
    primary: Vec<Vec<String>>,
    bloom_keys: Vec<String>,
    primary_comparator: String,
    cluster_comparator: String,
    limits: AnalyticsFormatLimits,
}
fn hex(bytes: &[u8; 32]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}
fn decimal(value: &str) -> Result<u64, FormatError> {
    if value.is_empty()
        || value.len() > 20
        || !value.bytes().all(|b| b.is_ascii_digit())
        || (value.len() > 1 && value.starts_with('0'))
    {
        return Err(FormatError::Corruption("history integer spelling"));
    }
    value
        .parse()
        .map_err(|_| FormatError::Corruption("history integer width"))
}
fn paths(values: Vec<Vec<String>>) -> Result<Vec<FieldPath>, FormatError> {
    values
        .into_iter()
        .map(|path| {
            path.iter()
                .map(|id| decimal(id))
                .collect::<Result<Vec<_>, _>>()
                .map(FieldPath)
        })
        .collect()
}
impl HistoryFormat {
    pub fn new(
        table: &TableDef,
        layout: PhysicalLayout,
        limits: AnalyticsFormatLimits,
    ) -> Result<Self, FormatError> {
        if !layout.matches(table) {
            return Err(FormatError::Corruption("history layout binding"));
        }
        fn shape(
            ty: &crate::common::schema::LogicalType,
            depth: u16,
            nodes: &mut u64,
            max: &mut u16,
        ) {
            use crate::common::schema::LogicalType as L;
            *nodes += 1;
            *max = (*max).max(depth);
            match ty {
                L::Struct { fields } => {
                    for field in fields {
                        shape(&field.logical_type, depth + 1, nodes, max);
                    }
                }
                L::List { element, .. } => shape(element, depth + 1, nodes, max),
                L::Dynamic => {
                    *nodes += 2;
                    *max = (*max).max(depth + 1);
                }
                _ => {}
            }
        }
        let (mut nodes, mut depth) = (3, 1);
        for field in table.fields() {
            shape(&field.logical_type, 1, &mut nodes, &mut depth);
        }
        if nodes > u64::from(limits.data_nodes) || depth > limits.data_depth {
            return Err(FormatError::ResourceExhausted(
                "history physical schema shape",
            ));
        }
        let result = super::IpcBounds::for_schema(
            &super::result_schema(),
            super::PageShape {
                rows: 1,
                file_keys: 0,
                key_bytes: 0,
                object_bytes: super::OBJECT_STRING_CAP as u64,
                selection_items: 0,
            },
        )?;
        if !result.fits(limits.result_segment.encoded, limits.result_segment.decoded) {
            return Err(FormatError::ResourceExhausted(
                "history original result capacity",
            ));
        }
        let derived = derive_schema_limits(&limits)?;
        if table.limits().max_key_bytes > derived.max_key_bytes {
            return Err(FormatError::ResourceExhausted(
                "history schema key capacity",
            ));
        }
        Ok(Self { layout, limits })
    }

    pub fn layout(&self) -> &PhysicalLayout {
        &self.layout
    }

    pub fn limits(&self) -> &AnalyticsFormatLimits {
        &self.limits
    }

    /// The caller publishes these frozen bytes through the catalog protocol.
    pub fn encode(&self, table: &TableDef) -> Result<Vec<u8>, FormatError> {
        if !self.layout.matches(table) {
            return Err(FormatError::Corruption("history layout binding"));
        }
        let wire_paths = |paths: &[FieldPath]| {
            paths
                .iter()
                .map(|p| p.0.iter().map(ToString::to_string).collect())
                .collect()
        };
        let payload = Payload {
            schema: hex(table.fingerprint()),
            layout_version: "1".into(),
            cluster: wire_paths(self.layout.cluster_fields()),
            primary: wire_paths(self.layout.primary_fields()),
            bloom_keys: self
                .layout
                .bloom_keys()
                .iter()
                .map(ToString::to_string)
                .collect(),
            primary_comparator: hex(&self
                .layout
                .primary_comparator(table)
                .and_then(|c| c.identity())
                .map_err(|_| FormatError::Corruption("PK comparator"))?),
            cluster_comparator: hex(&self
                .layout
                .cluster_comparator(table)
                .and_then(|c| c.identity())
                .map_err(|_| FormatError::Corruption("cluster comparator"))?),
            limits: self.limits.clone(),
        };
        let envelope = Envelope {
            format: "kivodb.analytics-control".into(),
            version: "3".into(),
            kind: "history_format".into(),
            table_id: table.identity().table_id.clone(),
            history: table.identity().history_id.clone(),
            payload,
        };
        struct Bounded(Vec<u8>);
        impl std::io::Write for Bounded {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                if bytes.len() > MAX_BYTES.saturating_sub(self.0.len()) {
                    return Err(std::io::Error::other("history metadata capacity"));
                }
                self.0.extend_from_slice(bytes);
                Ok(bytes.len())
            }

            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut output = Bounded(Vec::new());
        serde_json::to_writer(&mut output, &envelope)
            .map_err(|_| FormatError::ResourceExhausted("history metadata bytes"))?;
        if output.0.len() as u64 > self.limits.manifest.encoded
            || (output.0.len() as u64) * 32 + 4096 > self.limits.manifest.decoded
        {
            return Err(FormatError::ResourceExhausted("history metadata bytes"));
        }
        Ok(output.0)
    }

    /// Check the small control discriminator before interpreting the payload.
    /// This does not read or decode any data/index object.
    pub fn decode(
        bytes: &[u8],
        table: &TableDef,
        available: &AnalyticsFormatLimits,
    ) -> Result<Self, FormatError> {
        if bytes.len() > MAX_BYTES || bytes.len() as u64 > available.manifest.encoded {
            return Err(FormatError::ResourceExhausted("history metadata bytes"));
        }
        // Fixed typed records only: Vec/String headers and growth, conversion
        // arrays, JSON unescape scratch, and fixed envelope/limit structs.
        // This is an allocation charge, not a process RSS estimate.
        if (bytes.len() as u64) * 32 + 4096 > available.manifest.decoded {
            return Err(FormatError::ResourceExhausted(
                "history metadata allocation",
            ));
        }
        let limits = SchemaLimits {
            max_definition_bytes: MAX_BYTES,
            max_depth: 4,
            ..SchemaLimits::default()
        };
        #[derive(Deserialize)]
        struct Probe {
            format: String,
            version: String,
            kind: String,
        }
        let probe: Probe =
            decode_json(bytes, &limits).map_err(|_| FormatError::Corruption("history envelope"))?;
        if probe.format != "kivodb.analytics-control"
            || probe.version != "3"
            || probe.kind != "history_format"
        {
            return Err(FormatError::Unsupported("history control format"));
        }
        let wire: Envelope =
            decode_json(bytes, &limits).map_err(|_| FormatError::Corruption("history metadata"))?;
        if wire.table_id != table.identity().table_id
            || wire.history != table.identity().history_id
            || wire.payload.schema != hex(table.fingerprint())
            || wire.payload.layout_version != "1"
        {
            return Err(FormatError::Corruption("history schema or layout identity"));
        }
        if !available
            .supports(&wire.payload.limits)
            .map_err(|_| FormatError::Corruption("history limits"))?
        {
            return Err(FormatError::Unsupported(
                "persisted analytics profile exceeds reader capabilities",
            ));
        }
        let layout = PhysicalLayout::restore(
            table,
            paths(wire.payload.cluster)?,
            paths(wire.payload.primary)?,
            wire.payload
                .bloom_keys
                .iter()
                .map(|id| decimal(id))
                .collect::<Result<_, _>>()?,
        )
        .map_err(|_| FormatError::Corruption("persisted field mapping"))?;
        if wire.payload.primary_comparator
            != hex(&layout
                .primary_comparator(table)
                .and_then(|c| c.identity())
                .map_err(|_| FormatError::Corruption("PK comparator"))?)
            || wire.payload.cluster_comparator
                != hex(&layout
                    .cluster_comparator(table)
                    .and_then(|c| c.identity())
                    .map_err(|_| FormatError::Corruption("cluster comparator"))?)
        {
            return Err(FormatError::Corruption("history comparator identity"));
        }
        Self::new(table, layout, wire.payload.limits)
    }
}

// TableDef owns the immutable control value; the analytics format owns its codec
// and byte-bound validation. Neither operation constructs a runtime or backend.
impl HistoryFormat {
    pub(crate) fn schema_limits(
        limits: &AnalyticsFormatLimits,
    ) -> Result<SchemaLimits, crate::common::schema::SchemaError> {
        derive_schema_limits(limits).map_err(|e| crate::common::schema::invalid(e.to_string()))
    }

    pub(crate) fn bind_table(
        table: TableDef,
        layout: PhysicalLayout,
        limits: AnalyticsFormatLimits,
    ) -> Result<TableDef, crate::common::schema::SchemaError> {
        if !AnalyticsFormatLimits::reader_limits()
            .supports(&limits)
            .map_err(|e| crate::common::schema::invalid(e.to_string()))?
        {
            return Err(crate::common::schema::invalid(
                "unsupported analytics profile",
            ));
        }
        let format = Self::new(&table, layout, limits)
            .map_err(|e| crate::common::schema::invalid(e.to_string()))?;
        let bytes = format
            .encode(&table)
            .map_err(|e| crate::common::schema::invalid(e.to_string()))?;
        table.with_history_control(serde_json::from_slice(&bytes)?)
    }

    pub(crate) fn validate_table(
        mut table: TableDef,
        limits: &SchemaLimits,
    ) -> Result<TableDef, crate::common::schema::SchemaError> {
        if let Some(control) = table.history_format_control() {
            let format_limits: AnalyticsFormatLimits = serde_json::from_value(
                control
                    .get("payload")
                    .and_then(|p| p.get("limits"))
                    .cloned()
                    .ok_or_else(|| crate::common::schema::invalid("missing history limits"))?,
            )?;
            let derived = Self::schema_limits(&format_limits)?;
            let mut effective = limits.clone();
            effective.max_key_bytes = effective.max_key_bytes.min(derived.max_key_bytes);
            table = table.with_effective_limits(effective);
            Self::from_definition(&table).map_err(|e| match e {
                FormatError::Unsupported(reason) => {
                    crate::common::schema::SchemaError::Unsupported(reason.into())
                }
                other => crate::common::schema::invalid(other.to_string()),
            })?;
        }
        Ok(table)
    }

    pub(crate) fn restore_table(
        definition: crate::common::schema::Definition,
        limits: &SchemaLimits,
    ) -> Result<TableDef, crate::common::schema::SchemaError> {
        Self::validate_table(TableDef::new(definition, limits)?, limits)
    }

    pub(crate) fn decode_table(
        bytes: &[u8],
        limits: &SchemaLimits,
    ) -> Result<TableDef, crate::common::schema::SchemaError> {
        Self::validate_table(TableDef::decode(bytes, limits)?, limits)
    }

    pub fn from_definition(table: &TableDef) -> Result<Option<Self>, FormatError> {
        let Some(control) = table.history_format_control() else {
            return Ok(None);
        };
        let bytes =
            serde_json::to_vec(control).map_err(|_| FormatError::Corruption("history control"))?;
        Self::decode(&bytes, table, &AnalyticsFormatLimits::reader_limits()).map(Some)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (TableDef, HistoryFormat) {
        let limits = AnalyticsFormatLimits::correctness_profile();
        let schema_limits = derive_schema_limits(&limits).unwrap();
        let spec: crate::catalog::TableSpec = serde_json::from_value(serde_json::json!({
            "name":"events", "columns":{"id":{"type":"int64"}, "sort":{"type":"utf8"}},
            "keys":{"pk":["id"], "sort":["sort"]}, "primary_key":"pk", "sort_key":"sort"
        }))
        .unwrap();
        let table = spec
            .compile(
                crate::common::identity::TableHistory {
                    table_id: "t".into(),
                    history_id: "h".into(),
                },
                &schema_limits,
            )
            .unwrap();
        let layout = crate::catalog::PhysicalLayoutSpec::default()
            .compile(&table)
            .unwrap();
        let format = HistoryFormat::new(&table, layout, limits).unwrap();
        (table, format)
    }
    #[test]
    fn incompatible_definition_is_read_only() {
        let (table, format) = fixture();
        let mut wire: serde_json::Value =
            serde_json::from_slice(&format.encode(&table).unwrap()).unwrap();
        wire["payload"]["limits"]["zonemap"]["decoded"] = "33554433".into();
        let stored = table.with_history_control(wire.clone()).unwrap();
        assert!(matches!(
            HistoryFormat::from_definition(&stored),
            Err(FormatError::Unsupported(_))
        ));
        assert!(matches!(
            HistoryFormat::restore_table(stored.definition(), stored.limits()),
            Err(crate::common::schema::SchemaError::Unsupported(_))
        ));
        assert_eq!(stored.history_format_control(), Some(&wire));
    }

    #[test]
    fn persisted_history_roundtrip_uses_canonical_control_fields() {
        let (table, format) = fixture();
        let bytes = format.encode(&table).unwrap();
        let restored = HistoryFormat::decode(&bytes, &table, format.limits()).unwrap();
        assert_eq!(restored.layout(), format.layout());
        assert_eq!(restored.limits(), format.limits());
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        fn no_numbers(value: &serde_json::Value) {
            match value {
                serde_json::Value::Number(_) => {
                    panic!("JSON control integer must be a decimal string")
                }
                serde_json::Value::Array(v) => v.iter().for_each(no_numbers),
                serde_json::Value::Object(v) => v.values().for_each(no_numbers),
                _ => {}
            }
        }
        no_numbers(&value);
        let comparator =
            serde_json::to_value(format.layout().primary_comparator(&table).unwrap()).unwrap();
        no_numbers(&comparator);
        assert_eq!(comparator["schema_fingerprint"].as_str().unwrap().len(), 64);
        let mut smaller = format.limits().clone();
        smaller.result_segment.encoded -= 1;
        assert!(matches!(
            HistoryFormat::decode(&bytes, &table, &smaller),
            Err(FormatError::Unsupported(_))
        ));
        let mut changed = value.clone();
        changed["history"] = "another".into();
        assert!(
            HistoryFormat::decode(
                &serde_json::to_vec(&changed).unwrap(),
                &table,
                format.limits()
            )
            .is_err()
        );
        for bad in [
            serde_json::json!(1),
            serde_json::json!("01"),
            serde_json::json!("+1"),
            serde_json::json!("1e2"),
            serde_json::json!("18446744073709551616"),
        ] {
            let mut changed = value.clone();
            changed["payload"]["limits"]["pack_bytes"] = bad;
            assert!(
                HistoryFormat::decode(
                    &serde_json::to_vec(&changed).unwrap(),
                    &table,
                    format.limits()
                )
                .is_err()
            );
        }
        let mut changed = value.clone();
        changed["payload"]["primary"][0][0] = "999".into();
        assert!(
            HistoryFormat::decode(
                &serde_json::to_vec(&changed).unwrap(),
                &table,
                format.limits()
            )
            .is_err()
        );
        let mut changed = value;
        changed["version"] = "2".into();
        changed["payload"] = "not a supported payload".into();
        assert!(matches!(
            HistoryFormat::decode(
                &serde_json::to_vec(&changed).unwrap(),
                &table,
                format.limits()
            ),
            Err(FormatError::Unsupported(_))
        ));
    }

    #[test]
    fn history_admission_checks_shape_results_and_control_allocation() {
        let (table, format) = fixture();
        for limits in [
            AnalyticsFormatLimits {
                data_nodes: 4,
                ..format.limits().clone()
            },
            AnalyticsFormatLimits {
                result_segment: crate::common::config::ArtifactCaps {
                    encoded: 1,
                    decoded: 1,
                },
                ..format.limits().clone()
            },
        ] {
            assert!(matches!(
                HistoryFormat::new(&table, format.layout().clone(), limits),
                Err(FormatError::ResourceExhausted(_))
            ));
        }
        let bytes = format.encode(&table).unwrap();
        let mut small = format.limits().clone();
        small.manifest.decoded = bytes.len() as u64 * 32 + 4095;
        assert!(matches!(
            HistoryFormat::decode(&bytes, &table, &small),
            Err(FormatError::ResourceExhausted(_))
        ));
        small.manifest.decoded = 4096;
        let small = HistoryFormat::new(&table, format.layout().clone(), small).unwrap();
        assert!(matches!(
            small.encode(&table),
            Err(FormatError::ResourceExhausted(_))
        ));
        let text = String::from_utf8(bytes.clone()).unwrap();
        let duplicate = text.replacen(
            "\"version\":\"3\"",
            "\"version\":\"3\",\"version\":\"3\"",
            1,
        );
        assert!(HistoryFormat::decode(duplicate.as_bytes(), &table, format.limits()).is_err());
        let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        for field in ["data_depth", "data_nodes", "pack_footer"] {
            let mut changed = value.clone();
            changed["payload"]["limits"]
                .as_object_mut()
                .unwrap()
                .remove(field);
            assert!(
                HistoryFormat::decode(
                    &serde_json::to_vec(&changed).unwrap(),
                    &table,
                    format.limits()
                )
                .is_err()
            );
        }
    }
}
