//! Side-effect-free layout compilation. Catalog retains DDL publication authority.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::common::schema::{
    FieldPath, KeyId, LogicalType, PhysicalLayout, SchemaError, TableDef, invalid,
};

/// Physical choices for a new analytics history. Compilation does not publish
/// this declaration or enable analytics storage on an existing table.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PhysicalLayoutSpec {
    /// Declared key field paths. None selects sort, partition, then PK order.
    /// An explicit empty list selects only the final PK tie break.
    pub cluster_by: Option<Vec<String>>,
    /// Complete named-key identities; an empty list disables file Bloom filters.
    pub bloom_keys: Vec<KeyId>,
}

impl PhysicalLayoutSpec {
    /// Bind names once to stable FieldID paths. No secondary index is created.
    pub fn compile(&self, table: &TableDef) -> Result<PhysicalLayout, SchemaError> {
        let primary = &table
            .key(table.primary_key())
            .ok_or_else(|| invalid("missing primary key"))?
            .fields;
        let sort = &table
            .key(table.sort_key())
            .ok_or_else(|| invalid("missing sort key"))?
            .fields;
        let partition = table
            .partition_key()
            .map(|id| {
                table
                    .key(id)
                    .map(|key| key.fields.as_slice())
                    .ok_or_else(|| invalid("missing partition key"))
            })
            .transpose()?
            .unwrap_or_default();
        let mut pk = Vec::new();
        extend_unique(&mut pk, partition.iter().cloned());
        extend_unique(
            &mut pk,
            sort.iter().filter(|p| primary.contains(p)).cloned(),
        );
        extend_unique(&mut pk, primary.iter().cloned());
        if pk.len() != primary.len() || pk.iter().any(|p| !primary.contains(p)) {
            return Err(invalid(
                "physical PK must be a complete logical PK permutation",
            ));
        }

        let mut cluster = Vec::new();
        if let Some(names) = &self.cluster_by {
            let declared: HashSet<_> = table.keys().iter().flat_map(|k| &k.fields).collect();
            for name in names {
                let path = resolve_name(table, name)?;
                let (field, nullable) = table.resolve(&path)?;
                if nullable || !field.logical_type.is_key_type() || !declared.contains(&path) {
                    return Err(invalid(
                        "cluster field must be a declared nonnullable ordered key field",
                    ));
                }
                if cluster.contains(&path) {
                    return Err(invalid("duplicate cluster field"));
                }
                cluster.push(path);
            }
        } else {
            extend_unique(&mut cluster, sort.iter().cloned());
            extend_unique(&mut cluster, partition.iter().cloned());
        }
        extend_unique(&mut cluster, primary.iter().cloned());
        let mut seen = HashSet::new();
        for id in &self.bloom_keys {
            if table.key(*id).is_none() || !seen.insert(*id) {
                return Err(invalid("Bloom keys must be distinct declared KeyIDs"));
            }
        }
        let mut minimum = 1usize;
        for path in &cluster {
            let (field, _) = table.resolve(path)?;
            let width = match field.logical_type {
                LogicalType::Bool => 2,
                LogicalType::Int32 => 5,
                LogicalType::Int64 | LogicalType::Uint64 | LogicalType::Timestamp => 9,
                LogicalType::Decimal { .. } => 17,
                LogicalType::Utf8 | LogicalType::Binary => 3,
                _ => return Err(invalid("unsupported cluster type")),
            };
            minimum = minimum
                .checked_add(width)
                .ok_or_else(|| invalid("cluster size overflow"))?;
        }
        crate::common::schema::limit(
            "minimum cluster bytes",
            minimum,
            table.limits().max_key_bytes,
        )?;
        Ok(PhysicalLayout {
            identity: table.identity().clone(),
            schema_fingerprint: *table.fingerprint(),
            cluster,
            primary: pk,
            bloom_keys: self.bloom_keys.clone(),
        })
    }
}

fn extend_unique(out: &mut Vec<FieldPath>, paths: impl Iterator<Item = FieldPath>) {
    for path in paths {
        if !out.contains(&path) {
            out.push(path);
        }
    }
}

fn resolve_name(table: &TableDef, name: &str) -> Result<FieldPath, SchemaError> {
    let mut fields = table.fields();
    let mut path = Vec::new();
    let mut parts = name.split('.').peekable();
    while let Some(part) = parts.next() {
        let field = fields
            .iter()
            .find(|field| field.name == part)
            .ok_or_else(|| invalid("unknown cluster field"))?;
        path.push(field.id);
        if parts.peek().is_some() {
            let LogicalType::Struct { fields: children } = &field.logical_type else {
                return Err(invalid("cluster path parent must be a Struct"));
            };
            fields = children;
        }
    }
    Ok(FieldPath(path))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::TableSpec;
    use crate::common::config::SchemaLimits;
    use crate::common::identity::LogIdentity;

    fn table() -> TableDef {
        let spec: TableSpec = serde_json::from_value(serde_json::json!({
            "name": "events",
            "columns": {"a": {"type": "int64"}, "b": {"type": "utf8"},
                        "c": {"type": "uint64"}, "d": {"type": "int64"}},
            "keys": {"pk": ["c", "a", "b"], "part": ["b"], "sort": ["d", "a", "b"]},
            "primary_key": "pk", "partition_key": "part", "sort_key": "sort"
        }))
        .unwrap();
        spec.compile(
            LogIdentity {
                table_id: "t".into(),
                history_epoch: "h".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap()
    }

    fn paths(table: &TableDef, names: &[&str]) -> Vec<FieldPath> {
        names
            .iter()
            .map(|name| resolve_name(table, name).unwrap())
            .collect()
    }

    #[test]
    fn default_order_is_complete_and_excludes_non_pk_sort_members() {
        let table = table();
        let layout = PhysicalLayoutSpec::default().compile(&table).unwrap();
        assert_eq!(layout.primary_fields(), paths(&table, &["b", "a", "c"]));
        assert_eq!(
            layout.cluster_fields(),
            paths(&table, &["d", "a", "b", "c"])
        );
        assert!(layout.bloom_keys().is_empty());
        assert_eq!(
            table.key(table.primary_key()).unwrap().fields,
            paths(&table, &["c", "a", "b"])
        );
    }

    #[test]
    fn explicit_layout_and_bloom_are_validated_without_inference() {
        let table = table();
        let spec = PhysicalLayoutSpec {
            cluster_by: Some(vec!["a".into()]),
            bloom_keys: vec![table.primary_key()],
        };
        let layout = spec.compile(&table).unwrap();
        assert_eq!(layout.cluster_fields(), paths(&table, &["a", "c", "b"]));
        assert_eq!(layout.bloom_keys(), &[table.primary_key()]);
        for names in [
            vec!["value"],
            vec!["absent"],
            vec!["a", "a"],
            vec!["a.child"],
        ] {
            assert!(
                PhysicalLayoutSpec {
                    cluster_by: Some(names.into_iter().map(str::to_owned).collect()),
                    ..Default::default()
                }
                .compile(&table)
                .is_err()
            );
        }
        for keys in [vec![0], vec![table.primary_key(), table.primary_key()]] {
            assert!(
                PhysicalLayoutSpec {
                    bloom_keys: keys,
                    ..Default::default()
                }
                .compile(&table)
                .is_err()
            );
        }
    }

    #[test]
    fn rename_preserves_stable_mapping_and_no_partition_is_required() {
        let table = table();
        let before = PhysicalLayoutSpec::default().compile(&table).unwrap();
        let mut definition = table.definition();
        definition
            .fields
            .iter_mut()
            .find(|f| f.name == "a")
            .unwrap()
            .name = "renamed".into();
        definition.fingerprint = [7; 32];
        definition.history_format = None;
        let renamed = TableDef::new(definition.clone(), &SchemaLimits::default()).unwrap();
        let after = PhysicalLayoutSpec::default().compile(&renamed).unwrap();
        assert_eq!(before.primary_fields(), after.primary_fields());
        assert_eq!(before.cluster_fields(), after.cluster_fields());
        assert_ne!(
            before
                .primary_comparator(&table)
                .unwrap()
                .identity()
                .unwrap(),
            after
                .primary_comparator(&renamed)
                .unwrap()
                .identity()
                .unwrap()
        );
        assert!(before.primary_comparator(&renamed).is_err());
        assert_ne!(
            before
                .primary_comparator(&table)
                .unwrap()
                .identity()
                .unwrap(),
            before
                .cluster_comparator(&table)
                .unwrap()
                .identity()
                .unwrap()
        );
        assert!(!before.matches(&renamed));
        assert!(after.matches(&renamed));
        definition.partition_key = None;
        let no_partition = TableDef::new(definition, &SchemaLimits::default()).unwrap();
        assert_eq!(
            PhysicalLayoutSpec::default()
                .compile(&no_partition)
                .unwrap()
                .primary_fields(),
            paths(&no_partition, &["renamed", "b", "c"])
        );
    }
    #[test]
    fn physical_encoding_preserves_full_identity_duplicates_and_typed_order() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray, UInt64Array};
        use arrow_schema::{DataType, Field, Schema};

        use crate::index::KeyCodec;

        let table = table();
        let layout = PhysicalLayoutSpec::default().compile(&table).unwrap();
        let schema = Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Utf8, false),
            Field::new("c", DataType::UInt64, false),
            Field::new("d", DataType::Int64, false),
            Field::new("value", DataType::Int64, true),
        ]);
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![-1, 0, -1, -1, -1])),
            Arc::new(StringArray::from(vec!["x", "x", "x", "y", "x"])),
            Arc::new(UInt64Array::from(vec![1, 1, 2, 1, 1])),
            Arc::new(Int64Array::from(vec![0, 0, 0, 0, 999])),
            Arc::new(Int64Array::from(vec![None; 5])),
        ];
        let batch = RecordBatch::try_new(Arc::new(schema), arrays).unwrap();
        let codec = KeyCodec::new(&SchemaLimits::default());
        let physical = codec
            .encode_layout_primary(&table, &batch, &layout)
            .unwrap();
        let bound = codec.bind(&table, &batch).unwrap();
        let logical = bound.encode_primary().unwrap();
        // Every PK component affects identity. A non-PK sort change does not.
        for i in 0..5 {
            assert_eq!(physical[i].input_ordinal, i as u64);
            assert_eq!(
                codec
                    .physical_primary(&table, &layout, &logical[i].key)
                    .unwrap(),
                physical[i].key
            );
            for j in 0..5 {
                assert_eq!(
                    physical[i].key == physical[j].key,
                    logical[i].key == logical[j].key
                );
            }
            let row = bound.encode_row(i as u64).unwrap();
            let mut expected = vec![1];
            for name in ["b", "a", "c"] {
                let path = resolve_name(&table, name).unwrap();
                let (_, field_key) = row.fields.iter().find(|(p, _)| p == &path).unwrap();
                expected.extend_from_slice(&field_key.as_bytes()[1..]);
            }
            assert_eq!(physical[i].key.as_bytes(), expected);
        }
        assert!(physical[0].key < physical[1].key);
        assert!(physical[0].key < physical[2].key);
        assert!(physical[2].key < physical[3].key);
        assert_eq!(physical[0].key, physical[4].key);
        let clustered = codec
            .encode_layout_cluster(&table, &batch, &layout)
            .unwrap();
        assert_ne!(clustered[0].key, clustered[4].key);
        assert_eq!(clustered[4].input_ordinal, 4);
        // PK fits this cap, but adding the non-PK sort field cannot fit.
        let cap = physical
            .iter()
            .map(|row| row.key.as_bytes().len())
            .max()
            .unwrap();
        let small = KeyCodec::new(&SchemaLimits {
            max_key_bytes: cap,
            ..SchemaLimits::default()
        });
        assert!(small.encode_layout_primary(&table, &batch, &layout).is_ok());
        assert!(matches!(
            small.encode_layout_cluster(&table, &batch, &layout),
            Err(crate::index::KeyError::ResourceExhausted { .. })
        ));
        let mut other = table.definition();
        other.identity.history_epoch = "another-history".into();
        other.history_format = None;
        let other = TableDef::new(other, &SchemaLimits::default()).unwrap();
        assert!(
            codec
                .encode_layout_primary(&other, &batch, &layout)
                .is_err()
        );
        let limits = SchemaLimits {
            max_key_bytes: 2,
            ..SchemaLimits::default()
        };
        assert!(matches!(
            KeyCodec::new(&limits).encode_layout_primary(&table, &batch, &layout),
            Err(crate::index::KeyError::ResourceExhausted { .. })
        ));
    }
}
