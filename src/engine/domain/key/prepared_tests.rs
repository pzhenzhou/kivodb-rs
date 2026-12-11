use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use super::*;
use crate::catalog::TableSpec;
use crate::common::config::SchemaLimits;
use crate::common::identity::LogIdentity;
use crate::common::schema::PhysicalLayout;
use crate::domain::key::work;

fn definition(partition: bool, string: bool) -> TableDef {
    let mut specification = json!({
        "name":"prepared", "columns":{"id":{"type":if string {"utf8"} else {"int64"}},"rank":{"type":"int64"}},
        "keys":{"pk":["id"],"ordering":["rank"]},"primary_key":"pk","sort_key":"ordering",
        "value":{"mode":"dynamic","nullable":true}
    });
    if partition {
        specification["partition_key"] = json!("pk");
    }
    let specification: TableSpec = serde_json::from_value(specification).unwrap();
    specification
        .compile(
            LogIdentity {
                table_id: "prepared".into(),
                history_epoch: "history".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap()
}

fn batch(keys: ArrayRef) -> RecordBatch {
    let rows = keys.len();
    RecordBatch::try_from_iter([
        ("id", keys),
        (
            "rank",
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|row| row as i64),
            )) as ArrayRef,
        ),
        (
            "value",
            Arc::new(StringArray::from(vec!["value"; rows])) as ArrayRef,
        ),
    ])
    .unwrap()
}

fn layout(definition: &TableDef) -> PhysicalLayout {
    let primary = definition
        .key(definition.primary_key())
        .unwrap()
        .fields
        .clone();
    let mut cluster = definition
        .key(definition.sort_key())
        .unwrap()
        .fields
        .clone();
    cluster.extend(primary.clone());
    PhysicalLayout::restore(definition, cluster, primary, vec![]).unwrap()
}

#[test]
fn preparation_encodes_each_leaf_once_and_only_one_tuple() {
    let definition = definition(false, false);
    let batch = batch(Arc::new(Int64Array::from(vec![4, 1, 4, 2])));
    let layout = layout(&definition);
    let codec = KeyCodec::new(definition.limits());
    let (prepared, counts) =
        work::measure(|| codec.prepare(&definition, &batch, Some(&layout)).unwrap());
    assert_eq!(counts.scalar, 2 * batch.num_rows());
    assert_eq!(counts.tuple, batch.num_rows());
    let (_, legacy) = work::measure(|| {
        let bound = codec.bind(&definition, &batch).unwrap();
        bound.check_secondary().unwrap();
        bound.encode_primary().unwrap();
        codec
            .encode_layout_primary(&definition, &batch, &layout)
            .unwrap();
        codec
            .encode_layout_cluster(&definition, &batch, &layout)
            .unwrap();
        for row in 0..batch.num_rows() {
            bound.encode_row(row as u64).unwrap();
        }
    });
    assert_eq!(legacy.tuple, 11 * batch.num_rows());
    assert!(legacy.scalar > counts.scalar);
    assert_eq!(prepared.primary.len(), batch.num_rows());
}

#[test]
fn preparation_lengths_and_bytes_match_every_role_with_repeated_timeline_fields() {
    for partition in [false, true] {
        let definition = definition(partition, true);
        let batch = batch(Arc::new(StringArray::from(vec![
            "", "a\0", "b", "a\0", "zz",
        ])));
        let batch = batch.slice(1, 4);
        let layout = layout(&definition);
        let codec = KeyCodec::new(definition.limits());
        let prepared = codec.prepare(&definition, &batch, Some(&layout)).unwrap();
        let bound = codec.bind(&definition, &batch).unwrap();
        assert_eq!(prepared.primary, bound.encode_primary().unwrap());
        let mut bytes = 0;
        for row in 0..batch.num_rows() {
            let keys = bound.encode_row(row as u64).unwrap();
            bytes += keys.primary.as_bytes().len() + keys.timeline.as_bytes().len();
            bytes += keys
                .named
                .iter()
                .map(|(_, key)| key.as_bytes().len())
                .sum::<usize>();
            bytes += keys
                .fields
                .iter()
                .map(|(_, key)| key.as_bytes().len())
                .sum::<usize>();
        }
        assert_eq!(prepared.index_bytes, bytes as u64);
        let primary = codec
            .encode_layout_primary(&definition, &batch, &layout)
            .unwrap();
        let cluster = codec
            .encode_layout_cluster(&definition, &batch, &layout)
            .unwrap();
        assert_eq!(
            prepared.physical_bytes,
            primary
                .iter()
                .zip(cluster)
                .map(|(primary, cluster)| (primary.key.as_bytes().len()
                    + cluster.key.as_bytes().len())
                    as u64)
                .collect::<Vec<_>>()
        );
        assert!(
            codec
                .prepare(&definition, &batch, None)
                .unwrap()
                .physical_bytes(&layout)
                .is_err()
        );
        let other = definition_with_identity();
        assert!(codec.prepare(&other, &batch, Some(&layout)).is_err());
    }
}

fn definition_with_identity() -> TableDef {
    let specification: TableSpec = serde_json::from_value(json!({
        "name":"other", "columns":{"id":{"type":"utf8"},"rank":{"type":"int64"}},
        "keys":{"pk":["id"],"ordering":["rank"]},"primary_key":"pk","sort_key":"ordering",
        "value":{"mode":"dynamic","nullable":true}
    }))
    .unwrap();
    specification
        .compile(
            LogIdentity {
                table_id: "other".into(),
                history_epoch: "history".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap()
}

#[test]
fn preparation_preserves_tuple_limit_errors() {
    let definition = definition(true, true);
    let input = batch(Arc::new(StringArray::from(vec!["\0\0\0"])));
    for max_bytes in 1..48 {
        let codec = KeyCodec { max_bytes };
        let bound = codec.bind(&definition, &input).unwrap();
        let legacy = bound.check_secondary().and_then(|()| bound.encode_row(0));
        let prepared = codec.prepare(&definition, &input, None);
        assert_eq!(legacy.is_ok(), prepared.is_ok(), "limit {max_bytes}");
        if let (Err(legacy), Err(prepared)) = (legacy, prepared) {
            assert_eq!(legacy.to_string(), prepared.to_string());
        }
    }
}

#[test]
fn preparation_keeps_composite_physical_permutations_separate_from_timeline() {
    let specification: TableSpec = serde_json::from_value(json!({
        "name":"composite", "columns":{"id":{"type":"int64"},"tenant":{"type":"utf8"},"rank":{"type":"int64"}},
        "keys":{"pk":["id","tenant"],"partition":["tenant"],"ordering":["tenant","rank"],"overlap":["rank","id"]},
        "primary_key":"pk","partition_key":"partition","sort_key":"ordering"
    })).unwrap();
    let definition = specification
        .compile(
            LogIdentity {
                table_id: "composite".into(),
                history_epoch: "h".into(),
            },
            &SchemaLimits::default(),
        )
        .unwrap();
    let input = RecordBatch::try_from_iter([
        ("id", Arc::new(Int64Array::from(vec![9, -1, 9])) as ArrayRef),
        (
            "tenant",
            Arc::new(StringArray::from(vec!["z\0", "a", "z\0"])) as ArrayRef,
        ),
        (
            "rank",
            Arc::new(Int64Array::from(vec![5, 4, 3])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(arrow_array::NullArray::new(3)) as ArrayRef,
        ),
    ])
    .unwrap();
    let primary = &definition.key(definition.primary_key()).unwrap().fields;
    let sort = &definition.key(definition.sort_key()).unwrap().fields;
    let layout = PhysicalLayout::restore(
        &definition,
        vec![sort[1].clone(), primary[1].clone(), primary[0].clone()],
        vec![primary[1].clone(), primary[0].clone()],
        vec![],
    )
    .unwrap();
    let codec = KeyCodec::new(definition.limits());
    let prepared = codec.prepare(&definition, &input, Some(&layout)).unwrap();
    let bound = codec.bind(&definition, &input).unwrap();
    assert_eq!(prepared.primary(), bound.encode_primary().unwrap());
    let physical = codec
        .encode_layout_primary(&definition, &input, &layout)
        .unwrap();
    let cluster = codec
        .encode_layout_cluster(&definition, &input, &layout)
        .unwrap();
    assert_ne!(prepared.primary()[0].key, physical[0].key);
    let mut total = 0;
    for row in 0..input.num_rows() {
        let keys = bound.encode_row(row as u64).unwrap();
        assert!(keys.timeline.as_bytes().len() > cluster[row].key.as_bytes().len());
        total += keys.primary.as_bytes().len()
            + keys.timeline.as_bytes().len()
            + keys
                .named
                .iter()
                .map(|(_, key)| key.as_bytes().len())
                .sum::<usize>()
            + keys
                .fields
                .iter()
                .map(|(_, key)| key.as_bytes().len())
                .sum::<usize>();
        assert_eq!(
            prepared.physical_bytes[row],
            (physical[row].key.as_bytes().len() + cluster[row].key.as_bytes().len()) as u64
        );
    }
    assert_eq!(prepared.index_bytes(), total as u64);
}
