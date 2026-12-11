//! Preparation sizing must preserve the reservation model for every key order.
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use serde_json::json;

use crate::catalog::TableSpec;
use crate::common::config::SchemaLimits;
use crate::common::identity::LogIdentity;
use crate::domain::key::{KeyCodec, work};
use crate::write::input;

#[test]
fn prepared_reservations_match_legacy_for_long_wide_unordered_and_duplicate_inputs() {
    for case in ["long", "wide", "unordered", "duplicate", "set_overflow"] {
        let specification: TableSpec = serde_json::from_value(json!({
            "name":"prepared", "columns":{"id":{"type":"utf8"},"rank":{"type":"int64"}},
            "keys":{"pk":["id"],"ordering":["rank"]},"primary_key":"pk","sort_key":"ordering",
            "value":{"mode":"dynamic","nullable":true}
        }))
        .unwrap();
        let definition = specification
            .compile(
                LogIdentity {
                    table_id: "prepared".into(),
                    history_epoch: "h".into(),
                },
                &SchemaLimits::default(),
            )
            .unwrap();
        let rows = if case == "set_overflow" || case == "duplicate" {
            4096
        } else {
            100
        };
        let keys: Vec<_> = (0..rows)
            .map(|row| {
                let key = match case {
                    "duplicate" => row % 2,
                    "unordered" | "set_overflow" => rows - row,
                    _ => row,
                };
                format!(
                    "{key:06}{}",
                    if case == "long" {
                        "x\0".repeat(256)
                    } else {
                        String::new()
                    }
                )
            })
            .collect();
        let batch = RecordBatch::try_from_iter([
            ("id", Arc::new(StringArray::from(keys)) as ArrayRef),
            (
                "rank",
                Arc::new(Int64Array::from_iter_values(
                    (0..rows).map(|row| row as i64),
                )) as ArrayRef,
            ),
            (
                "value",
                Arc::new(StringArray::from(vec![
                    "v".repeat(if case == "wide" {
                        8192
                    } else {
                        1
                    });
                    rows
                ])) as ArrayRef,
            ),
        ])
        .unwrap();
        let codec = KeyCodec::new(definition.limits());
        let (prepared, counts) =
            work::measure(|| codec.prepare(&definition, &batch, None).unwrap());
        let (actual, sizing_work) =
            work::measure(|| input::prepared_index_cost(&prepared, 64 << 20, 128 << 20).unwrap());
        let expected = input::index_cost(&definition, &batch, 64 << 20, 128 << 20).unwrap();
        assert_eq!(actual, expected, "{case}");
        assert_eq!((sizing_work.scalar, sizing_work.tuple), (0, 0), "{case}");
        let shape = input::shape(&definition, &batch, input::input_bytes(&batch)).unwrap();
        let key_fields = definition
            .keys()
            .iter()
            .map(|key| key.fields.len() as u64)
            .sum();
        let reservation = shape.reservation(true, key_fields, 8 << 20);
        assert!(
            (counts.buffers as u64) < reservation,
            "{case}: buffers={} reservation={reservation}",
            counts.buffers
        );
        println!(
            "PREPARED_CAPACITY case={case} rows={rows} buffers={} reservation={reservation} q_state={} q_workspace={}",
            counts.buffers, actual.0, actual.1
        );
        let primary = prepared.primary().to_vec();
        let mutations = input::prepared_mutations(prepared);
        for (row, (primary, mutation)) in primary.iter().zip(&mutations).enumerate() {
            assert_eq!(primary.key.as_bytes(), mutation.primary_key);
            assert_eq!(mutation.payload_row, Some(row as u64));
        }
    }
}

#[test]
fn prepared_physical_key_failure_keeps_checkpoint_capacity_category() {
    let specification: TableSpec = serde_json::from_value(json!({
        "name":"physical_limit", "columns":{"id":{"type":"utf8"},"rank":{"type":"int64"},"extra":{"type":"utf8"}},
        "keys":{"pk":["id"],"ordering":["rank"],"extra_key":["extra"]},"primary_key":"pk","sort_key":"ordering"
    })).unwrap();
    let limits = SchemaLimits {
        max_key_bytes: 20,
        ..SchemaLimits::default()
    };
    let definition = specification
        .compile(
            LogIdentity {
                table_id: "physical_limit".into(),
                history_epoch: "h".into(),
            },
            &limits,
        )
        .unwrap();
    let primary = definition
        .key(definition.primary_key())
        .unwrap()
        .fields
        .clone();
    let mut cluster = definition
        .keys()
        .iter()
        .flat_map(|key| key.fields.clone())
        .collect::<Vec<_>>();
    cluster.sort();
    cluster.dedup();
    let layout =
        crate::common::schema::PhysicalLayout::restore(&definition, cluster, primary, vec![])
            .unwrap();
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(StringArray::from(vec!["i"])) as ArrayRef),
        ("rank", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
        (
            "extra",
            Arc::new(StringArray::from(vec!["x".repeat(16)])) as ArrayRef,
        ),
        (
            "value",
            Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
        ),
    ])
    .unwrap();
    let codec = KeyCodec::new(definition.limits());
    codec
        .bind(&definition, &batch)
        .unwrap()
        .check_secondary()
        .unwrap();
    let legacy = codec
        .encode_layout_cluster(&definition, &batch, &layout)
        .map_err(crate::checkpoint::key_error)
        .err()
        .unwrap();
    let actual = codec
        .prepare(&definition, &batch, Some(&layout))
        .map_err(input::prepared_key_error)
        .err()
        .unwrap();
    assert_eq!(format!("{legacy:?}"), format!("{actual:?}"));
}

#[derive(Clone, Copy)]
enum UpdateOverflow {
    Logical,
    Physical,
}

async fn check_update_key_overflow(kind: UpdateOverflow) {
    use crate::api::{Put, QueryableTracker, Update, Writer};
    use crate::catalog::CreateOptions;
    use crate::database::Database;
    use crate::domain::error::EngineError;
    use crate::write::publication_tests::{Memory, configured};

    let directory = tempfile::tempdir().unwrap();
    let database = Database::initialize(
        Arc::new(Memory::default()),
        configured(&directory),
        "update-overflow".into(),
    )
    .await
    .unwrap();
    let specification: TableSpec = serde_json::from_value(json!({
        "name":"overflow", "columns":{"id":{"type":"utf8"},"rank":{"type":"int64"},"extra":{"type":"utf8"}},
        "keys":{"pk":["id"],"ordering":["rank"],"extra_key":["extra"]},"primary_key":"pk","sort_key":"ordering",
        "analytics":{"layout":{"cluster_by":["extra","rank"]},"limits":crate::common::config::AnalyticsFormatLimits::correctness_profile()}
    })).unwrap();
    let identity = database
        .catalog()
        .create_table(
            specification,
            CreateOptions {
                operation_id: "create".into(),
                if_not_exists: false,
            },
        )
        .await
        .unwrap()
        .identity;
    let writer = database.writer(&identity).unwrap();
    let full = |extra: &str| {
        RecordBatch::try_from_iter([
            (
                "id",
                Arc::new(StringArray::from(vec!["identifier"])) as ArrayRef,
            ),
            ("rank", Arc::new(Int64Array::from(vec![1])) as ArrayRef),
            (
                "extra",
                Arc::new(StringArray::from(vec![extra])) as ArrayRef,
            ),
            (
                "value",
                Arc::new(arrow_array::NullArray::new(1)) as ArrayRef,
            ),
        ])
        .unwrap()
    };
    writer.put(Put::new(full("small"))).await.unwrap();
    let committed = writer.progress().unwrap().ingested();
    let definition = &writer.inner.definition;
    let limit = definition.limits().max_key_bytes;
    // A non-NUL UTF-8 tuple has one header, one type tag and two terminators.
    let extra = "x".repeat(match kind {
        UpdateOverflow::Logical => limit,
        UpdateOverflow::Physical => limit - 4,
    });
    let complete = full(&extra);
    let codec = KeyCodec::new(definition.limits());
    let logical = codec.bind(definition, &complete).unwrap().check_secondary();
    match kind {
        UpdateOverflow::Logical => assert!(logical.is_err()),
        UpdateOverflow::Physical => {
            logical.unwrap();
            let layout = writer.inner.history_format.as_ref().unwrap().layout();
            assert!(
                codec
                    .encode_layout_cluster(definition, &complete, layout)
                    .is_err()
            );
        }
    }
    let patch = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(StringArray::from(vec!["identifier"])) as ArrayRef,
        ),
        (
            "extra",
            Arc::new(StringArray::from(vec![extra])) as ArrayRef,
        ),
    ])
    .unwrap();
    let error = writer.update(Update::new(patch)).await.unwrap_err();
    match kind {
        UpdateOverflow::Logical => assert!(
            matches!(error, EngineError::ResourceExhausted { .. }),
            "{error:?}"
        ),
        UpdateOverflow::Physical => assert!(
            matches!(error, EngineError::CheckpointCapacity { .. }),
            "{error:?}"
        ),
    }
    assert_eq!(writer.progress().unwrap().ingested(), committed);
    database.close().await.unwrap();
    assert_eq!(writer.inner.service.resources.used("accepted bytes"), 0);
    assert_eq!(writer.backlog_sample().pending_bytes, 0);
}

#[tokio::test]
async fn update_logical_key_overflow_preserves_resource_exhausted() {
    check_update_key_overflow(UpdateOverflow::Logical).await;
}

#[tokio::test]
async fn update_physical_key_overflow_preserves_checkpoint_capacity() {
    check_update_key_overflow(UpdateOverflow::Physical).await;
}
