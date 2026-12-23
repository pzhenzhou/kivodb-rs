use std::sync::Arc;
use std::time::Duration;

use arrow_array::types::Int32Type;
use arrow_array::{ArrayRef, BooleanArray, Int64Array, UInt64Array};
use arrow_select::take::take_record_batch;
use tokio::time::Instant;

use super::*;
use crate::checkpoint::analytics::data::physical;
use crate::checkpoint::compaction::catalog::{FileChange, Generation};
use crate::checkpoint::compaction::plan::{Evaluation, Rejection};
use crate::checkpoint::compaction::select;
use crate::checkpoint::compaction::tests::{catalog, config, entry};
use crate::format::FilePatches;
use crate::storage::data_write::DataInput;

fn check_physical(sql: &str, names: &[&str], arrays: Vec<ArrayRef>) {
    let def = crate::ddl::parse_create_table(sql)
        .unwrap()
        .spec
        .compile(
            crate::api::TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
            &Default::default(),
        )
        .unwrap();
    let schema = crate::storage::relation::table_schema(&def);
    let ordered = schema
        .fields()
        .iter()
        .map(|f| {
            let i = names.iter().position(|name| *name == f.name()).unwrap();
            arrow_cast::cast(&arrays[i], f.data_type()).unwrap()
        })
        .collect();
    let logical = RecordBatch::try_new(schema, ordered).unwrap();
    check_remaining(&def, &logical);
    for start in 0..logical.num_rows() {
        for len in 1..=logical.num_rows() - start {
            let rows = logical.slice(start, len);
            let indices = UInt64Array::from_iter_values((0..len as u64).rev());
            let batch = physical(&def, &rows, indices.clone(), indices.clone()).unwrap();
            let compact = take_record_batch(&batch, &indices).unwrap();
            let actual = DataInput::inspect(&compact).unwrap().canonical_bytes();
            for shredded in [true, false] {
                let floor = CanonicalFloor::batch(&def, &rows, shredded);
                for target in [1, 1024, 16 << 20] {
                    let bound = floor.bytes(len as u64, target);
                    assert!(bound <= actual);
                    if len == 1 {
                        assert!(bound <= target);
                    }
                }
            }
        }
    }
}

#[test]
fn sliced_nullable_and_oversize_rows_fit_compact_writer_input() {
    let large = "x".repeat(64 << 10);
    let json: ArrayRef = Arc::new(StringArray::from(vec![r#"{"a":1}"#, "[]", "null"]));
    let encoded = parquet_variant_compute::json_to_variant(&json).unwrap();
    let children = [encoded.metadata_column(), encoded.value_column()]
        .into_iter()
        .map(|a| arrow_cast::cast(a, &arrow_schema::DataType::Binary).unwrap())
        .collect();
    let value = crate::storage::variant_field("value", true);
    let arrow_schema::DataType::Struct(fields) = value.data_type() else {
        unreachable!()
    };
    let variant = Arc::new(StructArray::new(fields.clone(), children, None));
    check_physical(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, b BOOLEAN, s VARCHAR, raw BINARY, value DYNAMIC)",
        &["id", "b", "s", "raw", "value"],
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])),
            Arc::new(StringArray::from(vec![Some(""), Some(&large), None])),
            Arc::new(BinaryArray::from(vec![b"".as_slice(), b"long", b"b"])),
            variant,
        ],
    );
    let list: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1), Some(2)]),
        Some(vec![]),
        None,
    ]));
    let nested = StructArray::from(vec![(
        Arc::new(arrow_schema::Field::new(
            "tags",
            list.data_type().clone(),
            true,
        )),
        list,
    )]);
    check_physical(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, value STRUCT<tags ARRAY<INT>>) WITH (model='nested')",
        &["id", "value"],
        vec![Arc::new(Int64Array::from(vec![1, 2, 3])), Arc::new(nested)],
    );
}

#[test]
fn overrides_and_deletions_only_remove_supported_evidence() {
    let original = entry("a", 1, 100, 100, 0, 1000);
    let data = original.state.data().data().clone();
    let mut floor = CanonicalFloor {
        minimum: 100,
        dynamic_meta: 500,
        row_bound: 30,
        ..Default::default()
    };
    floor.fixed[0] = (1, 100);
    floor.fixed[1] = (2, 200);
    let changed = entry("a", 1, 100, 100, 2, 1000)
        .state
        .clone()
        .with_patches(FilePatches::new(Some(data.clone()), vec![1, 3].into(), None).unwrap());
    let retained = floor.rebase(&original.state, &changed);
    assert_eq!(retained.bytes(98, 10000), 9800 + 200 + 500 - 60);
    let dynamic = changed
        .clone()
        .with_patches(FilePatches::new(Some(data.clone()), vec![1, 3].into(), Some(data)).unwrap());
    assert_eq!(
        retained.rebase(&changed, &dynamic).bytes(98, 10000),
        9800 + 200 - 60
    );
    assert_eq!(
        retained.rebase(&changed, &original.state).bytes(100, 10000),
        0
    );
}

#[test]
fn observed_or_local_bounds_reject_overlapping_windows_across_cuts() {
    let files: Vec<_> = (0..4)
        .map(|i| entry(&i.to_string(), 1, 100, 100, 0, 1000))
        .collect();
    let cfg = config(1000);
    let floor = CanonicalFloor {
        minimum: 90,
        dynamic_meta: 15000,
        row_bound: 1500,
        ..Default::default()
    };
    for cold in [false, true] {
        let mut cat = catalog(&files);
        if cold {
            for f in cat.entries.values() {
                f.observe(floor, cfg.target_bytes);
            }
        } else {
            let changes: Vec<_> = files
                .iter()
                .map(|f| FileChange {
                    closing: None,
                    key: f.key.clone(),
                    value: Some(f.state.clone()),
                    floor: Some(floor),
                })
                .collect();
            cat = cat.apply(Generation(2), &changes, u64::MAX).unwrap();
        }
        for (i, f) in files.iter().take(3).enumerate() {
            let window: Vec<_> = cat
                .entries
                .values()
                .filter(|f| f.rows() == 100)
                .cloned()
                .collect();
            assert!(matches!(
                select::evaluate(window.clone(), &window, &cfg, cfg.fan_in, false).unwrap(),
                Evaluation::Rejected(Rejection::MoreOutputs)
            ));
            let selected = select::choose(
                &cat,
                &cfg,
                cfg.fan_in,
                false,
                u64::MAX,
                Instant::now() + Duration::from_secs(5),
                |_| false,
            )
            .unwrap();
            assert!(selected.candidate.is_none());

            let changed = f.state.clone().with_patches(
                FilePatches::new(Some(f.state.data().data().clone()), vec![2].into(), None)
                    .unwrap(),
            );
            let tail = entry(
                &format!("tail{i}"),
                200 + i as u64,
                200 + i as u64,
                1 + i as u64,
                0,
                10,
            );
            cat = cat
                .apply(
                    Generation(cat.generation.0 + 1),
                    &[
                        FileChange {
                            closing: None,
                            key: f.key.clone(),
                            value: Some(changed),
                            floor: None,
                        },
                        FileChange {
                            closing: None,
                            key: tail.key.clone(),
                            value: Some(tail.state.clone()),
                            floor: None,
                        },
                    ],
                    u64::MAX,
                )
                .unwrap();
        }
    }
}

#[test]
fn compaction_capacity_conflict_uses_live_floor_at_the_full_target() {
    let cfg = config(1000);
    let cat = catalog(&[entry("dead", 1, 100, 100, 50, 1000)]);
    let file = cat.entries.values().next().unwrap();
    let select = || {
        select::choose(
            &cat,
            &cfg,
            cfg.fan_in,
            true,
            u64::MAX,
            Instant::now() + Duration::from_secs(5),
            |_| false,
        )
        .unwrap()
    };
    file.observe(
        CanonicalFloor {
            minimum: 200,
            ..Default::default()
        },
        cfg.target_bytes,
    );
    let exact = select();
    assert!(!exact.capacity_conflict);
    assert!(exact.candidate.is_some());
    file.observe(
        CanonicalFloor {
            minimum: 200,
            dynamic_meta: 1,
            row_bound: 1,
            ..Default::default()
        },
        cfg.target_bytes,
    );
    let over = select();
    assert!(over.capacity_conflict);
    assert!(over.candidate.is_none());
    assert_eq!(over.rejections.count(Rejection::MoreOutputs), 1);
}

// Cross observation and consumption boundaries. A nullable column can have
// contributed bytes in one observation even when a later slice contains nulls.
fn check_remaining(def: &TableDef, logical: &RecordBatch) {
    let n = logical.num_rows();
    let original = entry("source", 1, 3, n as u64, 0, 1000);
    let object = original.state.data().data().clone();
    let actual: Vec<_> = (0..n)
        .map(|i| {
            let stamp = UInt64Array::from(vec![0]);
            let row = physical(def, &logical.slice(i, 1), stamp.clone(), stamp.clone()).unwrap();
            let compact = take_record_batch(&row, &stamp).unwrap();
            DataInput::inspect(&compact).unwrap().canonical_bytes()
        })
        .collect();
    let fixed = def
        .fields()
        .iter()
        .find(|f| matches!(f.logical_type, LogicalType::Utf8));
    for shredded in [false, true] {
        let whole = CanonicalFloor::batch(def, logical, shredded);
        let mut heads = CanonicalFloor::default();
        for i in 0..n {
            heads.append(CanonicalFloor::batch(def, &logical.slice(i, 1), shredded));
        }
        if whole.dynamic_meta != 0 {
            assert_eq!(whole.dynamic_value == 0, shredded);
            let mut rest = whole;
            rest.consume(def, logical, 0..1);
            assert_eq!(
                rest.dynamic_meta,
                CanonicalFloor::batch(def, &logical.slice(1, n - 1), shredded).dynamic_meta
            );
        }
        for mask in 0..1usize << n {
            let indices: Vec<_> = (0..n).filter(|i| mask & (1 << i) == 0).collect();
            let rows = UInt64Array::from_iter_values(indices.iter().map(|&i| i as u64));
            let live = take_record_batch(logical, &rows).unwrap();
            let current = entry("source", 1, 3, n as u64, (n - indices.len()) as u64, 1000);
            let mut sources = vec![current.state.clone()];
            if let Some(f) = fixed {
                for dynamic in [None, Some(object.clone())] {
                    sources.push(current.state.clone().with_patches(
                        FilePatches::new(Some(object.clone()), vec![f.id].into(), dynamic).unwrap(),
                    ));
                }
            }
            for source in sources {
                for observed in [whole, heads] {
                    let floor = observed.rebase(&original.state, &source);
                    for split in 0..=indices.len() {
                        let mut rest = floor;
                        rest.consume(def, &live, 0..split);
                        let used = CanonicalFloor::batch(def, &live.slice(0, split), false);
                        for target in [1, minimum(def) + 1, 1024, 16 << 20] {
                            let bytes = |ids: &[usize]| {
                                ids.iter().map(|&i| actual[i].min(target)).sum::<u64>()
                            };
                            let remaining = rest.bytes((indices.len() - split) as u64, target);
                            assert!(remaining <= bytes(&indices[split..]));
                            assert!(
                                used.bytes(split as u64, target) + remaining <= bytes(&indices)
                            );
                        }
                    }
                }
            }
        }
    }
}
