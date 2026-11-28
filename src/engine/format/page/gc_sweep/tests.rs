use std::sync::Arc;

use arrow_schema::{DataType, Field};

use super::{Columns, SweepId, SweepPrefix, SweepRecord, SweepState};
use crate::common::config::{AnalyticsFormatLimits, ArtifactCaps};
use crate::format::page::arrays::{self, Cell};
use crate::format::page::{Entries, LeafEntry, LeafValue, Page, PageExpectation, values};
use crate::format::schema::gc_sweep_fields as fields;
use crate::format::{DirectoryKind, FormatError, PageSchema, page_schema, preflight};
use crate::object_store::ObjectKey;

fn record(prefix: SweepPrefix) -> SweepRecord {
    SweepRecord {
        sweep: SweepId(u64::MAX),
        prefix,
        after_key: Some(
            ObjectKey::new(format!("{}/{}", prefix.as_str(), "x".repeat(900))).unwrap(),
        ),
        state: SweepState::Scanning,
        attempts: u64::MAX,
        retry_at_ms: u64::MAX,
        error_code: u64::MAX,
    }
}

fn binding() -> PageSchema {
    PageSchema {
        directory: DirectoryKind::GcSweep,
        level: 0,
        table: "database".into(),
        history: "gc-sweep".into(),
        comparator: [0; 32],
    }
}

#[test]
fn gc_sweep_roundtrip_scopes_states_and_full_width_retry_fields() {
    let records: Vec<_> = [
        SweepPrefix::Checkpoint,
        SweepPrefix::DataPack,
        SweepPrefix::GcSnapshot,
        SweepPrefix::GcPack,
    ]
    .into_iter()
    .enumerate()
    .map(|(index, prefix)| {
        let mut row = record(prefix);
        if index == 0 {
            row.after_key = None;
        }
        if index == 1 {
            row.state = SweepState::Paused;
        }
        if index == 2 {
            row.state = SweepState::Complete;
        }
        row
    })
    .collect();
    let rows: Vec<_> = records
        .iter()
        .map(|row| LeafEntry {
            key: row.key(),
            value: LeafValue::GcSweep(Arc::new(row.clone())),
        })
        .collect();
    let caps = AnalyticsFormatLimits::correctness_profile().directory_page;
    let page = Page::new(binding(), Entries::Leaf(rows.clone()), 1, caps).unwrap();
    let encoded = page.encode().unwrap();
    assert_eq!(
        preflight::observe_shape(encoded.bytes(), &page_schema(&binding()).unwrap()).unwrap(),
        page.shape()
    );
    let decoded = Page::decode(
        encoded.bytes(),
        encoded.digest(),
        encoded.schema(),
        binding(),
        PageExpectation {
            rows: encoded.shape().rows,
            decoded_bytes: encoded.bounds().decoded,
        },
        1,
        caps,
    )
    .unwrap();
    assert_eq!(page.entries(), decoded.entries());
    assert!(
        Page::new(
            binding(),
            Entries::Leaf(rows),
            1,
            ArtifactCaps {
                encoded: 128,
                decoded: 1024
            }
        )
        .is_err()
    );
}

#[test]
fn gc_sweep_rejects_unknown_tags_malformed_keys_and_foreign_cursors() {
    let initial = record(SweepPrefix::Checkpoint);
    assert!(initial.validate(&[2]).is_err());
    let mut fields = vec![Field::new("key", DataType::Binary, false)];
    fields.extend(self::fields());
    let field = Field::new("row", DataType::Struct(fields.into()), false);
    for case in 0..6 {
        let mut cells = vec![Cell::Bytes(initial.key())];
        cells.extend(initial.cells());
        match case {
            0 => cells[2] = Cell::U(99),
            1 => cells[4] = Cell::U(99),
            2 => cells[3] = Cell::Text("rust-analytics-1/gc/CURRENT.json".into()),
            3 => cells[3] = Cell::Text("rust-analytics-1/checkpoint-extra/a".into()),
            4 => cells[3] = Cell::Text("rust-analytics-1/checkpoint/../a".into()),
            5 => cells[3] = Cell::Text(format!("rust-analytics-1/checkpoint/{}", "x".repeat(1024))),
            _ => unreachable!(),
        }
        let array = arrays::array(&field, &[Cell::Fields(cells)]).unwrap();
        let structure = values::structure(array.as_ref(), true).unwrap();
        let error = Columns::new(structure)
            .unwrap()
            .get(0)
            .and_then(|record| record.validate(&initial.key()))
            .unwrap_err();
        if case < 2 {
            assert!(matches!(error, FormatError::Unsupported(_)));
        } else {
            assert!(matches!(error, FormatError::Corruption(_)));
        }
    }
}
