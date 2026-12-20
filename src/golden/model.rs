//! Ordered mutation semantics independent of the engine's visibility and PK directory.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::{DataType, FieldRef, Schema, SchemaRef};
use datafusion::common::ScalarValue;

use super::Table;
use crate::api::{Delete, EngineError, PendingWrite, Put, Update, Writer};
use crate::common::config::DynamicLimits;
use crate::storage;
use crate::write::WriteTable;

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Kind {
    Put,
    Update,
    Delete,
}

#[derive(Clone)]
pub(super) struct Op {
    pub kind: Kind,
    pub batch: RecordBatch,
}

impl Op {
    pub fn submit(&self, table: &WriteTable) -> Result<PendingWrite, EngineError> {
        let records = self.batch.clone();
        match self.kind {
            Kind::Put => table.try_submit_put(Put {
                records,
                timeout: None,
            }),
            Kind::Update => table.try_submit_update(Update {
                records,
                timeout: None,
            }),
            Kind::Delete => table.try_submit_delete(Delete {
                keys: records,
                timeout: None,
            }),
        }
    }

    pub fn project(&self, kind: Kind, columns: &[&str]) -> Self {
        let indices = columns
            .iter()
            .map(|s| self.batch.schema().index_of(s).unwrap())
            .collect::<Vec<_>>();
        Self {
            kind,
            batch: self.batch.project(&indices).unwrap(),
        }
    }
}

type Row = BTreeMap<String, ArrayRef>;
pub(super) type Snapshot = imbl::HashMap<Vec<ScalarValue>, Row>;

#[derive(Default)]
pub(super) struct Model {
    states: BTreeMap<u64, Snapshot>,
}

impl Model {
    pub fn at(&self, rev: u64) -> Snapshot {
        self.states
            .range(..=rev)
            .next_back()
            .map(|(_, s)| s.clone())
            .unwrap_or_default()
    }

    pub fn apply(&mut self, table: Table, rev: u64, op: &Op) -> u64 {
        assert!(
            self.states
                .last_key_value()
                .is_none_or(|(last, _)| *last < rev)
        );
        let mut state = self.at(rev);
        let mut affected = 0;
        let mut arrays = Vec::new();
        for (field, array) in op.batch.schema().fields().iter().zip(op.batch.columns()) {
            let array = if table == Table::DynTypes
                && field.name() == "value"
                && let Some(expected) = oracle::decimal_input(array)
            {
                expected
            } else if matches!(field.data_type(), DataType::Dictionary(_, _)) {
                let DataType::Dictionary(_, value) = field.data_type() else {
                    unreachable!()
                };
                arrow_cast::cast(array, value).unwrap()
            } else if table != Table::Readings
                && field.name() == "value"
                && field.metadata().is_empty()
            {
                storage::convert_dynamic(field, array, &DynamicLimits::default())
                    .unwrap()
                    .1
            } else {
                array.clone()
            };
            arrays.push((field.name().clone(), array));
        }
        for index in 0..op.batch.num_rows() {
            let key = table
                .keys()
                .iter()
                .map(|name| {
                    let (_, array) = arrays.iter().find(|(n, _)| n == name).unwrap();
                    ScalarValue::try_from_array(array, index).unwrap()
                })
                .collect::<Vec<_>>();
            if op.kind == Kind::Delete {
                affected += u64::from(state.remove(&key).is_some());
                continue;
            }
            let mut row = match op.kind {
                Kind::Put => Row::new(),
                Kind::Update => match state.get(&key) {
                    Some(r) => r.clone(),
                    None => continue,
                },
                Kind::Delete => unreachable!(),
            };
            for (name, array) in &arrays {
                row.insert(name.clone(), array.slice(index, 1));
            }
            state.insert(key, row);
            affected += 1;
        }
        self.states.insert(rev, state);
        affected
    }
}

pub(super) fn batch(schema: SchemaRef, state: &Snapshot) -> RecordBatch {
    if state.is_empty() {
        return RecordBatch::new_empty(schema);
    }
    let columns = schema
        .fields()
        .iter()
        .map(|f| {
            let arrays = state
                .values()
                .map(|r| r[f.name()].as_ref())
                .collect::<Vec<_>>();
            arrow_select::concat::concat(&arrays).unwrap()
        })
        .collect();
    RecordBatch::try_new(schema, columns).unwrap()
}
pub(super) fn records(columns: Vec<(FieldRef, ArrayRef)>) -> RecordBatch {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
}
pub(super) struct Random(pub u64);
impl Random {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e3779b97f4a7c15);
        let mut x = self.0;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
        x ^ (x >> 31)
    }
}

use arrow_array::{
    BinaryArray, BooleanArray, Decimal128Array, Float64Array, Int8Array, Int32Array, Int64Array,
    StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::Field;
use serde_json::json;

use super::{oracle, stages};
use crate::common::schema::LogicalType;

fn reading(key: i64, sample: usize) -> RecordBatch {
    let n = sample;
    let long_text = "x".repeat(1024);
    let text = [
        "",
        "中文",
        "🛰",
        "case",
        "CASE",
        "%_",
        " padded ",
        long_text.as_str(),
    ];
    let raw = [vec![], vec![0], vec![255, 1], vec![42; 1024]];
    let moment = [
        -1,
        0,
        2_200_000_000_000_000,
        *LogicalType::TIMESTAMP_MICROS.start(),
        *LogicalType::TIMESTAMP_MICROS.end(),
    ];
    let float = [
        Some(0.0),
        Some(-0.0),
        Some(f64::NAN),
        Some(f64::INFINITY),
        Some(f64::NEG_INFINITY),
        Some(f64::MIN_POSITIVE),
        Some(1e300),
        Some(1.25),
        None,
    ];
    let list = |values: Vec<ScalarValue>, ty: DataType, nullable| -> ArrayRef {
        if n % 4 == 2 {
            ScalarValue::new_null_list(ty, nullable, 1)
                .to_array()
                .unwrap()
        } else {
            ScalarValue::new_list(
                if n.is_multiple_of(4) { &[] } else { &values },
                &ty,
                nullable,
            )
        }
    };
    let field = |name: &str, a: ArrayRef, nullable: bool| {
        (
            Arc::new(Field::new(name, a.data_type().clone(), nullable)),
            a,
        )
    };
    let loc = StructArray::from(vec![
        field("lat", Arc::new(Float64Array::from(vec![2.25])), false),
        field(
            "zone",
            Arc::new(StringArray::from(vec![
                (!n.is_multiple_of(3)).then_some("z"),
            ])),
            true,
        ),
    ]);
    let loc: ArrayRef = if n % 3 == 1 {
        arrow_array::new_null_array(loc.data_type(), 1)
    } else {
        Arc::new(loc)
    };
    let nested = StructArray::from(vec![
        field(
            "doc",
            Arc::new(StringArray::from(vec![
                [
                    Some("{}"),
                    Some("[]"),
                    Some("1"),
                    Some(r#"{"a":{"b":0}}"#),
                    None,
                ][n % 5],
            ])),
            true,
        ),
        field(
            "f64",
            Arc::new(Float64Array::from(vec![float[n % 9]])),
            true,
        ),
        field(
            "i64",
            Arc::new(Int64Array::from(vec![
                [Some(i64::MIN), Some(-1), Some(0), Some(i64::MAX), None][n % 5],
            ])),
            true,
        ),
        field("loc", loc, true),
        field(
            "nums",
            list(vec![ScalarValue::Int64(Some(1))], DataType::Int64, false),
            true,
        ),
        field(
            "tags",
            list(
                vec![ScalarValue::Utf8(Some("x".into())), ScalarValue::Utf8(None)],
                DataType::Utf8,
                true,
            ),
            true,
        ),
    ]);
    records(vec![
        field("id", Arc::new(Int64Array::from(vec![key])), false),
        field(
            "b",
            Arc::new(BooleanArray::from(vec![n.is_multiple_of(2)])),
            false,
        ),
        field(
            "i32",
            Arc::new(Int32Array::from(vec![
                [i32::MIN, -1, 0, 1, i32::MAX][n % 5],
            ])),
            false,
        ),
        field(
            "u64",
            Arc::new(UInt64Array::from(vec![[0, 1, 1 << 63, u64::MAX][n % 4]])),
            false,
        ),
        field(
            "dec",
            Arc::new(
                Decimal128Array::from(vec![[-123, 0, 1, 999_999_999_999_999_999][n % 4]])
                    .with_precision_and_scale(18, 4)
                    .unwrap(),
            ),
            false,
        ),
        field(
            "at",
            Arc::new(TimestampMicrosecondArray::from(vec![moment[n % 5]]).with_timezone("UTC")),
            false,
        ),
        field(
            "raw",
            Arc::new(BinaryArray::from(vec![raw[n % 4].as_slice()])),
            false,
        ),
        field(
            "name",
            Arc::new(StringArray::from(vec![text[n % 8]])),
            false,
        ),
        field("value", Arc::new(nested), true),
    ])
}

pub(super) fn fixture(table: Table, key: usize, phase: usize, sample: usize) -> Op {
    let ts = 1 + (key / 18) as i64;
    let device = format!("d{}", key / 3 % 6);
    let tenant = format!("t{}", key % 3);
    let site = format!("s{}", sample % 7);
    let mut object = json!({"status":if sample.is_multiple_of(3){"alarm"}else{"ok"},"temp":sample%128,"voltage":sample%32,"geo":{"zone":site}});
    if phase >= 2 {
        object["tags"] = json!(["a", "b"]);
    }
    if phase >= 3 {
        object["battery"] = json!(87);
    }
    if phase >= 4 {
        object["a"] = json!({"b":{"c":{"d":{"e":1}}}});
    }
    if phase >= 5 && sample.is_multiple_of(3) {
        object["temp"] = json!("hot");
    }
    let value = match sample % 17 {
        0 => None,
        1 => Some(serde_json::Value::Null),
        _ => Some(object),
    };
    let batch = match table {
        Table::Telemetry => return stages::telemetry(&[(&tenant, &device, ts, &site, value)]),
        Table::StaticCols => {
            let reading = reading(key as i64, sample);
            let nested = reading
                .column_by_name("value")
                .unwrap()
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap();
            let present = !sample.is_multiple_of(3);
            let field = stages::column;
            records(vec![
                field("id", reading.column_by_name("id").unwrap().clone()),
                field(
                    "price",
                    Arc::new(
                        Decimal128Array::from(vec![present.then_some(sample as i128 - 19)])
                            .with_precision_and_scale(12, 2)
                            .unwrap(),
                    ),
                ),
                field(
                    "score",
                    Arc::new(Float64Array::from(vec![
                        present.then_some((sample % 17) as f64 + 0.25),
                    ])),
                ),
                field(
                    "note",
                    Arc::new(StringArray::from(vec![present.then_some(site.as_str())])),
                ),
                field("loc", nested.column_by_name("loc").unwrap().clone()),
                field("tags", nested.column_by_name("tags").unwrap().clone()),
                field("doc", nested.column_by_name("doc").unwrap().clone()),
                (
                    Arc::new(storage::variant_field("value", true)),
                    oracle::encoded_json(&[value]),
                ),
            ])
        }
        Table::DynTypes => records(vec![
            stages::column("id", Arc::new(Int64Array::from(vec![key as i64]))),
            (
                Arc::new(storage::variant_field("value", true)),
                oracle::encoded_json(&[value]),
            ),
        ]),
        Table::Readings => reading(key as i64, sample),
        Table::Ledger => {
            let account = [(key % 3) as u8];
            let array: ArrayRef = Arc::new(BinaryArray::from(vec![account.as_slice()]));
            let col = stages::column;
            records(vec![
                col("account", array),
                col(
                    "at",
                    Arc::new(TimestampMicrosecondArray::from(vec![ts]).with_timezone("UTC")),
                ),
                col(
                    "seq",
                    Arc::new(Int32Array::from(vec![(key / 3 % 6) as i32])),
                ),
                col(
                    "amount",
                    Arc::new(
                        Decimal128Array::from(vec![sample as i128 % 10000 - 400])
                            .with_precision_and_scale(12, 2)
                            .unwrap(),
                    ),
                ),
                col(
                    "flag",
                    Arc::new(BooleanArray::from(vec![sample.is_multiple_of(2)])),
                ),
                (
                    Arc::new(storage::variant_field("value", true)),
                    oracle::encoded_json(&[value]),
                ),
            ])
        }
    };
    Op {
        kind: Kind::Put,
        batch,
    }
}

pub(super) fn generated(table: Table, phase: usize, index: usize, rng: &mut Random) -> Vec<Op> {
    let choice = if index == 0 { 0 } else { rng.next() % 100 };
    let count = 1 + (rng.next() % 16) as usize;
    let mut batches = Vec::new();
    for j in 0..count {
        let draw = rng.next() as usize;
        let width = if table == Table::Readings { 20 } else { 432 };
        let key = if j == 1 || index.is_multiple_of(5) {
            1
        } else if choice < 45 {
            phase * width + draw % width
        } else {
            draw % ((phase + 1) * width)
        };
        // Probe each nonfinite value in its own admission in A. Keep the
        // remaining multi-row operations independent of that rejection.
        let sample = index + j;
        let sample = if table == Table::Readings && matches!(sample % 9, 2..=4) {
            sample + 3
        } else {
            sample
        };
        batches.push(fixture(table, key, phase, sample).batch);
    }
    let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
    let put = Op {
        kind: Kind::Put,
        batch,
    };
    let keys = table.keys();
    match choice {
        0..45 => {
            if table == Table::Ledger && index.is_multiple_of(3) {
                let mut columns = put
                    .batch
                    .schema()
                    .fields()
                    .iter()
                    .cloned()
                    .zip(put.batch.columns().iter().cloned())
                    .collect::<Vec<_>>();
                let ty =
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Binary));
                columns[0] =
                    stages::column("account", arrow_cast::cast(&columns[0].1, &ty).unwrap());
                return vec![Op {
                    kind: Kind::Put,
                    batch: records(columns),
                }];
            }
            vec![put]
        }
        45..70 => {
            let mut cols = keys.to_vec();
            if table == Table::DynTypes {
                cols.push("value");
                return vec![put.project(Kind::Update, &cols)];
            }
            let other = match table {
                Table::Telemetry => "site",
                Table::Ledger => "amount",
                Table::Readings => "name",
                Table::StaticCols => ["price", "score", "note", "loc", "tags", "doc"][index % 6],
                Table::DynTypes => unreachable!(),
            };
            match index % 3 {
                0 => cols.push("value"),
                1 => cols.push(other),
                _ => cols.extend([other, "value"]),
            };
            vec![put.project(Kind::Update, &cols)]
        }
        70..90 => vec![put.project(Kind::Delete, keys)],
        90..95 => vec![put.project(Kind::Delete, keys), put],
        _ => vec![put.project(Kind::Update, keys)],
    }
}

/// The archived window precedes all generated hot timestamps. Its keys
/// are outside the range used by subsequent Update and Delete operations.
pub(super) fn cold(table: Table, n: usize) -> Op {
    let op = fixture(table, 100_000 + n, 0, 9);
    let (name, array): (&str, ArrayRef) = if table == Table::Telemetry {
        ("ts", Arc::new(Int64Array::from(vec![n as i64 - 24])))
    } else {
        (
            "at",
            Arc::new(TimestampMicrosecondArray::from(vec![n as i64 - 24]).with_timezone("UTC")),
        )
    };
    let columns = op
        .batch
        .schema()
        .fields()
        .iter()
        .cloned()
        .zip(op.batch.columns().iter().cloned())
        .map(|(f, a)| {
            if f.name() == name {
                (f, array.clone())
            } else {
                (f, a)
            }
        })
        .collect();
    Op {
        kind: Kind::Put,
        batch: records(columns),
    }
}

/// Each type has its own permanent id range. Generated mutations use lower ids.
pub(super) const TYPE_BASE: i64 = 1_000_000;
pub(super) const PRECISIONS: [u8; 8] = [9, 18, 38, 1, 5, 12, 20, 30];
pub(super) const TYPE_CASES: usize = 22 + 4 * PRECISIONS.len() + 9;

pub(super) fn typed(index: usize) -> Op {
    use arrow_array::Int16Array;
    let boundary = index % 2 == 1;
    if (54..=56).contains(&index) {
        return price_fixture(index);
    }
    let field = stages::column;
    let array: ArrayRef = match index {
        0..=1 => Arc::new(Int8Array::from(vec![if boundary { i8::MIN } else { 7 }])),
        2..=3 => Arc::new(Int16Array::from(vec![if boundary {
            i16::MAX
        } else {
            -16
        }])),
        4..=5 => Arc::new(Int32Array::from(vec![if boundary { i32::MIN } else { 32 }])),
        6..=7 => Arc::new(Int64Array::from(vec![if boundary {
            i64::MAX
        } else {
            -64
        }])),
        8..=9 => Arc::new(Float64Array::from(vec![if boundary {
            -f64::MAX
        } else {
            0.25
        }])),
        10..=11 => Arc::new(BooleanArray::from(vec![boundary])),
        12..=13 => Arc::new(StringArray::from(vec![if boundary {
            ""
        } else {
            "中文"
        }])),
        14..=15 => Arc::new(BinaryArray::from(vec![if boundary {
            &[][..]
        } else {
            &[0, 255][..]
        }])),
        16..=17 => Arc::new(
            TimestampMicrosecondArray::from(vec![if boundary {
                *LogicalType::TIMESTAMP_MICROS.end()
            } else {
                -1
            }])
            .with_timezone("UTC"),
        ),
        18..=19 => Arc::new(StructArray::from(vec![field(
            "x",
            Arc::new(Int32Array::from(vec![if boundary {
                None
            } else {
                Some(1)
            }])),
        )])),
        20..=21 => ScalarValue::new_list(
            if boundary {
                &[]
            } else {
                &[ScalarValue::Int64(Some(1))]
            },
            &DataType::Int64,
            false,
        ),
        22..54 => {
            let p = PRECISIONS[(index - 22) / 4];
            let v = [1, -1, 0, 10_i128.pow(u32::from(p)) - 1][(index - 22) % 4];
            Arc::new(
                Decimal128Array::from(vec![v])
                    .with_precision_and_scale(p, 2.min(p) as i8)
                    .unwrap(),
            )
        }
        57..=62 => {
            let source = ["42", r#""text""#, "true", "null", r#"{"x":1}"#, "[1,2]"][index - 57];
            oracle::encoded_text(vec![Some(source)])
        }
        _ => unreachable!(),
    };
    let value = if index >= 54 {
        (Arc::new(storage::variant_field("value", true)), array)
    } else {
        field("value", array)
    };
    Op {
        kind: Kind::Put,
        batch: records(vec![
            field(
                "id",
                Arc::new(Int64Array::from(vec![TYPE_BASE + index as i64])),
            ),
            value,
        ]),
    }
}

/// Keep the nested price rows for path queries and add root prices for typed extraction.
fn price_fixture(index: usize) -> Op {
    use parquet_variant::{
        Variant, VariantBuilderExt, VariantDecimal4, VariantDecimal8, VariantDecimal16,
    };
    use parquet_variant_compute::VariantArrayBuilder;

    let price = match index {
        54 => Variant::Decimal4(VariantDecimal4::try_new(120, 2).expect("decimal fixture")),
        55 => Variant::Decimal8(VariantDecimal8::try_new(-5, 3).expect("decimal fixture")),
        56 => Variant::Decimal16(
            VariantDecimal16::try_new(123_456_789_012_345_678, 4).expect("decimal fixture"),
        ),
        _ => unreachable!("price fixture id"),
    };
    let mut values = VariantArrayBuilder::new(2);
    values
        .new_object()
        .with_field("price", price.clone())
        .finish();
    values.append_variant(price);
    let nested_id = TYPE_BASE + index as i64;
    // The single-value JSON fixtures occupy ids 57 through 62.
    let root_id = nested_id + 9;
    Op {
        kind: Kind::Put,
        batch: records(vec![
            stages::column("id", Arc::new(Int64Array::from(vec![nested_id, root_id]))),
            (
                Arc::new(storage::variant_field("value", true)),
                oracle::variant_input(&values.build()),
            ),
        ]),
    }
}

impl Op {
    pub fn write_tag(&self) -> &'static str {
        match self.batch.column_by_name("value").map(|a| a.data_type()) {
            Some(DataType::Decimal128(p, _)) if !matches!(p, 9 | 18 | 38) => " known-gap=K2",
            _ => "",
        }
    }

    pub fn input(&self) -> String {
        let mut rows = vec![BTreeMap::new(); self.batch.num_rows()];
        for (field, col) in self
            .batch
            .schema()
            .fields()
            .iter()
            .zip(self.batch.columns())
        {
            let array = if field.metadata().contains_key("ARROW:extension:name") {
                match parquet_variant_compute::variant_to_json(col) {
                    Ok(json) => Arc::new(json) as ArrayRef,
                    Err(e) => return format!("Variant display error {e}: {col:?}"),
                }
            } else {
                col.clone()
            };
            for (index, row) in rows.iter_mut().enumerate() {
                let value = (!array.is_null(index)).then(|| {
                    arrow_cast::display::array_value_to_string(&array, index)
                        .unwrap_or_else(|e| format!("{array:?} ({e})"))
                });
                row.insert(field.name().clone(), value);
            }
        }
        let input = serde_json::to_string(&rows).unwrap();
        if let Some(DataType::Decimal128(p, s)) =
            self.batch.column_by_name("value").map(|a| a.data_type())
        {
            format!("Decimal128({p},{s}) {input}")
        } else {
            input
        }
    }
}
