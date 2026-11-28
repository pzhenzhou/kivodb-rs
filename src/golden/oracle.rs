//! SQL execution and ordered, NULL-preserving result comparison.
mod struct_order;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, RecordBatch, StringArray, StructArray};
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use parquet_variant_compute::{VariantArray, VariantArrayBuilder};
use serde_json::Value;
use sha2::{Digest, Sha256};

use super::{Result, Table, model};
use crate::api::{EngineError, QueryRequest, Reader, RecordCursor};
use crate::write::WriteTable;
use crate::{query, storage};

pub(super) fn encoded_json(values: &[Option<Value>]) -> ArrayRef {
    let strings = values
        .iter()
        .map(|v| v.as_ref().map(Value::to_string))
        .collect::<Vec<_>>();
    encoded_text(strings.iter().map(Option::as_deref).collect())
}
pub(super) fn encoded_text(strings: Vec<Option<&str>>) -> ArrayRef {
    let input = Arc::new(StringArray::from(strings)) as ArrayRef;
    let encoded = parquet_variant_compute::json_to_variant(&input).unwrap();
    variant_input(&encoded)
}

pub(super) fn variant_input(encoded: &VariantArray) -> ArrayRef {
    let columns = [encoded.metadata_column(), encoded.value_column()]
        .into_iter()
        .map(|c| {
            let a = arrow_cast::cast(c, &DataType::Binary).unwrap();
            let a = a.as_any().downcast_ref::<BinaryArray>().unwrap();
            Arc::new(BinaryArray::new(
                a.offsets().clone(),
                a.values().clone(),
                None,
            )) as ArrayRef
        })
        .collect();
    let field = storage::variant_field("value", true);
    let DataType::Struct(fields) = field.data_type() else {
        unreachable!()
    };
    Arc::new(StructArray::new(
        fields.clone(),
        columns,
        encoded.nulls().cloned(),
    ))
}

/// Construct the expected decimal from the original coefficient and scale.
pub(super) fn decimal_input(input: &ArrayRef) -> Option<ArrayRef> {
    use parquet_variant::{Variant, VariantDecimal4, VariantDecimal8, VariantDecimal16};
    let DataType::Decimal128(precision, scale) = input.data_type() else {
        return None;
    };
    if matches!(precision, 9 | 18 | 38) {
        return None;
    }
    let coefficient = input
        .as_any()
        .downcast_ref::<arrow_array::Decimal128Array>()
        .expect("Decimal128 fixture")
        .value(0);
    let scale = *scale as u8;
    let decimal = i32::try_from(coefficient)
        .ok()
        .and_then(|v| VariantDecimal4::try_new(v, scale).ok())
        .map(Variant::Decimal4)
        .or_else(|| {
            i64::try_from(coefficient)
                .ok()
                .and_then(|v| VariantDecimal8::try_new(v, scale).ok())
                .map(Variant::Decimal8)
        })
        .unwrap_or_else(|| {
            Variant::Decimal16(VariantDecimal16::try_new(coefficient, scale).unwrap())
        });
    let mut builder = VariantArrayBuilder::new(1);
    builder.append_variant(decimal);
    Some(variant_input(&builder.build()))
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct Output {
    pub names: Vec<String>,
    pub rows: Vec<Vec<Option<String>>>,
}
impl Output {
    pub(super) fn append(&mut self, b: &RecordBatch) {
        self.names = b
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect();
        let logical = b.schema().index_of("v18_type").ok().map(|i| {
            (
                i,
                parquet_variant_compute::VariantArray::try_new(b.column(i).as_ref())
                    .expect("user-visible Variant"),
            )
        });
        self.rows.extend((0..b.num_rows()).map(|r| {
            b.columns()
                .iter()
                .enumerate()
                .map(|(i, c)| {
                    if let Some((index, variant)) = &logical
                        && i == *index
                        && !c.is_null(r)
                    {
                        return Some(format!("{:?}", variant.value(r)));
                    }
                    (!c.is_null(r))
                        .then(|| arrow_cast::display::array_value_to_string(c, r).unwrap())
                })
                .collect()
        }));
    }

    pub fn summary(&self) -> String {
        let digest = Sha256::digest(serde_json::to_vec(&(&self.names, &self.rows)).unwrap());
        format!(
            "rows={} sha256={digest:x} columns={:?}",
            self.rows.len(),
            self.names
        )
    }

    pub fn preview(&self) -> String {
        let count = if self.rows.len() > 50 {
            20
        } else {
            self.rows.len()
        };
        format!("{} {:?}", self.summary(), &self.rows[..count])
    }

    pub fn diff(&self, expected: &Self) -> String {
        (0..self.rows.len().max(expected.rows.len()))
            .filter(|i| self.rows.get(*i) != expected.rows.get(*i))
            .take(50)
            .map(|i| {
                format!(
                    "row {i}: {:?} expected {:?}",
                    self.rows.get(i),
                    expected.rows.get(i)
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    }
}
pub(super) async fn schema(table: &WriteTable, name: Table) -> Result<SchemaRef> {
    for limit in [0, 1] {
        let mut cursor = table
            .query(QueryRequest::new(format!(
                "SELECT * FROM {} LIMIT {limit}",
                name.name()
            )))
            .await?;
        let mut schema = None;
        while let Some(batch) = cursor.next().await? {
            schema = Some(batch.schema());
        }
        if let Some(s) = schema {
            return Ok(s);
        }
    }
    Err("query cursor returned no schema-bearing batch".into())
}
pub(super) async fn actual(table: &WriteTable, req: QueryRequest) -> (Output, Option<EngineError>) {
    let mut out = Output::default();
    let run = async {
        let mut cursor = table.query(req).await?;
        while let Some(b) = cursor.next().await? {
            out.append(&b);
        }
        Ok::<_, EngineError>(())
    }
    .await;
    (out, run.err())
}
pub(super) fn context(
    name: Table,
    schema: SchemaRef,
    state: &model::Snapshot,
) -> Result<SessionContext> {
    let ctx = SessionContext::new();
    for udf in query::sql_functions() {
        ctx.register_udf(udf);
    }
    // The reference planner uses Arrow's decimal extraction kernel independently
    // of the engine's SQL target-type whitelist.
    for (key, path, p, s) in DECIMAL_EXPRESSIONS {
        use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
        let ty = DataType::Decimal128(p, s);
        let variant = storage::variant_field("value", true);
        ctx.register_udf(create_udf(
            key,
            vec![variant.data_type().clone()],
            ty.clone(),
            Volatility::Immutable,
            Arc::new(move |args| {
                let a = args[0].to_array(match &args[0] {
                    ColumnarValue::Array(a) => a.len(),
                    _ => 1,
                })?;
                let mut parsed = parquet_variant::VariantPath::default();
                if !path.is_empty() {
                    parsed.push(path);
                }
                let target = Arc::new(arrow_schema::Field::new("result", ty.clone(), true));
                let options = parquet_variant_compute::GetOptions::new_with_path(parsed)
                    .with_as_type(Some(target));
                Ok(ColumnarValue::Array(parquet_variant_compute::variant_get(
                    &a, options,
                )?))
            }),
        ));
    }
    let batch = model::batch(schema.clone(), state);
    ctx.register_table(
        name.name(),
        Arc::new(MemTable::try_new(schema, vec![vec![batch]])?),
    )?;
    Ok(ctx)
}
const DECIMAL_EXPRESSIONS: [(&str, &str, u8, i8); 4] = [
    ("reference_voltage", "voltage", 12, 2),
    ("reference_decimal", "", 38, 2),
    ("reference_root_price", "", 18, 4),
    ("reference_price", "price", 18, 4),
];
pub(super) async fn expected(ctx: &SessionContext, req: &QueryRequest) -> Result<Output> {
    let params = req
        .params
        .iter()
        .map(|a| ScalarValue::try_from_array(a, 0))
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let mut sql = req.sql.clone();
    if sql.contains("'DECIMAL(") {
        for (name, path, p, s) in DECIMAL_EXPRESSIONS {
            let path = if path.is_empty() {
                "$".to_owned()
            } else {
                format!("$.{path}")
            };
            sql = sql.replace(
                &format!("variant_get(value,'{path}','DECIMAL({p},{s})')"),
                &format!("{name}(value)"),
            );
        }
    }
    let frame = ctx.sql(&sql).await?.with_param_values(params)?;
    if let Some(output) = struct_order::expected(ctx, &sql, frame.schema()).await? {
        return Ok(output);
    }
    let mut output = Output::default();
    for b in frame.collect().await? {
        output.append(&b);
    }
    Ok(output)
}
