//! Literal ordering oracle for the readings struct. The model supplies unsorted rows.
use std::cmp::Ordering;
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, StructArray, UInt64Array,
};
use datafusion::common::DFSchema;
use datafusion::prelude::SessionContext;

use super::{Output, Result};

fn nullable<T>(
    left: Option<T>,
    right: Option<T>,
    first: bool,
    cmp: impl FnOnce(T, T) -> Ordering,
) -> Ordering {
    match (left, right) {
        (Some(a), Some(b)) => cmp(a, b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) if first => Ordering::Less,
        (Some(_), None) if !first => Ordering::Less,
        _ => Ordering::Greater,
    }
}

pub(super) async fn expected(
    ctx: &SessionContext,
    sql: &str,
    schema: &DFSchema,
) -> Result<Option<Output>> {
    let aggregate = sql
        == "SELECT count(value.loc),count(DISTINCT value.loc),min(value.loc),max(value.loc) FROM readings";
    let order = sql
        .strip_prefix("SELECT id,value.loc AS ordered_value FROM readings ORDER BY ordered_value ")
        .and_then(|s| s.strip_suffix(",id LIMIT 7 OFFSET 1"));
    let (descending, first) = match order {
        Some("ASC NULLS FIRST") => (false, true),
        Some("ASC NULLS LAST") => (false, false),
        None if aggregate => (false, false),
        Some("DESC NULLS FIRST") => (true, true),
        Some("DESC NULLS LAST") => (true, false),
        _ => return Ok(None),
    };
    let raw = ctx.sql("SELECT id,value.loc AS loc FROM readings").await?;
    let raw_schema = Arc::new(raw.schema().as_arrow().clone());
    let raw = arrow_select::concat::concat_batches(&raw_schema, &raw.collect().await?)?;
    let ids = raw
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or("expected readings.id Int64")?;
    let loc = raw
        .column(1)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or("expected readings.loc Struct")?;
    let lat = loc
        .column_by_name("lat")
        .and_then(|a| a.as_any().downcast_ref::<Float64Array>())
        .ok_or("expected loc.lat Float64")?;
    let zone = loc
        .column_by_name("zone")
        .and_then(|a| a.as_any().downcast_ref::<StringArray>())
        .ok_or("expected loc.zone Utf8")?;
    let compare = |a: usize, b: usize| {
        let ordered = |cmp: Ordering| if descending { cmp.reverse() } else { cmp };
        nullable(
            loc.is_valid(a).then_some(a),
            loc.is_valid(b).then_some(b),
            first,
            |a, b| {
                nullable(
                    lat.is_valid(a).then(|| lat.value(a)),
                    lat.is_valid(b).then(|| lat.value(b)),
                    first,
                    |x, y| ordered(x.total_cmp(&y)),
                )
                .then_with(|| {
                    nullable(
                        zone.is_valid(a).then(|| zone.value(a)),
                        zone.is_valid(b).then(|| zone.value(b)),
                        first,
                        |x, y| ordered(x.cmp(y)),
                    )
                })
            },
        )
    };
    let mut indices: Vec<_> = (0..raw.num_rows())
        .filter(|&i| !aggregate || loc.is_valid(i))
        .collect();
    indices.sort_unstable_by(|&a, &b| compare(a, b).then_with(|| ids.value(a).cmp(&ids.value(b))));
    let cols: Vec<ArrayRef> = if aggregate {
        let count = indices.len();
        indices.dedup_by(|a, b| compare(*a, *b).is_eq());
        let extremum = |index: Option<&usize>| {
            arrow_select::take::take(
                loc,
                &UInt64Array::from(vec![index.map(|&i| i as u64)]),
                None,
            )
        };
        vec![
            Arc::new(Int64Array::from(vec![i64::try_from(count)?])),
            Arc::new(Int64Array::from(vec![i64::try_from(indices.len())?])),
            extremum(indices.first())?,
            extremum(indices.last())?,
        ]
    } else {
        let slice =
            UInt64Array::from_iter_values(indices.into_iter().skip(1).take(7).map(|i| i as u64));
        vec![
            arrow_select::take::take(ids, &slice, None)?,
            arrow_select::take::take(loc, &slice, None)?,
        ]
    };
    let mut out = Output::default();
    out.append(&RecordBatch::try_new(
        Arc::new(schema.as_arrow().clone()),
        cols,
    )?);
    Ok(Some(out))
}
