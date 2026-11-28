//! Keep the heap threshold and the final sort on the same total order.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float16Type, Float32Type, Float64Type, UInt64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, SortOptions};
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::common::{Result, internal_err};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::functions::utils::make_scalar_function;
use datafusion::logical_expr::expr::Sort;
use datafusion::logical_expr::{Volatility, create_udf};

pub(super) fn expand(mut key: Sort, ty: DataType, keys: &mut Vec<Sort>) -> Result<bool> {
    match ty {
        DataType::Struct(ref fields)
            if !key.expr.is_volatile() && fields.iter().all(|f| !f.data_type().is_nested()) =>
        {
            // A NULL parent and a valid struct with all NULL fields are distinct.
            keys.push(key.expr.clone().is_null().sort(!key.nulls_first, false));
            for field in fields {
                // get_field returns the physical child array. Mask child values
                // beneath a NULL parent before later keys (including id) break ties.
                let child = datafusion::logical_expr::when(
                    key.expr.clone().is_not_null(),
                    get_field(key.expr.clone(), field.name().as_str()),
                )
                .end()?
                .sort(key.asc, key.nulls_first);
                expand(child, field.data_type().clone(), keys)?;
            }
        }
        DataType::Struct(_) => {
            // Keep nested and volatile expressions as one key. Encoding the entire
            // value preserves parent validity without duplicating the expression.
            let options = SortOptions {
                descending: !key.asc,
                nulls_first: key.nulls_first,
            };
            let converter =
                RowConverter::new(vec![SortField::new_with_options(ty.clone(), options)])?;
            let fun = create_udf(
                "kivodb_struct_order_key",
                vec![ty],
                DataType::Binary,
                Volatility::Immutable,
                Arc::new(make_scalar_function(
                    move |args| {
                        Ok(
                            Arc::new(converter.convert_columns(args)?.try_into_binary()?)
                                as ArrayRef,
                        )
                    },
                    vec![],
                )),
            );
            keys.push(fun.call(vec![key.expr]).sort(true, false));
        }
        DataType::Float16 | DataType::Float32 | DataType::Float64 => {
            let fun = create_udf(
                "kivodb_float_order_key",
                vec![ty],
                DataType::UInt64,
                Volatility::Immutable,
                Arc::new(make_scalar_function(float_keys, vec![])),
            );
            key.expr = fun.call(vec![key.expr]);
            keys.push(key);
        }
        _ => {
            keys.push(key);
            return Ok(false);
        }
    }
    Ok(true)
}

fn float_keys(args: &[ArrayRef]) -> Result<ArrayRef> {
    // IEEE total order on the raw bits preserves signed zero and NaN payloads.
    let ordered = |bits: u64| {
        if (bits >> 63) == 1 {
            !bits
        } else {
            bits ^ (1 << 63)
        }
    };
    let array = &args[0];
    let keys = match array.data_type() {
        DataType::Float16 => array
            .as_primitive::<Float16Type>()
            .unary::<_, UInt64Type>(|v| ordered(u64::from(v.to_bits()) << 48)),
        DataType::Float32 => array
            .as_primitive::<Float32Type>()
            .unary::<_, UInt64Type>(|v| ordered(u64::from(v.to_bits()) << 32)),
        DataType::Float64 => array
            .as_primitive::<Float64Type>()
            .unary::<_, UInt64Type>(|v| ordered(v.to_bits())),
        other => return internal_err!("expected a floating-point sort key, got {other}"),
    };
    Ok(Arc::new(keys))
}
