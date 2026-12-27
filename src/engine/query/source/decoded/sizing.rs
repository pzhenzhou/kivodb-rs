//! Bound variable-width conversion from encoded lengths. Only numeric metadata is
//! materialized before the one payload conversion.
use arrow_array::{Array, BinaryViewArray, StringViewArray, UInt64Array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::filter::FilterArraySlotsExt;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::arrays::varbin::VarBinArraySlotsExt;
use vortex::array::arrays::{Constant, Dict, Filter, FilterArray, Struct, VarBin, VarBinView};
use vortex::array::{ArrayRef as Encoded, ExecutionCtx, IntoArray};
use vortex::arrow::ExecuteArrowExt;
use vortex::encodings::fsst::{FSST, FSSTArraySlotsExt};
use vortex::layout::arrays::shared::{Shared, SharedArrayExt};
#[cfg(test)]
use vortex::session::VortexSession;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::error::from_vortex;

/// Estimate the Arrow nodes separately from the encoded payload. Struct children
/// share a row count. List payload statistics cover variable child lengths,
/// so only charge their fixed headers here.
pub(in crate::query::source) fn conversion_space(target: &DataType, rows: usize) -> Option<usize> {
    use arrow_array::{BinaryArray, BooleanArray, StringArray, StructArray};
    use arrow_buffer::bit_util::round_upto_multiple_of_64;

    let validity = round_upto_multiple_of_64(rows.div_ceil(8));
    let buffer = |count: usize, width| {
        let bytes = count.checked_mul(width)?;
        bytes.checked_next_multiple_of(round_upto_multiple_of_64(1))
    };
    let storage = match target {
        DataType::Struct(fields) => fields
            .iter()
            .try_fold(size_of::<StructArray>(), |size, field| {
                size.checked_add(conversion_space(field.data_type(), rows)?)
            })?,
        DataType::Utf8 | DataType::Binary => {
            let header = if *target == DataType::Utf8 {
                size_of::<StringArray>()
            } else {
                size_of::<BinaryArray>()
            };
            // A Vortex byte view can coexist with the Arrow offsets during export.
            header
                .checked_add(buffer(rows.checked_add(1)?, size_of::<i32>())?)?
                .checked_add(buffer(rows, size_of::<u128>())?)?
        }
        DataType::Utf8View | DataType::BinaryView => {
            let header = if *target == DataType::Utf8View {
                size_of::<StringViewArray>()
            } else {
                size_of::<BinaryViewArray>()
            };
            header.checked_add(buffer(rows, size_of::<u128>())?)?
        }
        DataType::List(child) => size_of::<arrow_array::ListArray>()
            .checked_add(buffer(rows.checked_add(1)?, size_of::<i32>())?)?
            .checked_add(conversion_space(child.data_type(), 0)?)?,
        DataType::Boolean => size_of::<BooleanArray>().checked_add(validity)?,
        // PrimitiveArray stores a ScalarBuffer regardless of scalar width.
        _ => size_of::<UInt64Array>().checked_add(buffer(rows, target.primitive_width()?)?)?,
    };
    storage.checked_add(validity)
}

// Only variable-width sizing inspects offsets, masks and dictionary codes.
pub(in crate::query::source) fn metadata_space(target: &DataType, rows: usize) -> usize {
    if target.primitive_width().is_some() || target == &DataType::Boolean {
        1024
    } else {
        rows * 96 + 1024
    }
}

pub(in crate::query::source) fn payload(
    array: &Encoded,
    target: &DataType,
    ctx: &mut ExecutionCtx,
) -> Result<Option<usize>, EngineError> {
    // Full-block promotion budgets already include headers and owned copies.
    // Prefer the whole-array statistic here. Per-child dictionary bounds
    // deliberately overestimate storage shared by the selected rows.
    if matches!(
        target,
        DataType::Struct(_) | DataType::Binary | DataType::BinaryView
    ) && let Some(size) = array.statistics().compute_uncompressed_size_in_bytes(ctx)
    {
        return Ok(Some(size));
    }
    measure(array, target, ctx, false)
}

fn measure(
    array: &Encoded,
    target: &DataType,
    ctx: &mut ExecutionCtx,
    exact: bool,
) -> Result<Option<usize>, EngineError> {
    if let Some(shared) = array.as_opt::<Shared>() {
        return measure(shared.current_array_ref(), target, ctx, exact);
    }
    match target {
        DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
            if exact
                && let Some(dict) = array.as_opt::<Dict>()
                && dict.values().len() > crate::query::snapshot::BLOCK_ROWS
            {
                return selected_dictionary(array, ctx);
            }
            let bytes = lengths(array, ctx)?.map(|(_, sum)| sum);
            if bytes.is_none()
                && (exact || matches!(target, DataType::Binary | DataType::BinaryView))
            {
                return Ok(array.statistics().compute_uncompressed_size_in_bytes(ctx));
            }
            Ok(bytes)
        }
        DataType::Struct(fields) if array.is::<Struct>() => {
            let record = array.as_opt::<Struct>().expect("struct encoding");
            if record.iter_unmasked_fields().count() != fields.len() {
                return Err(failure::corrupt("struct field count"));
            }
            // The caller reserves staging for the outer array. Each nested
            // child also needs validity, offsets or views, and an Arrow header.
            let mut bytes = array.len().div_ceil(8);
            for (child, field) in record.iter_unmasked_fields().zip(fields) {
                let Some(size) = measure(child, field.data_type(), ctx, exact)? else {
                    return Ok(array.statistics().compute_uncompressed_size_in_bytes(ctx));
                };
                bytes = bytes
                    .saturating_add(size)
                    .saturating_add(1024)
                    .saturating_add(child.len().saturating_mul(17));
            }
            Ok(Some(bytes))
        }
        DataType::Struct(_) | DataType::List(_) | DataType::LargeList(_) => {
            Ok(array.statistics().compute_uncompressed_size_in_bytes(ctx))
        }
        _ => Ok(Some(
            array
                .len()
                .saturating_mul(target.primitive_width().unwrap_or(1)),
        )),
    }
}

pub(super) fn exact_payload(
    array: &Encoded,
    target: &DataType,
    ctx: &mut ExecutionCtx,
) -> Result<Option<usize>, EngineError> {
    measure(array, target, ctx, true)
}

/// Charge the dictionary backing and the payload of the selected codes. Inspect only
/// materialized view headers; expanding a large compressed dictionary to size it
/// would require a reservation before its size was known.
fn selected_dictionary(
    array: &Encoded,
    ctx: &mut ExecutionCtx,
) -> Result<Option<usize>, EngineError> {
    let dict = array.as_opt::<Dict>().expect("dictionary encoding");
    let Some(values) = dict.values().as_opt::<VarBinView>() else {
        return Ok(None);
    };
    if !dict.values().is_host() || array.len() > crate::query::snapshot::BLOCK_ROWS {
        return Ok(None);
    }
    let codes = dict
        .codes()
        .clone()
        .execute_arrow(None, ctx)
        .map_err(from_vortex)?;
    let codes = arrow_cast::cast(&codes, &DataType::UInt64).map_err(failure::corrupt)?;
    let codes = codes
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("UInt64 cast");
    let mut bytes = usize::try_from(dict.values().nbytes()).map_err(failure::corrupt)?;
    for code in codes.iter().flatten() {
        let index = usize::try_from(code).map_err(failure::corrupt)?;
        let view = values
            .views()
            .get(index)
            .ok_or_else(|| failure::corrupt("dictionary code outside values"))?;
        bytes = bytes.saturating_add(view.len() as usize);
    }
    Ok(Some(bytes))
}

fn lengths(array: &Encoded, ctx: &mut ExecutionCtx) -> Result<Option<(usize, usize)>, EngineError> {
    if let Some(shared) = array.as_opt::<Shared>() {
        return lengths(shared.current_array_ref(), ctx);
    }
    if let Some(values) = array.as_opt::<Constant>() {
        let width = if let Some(binary) = values.scalar().as_binary_opt() {
            binary.len()
        } else {
            values.scalar().as_utf8().len()
        }
        .unwrap_or(0);
        return Ok(Some((width, width.saturating_mul(array.len()))));
    }
    if let Some(values) = array.as_opt::<VarBinView>() {
        return Ok(Some(sizes(
            values.views().iter().map(|view| view.len() as usize),
        )));
    }
    if let Some(dict) = array.as_opt::<Dict>() {
        if dict.values().len() > crate::query::snapshot::BLOCK_ROWS {
            return Ok(None);
        }
        return Ok(lengths(dict.values(), ctx)?.map(|(max, dictionary)| {
            (
                max,
                dictionary.saturating_add(max.saturating_mul(array.len())),
            )
        }));
    }
    // A sparse Vortex projection can keep its selection outside FSST.
    // Apply that same mask to numeric lengths, without expanding any strings.
    let numeric = if let Some(filter) = array.as_opt::<Filter>()
        && let Some(fsst) = filter.child().as_opt::<FSST>()
    {
        FilterArray::new(
            fsst.uncompressed_lengths().clone(),
            filter.filter_mask().clone(),
        )
        .into_array()
    } else if let Some(fsst) = array.as_opt::<FSST>() {
        fsst.uncompressed_lengths().clone()
    } else if let Some(values) = array.as_opt::<VarBin>() {
        values.offsets().clone()
    } else {
        return Ok(None);
    };
    let values = numeric.execute_arrow(None, ctx).map_err(from_vortex)?;
    let values = arrow_cast::cast(&values, &DataType::UInt64).map_err(failure::corrupt)?;
    let values = values
        .as_any()
        .downcast_ref::<UInt64Array>()
        .expect("UInt64 cast");
    if array.is::<VarBin>() {
        Ok(Some(sizes(
            values
                .values()
                .windows(2)
                .map(|pair| pair[1].saturating_sub(pair[0]) as usize),
        )))
    } else {
        Ok(Some(sizes(values.values().iter().map(|&len| len as usize))))
    }
}

fn sizes(lengths: impl Iterator<Item = usize>) -> (usize, usize) {
    lengths.fold((0, 0), |(max, sum), len| {
        (max.max(len), sum.saturating_add(len))
    })
}

pub(super) fn view_payload_bytes(data: &ArrayData) -> usize {
    match data.data_type() {
        DataType::Utf8View => StringViewArray::from(data.clone()).total_buffer_bytes_used(),
        DataType::BinaryView => BinaryViewArray::from(data.clone()).total_buffer_bytes_used(),
        _ => data.child_data().iter().fold(0usize, |bytes, child| {
            bytes.saturating_add(view_payload_bytes(child))
        }),
    }
}

#[cfg(test)]
#[test]
fn encoded_utf8_lengths_bound_the_single_arrow_export() {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, StringArray};
    use arrow_schema::Field;
    use vortex::VortexSessionDefault;
    use vortex::array::arrays::{
        ConstantArray, DictArray, PrimitiveArray, VarBinArray, VarBinViewArray,
    };
    use vortex::array::{IntoArray, VortexSessionExecute};
    use vortex::encodings::fsst::{fsst_compress, fsst_train_compressor};
    use vortex::scalar::Scalar;
    let session = VortexSession::default();
    let mut ctx = session.create_execution_ctx();
    let text = "twenty-seven UTF-8 bytes λ";
    let plain = VarBinArray::from_strs(vec![text; 128]).into_array();
    let view = VarBinViewArray::from_iter_str([text; 128]).into_array();
    let compressor = fsst_train_compressor(&plain, &mut ctx).unwrap();
    let fsst = fsst_compress(&plain, &compressor, &mut ctx)
        .unwrap()
        .into_array();
    let selected = FilterArray::new(
        fsst.clone(),
        vortex::mask::Mask::from_indices(128, [0, 16, 127]),
    )
    .into_array();
    assert_eq!(
        exact_payload(&selected, &DataType::Utf8, &mut ctx).unwrap(),
        Some(3 * text.len())
    );
    let dict = DictArray::new(
        PrimitiveArray::from_iter([0u8; 128]).into_array(),
        VarBinViewArray::from_iter_str([text]).into_array(),
    )
    .into_array();
    let constant = ConstantArray::new(Scalar::from(text), 128).into_array();
    for encoded in [fsst, dict, view, plain, constant] {
        let bound = payload(&encoded, &DataType::Utf8, &mut ctx)
            .unwrap()
            .unwrap();
        assert!(bound >= 128 * text.len());
        let arrow = encoded
            .execute_arrow(Some(&Field::new("s", DataType::Utf8, true)), &mut ctx)
            .unwrap();
        let expected: ArrayRef = Arc::new(StringArray::from(vec![text; 128]));
        assert_eq!(&arrow, &expected);
    }
}

#[test]
fn nested_binary_export_fits_exact_staging() {
    use arrow_schema::Field;
    use vortex::VortexSessionDefault;
    use vortex::array::arrays::{
        ConstantArray, DictArray, PrimitiveArray, StructArray, VarBinArray, VarBinViewArray,
    };
    use vortex::array::{IntoArray, VortexSessionExecute};
    use vortex::dtype::Nullability;
    use vortex::scalar::Scalar;
    let session = VortexSession::default();
    let ctx = &mut session.create_execution_ctx();
    let bytes = &[42u8; 257][..];
    let view = VarBinViewArray::from_iter_bin([bytes; 128]).into_array();
    let plain = VarBinArray::from_bytes(vec![bytes; 128]).into_array();
    let constant = ConstantArray::new(
        Scalar::binary(bytes.to_vec(), Nullability::NonNullable),
        128,
    )
    .into_array();
    let dict = DictArray::new(
        PrimitiveArray::from_iter([0u8; 128]).into_array(),
        VarBinViewArray::from_iter_bin([bytes]).into_array(),
    )
    .into_array();
    for encoded in [view, plain, constant, dict] {
        for dtype in [DataType::Binary, DataType::BinaryView] {
            let field = Field::new("value", dtype.clone(), false);
            let root = StructArray::from_fields(&[("value", encoded.clone())])
                .unwrap()
                .into_array();
            let nested = Field::new(
                "dynamic",
                DataType::Struct(vec![field.clone()].into()),
                false,
            );
            for (input, target) in [(&encoded, &field), (&root, &nested)] {
                let bound = exact_payload(input, target.data_type(), ctx)
                    .unwrap()
                    .unwrap();
                assert!(bound >= bytes.len() * 128);
                let exported = input.clone().execute_arrow(Some(target), ctx).unwrap();
                assert!(input.len() * 96 + 1024 + 4 * bound >= exported.get_array_memory_size());
            }
        }
    }
}
