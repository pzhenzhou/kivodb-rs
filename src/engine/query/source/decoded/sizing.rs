//! Bound UTF-8 conversion from encoded lengths. Only numeric metadata is
//! materialized before the one payload conversion.
use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, StringArray, StringViewArray, StructArray,
    UInt32Array, UInt64Array,
};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use vortex::array::arrays::dict::DictArraySlotsExt;
use vortex::array::arrays::varbin::VarBinArraySlotsExt;
use vortex::array::arrays::{Constant, Dict, VarBin, VarBinView};
use vortex::array::{ArrayRef as Encoded, ExecutionCtx};
use vortex::arrow::ArrowSessionExt;
use vortex::encodings::fsst::{FSST, FSSTArraySlotsExt};
use vortex::layout::arrays::shared::{Shared, SharedArrayExt};
use vortex::session::VortexSession;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::error::from_vortex;

pub(super) fn payload(
    array: &Encoded,
    target: &DataType,
    session: &VortexSession,
    ctx: &mut ExecutionCtx,
) -> Result<Option<usize>, EngineError> {
    match target {
        DataType::Utf8 | DataType::Utf8View => {
            Ok(lengths(array, session, ctx)?.map(|(_, sum)| sum))
        }
        DataType::Struct(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::Binary
        | DataType::BinaryView => Ok(array.statistics().compute_uncompressed_size_in_bytes(ctx)),
        _ => Ok(Some(
            array
                .len()
                .saturating_mul(target.primitive_width().unwrap_or(1)),
        )),
    }
}

fn lengths(
    array: &Encoded,
    session: &VortexSession,
    ctx: &mut ExecutionCtx,
) -> Result<Option<(usize, usize)>, EngineError> {
    if let Some(shared) = array.as_opt::<Shared>() {
        return lengths(shared.current_array_ref(), session, ctx);
    }
    if let Some(values) = array.as_opt::<Constant>() {
        let width = values.scalar().as_utf8().len().unwrap_or(0);
        return Ok(Some((width, width.saturating_mul(array.len()))));
    }
    if let Some(values) = array.as_opt::<VarBinView>() {
        return Ok(Some(sizes(
            values.views().iter().map(|view| view.len() as usize),
        )));
    }
    if let Some(dict) = array.as_opt::<Dict>() {
        if dict.values().len() > super::WINDOW {
            return Ok(None);
        }
        return Ok(
            lengths(dict.values(), session, ctx)?.map(|(max, dictionary)| {
                (
                    max,
                    dictionary.saturating_add(max.saturating_mul(array.len())),
                )
            }),
        );
    }
    let numeric = if let Some(fsst) = array.as_opt::<FSST>() {
        fsst.uncompressed_lengths().clone()
    } else if let Some(values) = array.as_opt::<VarBin>() {
        values.offsets().clone()
    } else {
        return Ok(None);
    };
    let values = session
        .arrow()
        .execute_arrow(numeric, None, ctx)
        .map_err(from_vortex)?;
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

pub(super) fn gather_bytes(array: &ArrayRef, indices: &UInt32Array) -> usize {
    let payload = if let Some(a) = array.as_any().downcast_ref::<StringViewArray>() {
        indices
            .values()
            .iter()
            .map(|&i| {
                if a.is_valid(i as usize) {
                    a.value(i as usize).len()
                } else {
                    0
                }
            })
            .sum::<usize>()
    } else if let Some(a) = array.as_any().downcast_ref::<BinaryViewArray>() {
        indices
            .values()
            .iter()
            .map(|&i| {
                if a.is_valid(i as usize) {
                    a.value(i as usize).len()
                } else {
                    0
                }
            })
            .sum::<usize>()
    } else if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
        indices
            .values()
            .iter()
            .map(|&i| a.value_length(i as usize) as usize)
            .sum::<usize>()
    } else if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
        indices
            .values()
            .iter()
            .map(|&i| a.value_length(i as usize) as usize)
            .sum::<usize>()
    } else if let Some(a) = array.as_any().downcast_ref::<StructArray>() {
        return a
            .columns()
            .iter()
            .fold(indices.len().div_ceil(8) + 1024, |n, child| {
                n.saturating_add(gather_bytes(child, indices))
            });
    } else if let Some(width) = array.data_type().primitive_width() {
        indices.len().saturating_mul(width)
    } else {
        // Unique indices visit ordinary list children at most once, but
        // several child views can alias one payload. Upstream gc copies each
        // referenced value, so allocation capacity alone is not a bound.
        return array
            .get_array_memory_size()
            .saturating_add(view_payload_bytes(&array.to_data()))
            .saturating_mul(4)
            .saturating_add(1024);
    };
    payload
        .saturating_add(indices.len().saturating_mul(24))
        .saturating_add(1024)
        .saturating_mul(2)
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
    let dict = DictArray::new(
        PrimitiveArray::from_iter([0u8; 128]).into_array(),
        VarBinViewArray::from_iter_str([text]).into_array(),
    )
    .into_array();
    let constant = ConstantArray::new(Scalar::from(text), 128).into_array();
    for encoded in [fsst, dict, view, plain, constant] {
        let bound = payload(&encoded, &DataType::Utf8, &session, &mut ctx)
            .unwrap()
            .unwrap();
        assert!(bound >= 128 * text.len());
        let arrow = session
            .arrow()
            .execute_arrow(
                encoded,
                Some(&Field::new("s", DataType::Utf8, true)),
                &mut ctx,
            )
            .unwrap();
        let expected: ArrayRef = Arc::new(StringArray::from(vec![text; 128]));
        assert_eq!(&arrow, &expected);
    }
}
