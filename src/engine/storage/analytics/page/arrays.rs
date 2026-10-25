//! Internal typed Arrow construction. Cells never cross the codec boundary.
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, ListArray, StringArray, StructArray,
    UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_buffer::{NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field};

use super::super::FormatError;

#[derive(Clone, Debug)]
pub(crate) enum Cell {
    Null,
    U(u64),
    Bytes(Vec<u8>),
    Text(String),
    Fields(Vec<Cell>),
    List(Vec<Cell>),
}
impl Cell {
    pub(crate) fn u(&self) -> Result<u64, FormatError> {
        if let Self::U(v) = self {
            Ok(*v)
        } else {
            Err(bad())
        }
    }

    pub(crate) fn bytes(&self) -> Result<&[u8], FormatError> {
        if let Self::Bytes(v) = self {
            Ok(v)
        } else {
            Err(bad())
        }
    }

    pub(crate) fn text(&self) -> Result<&str, FormatError> {
        if let Self::Text(v) = self {
            Ok(v)
        } else {
            Err(bad())
        }
    }

    pub(crate) fn fields(&self) -> Result<&[Cell], FormatError> {
        if let Self::Fields(v) = self {
            Ok(v)
        } else {
            Err(bad())
        }
    }

    pub(crate) fn list(&self) -> Result<&[Cell], FormatError> {
        if let Self::List(v) = self {
            Ok(v)
        } else {
            Err(bad())
        }
    }
}
fn bad() -> FormatError {
    FormatError::Corruption("typed page field")
}
pub(crate) fn array(field: &Field, cells: &[Cell]) -> Result<ArrayRef, FormatError> {
    let valid: Vec<bool> = cells.iter().map(|v| !matches!(v, Cell::Null)).collect();
    let nulls = if valid.iter().all(|v| *v) {
        None
    } else {
        Some(NullBuffer::from(valid))
    };
    macro_rules! integers {
        ($ty:ty, $native:ty) => {{
            let values = cells
                .iter()
                .map(|c| match c {
                    Cell::Null => Ok(None),
                    Cell::U(v) => <$native>::try_from(*v).map(Some).map_err(|_| bad()),
                    _ => Err(bad()),
                })
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(<$ty>::from(values)) as ArrayRef
        }};
    }
    Ok(match field.data_type() {
        DataType::UInt8 => integers!(UInt8Array, u8),
        DataType::UInt16 => integers!(UInt16Array, u16),
        DataType::UInt32 => integers!(UInt32Array, u32),
        DataType::UInt64 => integers!(UInt64Array, u64),
        DataType::Binary => Arc::new(BinaryArray::from(
            cells
                .iter()
                .map(|c| {
                    if matches!(c, Cell::Null) {
                        Ok(None)
                    } else {
                        c.bytes().map(Some)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?,
        )),
        DataType::Utf8 => Arc::new(StringArray::from(
            cells
                .iter()
                .map(|c| {
                    if matches!(c, Cell::Null) {
                        Ok(None)
                    } else {
                        c.text().map(Some)
                    }
                })
                .collect::<Result<Vec<_>, _>>()?,
        )),
        DataType::FixedSizeBinary(n) => Arc::new(
            FixedSizeBinaryArray::try_from_sparse_iter_with_size(
                cells
                    .iter()
                    .map(|c| {
                        if matches!(c, Cell::Null) {
                            Ok(None)
                        } else {
                            c.bytes().map(Some)
                        }
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter(),
                *n,
            )
            .map_err(|_| bad())?,
        ),
        DataType::Struct(fields) => {
            let mut columns = Vec::new();
            for (i, f) in fields.iter().enumerate() {
                let values = cells
                    .iter()
                    .map(|c| match c {
                        Cell::Null => default_cell(f.data_type()),
                        Cell::Fields(v) => v.get(i).cloned().unwrap_or(Cell::Null),
                        _ => Cell::Null,
                    })
                    .collect::<Vec<_>>();
                columns.push(array(f, &values)?);
            }
            Arc::new(StructArray::try_new(fields.clone(), columns, nulls).map_err(|_| bad())?)
        }
        DataType::List(child) => {
            let mut offsets = vec![0i32];
            let mut values = Vec::new();
            for cell in cells {
                if !matches!(cell, Cell::Null) {
                    values.extend_from_slice(cell.list()?);
                }
                offsets.push(i32::try_from(values.len()).map_err(|_| bad())?);
            }
            Arc::new(
                ListArray::try_new(
                    child.clone(),
                    OffsetBuffer::new(ScalarBuffer::from(offsets)),
                    array(child, &values)?,
                    nulls,
                )
                .map_err(|_| bad())?,
            )
        }
        _ => return Err(FormatError::Unsupported("page array type")),
    })
}
fn default_cell(ty: &DataType) -> Cell {
    match ty {
        DataType::Struct(fs) => {
            Cell::Fields(fs.iter().map(|f| default_cell(f.data_type())).collect())
        }
        DataType::List(_) => Cell::List(vec![]),
        DataType::Utf8 => Cell::Text(String::new()),
        DataType::Binary => Cell::Bytes(vec![]),
        DataType::FixedSizeBinary(n) => Cell::Bytes(vec![0; *n as usize]),
        _ => Cell::U(0),
    }
}
pub(crate) fn cell(array: &dyn Array, row: usize) -> Result<Cell, FormatError> {
    if array.is_null(row) {
        return Ok(Cell::Null);
    }
    macro_rules! down {
        ($ty:ty) => {
            array.as_any().downcast_ref::<$ty>().ok_or_else(bad)?
        };
    }
    Ok(match array.data_type() {
        DataType::UInt8 => Cell::U(u64::from(down!(UInt8Array).value(row))),
        DataType::UInt16 => Cell::U(u64::from(down!(UInt16Array).value(row))),
        DataType::UInt32 => Cell::U(u64::from(down!(UInt32Array).value(row))),
        DataType::UInt64 => Cell::U(down!(UInt64Array).value(row)),
        DataType::Binary => Cell::Bytes(down!(BinaryArray).value(row).to_vec()),
        DataType::Utf8 => Cell::Text(down!(StringArray).value(row).to_owned()),
        DataType::FixedSizeBinary(_) => {
            Cell::Bytes(down!(FixedSizeBinaryArray).value(row).to_vec())
        }
        DataType::Struct(_) => Cell::Fields(
            down!(StructArray)
                .columns()
                .iter()
                .map(|a| cell(a.as_ref(), row))
                .collect::<Result<_, _>>()?,
        ),
        DataType::List(_) => {
            let a = down!(ListArray).value(row);
            Cell::List(
                (0..a.len())
                    .map(|i| cell(a.as_ref(), i))
                    .collect::<Result<_, _>>()?,
            )
        }
        _ => return Err(FormatError::Unsupported("page array type")),
    })
}
