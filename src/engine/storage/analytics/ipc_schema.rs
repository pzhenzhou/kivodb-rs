//! Validate a bounded IPC schema before Arrow materializes its types.
use std::collections::BTreeSet;

use arrow_schema::{DataType, Field, Schema, TimeUnit};

use crate::api::EngineError;
use crate::checkpoint;

// Compare against the fixed expected schema before Arrow converts any fields.
// Recursion follows the trusted schema, so a hostile footer cannot add depth.
pub(crate) fn check_schema(
    actual: arrow_ipc::Schema<'_>,
    expected: &Schema,
) -> Result<(), EngineError> {
    if actual.endianness() != arrow_ipc::Endianness::Little {
        return Err(checkpoint::corrupt("GC schema endianness"));
    }
    let fields = actual
        .fields()
        .ok_or_else(|| checkpoint::corrupt("GC schema fields"))?;
    if fields.len() != expected.fields().len() {
        return Err(checkpoint::corrupt("GC schema field count"));
    }
    for (actual, expected) in fields.iter().zip(expected.fields()) {
        check_field(actual, expected)?;
    }
    let metadata = actual
        .custom_metadata()
        .ok_or_else(|| checkpoint::corrupt("GC schema metadata"))?;
    if metadata.len() != expected.metadata().len() {
        return Err(checkpoint::corrupt("GC schema metadata count"));
    }
    let mut seen = BTreeSet::new();
    for item in metadata {
        let key = item
            .key()
            .ok_or_else(|| checkpoint::corrupt("GC schema metadata key"))?;
        if !seen.insert(key) || expected.metadata().get(key).map(String::as_str) != item.value() {
            return Err(checkpoint::corrupt("GC schema metadata binding"));
        }
    }
    Ok(())
}
fn check_field(actual: arrow_ipc::Field<'_>, expected: &Field) -> Result<(), EngineError> {
    let bad = || checkpoint::corrupt("GC schema field binding");
    if actual.name() != Some(expected.name().as_str())
        || actual.nullable() != expected.is_nullable()
        || actual.dictionary().is_some()
        || actual
            .custom_metadata()
            .is_some_and(|metadata| !metadata.is_empty())
    {
        return Err(bad());
    }
    if let DataType::List(field) = expected.data_type() {
        let children = actual.children().ok_or_else(bad)?;
        if actual.type_type() != arrow_ipc::Type::List || children.len() != 1 {
            return Err(bad());
        }
        return check_field(children.get(0), field);
    }
    let children = match expected.data_type() {
        DataType::Struct(fields) if actual.type_type() == arrow_ipc::Type::Struct_ => Some(fields),
        DataType::Boolean if actual.type_type() == arrow_ipc::Type::Bool => None,
        DataType::Binary if actual.type_type() == arrow_ipc::Type::Binary => None,
        DataType::Utf8 if actual.type_type() == arrow_ipc::Type::Utf8 => None,
        DataType::FixedSizeBinary(width)
            if actual
                .type_as_fixed_size_binary()
                .is_some_and(|value| value.byteWidth() == *width) =>
        {
            None
        }
        DataType::Timestamp(unit, timezone) => {
            let unit = match unit {
                TimeUnit::Second => arrow_ipc::TimeUnit::SECOND,
                TimeUnit::Millisecond => arrow_ipc::TimeUnit::MILLISECOND,
                TimeUnit::Microsecond => arrow_ipc::TimeUnit::MICROSECOND,
                TimeUnit::Nanosecond => arrow_ipc::TimeUnit::NANOSECOND,
            };
            if !actual.type_as_timestamp().is_some_and(|value| {
                value.unit() == unit && value.timezone() == timezone.as_deref()
            }) {
                return Err(bad());
            }
            None
        }
        DataType::Decimal128(precision, scale) => {
            if !actual.type_as_decimal().is_some_and(|value| {
                value.bitWidth() == 128
                    && value.precision() == i32::from(*precision)
                    && value.scale() == i32::from(*scale)
            }) {
                return Err(bad());
            }
            None
        }
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => {
            let width = match expected.data_type() {
                DataType::UInt8 | DataType::Int8 => 8,
                DataType::UInt16 | DataType::Int16 => 16,
                DataType::UInt32 | DataType::Int32 => 32,
                _ => 64,
            };
            if !actual.type_as_int().is_some_and(|value| {
                value.is_signed()
                    == matches!(
                        expected.data_type(),
                        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
                    )
                    && value.bitWidth() == width
            }) {
                return Err(bad());
            }
            None
        }
        _ => return Err(bad()),
    };
    let count = children.map_or(0, |fields| fields.len());
    if actual.children().map_or(0, |fields| fields.len()) != count {
        return Err(bad());
    }
    if let (Some(actual), Some(expected)) = (actual.children(), children) {
        for (actual, expected) in actual.iter().zip(expected) {
            check_field(actual, expected)?;
        }
    }
    Ok(())
}
