//! SQL `DataType` to KivoDB `ColumnSpec` mapping.

use std::collections::BTreeMap;

use datafusion::sql::sqlparser::ast::{
    ArrayElemTypeDef, DataType, ExactNumberInfo, Ident, ObjectName, ObjectNamePart, SqlOption,
    StructField, TimezoneInfo,
};

use crate::catalog::{CatalogError, ColumnSpec};
use crate::common::config::SchemaLimits;

/// Parsed SQL column type before deciding how a top-level `value` column binds.
#[derive(Clone, Debug)]
pub(super) enum ParsedType {
    /// Reserved `DYNAMIC` type, valid only on the top-level `value` column.
    Dynamic,
    /// Any concrete KivoDB column specification (scalar, decimal, json, struct, list).
    Column(ColumnSpec),
}

/// Convert a SQL data type AST node into a KivoDB `ParsedType`.
pub(super) fn parse_column_type(
    data_type: &DataType,
    nullable: bool,
    depth: usize,
    limits: &SchemaLimits,
) -> Result<ParsedType, CatalogError> {
    if depth >= limits.max_depth {
        return Err(CatalogError::InvalidInput(format!(
            "column type nesting exceeds maximum depth ({})",
            limits.max_depth
        )));
    }

    match data_type {
        DataType::Bool | DataType::Boolean => Ok(ParsedType::Column(simple("bool", nullable))),
        DataType::Int(None) | DataType::Integer(None) | DataType::Int4(None) | DataType::Int32 => {
            Ok(ParsedType::Column(simple("int32", nullable)))
        }
        DataType::Int(Some(_)) | DataType::Integer(Some(_)) | DataType::Int4(Some(_)) => Err(
            CatalogError::Unsupported("integer display width parameters are not supported".into()),
        ),
        DataType::BigInt(None) | DataType::Int8(None) | DataType::Int64 => {
            Ok(ParsedType::Column(simple("int64", nullable)))
        }
        DataType::BigInt(Some(_)) | DataType::Int8(Some(_)) => Err(CatalogError::Unsupported(
            "BIGINT display width parameters are not supported".into(),
        )),
        DataType::BigIntUnsigned(None) | DataType::UInt64 | DataType::UBigInt => {
            Ok(ParsedType::Column(simple("uint64", nullable)))
        }
        DataType::BigIntUnsigned(Some(_)) => Err(CatalogError::Unsupported(
            "BIGINT UNSIGNED display width parameters are not supported".into(),
        )),
        DataType::Double(ExactNumberInfo::None)
        | DataType::DoublePrecision
        | DataType::Float8
        | DataType::Float64 => Ok(ParsedType::Column(simple("float64", nullable))),
        DataType::Double(_) => Err(CatalogError::Unsupported(
            "DOUBLE precision parameters are not supported".into(),
        )),
        DataType::Varchar(None)
        | DataType::CharVarying(None)
        | DataType::Text
        | DataType::String(None) => Ok(ParsedType::Column(simple("utf8", nullable))),
        DataType::Varchar(Some(_)) | DataType::CharVarying(Some(_)) | DataType::String(Some(_)) => {
            Err(CatalogError::Unsupported(
                "string length limits (e.g. VARCHAR(n)) are not supported; use VARCHAR or TEXT"
                    .into(),
            ))
        }
        DataType::Binary(None)
        | DataType::Varbinary(None)
        | DataType::Bytea
        | DataType::Blob(None) => Ok(ParsedType::Column(simple("binary", nullable))),
        DataType::Binary(Some(_)) | DataType::Varbinary(Some(_)) | DataType::Blob(Some(_)) => {
            Err(CatalogError::Unsupported(
                "fixed or bounded binary lengths are not supported; use BINARY or VARBINARY".into(),
            ))
        }
        DataType::Timestamp(precision, timezone) => {
            parse_timestamp(*precision, *timezone, nullable)
        }
        DataType::Decimal(info) | DataType::Numeric(info) => parse_decimal(info, nullable),
        DataType::JSON => Ok(ParsedType::Column(simple("json", nullable))),
        DataType::Struct(fields, _) => {
            let children = parse_struct_fields(fields, depth + 1, limits)?;
            Ok(ParsedType::Column(ColumnSpec {
                type_name: "struct".into(),
                nullable,
                fields: children,
                ..ColumnSpec::default()
            }))
        }
        DataType::Array(elem_def) => parse_array(elem_def, nullable, depth + 1, limits),
        DataType::Custom(name, modifiers) => parse_custom(name, modifiers, nullable, depth),
        other => Err(CatalogError::Unsupported(format!(
            "unsupported SQL column type `{other}`"
        ))),
    }
}

fn simple(type_name: &str, nullable: bool) -> ColumnSpec {
    ColumnSpec {
        type_name: type_name.into(),
        nullable,
        ..ColumnSpec::default()
    }
}

fn parse_timestamp(
    precision: Option<u64>,
    timezone: TimezoneInfo,
    nullable: bool,
) -> Result<ParsedType, CatalogError> {
    if !matches!(precision, None | Some(6)) {
        return Err(CatalogError::Unsupported(format!(
            "TIMESTAMP precision {} is not supported; KivoDB timestamps are UTC microseconds",
            precision.unwrap_or_default()
        )));
    }
    match timezone {
        TimezoneInfo::None | TimezoneInfo::WithTimeZone | TimezoneInfo::Tz => {
            Ok(ParsedType::Column(simple("timestamp_us_utc", nullable)))
        }
        TimezoneInfo::WithoutTimeZone => Err(CatalogError::Unsupported(
            "TIMESTAMP WITHOUT TIME ZONE is not supported; KivoDB timestamps are UTC microseconds"
                .into(),
        )),
    }
}

fn parse_decimal(info: &ExactNumberInfo, nullable: bool) -> Result<ParsedType, CatalogError> {
    let (precision, scale) = match info {
        ExactNumberInfo::PrecisionAndScale(precision, scale) => {
            let precision = u8::try_from(*precision).map_err(|_| {
                CatalogError::InvalidInput(format!("decimal precision `{precision}` out of range"))
            })?;
            let scale = u8::try_from(*scale).map_err(|_| {
                CatalogError::InvalidInput(format!("decimal scale `{scale}` out of range"))
            })?;
            (precision, scale)
        }
        ExactNumberInfo::Precision(precision) => {
            let precision = u8::try_from(*precision).map_err(|_| {
                CatalogError::InvalidInput(format!("decimal precision `{precision}` out of range"))
            })?;
            (precision, 0)
        }
        ExactNumberInfo::None => {
            return Err(CatalogError::InvalidInput(
                "DECIMAL requires explicit precision, e.g. DECIMAL(12, 2)".into(),
            ));
        }
    };
    Ok(ParsedType::Column(ColumnSpec {
        type_name: "decimal".into(),
        nullable,
        precision,
        scale,
        ..ColumnSpec::default()
    }))
}

fn parse_struct_fields(
    fields: &[StructField],
    depth: usize,
    limits: &SchemaLimits,
) -> Result<BTreeMap<String, ColumnSpec>, CatalogError> {
    if fields.is_empty() {
        return Err(CatalogError::InvalidInput(
            "STRUCT requires at least one named field".into(),
        ));
    }
    let mut children = BTreeMap::new();
    for field in fields {
        let Some(field_name) = &field.field_name else {
            return Err(CatalogError::InvalidInput(
                "STRUCT fields must be explicitly named".into(),
            ));
        };
        let normalized_name = normalized_ident(field_name)?;
        let nullable = parse_struct_field_nullability(&field.options)?;
        let spec = match parse_column_type(&field.field_type, nullable, depth, limits)? {
            ParsedType::Dynamic => {
                return Err(CatalogError::InvalidInput(
                    "DYNAMIC type is reserved for the top-level `value` column".into(),
                ));
            }
            ParsedType::Column(spec) => spec,
        };
        if children.insert(normalized_name, spec).is_some() {
            return Err(CatalogError::InvalidInput(format!(
                "duplicate STRUCT field `{}`",
                field_name.value
            )));
        }
    }
    Ok(children)
}

fn parse_struct_field_nullability(options: &Option<Vec<SqlOption>>) -> Result<bool, CatalogError> {
    if let Some(options) = options
        && !options.is_empty()
    {
        return Err(CatalogError::Unsupported(format!(
            "unsupported STRUCT field option `{}`",
            options[0]
        )));
    }
    // Standard SQL default: struct fields without NOT NULL are nullable.
    Ok(true)
}

fn parse_array(
    elem_def: &ArrayElemTypeDef,
    nullable: bool,
    depth: usize,
    limits: &SchemaLimits,
) -> Result<ParsedType, CatalogError> {
    let element_type = match elem_def {
        ArrayElemTypeDef::AngleBracket(inner)
        | ArrayElemTypeDef::Parenthesis(inner)
        | ArrayElemTypeDef::SquareBracket(inner, None) => inner.as_ref(),
        ArrayElemTypeDef::SquareBracket(_, Some(_)) => {
            return Err(CatalogError::Unsupported(
                "fixed-length ARRAY types are not supported".into(),
            ));
        }
        ArrayElemTypeDef::Qualified(_, _) => {
            return Err(CatalogError::Unsupported(
                "qualified ARRAY types are not supported".into(),
            ));
        }
        ArrayElemTypeDef::None => {
            return Err(CatalogError::InvalidInput(
                "ARRAY requires an element type, e.g. ARRAY<VARCHAR>".into(),
            ));
        }
    };
    let element = match parse_column_type(element_type, true, depth, limits)? {
        ParsedType::Dynamic => {
            return Err(CatalogError::InvalidInput(
                "DYNAMIC type is reserved for the top-level `value` column".into(),
            ));
        }
        ParsedType::Column(spec) => spec,
    };
    Ok(ParsedType::Column(ColumnSpec {
        type_name: "list".into(),
        nullable,
        element: Some(Box::new(element)),
        ..ColumnSpec::default()
    }))
}

fn parse_custom(
    name: &ObjectName,
    modifiers: &[String],
    nullable: bool,
    depth: usize,
) -> Result<ParsedType, CatalogError> {
    if name.0.len() != 1 {
        return Err(CatalogError::Unsupported(format!(
            "unsupported qualified SQL type `{name}`"
        )));
    }
    let Some(ObjectNamePart::Identifier(ident)) = name.0.first() else {
        return Err(CatalogError::Unsupported(format!(
            "unsupported SQL type `{name}`"
        )));
    };
    if !modifiers.is_empty() {
        return Err(CatalogError::Unsupported(format!(
            "type modifiers are not supported on `{name}`"
        )));
    }
    match ident.value.to_ascii_lowercase().as_str() {
        "dynamic" => {
            if depth != 0 {
                return Err(CatalogError::InvalidInput(
                    "DYNAMIC type is reserved for the top-level `value` column".into(),
                ));
            }
            Ok(ParsedType::Dynamic)
        }
        "utf8" => Ok(ParsedType::Column(simple("utf8", nullable))),
        "int32" => Ok(ParsedType::Column(simple("int32", nullable))),
        "int64" => Ok(ParsedType::Column(simple("int64", nullable))),
        "uint64" | "ubigint" => Ok(ParsedType::Column(simple("uint64", nullable))),
        "float64" => Ok(ParsedType::Column(simple("float64", nullable))),
        "timestamp_us_utc" | "timestamptz" => {
            Ok(ParsedType::Column(simple("timestamp_us_utc", nullable)))
        }
        _ => Err(CatalogError::Unsupported(format!(
            "unsupported SQL column type `{name}`"
        ))),
    }
}

pub(super) fn normalized_ident(ident: &Ident) -> Result<String, CatalogError> {
    let value = ident.value.to_ascii_lowercase();
    if value.is_empty() {
        return Err(CatalogError::InvalidInput("empty SQL identifier".into()));
    }
    Ok(value)
}
