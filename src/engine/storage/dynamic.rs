//! Typed Arrow to self-contained unshredded Variant conversion.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::{BinaryBuilder, StructBuilder};
use arrow_array::*;
use arrow_schema::{DataType, Field, TimeUnit};
use parquet_variant::{
    ObjectFieldBuilder, Variant, VariantBuilder, VariantBuilderExt, VariantDecimal4,
    VariantDecimal8, VariantDecimal16, VariantMetadata,
};

use super::variant::{EXTENSION, inspect_value, validate_field};
use super::vortex_file::{StorageError, bound, invalid};
use crate::common::config::DynamicLimits;

/// Convert one complete Dynamic column, preserving input row order.
///
/// Schema binding rejects unsupported types even in inactive union branches or
/// NULL containers. Value checks and encoding share one visitor. Root typed NULL
/// is container NULL; root Null/union NULL and nested NULL are logical NULL.
/// The returned field preserves caller metadata and declares the physical format.
/// Limits include a conservative encoded-size bound checked before each builder
/// growth. This synchronous CPU operation must run on bounded preparation capacity.
/// It neither accepts a Put nor reserves a revision or a resource lease.
pub fn convert_dynamic(
    field: &Field,
    array: &ArrayRef,
    limits: &DynamicLimits,
) -> Result<(Field, ArrayRef), StorageError> {
    limits.validate().map_err(invalid)?;
    bound("Dynamic rows", array.len(), limits.max_rows)?;
    if !field.is_nullable() && array.null_count() != 0 && field.data_type() != &DataType::Null {
        return Err(invalid("NULL in nonnullable Dynamic field"));
    }
    let metadata_bytes = field
        .metadata()
        .iter()
        .fold(field.name().len(), |size, (key, value)| {
            size.saturating_add(key.len()).saturating_add(value.len())
        });
    bound(
        "Dynamic schema bytes",
        metadata_bytes,
        limits.max_input_bytes,
    )?;
    let mut fields = 0;
    let node = bind(field, array.as_ref(), 0, &mut fields, limits)?;
    bound(
        "Dynamic input bytes",
        crate::common::arrow_memory::retained_bytes(std::iter::once(array)),
        limits.max_input_bytes,
    )?;

    let children = vec![
        Field::new("metadata", DataType::Binary, false),
        Field::new("value", DataType::Binary, false),
    ];
    let mut output = StructBuilder::new(
        children.clone(),
        vec![
            Box::new(BinaryBuilder::new()),
            Box::new(BinaryBuilder::new()),
        ],
    );
    let mut budget = Budget {
        limits,
        nodes: 0,
        bytes: 0,
        names: HashSet::new(),
        name_bytes: 0,
    };
    // Binary offsets and the outer validity bitmap are part of output size.
    budget.charge(
        array
            .len()
            .saturating_add(1)
            .saturating_mul(8)
            .saturating_add(array.len().div_ceil(8)),
    )?;
    for row in 0..array.len() {
        budget.names.clear();
        budget.name_bytes = 0;
        let container_null = array.is_null(row)
            && !matches!(field.data_type(), DataType::Null | DataType::Union(..));
        let (metadata, value) = if container_null {
            budget.visit(0)?;
            (Vec::new(), Vec::new())
        } else {
            let mut builder = VariantBuilder::new();
            emit(&node, row, 0, &mut builder, &mut budget)?;
            builder.try_finish().map_err(invalid)?
        };
        output
            .field_builder::<BinaryBuilder>(0)
            .ok_or_else(|| invalid("metadata builder"))?
            .append_value(metadata);
        output
            .field_builder::<BinaryBuilder>(1)
            .ok_or_else(|| invalid("value builder"))?
            .append_value(value);
        output.append(!container_null);
    }
    let mut metadata = field.metadata().clone();
    metadata.insert("ARROW:extension:name".into(), EXTENSION.into());
    metadata.insert("ARROW:extension:metadata".into(), String::new());
    metadata.insert("kivodb.variant_encoding".into(), "parquet.variant/1".into());
    Ok((
        Field::new(
            field.name(),
            DataType::Struct(children.into()),
            field.is_nullable(),
        )
        .with_metadata(metadata),
        Arc::new(output.finish()),
    ))
}

/// Normalize the reserved `value` column of a Dynamic-mode Put batch.
/// The caller binds the table definition and validates declared keys separately.
/// Limits cover the whole input batch. Unchanged columns keep their Arrow owners;
/// schema/field metadata and every input ordinal are retained. There is no WAL,
/// admission, key lookup, duplicate reduction, or runtime publication here.
pub fn convert_dynamic_batch(
    batch: &RecordBatch,
    limits: &DynamicLimits,
) -> Result<RecordBatch, StorageError> {
    limits.validate().map_err(invalid)?;
    if batch.num_rows() == 0 {
        return Err(invalid("empty Put batch"));
    }
    let schema = batch.schema();
    let mut names = HashSet::new();
    for field in schema.fields() {
        if !names.insert(field.name()) {
            return Err(invalid("duplicate input column"));
        }
    }
    let index = schema.index_of("value").map_err(invalid)?;
    let (field, array) = convert_dynamic(schema.field(index), batch.column(index), limits)?;
    // Validate the Dynamic tree before Arrow's recursive size calculation.
    bound(
        "Dynamic input bytes",
        crate::common::arrow_memory::retained_bytes(batch.columns()),
        limits.max_input_bytes,
    )?;

    let mut fields = schema.fields().iter().cloned().collect::<Vec<_>>();
    fields[index] = Arc::new(field);
    let mut arrays = batch.columns().to_vec();
    arrays[index] = array;
    RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new_with_metadata(
            fields,
            schema.metadata().clone(),
        )),
        arrays,
    )
    .map_err(invalid)
}

struct Node<'a> {
    array: &'a dyn Array,
    kind: Kind<'a>,
}
enum Kind<'a> {
    Scalar,
    Object(Vec<(&'a str, Node<'a>)>),
    List(Box<Node<'a>>),
    Union(Vec<(i8, Node<'a>)>),
    Encoded,
}

fn cast<T: Array + 'static>(array: &dyn Array) -> Result<&T, StorageError> {
    array
        .as_any()
        .downcast_ref()
        .ok_or_else(|| invalid("Arrow array/type mismatch"))
}

fn bind<'a>(
    field: &'a Field,
    array: &'a dyn Array,
    depth: usize,
    fields: &mut usize,
    limits: &DynamicLimits,
) -> Result<Node<'a>, StorageError> {
    bound("Dynamic depth", depth, limits.max_depth)?;
    *fields = fields.saturating_add(1);
    bound("Dynamic schema fields", *fields, limits.max_fields)?;
    if field.data_type() != array.data_type() {
        return Err(invalid("Dynamic field/type mismatch"));
    }
    if let Some(extension) = field.metadata().get("ARROW:extension:name") {
        // External standard Variant need not carry Kivo's persisted marker.
        // An explicit incompatible marker is still an error.
        let mut metadata = field.metadata().clone();
        metadata
            .entry("ARROW:extension:metadata".into())
            .or_default();
        metadata
            .entry("kivodb.variant_encoding".into())
            .or_insert_with(|| "parquet.variant/1".into());
        validate_field(&field.clone().with_metadata(metadata), extension)?;
        return Ok(Node {
            array,
            kind: Kind::Encoded,
        });
    }
    let kind = match field.data_type() {
        DataType::Null
        | DataType::Boolean
        | DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::Float32
        | DataType::Float64
        | DataType::Utf8
        | DataType::Binary => Kind::Scalar,
        DataType::Decimal128(p, s) if (1..=38).contains(p) && *s >= 0 && *s as u8 <= *p => {
            Kind::Scalar
        }
        DataType::Timestamp(TimeUnit::Microsecond | TimeUnit::Nanosecond, zone)
            if zone.as_deref().is_none_or(|z| z == "UTC") =>
        {
            Kind::Scalar
        }
        DataType::Struct(children) => {
            bound(
                "Dynamic schema fields",
                fields.saturating_add(children.len()),
                limits.max_fields,
            )?;
            let array = cast::<StructArray>(array)?;
            let mut names = HashSet::new();
            let mut result = Vec::with_capacity(children.len());
            for (f, a) in children.iter().zip(array.columns()) {
                if !names.insert(f.name()) {
                    return Err(invalid("duplicate Dynamic field name"));
                }
                bound("Dynamic field name", f.name().len(), limits.max_name_bytes)?;
                result.push((
                    f.name().as_str(),
                    bind(f, a.as_ref(), depth + 1, fields, limits)?,
                ));
            }
            Kind::Object(result)
        }
        DataType::List(child) => Kind::List(Box::new(bind(
            child,
            cast::<ListArray>(array)?.values().as_ref(),
            depth + 1,
            fields,
            limits,
        )?)),
        DataType::Union(children, _) => {
            bound(
                "Dynamic schema fields",
                fields.saturating_add(children.len()),
                limits.max_fields,
            )?;
            let array = cast::<UnionArray>(array)?;
            let mut result = Vec::with_capacity(children.len());
            for (id, f) in children.iter() {
                result.push((
                    id,
                    bind(f, array.child(id).as_ref(), depth + 1, fields, limits)?,
                ));
            }
            Kind::Union(result)
        }
        other => return Err(StorageError::Unsupported(format!("Dynamic {other:?}"))),
    };
    Ok(Node { array, kind })
}

struct Budget<'a> {
    limits: &'a DynamicLimits,
    nodes: usize,
    bytes: usize,
    names: HashSet<String>,
    name_bytes: usize,
}
impl Budget<'_> {
    fn charge(&mut self, bytes: usize) -> Result<(), StorageError> {
        self.bytes = self.bytes.saturating_add(bytes);
        bound(
            "Dynamic output bytes",
            self.bytes,
            self.limits.max_output_bytes,
        )
    }

    fn visit(&mut self, depth: usize) -> Result<(), StorageError> {
        bound("Dynamic depth", depth, self.limits.max_depth)?;
        self.nodes = self.nodes.saturating_add(1);
        bound("Dynamic nodes", self.nodes, self.limits.max_nodes)?;
        // Covers scalar headers, container counts, offsets, IDs and dictionary
        // offset entries at their maximum widths, including empty containers.
        self.charge(32)
    }

    fn name(&mut self, name: &str) -> Result<(), StorageError> {
        if !self.names.contains(name) {
            self.name_bytes = self.name_bytes.saturating_add(name.len());
            bound(
                "Dynamic name bytes",
                self.name_bytes,
                self.limits.max_name_bytes,
            )?;
            bound(
                "Dynamic names",
                self.names.len().saturating_add(1),
                self.limits.max_fields,
            )?;
            self.charge(name.len().saturating_add(8))?;
            self.names.insert(name.to_owned());
        }
        Ok(())
    }

    fn scalar(&mut self, len: usize) -> Result<(), StorageError> {
        bound("Dynamic scalar bytes", len, self.limits.max_scalar_bytes)?;
        self.charge(len)
    }
}

fn emit<B: VariantBuilderExt>(
    node: &Node<'_>,
    row: usize,
    depth: usize,
    out: &mut B,
    budget: &mut Budget<'_>,
) -> Result<(), StorageError> {
    budget.visit(depth)?;
    if node.array.is_null(row) || node.array.data_type() == &DataType::Null {
        // ObjectFieldBuilder::append_null means missing, so use explicit Null.
        out.append_value(Variant::Null);
        return Ok(());
    }
    match &node.kind {
        Kind::Object(children) => {
            let mut object = out.try_new_object().map_err(invalid)?;
            for (name, child) in children {
                budget.name(name)?;
                emit(
                    child,
                    row,
                    depth + 1,
                    &mut ObjectFieldBuilder::new(name, &mut object),
                    budget,
                )?;
            }
            object.finish();
        }
        Kind::List(child) => {
            let array = cast::<ListArray>(node.array)?;
            let offsets = array.value_offsets();
            let mut list = out.try_new_list().map_err(invalid)?;
            for i in offsets[row] as usize..offsets[row + 1] as usize {
                emit(child, i, depth + 1, &mut list, budget)?;
            }
            list.finish();
        }
        Kind::Union(children) => {
            let array = cast::<UnionArray>(node.array)?;
            let child = children
                .iter()
                .find(|(id, _)| *id == array.type_id(row))
                .ok_or_else(|| invalid("unknown union type ID"))?;
            emit(&child.1, array.value_offset(row), depth + 1, out, budget)?;
        }
        Kind::Encoded => {
            let array = cast::<StructArray>(node.array)?;
            let metadata = cast::<BinaryArray>(array.column(0).as_ref())?;
            let values = cast::<BinaryArray>(array.column(1).as_ref())?;
            if metadata.is_null(row) || values.is_null(row) {
                return Err(invalid("NULL Variant child"));
            }
            let (m, v) = (metadata.value(row), values.value(row));
            let mut validation = budget.limits.validation_limits();
            validation.max_depth = validation.max_depth.saturating_sub(depth);
            validation.max_variant_nodes = budget
                .limits
                .max_nodes
                .saturating_sub(budget.nodes)
                .saturating_add(1);
            validation.max_variant_scalar_bytes = budget.limits.max_scalar_bytes;
            let (variant, nodes) = inspect_value(m, v, &validation)?;
            budget.nodes = budget.nodes.saturating_add(nodes - 1);
            bound("Dynamic nodes", budget.nodes, budget.limits.max_nodes)?;
            for name in VariantMetadata::try_new(m).map_err(invalid)?.iter() {
                budget.name(name)?;
            }
            budget.charge(v.len().saturating_add(nodes.saturating_mul(32)))?;
            out.append_value(variant);
        }
        Kind::Scalar => scalar(node.array, row, out, budget)?,
    }
    Ok(())
}

fn scalar<B: VariantBuilderExt>(
    array: &dyn Array,
    row: usize,
    out: &mut B,
    budget: &mut Budget<'_>,
) -> Result<(), StorageError> {
    macro_rules! primitive {
        ($ty:ty, $variant:ident) => {
            out.append_value(Variant::$variant(cast::<$ty>(array)?.value(row)))
        };
    }
    match array.data_type() {
        DataType::Boolean => out.append_value(cast::<BooleanArray>(array)?.value(row)),
        DataType::Int8 => primitive!(Int8Array, Int8),
        DataType::Int16 => primitive!(Int16Array, Int16),
        DataType::Int32 => primitive!(Int32Array, Int32),
        DataType::Int64 => primitive!(Int64Array, Int64),
        DataType::Float32 => primitive!(Float32Array, Float),
        DataType::Float64 => primitive!(Float64Array, Double),
        DataType::Utf8 => {
            let value = cast::<StringArray>(array)?.value(row);
            budget.scalar(value.len())?;
            out.append_value(value);
        }
        DataType::Binary => {
            let value = cast::<BinaryArray>(array)?.value(row);
            budget.scalar(value.len())?;
            out.append_value(Variant::Binary(value));
        }
        DataType::Decimal128(p, s) => {
            let value = cast::<Decimal128Array>(array)?.value(row);
            let digits = value.unsigned_abs().max(1).ilog10() as u8 + 1;
            if digits > *p {
                return Err(invalid(
                    "Dynamic decimal coefficient exceeds declared precision",
                ));
            }
            // Preserve the physical tags of the three original input precisions.
            // Other precisions use the narrowest class that fits both value and scale.
            let precision = match p {
                9 | 18 | 38 => *p,
                _ => digits.max(*s as u8),
            };
            match precision {
                1..=9 => out.append_value(Variant::Decimal4(
                    VariantDecimal4::try_new(i32::try_from(value).map_err(invalid)?, *s as u8)
                        .map_err(invalid)?,
                )),
                10..=18 => out.append_value(Variant::Decimal8(
                    VariantDecimal8::try_new(i64::try_from(value).map_err(invalid)?, *s as u8)
                        .map_err(invalid)?,
                )),
                _ => out.append_value(Variant::Decimal16(
                    VariantDecimal16::try_new(value, *s as u8).map_err(invalid)?,
                )),
            }
        }
        DataType::Timestamp(unit, zone) => {
            let (tag, value) = match unit {
                TimeUnit::Microsecond => (
                    if zone.is_some() { 12 } else { 13 },
                    cast::<TimestampMicrosecondArray>(array)?.value(row),
                ),
                TimeUnit::Nanosecond => (
                    if zone.is_some() { 18 } else { 19 },
                    cast::<TimestampNanosecondArray>(array)?.value(row),
                ),
                _ => return Err(invalid("unbound timestamp")),
            };
            // The public fallible Variant decoder validates its chrono range.
            let mut encoded = [0_u8; 9];
            encoded[0] = tag << 2;
            encoded[1..].copy_from_slice(&value.to_le_bytes());
            out.append_value(Variant::try_new(&[1, 0, 0], &encoded).map_err(invalid)?);
        }
        _ => return Err(invalid("unbound Dynamic scalar")),
    }
    Ok(())
}
