//! Schema binding and versioned logical hashing; no old-row lookup or PK reduction.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field as ArrowField, Schema};
use sha2::{Digest, Sha256};

use crate::common::config::DynamicLimits;
use crate::common::schema::{Field, LogicalType, TableDef, ValueMode};
use crate::domain::error::EngineError;
use crate::index::KeyCodec;
use crate::storage::relation;
use crate::wal::{Mutation, MutationKind};

pub(super) fn invalid(reason: impl ToString) -> EngineError {
    EngineError::InvalidInput {
        reason: reason.to_string(),
    }
}

fn dynamic_error(e: crate::storage::StorageError) -> EngineError {
    match e {
        crate::storage::StorageError::Unsupported(_) => EngineError::Unsupported {
            operation: "Dynamic input type",
        },
        crate::storage::StorageError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "Dynamic conversion",
        },
        e => invalid(e),
    }
}

pub(super) fn input_bytes(batch: &RecordBatch) -> u64 {
    batch.schema_ref().metadata().iter().fold(
        (batch.get_array_memory_size() as u64)
            .saturating_add(batch.schema_ref().fields().size() as u64),
        |n, (k, v)| {
            n.saturating_add(k.capacity() as u64)
                .saturating_add(v.capacity() as u64)
                .saturating_add(64)
        },
    )
}

pub(super) fn index_cost(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
) -> Result<(u64, u64), EngineError> {
    let codec = KeyCodec::new(def.limits());
    let bound = codec.bind(def, batch).map_err(invalid)?;
    let mut bytes = 0_u64;
    for ordinal in 0..batch.num_rows() {
        let keys = bound.encode_row(ordinal as u64).map_err(invalid)?;
        bytes = bytes
            .saturating_add(keys.primary.as_bytes().len() as u64)
            .saturating_add(keys.timeline.as_bytes().len() as u64);
        for (_, key) in &keys.named {
            bytes = bytes.saturating_add(key.as_bytes().len() as u64);
        }
        for (_, key) in &keys.fields {
            bytes = bytes.saturating_add(key.as_bytes().len() as u64);
        }
    }
    let fields = def
        .keys()
        .iter()
        .flat_map(|k| k.fields.iter())
        .collect::<std::collections::BTreeSet<_>>();
    Ok(crate::common::config::index_revision_cost(
        batch.num_rows() as u64,
        bytes,
        fields.len() as u64,
        def.keys().len() as u64,
        fields.iter().map(|p| p.0.len() as u64).max().unwrap_or(1),
        retained,
    ))
}

/// Only declared key leaves may shed a dictionary wrapper. Keep the original
/// struct fields so binding still checks names, metadata and nullability.
fn decoded_key_type(
    def: &TableDef,
    field: &Field,
    physical: &DataType,
) -> Result<Option<DataType>, EngineError> {
    match (physical, &field.logical_type) {
        (DataType::Dictionary(_, values), logical) if logical.is_key_type() => {
            if !def
                .keys()
                .iter()
                .flat_map(|key| &key.fields)
                .any(|path| path.0.last() == Some(&field.id))
            {
                return Ok(None);
            }
            let declared = relation::arrow_type(logical);
            if **values != declared {
                return Err(invalid(format!(
                    "dictionary value type for {} must be {declared}",
                    field.name
                )));
            }
            Ok(Some(declared))
        }
        (DataType::Struct(children), LogicalType::Struct { fields }) => {
            let mut changed = None;
            for (index, (child, declared)) in children.iter().zip(fields).enumerate() {
                if let Some(decoded) = decoded_key_type(def, declared, child.data_type())? {
                    let target = changed.get_or_insert_with(|| children.to_vec());
                    target[index] = Arc::new(child.as_ref().clone().with_data_type(decoded));
                }
            }
            Ok(changed.map(|fields| DataType::Struct(fields.into())))
        }
        _ => Ok(None),
    }
}

pub(super) fn prepare(
    def: &TableDef,
    batch: RecordBatch,
    limits: &DynamicLimits,
) -> Result<(RecordBatch, Vec<Mutation>, [u8; 32]), EngineError> {
    if batch.num_rows() == 0
        || batch.num_rows() > limits.max_rows
        || input_bytes(&batch) > limits.max_input_bytes as u64
    {
        return Err(invalid("empty or oversized input batch"));
    }
    for a in batch.columns() {
        a.to_data().validate_full().map_err(invalid)?;
    }
    // Resolve in declaration order. Physical column order and metadata layout do
    // not define request identity. Preserve row order when decoding key dictionaries.
    let mut fields = Vec::with_capacity(def.fields().len());
    let mut arrays = Vec::with_capacity(def.fields().len());
    if batch.num_columns() != def.fields().len() {
        return Err(invalid("column count"));
    }
    for field in def.fields() {
        let matches: Vec<_> = batch
            .schema_ref()
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| f.name() == &field.name)
            .collect();
        if matches.len() != 1 {
            return Err(invalid("missing or duplicate column"));
        }
        let (i, physical) = matches[0];
        if physical
            .metadata()
            .get("kivodb.field_id")
            .is_some_and(|value| value.parse::<u64>().ok() != Some(field.id))
        {
            return Err(invalid("field identity"));
        }
        // Check input metadata before declaration-owned fields replace it.
        if field.logical_type != LogicalType::Dynamic
            && physical.metadata().contains_key("ARROW:extension:name")
        {
            return Err(EngineError::Unsupported {
                operation: "typed extension",
            });
        }
        if let Some(target) = decoded_key_type(def, field, physical.data_type())? {
            arrays.push(arrow_cast::cast(batch.column(i), &target).map_err(invalid)?);
            fields.push(Arc::new(physical.as_ref().clone().with_data_type(target)));
        } else {
            fields.push(physical.clone());
            arrays.push(batch.column(i).clone());
        }
    }
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema_ref().metadata().clone(),
        )),
        arrays,
    )
    .map_err(invalid)?;
    let batch = if def.value_mode() == ValueMode::Dynamic {
        crate::storage::convert_dynamic_batch(&batch, limits).map_err(dynamic_error)?
    } else {
        batch
    };
    // Interpret Dynamic input metadata before replacing fields with the declaration.
    let fields: Vec<_> = def
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, array)| {
            relation::arrow_field(field).with_data_type(array.data_type().clone())
        })
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), batch.columns().to_vec())
        .map_err(invalid)?;
    let (mutations, digest) = effects(def, &batch)?;
    Ok((batch, mutations, digest))
}

/// Verify a canonical WAL payload without applying foreground conversion limits.
/// The WAL decoder has already checked its envelope, IPC and row bounds.
pub(super) fn recovered_effects(
    def: &TableDef,
    batch: &RecordBatch,
    limits: &DynamicLimits,
) -> Result<(Vec<Mutation>, [u8; 32]), EngineError> {
    if batch.num_columns() != def.fields().len() || batch.num_rows() == 0 {
        return Err(invalid("recovered column count or row count"));
    }
    for ((declared, physical), array) in def
        .fields()
        .iter()
        .zip(batch.schema_ref().fields())
        .zip(batch.columns())
    {
        let expected = relation::arrow_field(declared).with_data_type(array.data_type().clone());
        if expected != **physical {
            return Err(invalid("recovered field identity"));
        }
        array.to_data().validate_full().map_err(invalid)?;
        if declared.logical_type == LogicalType::Dynamic {
            crate::storage::validate_stored_variant(physical, array, &limits.validation_limits())
                .map_err(invalid)?;
        }
    }
    effects(def, batch)
}

fn effects(def: &TableDef, batch: &RecordBatch) -> Result<(Vec<Mutation>, [u8; 32]), EngineError> {
    let mut hash = Sha256::new();
    hash.update(b"kivodb.logical-put/1");
    hash.update(def.fingerprint());
    bytes(&mut hash, def.identity().table_id.as_bytes());
    bytes(&mut hash, def.identity().history_epoch.as_bytes());
    hash.update(def.schema_version().to_le_bytes());
    hash.update((batch.num_rows() as u64).to_le_bytes());
    // Bind once, then visit values in schema/row order. Dictionaries resolve to
    // logical values, and slices never hash backing-buffer padding or offsets.
    let nodes = def
        .fields()
        .iter()
        .zip(batch.schema_ref().fields())
        .zip(batch.columns())
        .map(|((f, p), a)| bind(&f.logical_type, f.nullable, p, a, &f.name))
        .collect::<Result<Vec<_>, _>>()?;
    for row in 0..batch.num_rows() {
        for node in &nodes {
            node.hash(row, &mut hash)?;
        }
    }
    let codec = KeyCodec::new(def.limits());
    let bound = codec.bind(def, batch).map_err(key_error)?;
    bound.check_secondary().map_err(key_error)?;
    let keys = bound.encode_primary().map_err(key_error)?;
    let mutations = keys
        .into_iter()
        .map(|r| Mutation {
            primary_key: r.key.as_bytes().to_vec(),
            kind: MutationKind::Put,
            payload_row: Some(r.input_ordinal),
        })
        .collect();
    Ok((mutations, hash.finalize().into()))
}

fn key_error(error: crate::index::KeyError) -> EngineError {
    match error {
        crate::index::KeyError::ResourceExhausted { .. } => EngineError::ResourceExhausted {
            resource: "encoded key bytes",
        },
        error => invalid(error),
    }
}

struct Node<'a> {
    array: &'a ArrayRef,
    nullable: bool,
    kind: Kind<'a>,
}
enum Kind<'a> {
    Scalar,
    Json,
    Struct(Vec<Node<'a>>),
    List(Box<Node<'a>>),
    Dictionary(Vec<usize>, Box<Node<'a>>),
    Dynamic,
}
fn bind<'a>(
    logical: &LogicalType,
    nullable: bool,
    physical: &ArrowField,
    array: &'a ArrayRef,
    path: &str,
) -> Result<Node<'a>, EngineError> {
    if let Some(d) = array.as_any_dictionary_opt() {
        let synthetic = ArrowField::new(physical.name(), d.values().data_type().clone(), nullable);
        return Ok(Node {
            array,
            nullable,
            kind: Kind::Dictionary(
                d.normalized_keys(),
                Box::new(bind(logical, nullable, &synthetic, d.values(), path)?),
            ),
        });
    }
    let expected = relation::arrow_type(logical);
    let mismatch = || {
        invalid(format!(
            "field {path}: actual {:?}, expected {expected:?}",
            array.data_type()
        ))
    };
    let kind = match (logical, array.data_type(), &expected) {
        (LogicalType::Struct { fields }, DataType::Struct(_), _) => {
            let array = array.as_struct();
            if fields.len() != array.num_columns() {
                return Err(mismatch());
            }
            let mut children = Vec::with_capacity(fields.len());
            for (index, field) in fields.iter().enumerate() {
                let child_path = format!("{path}.{}", field.name);
                let physical = &array.fields()[index];
                check_child_field(physical, &relation::arrow_field(field), &child_path)?;
                children.push(bind(
                    &field.logical_type,
                    field.nullable,
                    physical,
                    array.column(index),
                    &child_path,
                )?);
            }
            Kind::Struct(children)
        }
        (
            LogicalType::List {
                element,
                element_nullable,
            },
            DataType::List(field),
            DataType::List(expected_field),
        ) => {
            let child_path = format!("{path}.{}", expected_field.name());
            check_child_field(field, expected_field, &child_path)?;
            Kind::List(Box::new(bind(
                element,
                *element_nullable,
                field,
                array.as_list::<i32>().values(),
                &child_path,
            )?))
        }
        (LogicalType::Dynamic, DataType::Struct(_), _)
            if physical
                .metadata()
                .get("ARROW:extension:name")
                .map(String::as_str)
                == Some("arrow.parquet.variant") =>
        {
            Kind::Dynamic
        }
        (_, actual, expected) if *logical != LogicalType::Dynamic && actual == expected => {
            if *logical == LogicalType::Json {
                Kind::Json
            } else {
                Kind::Scalar
            }
        }
        _ => return Err(mismatch()),
    };
    Ok(Node {
        array,
        nullable,
        kind,
    })
}
/// Compare field attributes here; bind checks types through dictionary values.
fn check_child_field(
    actual: &ArrowField,
    expected: &ArrowField,
    path: &str,
) -> Result<(), EngineError> {
    if actual.metadata().contains_key("ARROW:extension:name") {
        return Err(EngineError::Unsupported {
            operation: "typed extension",
        });
    }
    if actual.name() != expected.name()
        || actual.is_nullable() != expected.is_nullable()
        || actual.metadata() != expected.metadata()
    {
        return Err(invalid(format!(
            "field {path}: actual {actual:?}, expected {expected:?}"
        )));
    }
    Ok(())
}

fn bytes(hash: &mut Sha256, value: &[u8]) {
    hash.update((value.len() as u64).to_le_bytes());
    hash.update(value);
}
impl Node<'_> {
    fn hash(&self, row: usize, hash: &mut Sha256) -> Result<(), EngineError> {
        if self.array.is_null(row) {
            if !self.nullable {
                return Err(invalid("NULL in nonnullable field"));
            }
            hash.update([0]);
            return Ok(());
        }
        // Dictionary wrappers are not part of logical identity.
        if let Kind::Dictionary(keys, value) = &self.kind {
            return value.hash(keys[row], hash);
        }
        hash.update([1]);
        match &self.kind {
            Kind::Struct(children) => {
                for n in children {
                    n.hash(row, hash)?;
                }
            }
            Kind::List(child) => {
                let offsets = self.array.as_list::<i32>().value_offsets();
                hash.update(((offsets[row + 1] - offsets[row]) as u64).to_le_bytes());
                for i in offsets[row]..offsets[row + 1] {
                    child.hash(i as usize, hash)?;
                }
            }
            Kind::Dynamic => {
                let a = self.array.as_struct();
                let metadata = a.column(0).as_binary::<i32>().value(row);
                let value = a.column(1).as_binary::<i32>().value(row);
                variant(
                    parquet_variant::Variant::try_new(metadata, value).map_err(invalid)?,
                    hash,
                )?;
            }
            Kind::Json => {
                let text = self.array.as_string::<i32>().value(row);
                let value: serde_json::Value = serde_json::from_str(text).map_err(invalid)?;
                let normalized = serde_json::to_vec(&value).map_err(invalid)?;
                bytes(hash, &normalized);
            }
            Kind::Scalar => {
                macro_rules! primitive {
                    ($t:ty) => {
                        hash.update(self.array.as_primitive::<$t>().value(row).to_le_bytes())
                    };
                }
                use arrow_array::types::*;
                match self.array.data_type() {
                    DataType::Boolean => hash.update([self.array.as_boolean().value(row) as u8]),
                    DataType::Int32 => primitive!(Int32Type),
                    DataType::Int64 => primitive!(Int64Type),
                    DataType::UInt64 => primitive!(UInt64Type),
                    DataType::Float64 => {
                        let v = self.array.as_primitive::<Float64Type>().value(row);
                        if !v.is_finite() {
                            return Err(invalid("nonfinite float"));
                        }
                        hash.update((if v == 0.0 { 0.0 } else { v }).to_le_bytes());
                    }
                    DataType::Timestamp(..) => {
                        let v = self
                            .array
                            .as_primitive::<TimestampMicrosecondType>()
                            .value(row);
                        if !LogicalType::TIMESTAMP_MICROS.contains(&v) {
                            return Err(invalid("timestamp out of range"));
                        }
                        hash.update(v.to_le_bytes());
                    }
                    DataType::Decimal128(p, _) => {
                        let v = self.array.as_primitive::<Decimal128Type>().value(row);
                        if v.unsigned_abs() >= 10_u128.pow(*p as u32) {
                            return Err(invalid("decimal precision"));
                        }
                        hash.update(v.to_le_bytes());
                    }
                    DataType::Utf8 => {
                        bytes(hash, self.array.as_string::<i32>().value(row).as_bytes())
                    }
                    DataType::Binary => bytes(hash, self.array.as_binary::<i32>().value(row)),
                    _ => return Err(invalid("unbound scalar")),
                }
            }
            Kind::Dictionary(..) => unreachable!(),
        }
        Ok(())
    }
}

fn variant(value: parquet_variant::Variant<'_, '_>, hash: &mut Sha256) -> Result<(), EngineError> {
    use parquet_variant::Variant as V;
    macro_rules! number {
        ($tag:expr, $v:expr) => {{
            hash.update([$tag]);
            hash.update($v.to_le_bytes());
        }};
    }
    match value {
        V::Null => hash.update([0]),
        V::BooleanFalse => hash.update([1]),
        V::BooleanTrue => hash.update([2]),
        V::Int8(v) => number!(3, v),
        V::Int16(v) => number!(4, v),
        V::Int32(v) => number!(5, v),
        V::Int64(v) => number!(6, v),
        V::Float(v) => {
            if !v.is_finite() {
                return Err(invalid("nonfinite Dynamic float"));
            }
            number!(7, if v == 0.0 { 0.0_f32 } else { v });
        }
        V::Double(v) => {
            if !v.is_finite() {
                return Err(invalid("nonfinite Dynamic double"));
            }
            number!(8, if v == 0.0 { 0.0_f64 } else { v });
        }
        V::String(v) => {
            hash.update([9]);
            bytes(hash, v.as_bytes());
        }
        V::ShortString(v) => {
            hash.update([9]);
            bytes(hash, v.as_str().as_bytes());
        }
        V::Binary(v) => {
            hash.update([10]);
            bytes(hash, v);
        }
        V::Decimal4(v) => {
            number!(11, v.integer());
            hash.update([v.scale()]);
        }
        V::Decimal8(v) => {
            number!(12, v.integer());
            hash.update([v.scale()]);
        }
        V::Decimal16(v) => {
            number!(13, v.integer());
            hash.update([v.scale()]);
        }
        V::Date(v) => {
            hash.update([14]);
            bytes(hash, v.to_string().as_bytes());
        }
        V::TimestampMicros(v) => number!(15, v.timestamp_micros()),
        V::TimestampNtzMicros(v) => number!(16, v.and_utc().timestamp_micros()),
        V::TimestampNanos(v) => {
            number!(17, v.timestamp());
            hash.update(v.timestamp_subsec_nanos().to_le_bytes());
        }
        V::TimestampNtzNanos(v) => {
            number!(18, v.and_utc().timestamp());
            hash.update(v.and_utc().timestamp_subsec_nanos().to_le_bytes());
        }
        V::Time(v) => {
            hash.update([19]);
            bytes(hash, v.to_string().as_bytes());
        }
        V::Uuid(v) => {
            hash.update([20]);
            hash.update(v.as_bytes());
        }
        V::List(v) => {
            hash.update([21]);
            hash.update((v.len() as u64).to_le_bytes());
            for child in v.iter_try() {
                variant(child.map_err(invalid)?, hash)?;
            }
        }
        V::Object(v) => {
            hash.update([22]);
            let mut fields = v
                .iter_try()
                .collect::<Result<Vec<_>, _>>()
                .map_err(invalid)?;
            fields.sort_unstable_by(|a, b| a.0.cmp(b.0));
            hash.update((fields.len() as u64).to_le_bytes());
            for (name, value) in fields {
                bytes(hash, name.as_bytes());
                variant(value, hash)?;
            }
        }
    }
    Ok(())
}

/// Count physical structure before obtaining Accepted. This does not encode or
/// copy data. Whole backing buffers are charged even for a small Arrow slice.
pub(super) fn shape(batch: &RecordBatch) -> Result<crate::common::config::WriteShape, EngineError> {
    fn walk(data: &arrow_data::ArrayData, depth: usize) -> Result<(u64, u64, u64), EngineError> {
        if depth > 64 {
            return Err(invalid("input nesting exceeds 64"));
        }
        let mut bytes = data
            .buffers()
            .iter()
            .fold(0_u64, |n, b| n.saturating_add(b.len() as u64));
        let mut cells = data.len() as u64;
        let mut names = 0_u64;
        if let DataType::Struct(fields) = data.data_type() {
            names = fields
                .iter()
                .fold(0_u64, |n, f| n.saturating_add(f.name().len() as u64 + 8))
                .saturating_mul(data.len() as u64);
        }
        for child in data.child_data() {
            let (b, c, n) = walk(child, depth + 1)?;
            let repeats = if matches!(data.data_type(), DataType::Dictionary(..)) {
                data.len() as u64
            } else {
                1
            };
            bytes = bytes.saturating_add(b.saturating_mul(repeats));
            cells = cells.saturating_add(c.saturating_mul(repeats));
            names = names.saturating_add(n.saturating_mul(repeats));
        }
        Ok((bytes, cells, names))
    }
    let mut shape = crate::common::config::WriteShape {
        retained: input_bytes(batch),
        schema: batch.schema_ref().fields().size() as u64,
        ..Default::default()
    };
    for (k, v) in batch.schema_ref().metadata() {
        shape.schema = shape
            .schema
            .saturating_add((k.capacity() + v.capacity() + 64) as u64);
    }
    for array in batch.columns() {
        let (b, c, n) = walk(&array.to_data(), 0)?;
        shape.expanded = shape.expanded.saturating_add(b);
        shape.cells = shape.cells.saturating_add(c);
        shape.names = shape.names.saturating_add(n);
    }
    Ok(shape)
}

/// Normalize and hash the ordered request, including keys that may not match
/// any row. Declaration order makes the digest independent of Arrow column order.
pub(super) fn partial(
    definition: &TableDef,
    batch: &RecordBatch,
    limits: &DynamicLimits,
    kind: super::mutation::Kind,
) -> Result<(RecordBatch, Vec<crate::index::EncodedKey>, [u8; 32]), EngineError> {
    if batch.num_rows() == 0
        || batch.num_rows() > limits.max_rows
        || input_bytes(batch) > limits.max_input_bytes as u64
    {
        return Err(invalid("empty or oversized mutation input"));
    }
    let primary = &definition
        .key(definition.primary_key())
        .ok_or_else(|| invalid("missing primary key definition"))?
        .fields;
    let primary_roots = primary
        .iter()
        .map(|path| path.0[0])
        .collect::<std::collections::BTreeSet<_>>();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut hash = Sha256::new();
    hash.update(match kind {
        super::mutation::Kind::Delete => b"kivodb.delete/1".as_slice(),
        super::mutation::Kind::Update => b"kivodb.update/1".as_slice(),
    });
    hash.update(definition.fingerprint());
    bytes(&mut hash, definition.identity().table_id.as_bytes());
    bytes(&mut hash, definition.identity().history_epoch.as_bytes());
    hash.update(definition.schema_version().to_le_bytes());
    hash.update((batch.num_rows() as u64).to_le_bytes());
    for field in definition.fields() {
        let Ok(index) = batch.schema_ref().index_of(&field.name) else {
            continue;
        };
        let source = batch.schema_ref().field(index);
        let array = batch.column(index);
        array.to_data().validate_full().map_err(invalid)?;
        if source
            .metadata()
            .get("kivodb.field_id")
            .is_some_and(|v| v.parse::<u64>().ok() != Some(field.id))
        {
            return Err(invalid("mutation field identity"));
        }
        let (physical, array) = if field.logical_type == LogicalType::Dynamic {
            crate::storage::convert_dynamic(source, array, limits).map_err(dynamic_error)?
        } else {
            if source.metadata().contains_key("ARROW:extension:name") {
                return Err(invalid("unexpected extension on mutation column"));
            }
            (source.clone(), array.clone())
        };
        let node = bind(
            &field.logical_type,
            field.nullable,
            &physical,
            &array,
            &field.name,
        )?;
        hash.update(field.id.to_le_bytes());
        for row in 0..array.len() {
            node.hash(row, &mut hash)?;
        }
        let target = relation::arrow_field(field);
        let array = if array.data_type() != target.data_type() {
            arrow_cast::cast(&array, target.data_type()).map_err(invalid)?
        } else {
            array
        };
        columns.push(array);
        fields.push(target);
    }
    if columns.len() != batch.num_columns() {
        return Err(invalid("unknown or duplicate mutation column"));
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(invalid)?;
    let codec = KeyCodec::new(definition.limits());
    let keys = codec
        .partial_primary(definition, &batch)
        .map_err(key_error)?;
    match kind {
        super::mutation::Kind::Delete if primary_roots.len() != batch.num_columns() => {
            return Err(invalid("Delete expects only primary key columns"));
        }
        super::mutation::Kind::Update if primary_roots.len() == batch.num_columns() => {
            return Err(invalid("Update needs a non-key column"));
        }
        _ => {}
    }
    Ok((batch, keys, hash.finalize().into()))
}
