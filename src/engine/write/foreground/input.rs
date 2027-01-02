//! Schema binding and versioned logical hashing; no old-row lookup or PK reduction.
use std::ops::RangeInclusive;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Field as ArrowField, Schema};
use parquet_variant::Variant;
use sha2::{Digest, Sha256};

pub(super) use super::input_shape::{input_bytes, invalid, retained_input_bytes, shape};
use crate::common::config::DynamicLimits;
use crate::common::schema::{Field, LogicalType, TableDef, ValueMode};
use crate::domain::error::EngineError;
use crate::domain::key::{EncodedKey, PreparationError, PreparedKeys};
use crate::domain::record::RemapDemand;
use crate::index::KeyCodec;
use crate::storage::{ColumnCast, ValidatedBatch, relation};
use crate::wal::{Mutation, MutationKind};

#[path = "assignment.rs"]
pub(super) mod assignment;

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

/// A payload-free effect indexes only encoded primary keys and tombstones.
pub(super) fn delete_index_cost(
    mutations: &[Mutation],
    retained: u64,
    raw_retained_limit: u64,
) -> (u64, u64) {
    let key_bytes = mutations.iter().fold(0_u64, |bytes, m| {
        bytes.saturating_add(m.primary_key.len() as u64)
    });
    crate::common::config::index_revision_cost(
        mutations.len() as u64,
        key_bytes,
        0,
        0,
        0,
        retained,
        raw_retained_limit,
    )
}

/// Bound even a Delete that matches every input PK. Only one encoded key
/// needs to be live while sizing the request.
pub(super) fn delete_input_cost(
    definition: &TableDef,
    batch: &RecordBatch,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let mut bytes = 0_u64;
    KeyCodec::new(definition.limits())
        .visit_partial_primary(definition, batch, |key| {
            bytes = bytes.saturating_add(key.as_bytes().len() as u64);
        })
        .map_err(key_error)?;
    Ok(crate::common::config::index_revision_cost(
        batch.num_rows() as u64,
        bytes,
        0,
        0,
        0,
        retained,
        raw_retained_limit,
    ))
}

pub(super) fn index_cost(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let codec = KeyCodec::new(def.limits());
    let bound = codec.bind(def, batch).map_err(invalid)?;
    bound_index_cost(def, batch.num_rows(), &bound, retained, raw_retained_limit)
}

pub(super) fn update_input_cost(
    def: &TableDef,
    batch: &RecordBatch,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let bound = KeyCodec::new(def.limits())
        .bind_update_sizes(def, batch)
        .map_err(key_error)?;
    bound_index_cost(def, batch.num_rows(), &bound, retained, raw_retained_limit)
}

// A matching subsequence can only remove encoded bytes and primary-key runs.
// If all distinct keys fit in the bounded set, every subset fits as well.
fn bound_index_cost(
    def: &TableDef,
    rows: usize,
    bound: &crate::index::BoundKeys<'_>,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let mut bytes = 0_u64;
    // Each adjacent run contributes at most one final PK. This bound uses
    // one live key even when the entire batch is unique.
    let mut runs = PrimaryRuns::new();
    for ordinal in 0..rows {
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
        runs.observe(keys.primary);
    }
    let runs = runs.finish((0..rows).map(|row| bound.primary_at(row).map_err(key_error)))?;
    index_cost_from_totals(def, rows, runs, bytes, retained, raw_retained_limit)
}

/// One sizing policy for both admission's measured fallback and prepared keys.
struct PrimaryRuns {
    count: u64,
    ordered: bool,
    previous: Option<EncodedKey>,
}

impl PrimaryRuns {
    fn new() -> Self {
        Self {
            count: 0,
            ordered: true,
            previous: None,
        }
    }

    fn observe(&mut self, key: EncodedKey) {
        if self.previous.as_ref() != Some(&key) {
            self.ordered &= self
                .previous
                .as_ref()
                .is_none_or(|previous| previous < &key);
            self.count += 1;
            self.previous = Some(key);
        }
    }

    fn finish(
        self,
        keys: impl Iterator<Item = Result<EncodedKey, EngineError>>,
    ) -> Result<u64, EngineError> {
        if self.ordered {
            return Ok(self.count);
        }
        // If the bounded set fills, adjacent runs still bound every subsequence.
        let mut seen = std::collections::HashSet::new();
        let mut remaining = 64 * 1024usize;
        for key in keys {
            let key = key?;
            if !seen.contains(&key) {
                let Some(next) = remaining.checked_sub(key.as_bytes().len() + 64) else {
                    return Ok(self.count);
                };
                remaining = next;
                seen.insert(key);
            }
        }
        Ok(seen.len() as u64)
    }
}

pub(super) fn index_cost_from_totals(
    def: &TableDef,
    rows: usize,
    runs: u64,
    bytes: u64,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let fields = def
        .keys()
        .iter()
        .flat_map(|k| k.fields.iter())
        .collect::<std::collections::BTreeSet<_>>();
    let (state, scratch) = crate::common::config::index_revision_cost(
        runs,
        bytes,
        fields.len() as u64,
        def.keys().len() as u64,
        fields.iter().map(|p| p.0.len() as u64).max().unwrap_or(1),
        retained,
        raw_retained_limit,
    );
    Ok((
        state,
        scratch.saturating_add((rows as u64).saturating_mul(64)),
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

/// Top-level input columns in declaration order. Binding reads only the schema.
pub(super) struct Columns(Vec<(usize, usize)>, pub(super) Option<assignment::Paths>);

impl Columns {
    pub(super) fn supplied<'a>(
        &'a self,
        def: &'a TableDef,
        batch: &'a RecordBatch,
    ) -> impl Iterator<Item = (&'a Field, &'a ArrayRef)> {
        self.0
            .iter()
            .map(|&(declared, index)| (&def.fields()[declared], batch.column(index)))
    }

    /// Bound the normalized assignments from the same declarations used
    /// to bind the request. A full-row fallback needs only a deletion bit.
    pub(super) fn remap_demand(
        &self,
        def: &TableDef,
        kind: Option<super::input_shape::MutationKind>,
        shape: &crate::common::config::WriteShape,
        key_bound: u64,
        bytes: u64,
    ) -> Result<RemapDemand, EngineError> {
        if let Some(paths) = &self.1 {
            RemapDemand::paths(shape.rows, key_bound as u128, bytes, paths.paths())
        } else if kind == Some(super::input_shape::MutationKind::Update) {
            Ok(RemapDemand::update(
                shape.rows,
                key_bound,
                bytes,
                shape.cells,
                self.types(def),
            ))
        } else {
            Ok(RemapDemand::replacements(shape.rows))
        }
    }

    fn types<'a>(&'a self, def: &'a TableDef) -> impl Iterator<Item = &'a LogicalType> {
        self.0.iter().map(|&(i, _)| &def.fields()[i].logical_type)
    }

    fn normalize_partial(
        &self,
        batch: RecordBatch,
        definition: &TableDef,
        limits: &DynamicLimits,
    ) -> Result<ValidatedBatch, EngineError> {
        let validated = ValidatedBatch::try_new(batch).map_err(invalid)?;
        let dynamic =
            |&(i, _): &(usize, usize)| definition.fields()[i].logical_type == LogicalType::Dynamic;
        if self.0.iter().any(dynamic) {
            validated.normalize_dynamic(limits).map_err(dynamic_error)
        } else {
            Ok(validated)
        }
    }

    pub(super) fn bind(
        def: &TableDef,
        schema: &Schema,
        kind: Option<super::input_shape::MutationKind>,
    ) -> Result<Self, EngineError> {
        use super::input_shape::MutationKind as Kind;
        let count = schema.fields().len();
        if count > def.fields().len() || (kind.is_none() && count != def.fields().len()) {
            return Err(invalid("column count"));
        }
        let primary = kind.map(|_| def.key(def.primary_key()).expect("validated primary key"));
        let mut columns = Vec::with_capacity(count);
        let mut has_patch = false;
        for (declared, field) in def.fields().iter().enumerate() {
            let locator = primary.is_some_and(|key| key.fields.iter().any(|p| p.0[0] == field.id));
            let index = if schema
                .fields()
                .get(declared)
                .is_some_and(|f| f.name() == &field.name)
            {
                Some(declared)
            } else {
                schema.index_of(&field.name).ok()
            };
            if let Some(index) = index {
                if kind == Some(Kind::Delete) && !locator {
                    return Err(invalid("Delete expects only primary key columns"));
                }
                has_patch |= !locator;
                columns.push((declared, index));
            } else if kind.is_none() || locator {
                return Err(invalid("missing required column"));
            }
        }
        if columns.len() != count {
            return Err(invalid("unknown or duplicate column"));
        }
        if kind == Some(Kind::Update) && !has_patch {
            return Err(invalid("Update needs a non-key column"));
        }
        Ok(Self(columns, None))
    }
}

#[cfg(test)]
pub(super) fn prepare(
    def: &TableDef,
    batch: RecordBatch,
    limits: &DynamicLimits,
) -> Result<(RecordBatch, Vec<Mutation>, [u8; 32]), EngineError> {
    let columns = Columns::bind(def, batch.schema_ref(), None)?;
    let PreparedInput { batch, digest } =
        prepare_bound(def, batch, limits, columns, &LogicalType::TIMESTAMP_MICROS)?;
    let batch = batch.into_batch();
    let keys = KeyCodec::new(def.limits())
        .prepare(def, &batch, None)
        .map_err(prepared_key_error)?;
    let mutations = prepared_mutations(keys);
    Ok((batch, mutations, digest))
}

pub(super) struct PreparedInput {
    pub batch: ValidatedBatch,
    pub digest: [u8; 32],
}

pub(super) fn prepare_bound(
    def: &TableDef,
    batch: RecordBatch,
    limits: &DynamicLimits,
    columns: Columns,
    timestamps: &RangeInclusive<i64>,
) -> Result<PreparedInput, EngineError> {
    if batch.num_rows() == 0
        || batch.num_rows() > limits.max_rows
        || input_bytes(&batch) > limits.max_input_bytes as u64
    {
        return Err(invalid("empty or oversized input batch"));
    }
    let validated = ValidatedBatch::try_new(batch).map_err(invalid)?;
    let batch = validated.batch();
    // Resolve in declaration order. Physical column order and metadata layout do
    // not define request identity. Preserve row order when decoding key dictionaries.
    let mut selected = Vec::with_capacity(def.fields().len());
    for (declared, i) in columns.0 {
        let field = &def.fields()[declared];
        let physical = &batch.schema_ref().fields()[i];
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
        selected.push(ColumnCast {
            index: i,
            target: decoded_key_type(def, field, physical.data_type())?,
        });
    }
    let validated = validated.select_cast(&selected).map_err(invalid)?;
    let validated = if def.value_mode() == ValueMode::Dynamic {
        validated.normalize_dynamic(limits).map_err(dynamic_error)?
    } else {
        validated
    };
    let batch = validated.batch();
    // Interpret Dynamic input metadata before replacing fields with the declaration.
    let fields: Vec<_> = def
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, array)| {
            relation::arrow_field(field).with_data_type(array.data_type().clone())
        })
        .collect();
    let batch = validated
        .with_schema(Arc::new(Schema::new(fields)))
        .map_err(invalid)?;
    let digest = effect_digest(def, batch.batch(), timestamps, None)?;
    Ok(PreparedInput { batch, digest })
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
    effects(def, batch, &LogicalType::STORED_TIMESTAMP_MICROS)
}

pub(super) fn effect_digest(
    def: &TableDef,
    batch: &RecordBatch,
    timestamps: &RangeInclusive<i64>,
    gathered: Option<&DynamicLimits>,
) -> Result<[u8; 32], EngineError> {
    let mut hash = BufferedSha256::new();
    hash.update(b"kivodb.logical-put/1");
    hash.update(def.fingerprint());
    bytes(&mut hash, def.identity().table_id.as_bytes());
    bytes(&mut hash, def.identity().history_id.as_bytes());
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
    let mut budget = gathered
        .filter(|_| def.value_mode() == ValueMode::Dynamic)
        .map(|limits| crate::storage::DynamicBudget::new(limits, batch.num_rows()))
        .transpose()
        .map_err(dynamic_error)?;
    for row in 0..batch.num_rows() {
        for node in &nodes {
            let count = node.hash(row, &mut hash, timestamps)?;
            if matches!(node.kind, Kind::Dynamic)
                && let Some(budget) = &mut budget
            {
                budget
                    .gathered(node.array.as_struct(), row, count)
                    .map_err(dynamic_error)?;
            }
        }
    }
    Ok(hash.finalize())
}

fn effects(
    def: &TableDef,
    batch: &RecordBatch,
    timestamps: &RangeInclusive<i64>,
) -> Result<(Vec<Mutation>, [u8; 32]), EngineError> {
    let digest = effect_digest(def, batch, timestamps, None)?;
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
    Ok((mutations, digest))
}

pub(super) fn prepared_key_error(error: PreparationError) -> EngineError {
    match error {
        PreparationError::Logical(error) => key_error(error),
        PreparationError::Physical(error) => crate::checkpoint::key_error(error),
    }
}

pub(super) fn key_error(error: crate::index::KeyError) -> EngineError {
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

// Coalesce small logical tags and lengths. Large values bypass the buffer.
// The byte stream is shared by request identity and WAL replay.
struct BufferedSha256 {
    hash: Sha256,
    pending: [u8; 256],
    len: usize,
}

impl BufferedSha256 {
    fn new() -> Self {
        Self {
            hash: Sha256::new(),
            pending: [0; 256],
            len: 0,
        }
    }

    fn update(&mut self, value: impl AsRef<[u8]>) {
        let bytes = value.as_ref();
        if bytes.len() > self.pending.len() - self.len {
            self.flush();
            if bytes.len() >= self.pending.len() {
                self.hash.update(bytes);
                return;
            }
        }
        let end = self.len + bytes.len();
        self.pending[self.len..end].copy_from_slice(bytes);
        self.len = end;
    }

    fn flush(&mut self) {
        self.hash.update(&self.pending[..self.len]);
        self.len = 0;
    }

    fn finalize(mut self) -> [u8; 32] {
        self.flush();
        self.hash.finalize().into()
    }
}

fn bytes(hash: &mut BufferedSha256, value: &[u8]) {
    hash.update((value.len() as u64).to_le_bytes());
    hash.update(value);
}
impl Node<'_> {
    fn hash(
        &self,
        row: usize,
        hash: &mut BufferedSha256,
        timestamps: &RangeInclusive<i64>,
    ) -> Result<usize, EngineError> {
        if self.array.is_null(row) {
            if !self.nullable {
                return Err(invalid("NULL in nonnullable field"));
            }
            hash.update([0]);
            return Ok(0);
        }
        // Dictionary wrappers are not part of logical identity.
        if let Kind::Dictionary(keys, value) = &self.kind {
            return value.hash(keys[row], hash, timestamps);
        }
        hash.update([1]);
        match &self.kind {
            Kind::Struct(children) => {
                for n in children {
                    n.hash(row, hash, timestamps)?;
                }
            }
            Kind::List(child) => {
                let offsets = self.array.as_list::<i32>().value_offsets();
                hash.update(((offsets[row + 1] - offsets[row]) as u64).to_le_bytes());
                for i in offsets[row]..offsets[row + 1] {
                    child.hash(i as usize, hash, timestamps)?;
                }
            }
            Kind::Dynamic => {
                let a = self.array.as_struct();
                let metadata = a.column(0).as_binary::<i32>().value(row);
                let value = a.column(1).as_binary::<i32>().value(row);
                // Dynamic is a root field only. Put and Update normalized these
                // immutable bytes. Replay checked them with validate_stored_variant.
                return variant(Variant::new(metadata, value), hash);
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
                        if !timestamps.contains(&v) {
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
        Ok(0)
    }
}

fn variant(value: Variant<'_, '_>, hash: &mut BufferedSha256) -> Result<usize, EngineError> {
    use parquet_variant::Variant as V;
    macro_rules! number {
        ($tag:expr, $v:expr) => {{
            hash.update([$tag]);
            hash.update($v.to_le_bytes());
        }};
    }
    let mut nodes = 1;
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
                nodes += variant(child.map_err(invalid)?, hash)?;
            }
        }
        V::Object(v) => {
            hash.update([22]);
            hash.update((v.len() as u64).to_le_bytes());
            let mut previous = None;
            for field in v.iter_try() {
                let (name, value) = field.map_err(invalid)?;
                if previous.is_some_and(|last| last >= name) {
                    return Err(invalid("duplicate or unsorted Variant object field"));
                }
                previous = Some(name);
                bytes(hash, name.as_bytes());
                nodes += variant(value, hash)?;
            }
        }
    }
    Ok(nodes)
}

/// Normalize and hash the ordered request, including keys that may not match
/// any row. Declaration order makes the digest independent of Arrow column order.
pub(super) fn partial(
    definition: &TableDef,
    batch: RecordBatch,
    limits: &DynamicLimits,
    kind: super::input_shape::MutationKind,
    bindings: Columns,
) -> Result<(ValidatedBatch, Vec<EncodedKey>, [u8; 32]), EngineError> {
    if batch.num_rows() == 0
        || batch.num_rows() > limits.max_rows
        || input_bytes(&batch) > limits.max_input_bytes as u64
    {
        return Err(invalid("empty or oversized mutation input"));
    }
    let validated = bindings.normalize_partial(batch, definition, limits)?;
    let batch = validated.batch();
    let mut fields = Vec::new();
    let mut columns = Vec::new();
    let mut hash = BufferedSha256::new();
    hash.update(match kind {
        super::input_shape::MutationKind::Delete => b"kivodb.delete/1".as_slice(),
        super::input_shape::MutationKind::Update => b"kivodb.update/1".as_slice(),
    });
    hash.update(definition.fingerprint());
    bytes(&mut hash, definition.identity().table_id.as_bytes());
    bytes(&mut hash, definition.identity().history_id.as_bytes());
    hash.update(definition.schema_version().to_le_bytes());
    hash.update((batch.num_rows() as u64).to_le_bytes());
    let primary = definition
        .key(definition.primary_key())
        .expect("validated primary key");
    for (declared, index) in bindings.0 {
        let field = &definition.fields()[declared];
        let source = batch.schema_ref().field(index);
        let array = batch.column(index);
        if source
            .metadata()
            .get("kivodb.field_id")
            .is_some_and(|v| v.parse::<u64>().ok() != Some(field.id))
        {
            return Err(invalid("mutation field identity"));
        }
        if field.logical_type != LogicalType::Dynamic
            && source.metadata().contains_key("ARROW:extension:name")
        {
            return Err(invalid("unexpected extension on mutation column"));
        }
        let node = bind(
            &field.logical_type,
            field.nullable,
            source,
            array,
            &field.name,
        )?;
        // A primary key identifies an existing row. A patch introduces new values.
        let timestamps = if primary.fields.iter().any(|path| path.0[0] == field.id) {
            &LogicalType::STORED_TIMESTAMP_MICROS
        } else {
            &LogicalType::TIMESTAMP_MICROS
        };
        hash.update(field.id.to_le_bytes());
        for row in 0..array.len() {
            node.hash(row, &mut hash, timestamps)?;
        }
        let target = relation::arrow_field(field);
        columns.push(ColumnCast {
            index,
            target: (array.data_type() != target.data_type()).then(|| target.data_type().clone()),
        });
        fields.push(target);
    }
    let batch = validated
        .select_cast(&columns)
        .and_then(|b| b.with_schema(Arc::new(Schema::new(fields))))
        .map_err(invalid)?;
    let codec = KeyCodec::new(definition.limits());
    let mut keys = Vec::with_capacity(batch.batch().num_rows());
    codec
        .visit_partial_primary(definition, batch.batch(), |key| keys.push(key))
        .map_err(key_error)?;
    Ok((batch, keys, hash.finalize()))
}

/// Use the same ordered-run and bounded distinct-key model without encoding again.
pub(super) fn prepared_index_cost(
    keys: &PreparedKeys<'_>,
    retained: u64,
    raw_retained_limit: u64,
) -> Result<(u64, u64), EngineError> {
    let mut runs = PrimaryRuns::new();
    for row in keys.primary() {
        runs.observe(row.key.clone());
    }
    let runs = runs.finish(keys.primary().iter().map(|row| Ok(row.key.clone())))?;
    index_cost_from_totals(
        keys.definition(),
        keys.batch().num_rows(),
        runs,
        keys.index_bytes(),
        retained,
        raw_retained_limit,
    )
}

pub(super) fn prepared_mutations(keys: PreparedKeys<'_>) -> Vec<Mutation> {
    keys.into_primary()
        .into_iter()
        .map(|row| Mutation {
            primary_key: row.key.as_bytes().to_vec(),
            kind: MutationKind::Put,
            payload_row: Some(row.input_ordinal),
        })
        .collect()
}
