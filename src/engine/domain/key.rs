//! Typed, order-preserving tuple encoding for write preparation and replay.

use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Int32Array, Int64Array,
    RecordBatch, StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType, TimeUnit};
use thiserror::Error;

use crate::common::config::SchemaLimits;
use crate::common::schema::{
    Field, FieldPath, KeyId, LogicalType, PhysicalLayout, SchemaError, TableDef,
};

mod prepared;
#[cfg(test)]
pub(crate) mod work;
pub(crate) use prepared::{PreparationError, PreparedKeys};

/// Bytes compare lexically only within the same schema and key definition.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EncodedKey(Arc<[u8]>);

impl EncodedKey {
    pub(crate) fn from_record(bytes: &[u8]) -> Result<Self, crate::domain::error::EngineError> {
        if bytes.first() != Some(&1) {
            return Err(crate::domain::error::EngineError::Corruption {
                reason: "invalid key encoding".into(),
            });
        }
        Ok(Self(bytes.into()))
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl std::borrow::Borrow<[u8]> for EncodedKey {
    fn borrow(&self) -> &[u8] {
        &self.0
    }
}

/// A complete input row's primary key. Duplicate keys keep distinct ordinals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrimaryRow {
    pub key: EncodedKey,
    pub input_ordinal: u64,
}

/// Owned key bytes for one row. Index construction consumes these in mutation order.
#[derive(Clone, Debug)]
pub struct RowKeys {
    pub primary: EncodedKey,
    pub named: Vec<(KeyId, EncodedKey)>,
    pub fields: Vec<(FieldPath, EncodedKey)>,
    /// Partition tuple, sort tuple, then primary tuple with one encoding header.
    pub timeline: EncodedKey,
}

#[derive(Debug, Error)]
pub enum KeyError {
    #[error("invalid key input: {0}")]
    InvalidInput(&'static str),
    #[error("unsupported key type: {0:?}")]
    Unsupported(DataType),
    #[error("encoded key exceeds {limit} bytes")]
    ResourceExhausted { limit: usize },
    #[error(transparent)]
    Schema(#[from] SchemaError),
}

/// Bind schema once and encode typed tuples without a PK lookup or deduplication.
pub struct KeyCodec {
    max_bytes: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum BindingPurpose {
    Encode,
    MeasureUpdate,
}

impl KeyCodec {
    /// Encode one logical PK tuple from one-row arrays in key-definition order.
    pub(crate) fn primary_tuple(
        &self,
        definition: &TableDef,
        values: &[ArrayRef],
    ) -> Result<EncodedKey, KeyError> {
        let fields = &definition
            .key(definition.primary_key())
            .ok_or(KeyError::InvalidInput("primary definition"))?
            .fields;
        if fields.len() != values.len() {
            return Err(KeyError::InvalidInput("primary tuple shape"));
        }
        let mut output = KeyBytes {
            bytes: Vec::new(),
            max: self.max_bytes,
        };
        output.write(&[1])?;
        for (path, value) in fields.iter().zip(values) {
            if value.len() != 1 || value.null_count() != 0 {
                return Err(KeyError::InvalidInput(
                    "primary tuple requires one non-null row",
                ));
            }
            Scalar::bind(value.as_ref(), &definition.resolve(path)?.0.logical_type)?
                .encode(0, &mut output.buf())?;
        }
        Ok(EncodedKey(output.bytes.into()))
    }

    /// Encode the declared primary key from a partial batch with complete key roots.
    pub(crate) fn visit_partial_primary(
        &self,
        definition: &TableDef,
        batch: &RecordBatch,
        mut visit: impl FnMut(EncodedKey),
    ) -> Result<(), KeyError> {
        let paths = &definition
            .key(definition.primary_key())
            .ok_or(KeyError::InvalidInput("missing primary definition"))?
            .fields;
        let columns = unique_columns(batch.schema_ref().fields())?;
        let needed = paths.iter().flat_map(|p| p.0.iter().copied()).collect();
        let mut bindings = BTreeMap::new();
        bind_columns(
            definition.fields(),
            batch.schema_ref().fields(),
            batch.columns(),
            &columns,
            &needed,
            &mut bindings,
        )?;
        let ordered = paths
            .iter()
            .map(|path| {
                let (field, _) = definition.resolve(path)?;
                bindings
                    .get(&field.id)
                    .ok_or(KeyError::InvalidInput("missing primary key leaf"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            let mut tuple = KeyBytes {
                bytes: vec![1],
                max: self.max_bytes,
            };
            for leaf in &ordered {
                leaf.encode(row, &mut tuple.buf())?;
            }
            visit(EncodedKey(tuple.bytes.into()));
        }
        Ok(())
    }

    /// Encode a single-field named-key tuple with the same bound and scalar
    /// encoder used by BoundKeys. NULL and unsupported values remain errors.
    pub(crate) fn field_tuple(
        &self,
        array: &dyn Array,
        logical: &LogicalType,
        row: usize,
    ) -> Result<EncodedKey, KeyError> {
        let mut output = KeyBytes {
            bytes: Vec::new(),
            max: self.max_bytes,
        };
        output.write(&[1])?;
        Scalar::bind(array, logical)?.encode(row, &mut output.buf())?;
        Ok(EncodedKey(output.bytes.into()))
    }

    /// Bind only the projected scalar PK leaves, in physical PK order.
    /// The storage reader resolves nested paths before calling this method.
    pub(crate) fn bind_projected_primary<'a>(
        &self,
        definition: &TableDef,
        layout: &PhysicalLayout,
        columns: &'a [ArrayRef],
        rows: usize,
    ) -> Result<BoundKeys<'a>, KeyError> {
        if !layout.matches(definition) || columns.len() != layout.primary_fields().len() {
            return Err(KeyError::InvalidInput("projected PK shape"));
        }
        let mut bindings = Vec::with_capacity(columns.len());
        for (path, array) in layout.primary_fields().iter().zip(columns) {
            if array.len() != rows || array.null_count() != 0 {
                return Err(KeyError::InvalidInput("projected PK validity"));
            }
            let (field, _) = definition.resolve(path)?;
            bindings.push((
                path.clone(),
                BoundValue::new(array.as_ref(), &field.logical_type)?,
            ));
        }
        let logical = definition
            .key(definition.primary_key())
            .ok_or(KeyError::InvalidInput("projected PK shape"))?
            .fields
            .iter()
            .map(|path| {
                layout
                    .primary_fields()
                    .iter()
                    .position(|physical| physical == path)
                    .ok_or(KeyError::InvalidInput("projected PK shape"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(BoundKeys {
            bindings,
            keys: BTreeMap::new(),
            primary: (0..columns.len()).collect(),
            logical,
            timeline: Vec::new(),
            rows,
            max_bytes: self.max_bytes,
        })
    }

    /// Compose the persisted cluster order from already validated row keys.
    /// Each field tuple has one codec prefix; the composed tuple has one prefix.
    pub(crate) fn cluster_from_keys(
        &self,
        layout: &PhysicalLayout,
        keys: &RowKeys,
    ) -> Result<EncodedKey, KeyError> {
        let mut out = KeyBytes {
            bytes: vec![1],
            max: self.max_bytes,
        };
        for path in layout.cluster_fields() {
            let key = keys
                .fields
                .iter()
                .find(|(field, _)| field == path)
                .ok_or(KeyError::InvalidInput("missing cluster field"))?;
            if key.1.as_bytes().first() != Some(&1) {
                return Err(KeyError::InvalidInput("cluster field codec"));
            }
            out.write(&key.1.as_bytes()[1..])?;
        }
        Ok(EncodedKey(out.bytes.into()))
    }

    pub fn new(limits: &SchemaLimits) -> Self {
        Self {
            max_bytes: limits.max_key_bytes,
        }
    }

    /// Permute an already validated WAL PK tuple into the history's physical
    /// order. This is also the delete path; it does not require a payload row.
    pub fn physical_primary(
        &self,
        definition: &TableDef,
        layout: &PhysicalLayout,
        logical: &EncodedKey,
    ) -> Result<EncodedKey, KeyError> {
        if !layout.matches(definition) {
            return Err(KeyError::InvalidInput("physical PK history"));
        }
        let fields = &definition
            .key(definition.primary_key())
            .ok_or(KeyError::InvalidInput("primary definition"))?
            .fields;
        let bytes = logical.as_bytes();
        if bytes.len() > self.max_bytes || bytes.first() != Some(&1) {
            return Err(KeyError::InvalidInput("PK tuple framing"));
        }
        let mut cursor = 1usize;
        let mut parts = BTreeMap::new();
        for path in fields {
            let start = cursor;
            let ty = &definition.resolve(path)?.0.logical_type;
            let (tag, width) = scalar_layout(ty)?;
            if bytes.get(cursor) != Some(&tag) {
                return Err(KeyError::InvalidInput("PK type tag"));
            }
            cursor += 1;
            if width != 0 {
                cursor = cursor
                    .checked_add(width)
                    .filter(|n| *n <= bytes.len())
                    .ok_or(KeyError::InvalidInput("short PK scalar"))?;
                if tag == 1 && bytes[cursor - 1] > 1 {
                    return Err(KeyError::InvalidInput("PK boolean"));
                }
            } else {
                loop {
                    let byte = *bytes
                        .get(cursor)
                        .ok_or(KeyError::InvalidInput("unterminated PK scalar"))?;
                    cursor += 1;
                    if byte == 0 {
                        match bytes.get(cursor) {
                            Some(0) => {
                                cursor += 1;
                                break;
                            }
                            Some(255) => cursor += 1,
                            _ => return Err(KeyError::InvalidInput("PK escape")),
                        }
                    }
                }
            }
            parts.insert(path, &bytes[start..cursor]);
        }
        if cursor != bytes.len() {
            return Err(KeyError::InvalidInput("trailing PK fields"));
        }
        let mut out = KeyBytes {
            bytes: vec![1],
            max: self.max_bytes,
        };
        for path in layout.primary_fields() {
            out.write(
                parts
                    .get(path)
                    .ok_or(KeyError::InvalidInput("PK field permutation"))?,
            )?;
        }
        Ok(EncodedKey(out.bytes.into()))
    }

    /// Encode the complete physical PK permutation without changing WAL keys.
    /// Every row is retained, including repeated PKs and its input ordinal.
    /// Point lookup, deletion and background consumers must use this same mapping.
    pub fn encode_layout_primary(
        &self,
        definition: &TableDef,
        batch: &RecordBatch,
        layout: &PhysicalLayout,
    ) -> Result<Vec<PrimaryRow>, KeyError> {
        self.encode_layout_fields(definition, batch, layout, layout.primary_fields())
    }

    /// Encode the complete cluster tuple, including non-PK sort fields and PK
    /// tie breakers. Preparation uses this to reject unrepresentable rows.
    pub fn encode_layout_cluster(
        &self,
        definition: &TableDef,
        batch: &RecordBatch,
        layout: &PhysicalLayout,
    ) -> Result<Vec<PrimaryRow>, KeyError> {
        self.encode_layout_fields(definition, batch, layout, layout.cluster_fields())
    }

    /// Bind once and encode within a shared key-byte allowance. The allowance
    /// includes per-row storage, one retained copy and one conversion copy of each key. A tuple
    /// stops growing before it exceeds the remaining allowance.
    pub(crate) fn visit_layout_bounded(
        &self,
        definition: &TableDef,
        batch: &RecordBatch,
        layout: &PhysicalLayout,
        mut remaining: usize,
        per_row: usize,
        mut visit: impl FnMut(PrimaryRow, PrimaryRow),
    ) -> Result<(), KeyError> {
        if !layout.matches(definition) {
            return Err(KeyError::InvalidInput(
                "physical layout schema/history mismatch",
            ));
        }
        let bound = self.bind(definition, batch)?;
        let slots = |fields: &[FieldPath]| {
            fields
                .iter()
                .map(|path| {
                    bound
                        .bindings
                        .iter()
                        .position(|(bound, _)| bound == path)
                        .ok_or(KeyError::InvalidInput("missing physical key binding"))
                })
                .collect::<Result<Vec<_>, _>>()
        };
        let primary = slots(layout.primary_fields())?;
        let cluster = slots(layout.cluster_fields())?;
        for row in 0..batch.num_rows() {
            remaining = remaining
                .checked_sub(per_row)
                .ok_or(KeyError::ResourceExhausted { limit: remaining })?;
            let key = bound.tuple_limited(&primary, row, self.max_bytes.min(remaining / 2))?;
            remaining -= key.as_bytes().len() * 2;
            let cluster = bound.tuple_limited(&cluster, row, self.max_bytes.min(remaining / 2))?;
            remaining -= cluster.as_bytes().len() * 2;
            visit(
                PrimaryRow {
                    key,
                    input_ordinal: row as u64,
                },
                PrimaryRow {
                    key: cluster,
                    input_ordinal: row as u64,
                },
            );
        }
        Ok(())
    }

    fn encode_layout_fields(
        &self,
        definition: &TableDef,
        batch: &RecordBatch,
        layout: &PhysicalLayout,
        fields: &[FieldPath],
    ) -> Result<Vec<PrimaryRow>, KeyError> {
        if !layout.matches(definition) {
            return Err(KeyError::InvalidInput(
                "physical layout schema/history mismatch",
            ));
        }
        let bound = self.bind(definition, batch)?;
        let slots = fields
            .iter()
            .map(|path| {
                bound
                    .bindings
                    .iter()
                    .position(|(p, _)| p == path)
                    .ok_or(KeyError::InvalidInput("missing physical key binding"))
            })
            .collect::<Result<Vec<_>, _>>()?;
        (0..batch.num_rows())
            .map(|row| {
                Ok(PrimaryRow {
                    key: bound.tuple(&slots, row)?,
                    input_ordinal: row as u64,
                })
            })
            .collect()
    }

    /// Bind declared key fields by name and stable path. Value-column validation
    /// and Dynamic conversion belong to write preparation, not this codec.
    pub fn bind<'a>(
        &self,
        definition: &'a TableDef,
        batch: &'a RecordBatch,
    ) -> Result<BoundKeys<'a>, KeyError> {
        if definition.fields().len() != batch.num_columns() {
            return Err(KeyError::InvalidInput("missing or extra top-level columns"));
        }
        let columns = unique_columns(batch.schema_ref().fields())?;
        if definition
            .fields()
            .iter()
            .any(|field| !columns.contains_key(field.name.as_str()))
        {
            return Err(KeyError::InvalidInput("missing declared column"));
        }
        self.bind_keys(definition, batch, columns, BindingPurpose::Encode)
    }

    /// Bind a patch for size measurement. Missing top-level fixed-width key
    /// fields use their encoded widths. Primary keys must always be present.
    pub(crate) fn bind_update_sizes<'a>(
        &self,
        definition: &'a TableDef,
        batch: &'a RecordBatch,
    ) -> Result<BoundKeys<'a>, KeyError> {
        // Materialization takes whole locator roots from storage. A sibling of
        // a nested primary leaf could therefore differ from the patch.
        if definition
            .keys()
            .iter()
            .flat_map(|key| &key.fields)
            .any(|path| path.0.len() != 1)
        {
            return Err(KeyError::InvalidInput("unknown stored nested key"));
        }
        self.bind_keys(
            definition,
            batch,
            unique_columns(batch.schema_ref().fields())?,
            BindingPurpose::MeasureUpdate,
        )
    }

    fn bind_keys<'a>(
        &self,
        definition: &'a TableDef,
        batch: &'a RecordBatch,
        columns: BTreeMap<&str, usize>,
        purpose: BindingPurpose,
    ) -> Result<BoundKeys<'a>, KeyError> {
        let mut needed: HashSet<_> = definition
            .keys()
            .iter()
            .flat_map(|key| &key.fields)
            .flat_map(|path| path.0.iter().copied())
            .collect();
        let mut values = BTreeMap::new();
        if purpose == BindingPurpose::MeasureUpdate {
            let primary = definition
                .key(definition.primary_key())
                .ok_or(KeyError::InvalidInput("missing primary definition"))?;
            for field in definition.fields() {
                if columns.contains_key(field.name.as_str()) || !needed.contains(&field.id) {
                    continue;
                }
                if primary
                    .fields
                    .iter()
                    .any(|p| p.0.first() == Some(&field.id))
                {
                    return Err(KeyError::InvalidInput("missing primary key"));
                }
                // Scalar::encode writes a type tag followed by the fixed value.
                // Missing structs and variable-width leaves have no size witness.
                let (_, width) = scalar_layout(&field.logical_type)?;
                if width == 0 {
                    return Err(KeyError::InvalidInput("unknown stored key width"));
                }
                needed.remove(&field.id);
                values.insert(
                    field.id,
                    BoundValue {
                        dictionary_keys: None,
                        scalar: Scalar::SizeOnly(1 + width),
                    },
                );
            }
        }
        bind_columns(
            definition.fields(),
            batch.schema_ref().fields(),
            batch.columns(),
            &columns,
            &needed,
            &mut values,
        )?;
        let mut bindings = Vec::new();
        let mut slots = BTreeMap::new();
        let mut keys = BTreeMap::new();
        for key in definition.keys() {
            let mut tuple = Vec::with_capacity(key.fields.len());
            for path in &key.fields {
                let slot = if let Some(slot) = slots.get(path) {
                    *slot
                } else {
                    let (field, _) = definition.resolve(path)?;
                    let value = values
                        .remove(&field.id)
                        .ok_or(KeyError::InvalidInput("missing field binding"))?;
                    let slot = bindings.len();
                    bindings.push((path.clone(), value));
                    slots.insert(path.clone(), slot);
                    slot
                };
                tuple.push(slot);
            }
            keys.insert(key.id, tuple);
        }
        let primary = keys
            .get(&definition.primary_key())
            .cloned()
            .ok_or(KeyError::InvalidInput("missing primary binding"))?;
        let mut timeline = Vec::new();
        if let Some(partition) = definition.partition_key() {
            timeline.extend_from_slice(
                keys.get(&partition)
                    .ok_or(KeyError::InvalidInput("missing partition binding"))?,
            );
        }
        timeline.extend_from_slice(
            keys.get(&definition.sort_key())
                .ok_or(KeyError::InvalidInput("missing sort binding"))?,
        );
        timeline.extend_from_slice(&primary);
        Ok(BoundKeys {
            bindings,
            keys,
            logical: primary.clone(),
            primary,
            timeline,
            rows: batch.num_rows(),
            max_bytes: self.max_bytes,
        })
    }
}

/// Borrowed immutable arrays and pre-bound field positions. Encoding has no
/// side effects; a failed row never produces a partially published key.
pub struct BoundKeys<'a> {
    bindings: Vec<(FieldPath, BoundValue<'a>)>,
    keys: BTreeMap<KeyId, Vec<usize>>,
    primary: Vec<usize>,
    logical: Vec<usize>,
    timeline: Vec<usize>,
    rows: usize,
    max_bytes: usize,
}

impl BoundKeys<'_> {
    /// Encode the declared PK field order used by WAL and increment keys.
    pub(crate) fn logical_primary_at(&self, row: usize) -> Result<EncodedKey, KeyError> {
        if row >= self.rows {
            return Err(KeyError::InvalidInput("projected PK ordinal"));
        }
        self.tuple(&self.logical, row)
    }

    pub(crate) fn primary_at(&self, row: usize) -> Result<EncodedKey, KeyError> {
        if row >= self.rows {
            return Err(KeyError::InvalidInput("projected PK ordinal"));
        }
        self.tuple(&self.primary, row)
    }

    /// Preserve all input rows and input order, including repeated full PKs.
    pub fn encode_primary(&self) -> Result<Vec<PrimaryRow>, KeyError> {
        (0..self.rows)
            .map(|row| {
                Ok(PrimaryRow {
                    key: self.tuple(&self.primary, row)?,
                    input_ordinal: row as u64,
                })
            })
            .collect()
    }

    /// Check declared access-path bounds before accepting a business write.
    /// Temporary tuples are discarded; this builds no index or duplicate map.
    pub(crate) fn check_secondary(&self) -> Result<(), KeyError> {
        for row in 0..self.rows {
            for tuple in self.keys.values().filter(|tuple| **tuple != self.primary) {
                self.tuple(tuple, row)?;
            }
            self.tuple(&self.timeline, row)?;
        }
        Ok(())
    }

    pub fn encode_row(&self, ordinal: u64) -> Result<RowKeys, KeyError> {
        self.encode_row_bounded(ordinal, usize::MAX)
    }

    /// Bound aggregate row-key bytes before growing tuple buffers.
    pub(crate) fn encode_row_bounded(
        &self,
        ordinal: u64,
        mut remaining: usize,
    ) -> Result<RowKeys, KeyError> {
        let row = usize::try_from(ordinal)
            .map_err(|_| KeyError::InvalidInput("row ordinal out of bounds"))?;
        if row >= self.rows {
            return Err(KeyError::InvalidInput("row ordinal out of bounds"));
        }
        let mut encode = |slots: &[usize]| {
            let key = self.tuple_limited(slots, row, self.max_bytes.min(remaining))?;
            remaining -= key.as_bytes().len();
            Ok::<_, KeyError>(key)
        };
        let primary = encode(&self.primary)?;
        let named = self
            .keys
            .iter()
            .map(|(id, slots)| Ok((*id, encode(slots)?)))
            .collect::<Result<_, KeyError>>()?;
        let fields = self
            .bindings
            .iter()
            .enumerate()
            .map(|(slot, (path, _))| Ok((path.clone(), encode(&[slot])?)))
            .collect::<Result<_, KeyError>>()?;
        let timeline = encode(&self.timeline)?;
        Ok(RowKeys {
            primary,
            named,
            fields,
            timeline,
        })
    }

    /// Encode one declared named key for `row` into a caller-owned buffer.
    /// Produces the exact same bytes as `encode_row(row as u64)?.named` for
    /// `key_id` without encoding unrelated keys or allocating per row.
    pub(crate) fn encode_named_key_into(
        &self,
        key_id: KeyId,
        row: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), KeyError> {
        if row >= self.rows {
            return Err(KeyError::InvalidInput("row ordinal out of bounds"));
        }
        let slots = self
            .keys
            .get(&key_id)
            .ok_or(KeyError::InvalidInput("missing declared named key"))?;
        out.clear();
        let mut sink = KeyBuf {
            bytes: out,
            max: self.max_bytes,
        };
        sink.write(&[1])?;
        for slot in slots {
            self.bindings[*slot].1.encode(row, &mut sink)?;
        }
        Ok(())
    }

    fn tuple(&self, slots: &[usize], row: usize) -> Result<EncodedKey, KeyError> {
        self.tuple_limited(slots, row, self.max_bytes)
    }

    fn tuple_limited(
        &self,
        slots: &[usize],
        row: usize,
        max: usize,
    ) -> Result<EncodedKey, KeyError> {
        #[cfg(test)]
        work::tuple();
        let mut out = KeyBytes {
            bytes: Vec::new(),
            max,
        };
        let mut sink = out.buf();
        sink.write(&[1])?;
        for slot in slots {
            self.bindings[*slot].1.encode(row, &mut sink)?;
        }
        Ok(EncodedKey(out.bytes.into()))
    }
}

fn unique_columns(fields: &arrow_schema::Fields) -> Result<BTreeMap<&str, usize>, KeyError> {
    let mut columns = BTreeMap::new();
    for (index, field) in fields.iter().enumerate() {
        if columns.insert(field.name().as_str(), index).is_some() {
            return Err(KeyError::InvalidInput("duplicate Arrow field name"));
        }
    }
    Ok(columns)
}

fn bind_columns<'a>(
    declared: &[Field],
    physical: &arrow_schema::Fields,
    arrays: &'a [ArrayRef],
    columns: &BTreeMap<&str, usize>,
    needed: &HashSet<u64>,
    values: &mut BTreeMap<u64, BoundValue<'a>>,
) -> Result<(), KeyError> {
    for field in declared.iter().filter(|field| needed.contains(&field.id)) {
        let index = *columns
            .get(field.name.as_str())
            .ok_or(KeyError::InvalidInput("missing key column"))?;
        check_field_metadata(field, &physical[index])?;
        let array = arrays[index].as_ref();
        if array.null_count() != 0 {
            return Err(KeyError::InvalidInput("NULL key or parent"));
        }
        if let LogicalType::Struct { fields } = &field.logical_type {
            let parent = array
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or(KeyError::InvalidInput("Arrow key parent is not a struct"))?;
            let columns = unique_columns(parent.fields())?;
            bind_columns(
                fields,
                parent.fields(),
                parent.columns(),
                &columns,
                needed,
                values,
            )?;
        } else {
            values.insert(field.id, BoundValue::new(array, &field.logical_type)?);
        }
    }
    Ok(())
}

fn check_field_metadata(declared: &Field, physical: &arrow_schema::Field) -> Result<(), KeyError> {
    if physical.metadata().contains_key("ARROW:extension:name") {
        return Err(KeyError::Unsupported(physical.data_type().clone()));
    }
    if let Some(id) = physical.metadata().get("kivodb.field_id")
        && id.parse::<u64>().ok() != Some(declared.id)
    {
        return Err(KeyError::InvalidInput("field identity metadata disagrees"));
    }
    Ok(())
}

struct BoundValue<'a> {
    dictionary_keys: Option<&'a dyn Array>,
    scalar: Scalar<'a>,
}

impl<'a> BoundValue<'a> {
    fn new(array: &'a dyn Array, logical: &LogicalType) -> Result<Self, KeyError> {
        if let Some(dictionary) = array.as_any_dictionary_opt() {
            return Ok(Self {
                dictionary_keys: Some(dictionary.keys()),
                scalar: Scalar::bind(dictionary.values().as_ref(), logical)?,
            });
        }
        Ok(Self {
            dictionary_keys: None,
            scalar: Scalar::bind(array, logical)?,
        })
    }

    fn encode(&self, row: usize, out: &mut KeyBuf<'_>) -> Result<(), KeyError> {
        #[cfg(test)]
        work::scalar();
        let row = match self.dictionary_keys {
            Some(keys) => dictionary_index(keys, row)?,
            None => row,
        };
        self.scalar.encode(row, out)
    }
}

fn dictionary_index(keys: &dyn Array, row: usize) -> Result<usize, KeyError> {
    if row >= keys.len() || keys.is_null(row) {
        return Err(KeyError::InvalidInput("invalid dictionary key"));
    }
    macro_rules! key {
        ($ty:ty) => {
            keys.as_primitive_opt::<$ty>()
                .and_then(|keys| usize::try_from(keys.value(row)).ok())
                .ok_or(KeyError::InvalidInput("invalid dictionary index"))
        };
    }
    use arrow_array::types::*;
    match keys.data_type() {
        DataType::Int8 => key!(Int8Type),
        DataType::Int16 => key!(Int16Type),
        DataType::Int32 => key!(Int32Type),
        DataType::Int64 => key!(Int64Type),
        DataType::UInt8 => key!(UInt8Type),
        DataType::UInt16 => key!(UInt16Type),
        DataType::UInt32 => key!(UInt32Type),
        DataType::UInt64 => key!(UInt64Type),
        ty => Err(KeyError::Unsupported(ty.clone())),
    }
}

fn scalar_layout(ty: &LogicalType) -> Result<(u8, usize), KeyError> {
    Ok(match ty {
        LogicalType::Bool => (1, 1),
        LogicalType::Int32 => (2, 4),
        LogicalType::Int64 => (3, 8),
        LogicalType::Uint64 => (4, 8),
        LogicalType::Utf8 => (5, 0),
        LogicalType::Binary => (6, 0),
        LogicalType::Timestamp => (7, 8),
        LogicalType::Decimal { .. } => (8, 16),
        _ => return Err(KeyError::InvalidInput("non-scalar PK")),
    })
}

enum Scalar<'a> {
    SizeOnly(usize),
    Bool(&'a BooleanArray),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    Uint64(&'a UInt64Array),
    Utf8(&'a StringArray),
    Binary(&'a BinaryArray),
    Timestamp(&'a TimestampMicrosecondArray),
    Decimal(&'a Decimal128Array, u8),
}

impl<'a> Scalar<'a> {
    fn bind(array: &'a dyn Array, logical: &LogicalType) -> Result<Self, KeyError> {
        let mismatch = || KeyError::InvalidInput("Arrow key type differs from declared type");
        macro_rules! bound {
            ($variant:ident, $ty:ty) => {
                Self::$variant(array.as_any().downcast_ref::<$ty>().ok_or_else(mismatch)?)
            };
        }
        Ok(match (logical, array.data_type()) {
            (LogicalType::Bool, DataType::Boolean) => bound!(Bool, BooleanArray),
            (LogicalType::Int32, DataType::Int32) => bound!(Int32, Int32Array),
            (LogicalType::Int64, DataType::Int64) => bound!(Int64, Int64Array),
            (LogicalType::Uint64, DataType::UInt64) => bound!(Uint64, UInt64Array),
            (LogicalType::Utf8, DataType::Utf8) => bound!(Utf8, StringArray),
            (LogicalType::Binary, DataType::Binary) => bound!(Binary, BinaryArray),
            (LogicalType::Timestamp, DataType::Timestamp(TimeUnit::Microsecond, Some(tz)))
                if tz.as_ref() == "UTC" =>
            {
                bound!(Timestamp, TimestampMicrosecondArray)
            }
            (LogicalType::Decimal { precision, scale }, DataType::Decimal128(p, s))
                if precision == p && i16::from(*scale) == i16::from(*s) =>
            {
                Self::Decimal(
                    array
                        .as_any()
                        .downcast_ref::<Decimal128Array>()
                        .ok_or_else(mismatch)?,
                    *precision,
                )
            }
            (logical, _) if !logical.is_key_type() => {
                return Err(KeyError::Unsupported(array.data_type().clone()));
            }
            _ => return Err(mismatch()),
        })
    }

    fn encode(&self, row: usize, out: &mut KeyBuf<'_>) -> Result<(), KeyError> {
        macro_rules! value {
            ($array:expr) => {{
                let array = $array;
                if row >= array.len() || array.is_null(row) {
                    return Err(KeyError::InvalidInput(
                        "NULL key or invalid dictionary reference",
                    ));
                }
                array.value(row)
            }};
        }
        match self {
            Self::SizeOnly(width) => out.write(&[0; 17][..*width]),
            Self::Bool(a) => out.write(&[1, u8::from(value!(a))]),
            Self::Int32(a) => {
                out.write(&[2])?;
                out.write(&((value!(a) as u32) ^ (1 << 31)).to_be_bytes())
            }
            Self::Int64(a) => {
                out.write(&[3])?;
                out.write(&((value!(a) as u64) ^ (1 << 63)).to_be_bytes())
            }
            Self::Uint64(a) => {
                out.write(&[4])?;
                out.write(&value!(a).to_be_bytes())
            }
            Self::Utf8(a) => {
                out.write(&[5])?;
                out.variable(value!(a).as_bytes())
            }
            Self::Binary(a) => {
                out.write(&[6])?;
                out.variable(value!(a))
            }
            Self::Timestamp(a) => {
                out.write(&[7])?;
                out.write(&((value!(a) as u64) ^ (1 << 63)).to_be_bytes())
            }
            Self::Decimal(a, precision) => {
                let coefficient = value!(a);
                if coefficient.unsigned_abs() >= 10u128.pow(u32::from(*precision)) {
                    return Err(KeyError::InvalidInput(
                        "decimal coefficient exceeds declared precision",
                    ));
                }
                out.write(&[8])?;
                out.write(&((coefficient as u128) ^ (1 << 127)).to_be_bytes())
            }
        }
    }
}

/// Pre-bound scalar encoder for repeated zero-allocation row encoding.
pub(crate) struct ScalarEncoder<'a>(Scalar<'a>);

impl<'a> ScalarEncoder<'a> {
    pub(crate) fn bind(array: &'a dyn Array, logical: &LogicalType) -> Result<Self, KeyError> {
        Scalar::bind(array, logical).map(Self)
    }

    pub(crate) fn encode_into(
        &self,
        row: usize,
        max_bytes: usize,
        out: &mut Vec<u8>,
    ) -> Result<(), KeyError> {
        out.clear();
        let mut sink = KeyBuf {
            bytes: out,
            max: max_bytes,
        };
        self.0.encode(row, &mut sink)
    }
}

struct KeyBytes {
    bytes: Vec<u8>,
    max: usize,
}

struct KeyBuf<'a> {
    bytes: &'a mut Vec<u8>,
    max: usize,
}

/// Encode one non-null scalar with the same typed ordering as index tuples.
/// Pruning callers retain NULL counts separately and must treat unsupported
/// or oversized extrema as unavailable, never as an empty value.
#[cfg(test)]
pub(crate) fn scalar_value(
    array: &dyn Array,
    logical: &LogicalType,
    row: usize,
    max_bytes: usize,
) -> Result<Vec<u8>, KeyError> {
    let mut bytes = Vec::new();
    ScalarEncoder::bind(array, logical)?.encode_into(row, max_bytes, &mut bytes)?;
    Ok(bytes)
}

impl KeyBytes {
    fn buf(&mut self) -> KeyBuf<'_> {
        KeyBuf {
            bytes: &mut self.bytes,
            max: self.max,
        }
    }

    fn write(&mut self, bytes: &[u8]) -> Result<(), KeyError> {
        self.buf().write(bytes)
    }
}

impl KeyBuf<'_> {
    fn check(&self, additional: usize) -> Result<(), KeyError> {
        if self
            .bytes
            .len()
            .checked_add(additional)
            .is_none_or(|len| len > self.max)
        {
            return Err(KeyError::ResourceExhausted { limit: self.max });
        }
        Ok(())
    }

    fn write(&mut self, bytes: &[u8]) -> Result<(), KeyError> {
        self.check(bytes.len())?;
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }

    fn variable(&mut self, value: &[u8]) -> Result<(), KeyError> {
        self.check(value.len())?;
        let extra = value.iter().filter(|byte| **byte == 0).count();
        let encoded = value
            .len()
            .checked_add(extra)
            .and_then(|len| len.checked_add(2))
            .ok_or(KeyError::ResourceExhausted { limit: self.max })?;
        self.check(encoded)?;
        for byte in value {
            self.bytes.push(*byte);
            if *byte == 0 {
                self.bytes.push(255);
            }
        }
        self.bytes.extend_from_slice(&[0, 0]);
        Ok(())
    }
}
