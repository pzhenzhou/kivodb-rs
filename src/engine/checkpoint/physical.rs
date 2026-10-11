//! Exact Vortex physical batches shared by local writers and validators.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, RecordBatch, StringArray, StructArray, UInt32Array, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use arrow_select::take::take;

use super::{ArtifactKind, bound, corrupt};
use crate::api::EngineError;
use crate::common::config::{CheckpointConfig, PostingLimits, SchemaLimits};
use crate::common::schema::{FieldPath, TableDef};
use crate::index::{EncodedKey, KeyCodec, PostingPage};

pub(crate) fn normalize(batch: &RecordBatch) -> Result<RecordBatch, EngineError> {
    fn dtype(d: &DataType) -> DataType {
        match d {
            DataType::Dictionary(_, v) => dtype(v),
            DataType::Struct(fs) => DataType::Struct(
                fs.iter()
                    .map(|f| Arc::new(f.as_ref().clone().with_data_type(dtype(f.data_type()))))
                    .collect(),
            ),
            DataType::List(f) => DataType::List(Arc::new(
                f.as_ref().clone().with_data_type(dtype(f.data_type())),
            )),
            other => other.clone(),
        }
    }
    let fields = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone().with_data_type(dtype(f.data_type())))
        .collect::<Vec<_>>();
    let arrays = batch
        .columns()
        .iter()
        .zip(&fields)
        .map(|(a, f)| arrow_cast::cast(a, f.data_type()).map_err(corrupt))
        .collect::<Result<Vec<_>, _>>()?;
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(
            fields,
            batch.schema().metadata().clone(),
        )),
        arrays,
    )
    .map_err(corrupt)
}
pub(crate) fn data(
    rows: RecordBatch,
    revisions: Vec<u64>,
    ordinals: Vec<u64>,
) -> Result<RecordBatch, EngineError> {
    let meta = rows.schema().metadata().clone();
    let fields = rows.schema().fields().clone();
    let columns = rows.columns().to_vec();
    let row = StructArray::new(fields, columns, None);
    batch(
        vec![
            (
                Field::new("row", row.data_type().clone(), false),
                Arc::new(row),
            ),
            u64s("revision", revisions),
            u64s("mutation_ordinal", ordinals),
        ],
        meta,
    )
}
pub(crate) fn rows(data: &RecordBatch, schema: &Schema) -> Result<RecordBatch, EngineError> {
    if data.num_columns() != 3 {
        return Err(corrupt("data column count"));
    }
    let row = data
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| corrupt("data row struct"))?;
    if data.num_columns() != 3 || data.schema().field(0).name() != "row" || row.null_count() != 0 {
        return Err(corrupt("data schema"));
    }
    RecordBatch::try_new(Arc::new(schema.clone()), row.columns().to_vec()).map_err(corrupt)
}
pub(crate) fn physical_paths(def: &TableDef) -> BTreeMap<u64, Vec<u64>> {
    let mut tuples: BTreeMap<Vec<FieldPath>, u64> = BTreeMap::new();
    let mut paths: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for key in def.keys() {
        let physical = *tuples.entry(key.fields.clone()).or_insert(key.id);
        paths.entry(physical).or_default().push(key.id);
    }
    let mut timeline = Vec::new();
    for id in def
        .partition_key()
        .into_iter()
        .chain([def.sort_key(), def.primary_key()])
    {
        timeline.extend(
            def.keys()
                .iter()
                .find(|k| k.id == id)
                .expect("validated key")
                .fields
                .clone(),
        );
    }
    let physical = *tuples.get(&timeline).unwrap_or(&0);
    paths.entry(physical).or_default().push(0);
    paths
}
#[derive(Default)]
pub(crate) struct Dictionaries {
    values: BTreeMap<FieldPath, BTreeMap<EncodedKey, u64>>,
    pub bytes: u64,
}
impl Dictionaries {
    pub fn new() -> Self {
        Self::default()
    }
}
pub(crate) fn add_dictionary(
    keys: &crate::index::RowKeys,
    dictionaries: &mut Dictionaries,
    limit: u64,
) -> Result<(), EngineError> {
    for (path, key) in &keys.fields {
        let values = dictionaries.values.entry(path.clone()).or_default();
        if !values.contains_key(key) {
            let bytes = dictionaries
                .bytes
                .saturating_add(key.as_bytes().len() as u64 * 4 + 128);
            bound("field dictionary workspace", bytes, limit)?;
            values.insert(key.clone(), 0);
            dictionaries.bytes = bytes;
        }
    }
    Ok(())
}
pub(crate) fn number_dictionaries(dictionaries: &mut Dictionaries) {
    for values in dictionaries.values.values_mut() {
        for (id, value) in values.values_mut().enumerate() {
            *value = id as u64;
        }
    }
}
pub(crate) fn indexes(
    def: &TableDef,
    data: &RecordBatch,
    row_schema: &Schema,
    file: &str,
    c: &CheckpointConfig,
    dictionaries: &Dictionaries,
    mut emit: impl FnMut(ArtifactKind, RecordBatch, u64) -> Result<(), EngineError>,
) -> Result<(), EngineError> {
    let rows = rows(data, row_schema)?;
    let codec = KeyCodec::new(&SchemaLimits::default());
    let binding = codec.bind(def, &rows).map_err(corrupt)?;
    let mut keys = Vec::new();
    let mut key_bytes = 0u64;
    for row in 0..rows.num_rows() {
        let k = binding
            .encode_row_bounded(
                row as u64,
                (c.memory_bytes.saturating_sub(key_bytes) / 8) as usize,
            )
            .map_err(super::key_error)?;
        key_bytes = key_bytes.saturating_add(
            512 + k
                .named
                .iter()
                .map(|(_, k)| k.as_bytes().len() as u64 * 8 + 64)
                .sum::<u64>()
                + k.fields
                    .iter()
                    .map(|(_, k)| k.as_bytes().len() as u64 * 8 + 64)
                    .sum::<u64>(),
        );
        bound("index workspace", key_bytes, c.memory_bytes)?;
        keys.push(k);
    }
    let needed: BTreeSet<_> = def
        .keys()
        .iter()
        .flat_map(|k| k.fields.iter().map(|p| p.0[0]))
        .collect();
    let mut key_fields = Vec::new();
    let mut key_arrays = Vec::new();
    for f in def.fields().iter().filter(|f| needed.contains(&f.id)) {
        let i = rows.schema().index_of(&f.name).map_err(corrupt)?;
        key_fields.push(rows.schema().field(i).clone());
        key_arrays.push(rows.column(i).clone());
    }
    let typed = Arc::new(StructArray::new(key_fields.into(), key_arrays, None)) as ArrayRef;
    for (physical, aliases) in physical_paths(def) {
        let tuple = |n: usize| -> &EncodedKey {
            if physical == 0 {
                &keys[n].timeline
            } else {
                &keys[n]
                    .named
                    .iter()
                    .find(|(id, _)| *id == physical)
                    .expect("bound key")
                    .1
            }
        };
        let mut order = (0..rows.num_rows()).collect::<Vec<_>>();
        order.sort_by(|a, b| (tuple(*a), &keys[*a].primary).cmp(&(tuple(*b), &keys[*b].primary)));
        let selection = UInt64Array::from(order.iter().map(|r| *r as u64).collect::<Vec<_>>());
        let selected = take(typed.as_ref(), &selection, None).map_err(corrupt)?;
        let output = batch(
            vec![
                (
                    Field::new("keys", selected.data_type().clone(), false),
                    selected,
                ),
                binary("key_tuple", order.iter().map(|r| tuple(*r).as_bytes())),
                binary(
                    "pk_tuple",
                    order.iter().map(|r| keys[*r].primary.as_bytes()),
                ),
                (
                    Field::new("revision", DataType::UInt64, false),
                    take(data.column(1).as_ref(), &selection, None).map_err(corrupt)?,
                ),
                (
                    Field::new("mutation_ordinal", DataType::UInt64, false),
                    take(data.column(2).as_ref(), &selection, None).map_err(corrupt)?,
                ),
                strings("file_id", vec![file; order.len()]),
                u64s("row_ordinal", order.iter().map(|r| *r as u64).collect()),
            ],
            Default::default(),
        )?;
        emit(
            ArtifactKind::Ordered {
                file: file.into(),
                physical_key: physical,
                aliases,
            },
            output,
            key_bytes,
        )?;
    }
    let paths: BTreeSet<_> = def.keys().iter().flat_map(|k| k.fields.clone()).collect();
    for path in paths {
        let (field, values) = field_column(def, &rows, &path)?;
        let mut dictionary: BTreeMap<EncodedKey, Vec<u64>> = BTreeMap::new();
        for (row, k) in keys.iter().enumerate() {
            let value = k
                .fields
                .iter()
                .find(|(p, _)| *p == path)
                .expect("bound field")
                .1
                .clone();
            dictionary.entry(value).or_default().push(row as u64);
        }
        let mut representatives = Vec::new();
        let mut value_keys = Vec::new();
        let mut ids = Vec::new();
        let mut pages = Vec::new();
        let mut spans = Vec::new();
        let mut counts = Vec::new();
        let mut payloads = Vec::new();
        let mut encodings = Vec::new();
        for (key, offsets) in dictionary {
            let id = *dictionaries
                .values
                .get(&path)
                .and_then(|d| d.get(&key))
                .ok_or_else(|| corrupt("checkpoint dictionary ID"))?;
            let mut domains: BTreeMap<u64, Vec<u16>> = BTreeMap::new();
            for ordinal in &offsets {
                domains
                    .entry(ordinal / 65536)
                    .or_default()
                    .push((ordinal % 65536) as u16);
            }
            for (page_no, offsets_in_page) in domains {
                let mut page =
                    PostingPage::empty_for(rows.num_rows() as u64, page_no).map_err(corrupt)?;
                for offset in &offsets_in_page {
                    page.set_member(u64::from(*offset), true).map_err(corrupt)?;
                }
                let (encoding, payload) = encode_posting(&offsets_in_page, &page)?;
                representatives.push(offsets[0]);
                value_keys.push(key.clone());
                ids.push(id);
                pages.push(page_no);
                spans.push(u64::from(page.span()));
                counts.push(page.cardinality());
                encodings.push(encoding);
                payloads.push(payload);
            }
        }
        let len = representatives.len();
        let selected =
            take(values.as_ref(), &UInt64Array::from(representatives), None).map_err(corrupt)?;
        emit(
            ArtifactKind::Field {
                file: file.into(),
                path,
            },
            batch(
                vec![
                    (field.with_name("value"), selected),
                    binary("value_key", value_keys.iter().map(|k| k.as_bytes())),
                    u64s("value_id", ids),
                    strings("file_id", vec![file; len]),
                    u64s("page_no", pages),
                    u64s("page_span", spans),
                    u64s("cardinality", counts),
                    u32s("encoding", encodings),
                    u32s("payload_version", vec![1; len]),
                    binary("payload", payloads.iter().map(Vec::as_slice)),
                ],
                Default::default(),
            )?,
            key_bytes,
        )?;
    }
    Ok(())
}
fn field_column(
    def: &TableDef,
    batch: &RecordBatch,
    path: &FieldPath,
) -> Result<(Field, ArrayRef), EngineError> {
    let mut fields = def.fields();
    let mut array = None;
    let mut physical = batch.schema().fields().clone();
    let mut columns = batch.columns().to_vec();
    let mut output = None;
    for id in &path.0 {
        let field = fields
            .iter()
            .find(|f| f.id == *id)
            .ok_or_else(|| corrupt("field path"))?;
        let i = physical
            .iter()
            .position(|f| f.name() == &field.name)
            .ok_or_else(|| corrupt("physical field"))?;
        array = Some(columns[i].clone());
        output = Some(physical[i].as_ref().clone());
        if let crate::common::schema::LogicalType::Struct { fields: children } = &field.logical_type
        {
            let a = columns[i]
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| corrupt("struct key field"))?;
            physical = a.fields().clone();
            columns = a.columns().to_vec();
            fields = children;
        }
    }
    Ok((
        output.ok_or_else(|| corrupt("empty field path"))?,
        array.ok_or_else(|| corrupt("empty field path"))?,
    ))
}
fn batch(
    columns: Vec<(Field, ArrayRef)>,
    metadata: std::collections::HashMap<String, String>,
) -> Result<RecordBatch, EngineError> {
    let (fields, arrays): (Vec<_>, Vec<_>) = columns.into_iter().unzip();
    RecordBatch::try_new(
        Arc::new(Schema::new_with_metadata(fields, metadata)),
        arrays,
    )
    .map_err(corrupt)
}
fn binary<'a>(name: &str, values: impl Iterator<Item = &'a [u8]>) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::Binary, false),
        Arc::new(BinaryArray::from_iter_values(values)),
    )
}
fn strings(name: &str, values: Vec<&str>) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::Utf8, false),
        Arc::new(StringArray::from(values)),
    )
}
fn u64s(name: &str, values: Vec<u64>) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::UInt64, false),
        Arc::new(UInt64Array::from(values)),
    )
}

pub(crate) fn encode_posting(
    offsets: &[u16],
    page: &PostingPage,
) -> Result<(u32, Vec<u8>), EngineError> {
    let mut array = (offsets.len() as u64).to_be_bytes().to_vec();
    for o in offsets {
        array.extend_from_slice(&o.to_be_bytes());
    }
    let mut ranges: Vec<(u32, u32)> = Vec::new();
    for o in offsets {
        let o = u32::from(*o);
        if let Some(last) = ranges.last_mut()
            && last.1 == o
        {
            last.1 += 1;
            continue;
        }
        ranges.push((o, o + 1));
    }
    let mut range = (ranges.len() as u64).to_be_bytes().to_vec();
    for (start, end) in ranges {
        range.extend_from_slice(&start.to_be_bytes());
        range.extend_from_slice(&end.to_be_bytes());
    }
    let roaring = page.encode(&PostingLimits::default()).map_err(corrupt)?;
    Ok([(1, array), (2, range), (3, roaring)]
        .into_iter()
        .min_by_key(|(kind, bytes)| (bytes.len(), *kind))
        .expect("three encodings"))
}

fn u32s(name: &str, values: Vec<u32>) -> (Field, ArrayRef) {
    (
        Field::new(name, DataType::UInt32, false),
        Arc::new(UInt32Array::from(values)),
    )
}

/// Decode only after validating allocation-driving counts and the u64 domain.
pub(crate) fn decode_posting(
    encoding: u32,
    version: u32,
    payload: &[u8],
    rows: u64,
    page: u64,
    span: u64,
    count: u64,
) -> Result<PostingPage, EngineError> {
    if version != 1 || !(1..=3).contains(&encoding) {
        return Err(EngineError::Unsupported {
            operation: "posting format version",
        });
    }
    let mut output = PostingPage::empty_for(rows, page).map_err(corrupt)?;
    if span != u64::from(output.span()) || count == 0 || count > span {
        return Err(corrupt("posting domain/cardinality"));
    }
    if encoding == 3 {
        return PostingPage::decode(payload, output.span(), count, &PostingLimits::default())
            .map_err(corrupt);
    }
    let n = u64::from_be_bytes(
        payload
            .get(..8)
            .ok_or_else(|| corrupt("posting header"))?
            .try_into()
            .map_err(corrupt)?,
    );
    let width = if encoding == 1 { 2 } else { 8 };
    if n == 0
        || n > count
        || n.checked_mul(width).and_then(|v| v.checked_add(8)) != Some(payload.len() as u64)
    {
        return Err(corrupt("posting count/length"));
    }
    let mut previous = 0u32;
    for (i, item) in payload[8..].chunks_exact(width as usize).enumerate() {
        let (start, end) = if encoding == 1 {
            let o = u32::from(u16::from_be_bytes(item.try_into().map_err(corrupt)?));
            (o, o + 1)
        } else {
            (
                u32::from_be_bytes(item[..4].try_into().map_err(corrupt)?),
                u32::from_be_bytes(item[4..].try_into().map_err(corrupt)?),
            )
        };
        if start >= end || end > output.span() || (i > 0 && start < previous) {
            return Err(corrupt("posting range/order"));
        }
        for offset in start..end {
            output
                .set_member(u64::from(offset), true)
                .map_err(corrupt)?;
        }
        previous = end;
    }
    if output.cardinality() != count {
        return Err(corrupt("posting cardinality"));
    }
    Ok(output)
}
pub(crate) fn validate_postings(batch: &RecordBatch, rows: u64) -> Result<(), EngineError> {
    let u64col = |name: &str| -> Result<&UInt64Array, EngineError> {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref())
            .filter(|a: &&UInt64Array| a.null_count() == 0)
            .ok_or_else(|| corrupt("posting integer column"))
    };
    let u32col = |name: &str| -> Result<&UInt32Array, EngineError> {
        batch
            .column_by_name(name)
            .and_then(|a| a.as_any().downcast_ref())
            .filter(|a: &&UInt32Array| a.null_count() == 0)
            .ok_or_else(|| corrupt("posting format column"))
    };
    let pages = u64col("page_no")?;
    let spans = u64col("page_span")?;
    let counts = u64col("cardinality")?;
    let encodings = u32col("encoding")?;
    let versions = u32col("payload_version")?;
    let payload = batch
        .column_by_name("payload")
        .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
        .ok_or_else(|| corrupt("posting payload column"))?;
    if payload.null_count() != 0 {
        return Err(corrupt("null posting payload"));
    }
    for i in 0..batch.num_rows() {
        decode_posting(
            encodings.value(i),
            versions.value(i),
            payload.value(i),
            rows,
            pages.value(i),
            spans.value(i),
            counts.value(i),
        )?;
    }
    Ok(())
}

pub(crate) fn key_range(batch: &RecordBatch) -> Result<super::KeyRange, EngineError> {
    let values = batch
        .column_by_name("key_tuple")
        .or_else(|| batch.column_by_name("value_key"))
        .and_then(|a| a.as_any().downcast_ref::<BinaryArray>())
        .ok_or_else(|| corrupt("index key range column"))?;
    if values.is_empty() || values.null_count() != 0 {
        return Err(corrupt("empty index range"));
    }
    Ok(super::KeyRange {
        lower: values.value(0).to_vec(),
        upper: values.value(values.len() - 1).to_vec(),
    })
}
