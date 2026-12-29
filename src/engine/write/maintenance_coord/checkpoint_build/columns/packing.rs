//! Plan object placement before allocating padding or starting an encoder.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{DataType, Schema};

use super::{Binding, Fields, debit};
use crate::checkpoint::corrupt;
use crate::common::schema::{Field, LogicalType};
use crate::domain::error::EngineError;
use crate::format::{MAX_PATCH_OBJECTS, PatchPack};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Domain {
    Fixed,
    Dynamic,
}
impl Domain {
    pub(super) fn of(field: &Field) -> Self {
        if matches!(field.logical_type, LogicalType::Dynamic) {
            Self::Dynamic
        } else {
            Self::Fixed
        }
    }
}
pub(super) type Outputs = BTreeMap<Domain, Fields>;

/// Absorb a complete physical object. Prefer an already pending domain.
/// Reserve a slot for Fixed even when the entire history is Dynamic.
pub(super) fn victim(
    groups: &[(Domain, Vec<PatchPack>)],
    outputs: &Outputs,
    legacy: usize,
) -> Option<usize> {
    if let Some(i) = groups.iter().position(|(_, g)| PatchPack::needs_repack(g)) {
        return Some(i);
    }
    let reserve = usize::from(
        !outputs.contains_key(&Domain::Fixed) && !groups.iter().any(|(d, _)| *d == Domain::Fixed),
    );
    if groups.len() + legacy + outputs.len() + reserve <= MAX_PATCH_OBJECTS {
        return None;
    }
    groups
        .iter()
        .enumerate()
        .filter(|(_, (d, _))| *d == Domain::Fixed || outputs.contains_key(d))
        .min_by_key(|(_, (d, g))| (!outputs.contains_key(d), g[0].source().0.length()))
        .map(|(i, _)| i)
}

/// Restore two free slots. An existing output absorbs another source
/// from its domain without opening another object.
pub(super) fn preventive_victim(
    groups: &[(Domain, Vec<PatchPack>)],
    outputs: &Outputs,
    legacy: usize,
) -> Option<usize> {
    if let Some(i) = groups.iter().position(|(_, g)| {
        PatchPack::needs_repack(g) || crate::checkpoint::compaction::ordinal::at_risk(g)
    }) {
        return Some(i);
    }
    if groups.len() + legacy + outputs.len() + 2 <= MAX_PATCH_OBJECTS {
        return None;
    }
    groups
        .iter()
        .enumerate()
        .filter(|(_, (domain, _))| {
            outputs.contains_key(domain)
                || groups.iter().filter(|(other, _)| other == domain).count() > 1
        })
        .min_by_key(|(_, (domain, g))| {
            let fragmented =
                g.iter().map(|p| p.spans().count()).sum::<usize>() < g[0].object_blocks() as usize;
            (
                !fragmented,
                !outputs.contains_key(domain),
                g[0].source().0.length(),
            )
        })
        .map(|(i, _)| i)
}

fn rows(blocks: &super::Blocks) -> usize {
    blocks.values().map(RecordBatch::num_rows).sum()
}

fn extent(fields: &Fields) -> Result<usize, EngineError> {
    fields
        .values()
        .map(rows)
        .max()
        .ok_or_else(|| corrupt("empty patch object"))
}

// Include validity, offsets, alignment and the canonical Vortex view of each
// extra element. Lists pad with empty lists, so no child elements are copied.
fn suffix(dtype: &DataType, n: u64) -> u64 {
    let children = match dtype {
        DataType::Struct(fields) => fields.iter().map(|f| suffix(f.data_type(), n)).sum(),
        DataType::List(field) => suffix(field.data_type(), 0),
        _ => 0,
    };
    512 + n * (dtype.primitive_width().unwrap_or(4) as u64 + 1 + 16) + children
}

fn workspace(fields: &Fields) -> Result<u64, EngineError> {
    let extent = extent(fields)?;
    let mut bytes = 0u64;
    for blocks in fields.values() {
        let extra = extent - rows(blocks);
        if extra == 0 && blocks.len() == 1 {
            continue;
        }
        let first = blocks
            .first_key_value()
            .ok_or_else(|| corrupt("empty patch field"))?
            .1;
        for (i, field) in first.schema_ref().fields().iter().enumerate() {
            // The suffix and the concatenated array coexist until concat returns.
            if extra != 0 {
                bytes =
                    bytes.saturating_add(suffix(field.data_type(), extra as u64).saturating_mul(2));
            }
            for batch in blocks.values() {
                bytes = bytes.saturating_add(batch.column(i).get_array_memory_size() as u64);
            }
        }
    }
    Ok(bytes)
}

/// The FileWriter separately admits the exact input, encoder scratch, footer
/// and temporary file before conversion. A refused file never reaches stage.
pub(super) fn plan(
    mut outputs: Outputs,
    slots: usize,
    remaining: &mut u64,
) -> Result<Vec<Fields>, EngineError> {
    let mut objects = Vec::new();
    if let Some(dynamic) = outputs.remove(&Domain::Dynamic) {
        debit(remaining, workspace(&dynamic)?)?;
        objects.push(dynamic);
    }
    if let Some(fixed) = outputs.remove(&Domain::Fixed) {
        let bytes = workspace(&fixed)?;
        if bytes <= *remaining {
            debit(remaining, bytes)?;
            objects.push(fixed);
        } else {
            let (dense, sparse): (Fields, Fields) =
                fixed.into_iter().partition(|((_, dense), _)| *dense);
            for group in [sparse, dense].into_iter().filter(|g| !g.is_empty()) {
                debit(remaining, workspace(&group)?)?;
                objects.push(group);
            }
        }
    }
    if objects.len() > slots {
        return Err(EngineError::ResourceExhausted {
            resource: "column patch workspace",
        });
    }
    Ok(objects)
}

// Pad only the unaddressable suffix. Zero scalars and empty byte strings
// avoid copying a large Variant or string once per unused row.
pub(super) fn padding(dtype: &arrow_schema::DataType, n: usize) -> Result<ArrayRef, EngineError> {
    if let DataType::Struct(fields) = dtype {
        let arrays = fields
            .iter()
            .map(|f| padding(f.data_type(), n))
            .collect::<Result<Vec<_>, _>>()?;
        return Ok(Arc::new(
            arrow_array::StructArray::try_new(fields.clone(), arrays, None).map_err(corrupt)?,
        ));
    }
    let data = arrow_data::ArrayData::new_null(dtype, n)
        .into_builder()
        .nulls(None)
        .build()
        .map_err(corrupt)?;
    Ok(arrow_array::make_array(data))
}

pub(super) fn pack_fields(fields: Fields) -> Result<(RecordBatch, Vec<Binding>), EngineError> {
    let extent = extent(&fields)?;
    let mut bindings = Vec::new();
    let mut schema = Vec::new();
    let mut columns = Vec::new();
    for ((field, dense), blocks) in fields {
        let mut spans = Vec::with_capacity(blocks.len());
        let mut rows = 0u32;
        for (&block, batch) in &blocks {
            spans.push((block, rows, batch.num_rows() as u16));
            rows = rows
                .checked_add(batch.num_rows() as u32)
                .ok_or_else(|| corrupt("patch count"))?;
        }
        let first = blocks
            .first_key_value()
            .ok_or_else(|| corrupt("empty patch field"))?
            .1;
        for (i, f) in first.schema_ref().fields().iter().enumerate() {
            schema.push(f.clone());
            let mut chunks = blocks
                .values()
                .map(|b| b.column(i).clone())
                .collect::<Vec<_>>();
            if extent > rows as usize {
                chunks.push(padding(f.data_type(), extent - rows as usize)?);
            }
            if chunks.len() == 1 {
                columns.push(chunks.pop().unwrap());
            } else {
                columns.push(
                    arrow_select::concat::concat(
                        &chunks.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
                    )
                    .map_err(corrupt)?,
                );
            }
        }
        bindings.push(Binding {
            stream: Default::default(),
            field,
            dense,
            rows,
            spans,
        });
    }
    Ok((
        RecordBatch::try_new(Arc::new(Schema::new(schema)), columns).map_err(corrupt)?,
        bindings,
    ))
}

#[test]
fn m9_mixed_padding_budget_and_file_fallback() {
    use arrow_array::{BooleanArray, UInt16Array};
    let sparse = RecordBatch::try_from_iter([
        ("pos_1", Arc::new(UInt16Array::from(vec![4])) as ArrayRef),
        ("sparse_1", Arc::new(BooleanArray::from(vec![true]))),
    ])
    .unwrap();
    let dense = RecordBatch::try_from_iter([(
        "f_1",
        Arc::new(BooleanArray::from(vec![false; 8192])) as ArrayRef,
    )])
    .unwrap();
    let fixed = Fields::from([
        ((1, false), BTreeMap::from([(1, sparse)])),
        ((1, true), BTreeMap::from([(0, dense)])),
    ]);
    let budget = workspace(&fixed).unwrap();
    let outputs = Outputs::from([(Domain::Fixed, fixed)]);
    let mut remaining = budget;
    let mut mixed = plan(outputs.clone(), 1, &mut remaining).unwrap();
    assert_eq!(remaining, 0);
    let (batch, bindings) = pack_fields(mixed.pop().unwrap()).unwrap();
    assert_eq!((batch.num_rows(), batch.num_columns()), (8192, 3));
    assert_eq!(bindings[0].spans, [(1, 0, 1)]);
    assert_eq!(bindings[1].spans, [(0, 0, 8192)]);
    let mut short = budget - 1;
    assert_eq!(plan(outputs.clone(), 2, &mut short).unwrap().len(), 2);
    assert!(matches!(
        plan(outputs, 1, &mut short),
        Err(EngineError::ResourceExhausted {
            resource: "column patch workspace"
        })
    ));
}
