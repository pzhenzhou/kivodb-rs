//! Bind canonical assignments and literal path effects to matched logical keys.
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_schema::{Field, Schema};

use super::{BufferedSha256, EncodedKey, bind, bytes, invalid, relation};
use crate::api::PathEdit;
use crate::common::config::DynamicLimits;
use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::domain::path::{CanonicalPath, MAX_EDITS, PathEffect};
use crate::wal::{Mutation, MutationKind};

pub(in crate::write) fn digest(
    def: &TableDef,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
) -> Result<[u8; 32], EngineError> {
    let mut hash = BufferedSha256::new();
    hash.update(b"kivodb.logical-assign/1");
    hash.update(def.fingerprint());
    bytes(&mut hash, def.identity().table_id.as_bytes());
    bytes(&mut hash, def.identity().history_id.as_bytes());
    hash.update(def.schema_version().to_le_bytes());
    hash.update((mutations.len() as u64).to_le_bytes());
    for mutation in mutations {
        bytes(&mut hash, &mutation.primary_key);
    }
    if let Some(batch) = payload {
        hash.update((batch.num_columns() as u64).to_le_bytes());
        let mut fields = def.fields().iter();
        for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let declared = fields
                .find(|f| f.name == *field.name())
                .ok_or_else(|| invalid("assignment column order"))?;
            hash.update(declared.id.to_le_bytes());
            let node = bind(
                &declared.logical_type,
                declared.nullable,
                field,
                array,
                &declared.name,
            )?;
            for i in 0..array.len() {
                node.hash(i, &mut hash, &LogicalType::STORED_TIMESTAMP_MICROS)?;
            }
        }
    }
    Ok(hash.finalize())
}

pub(in crate::write) fn verify(
    def: &TableDef,
    batch: &RecordBatch,
    limits: &crate::common::config::DynamicLimits,
    layout: Option<&crate::common::schema::PhysicalLayout>,
) -> Result<(), EngineError> {
    let pk = def.key(def.primary_key()).expect("validated primary");
    for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
        let f = def
            .fields()
            .iter()
            .find(|f| f.name == *field.name())
            .ok_or_else(|| invalid("unknown assignment field"))?;
        let mut expected = relation::arrow_field(f);
        expected
            .metadata_mut()
            .insert("kivodb.field_id", f.id.to_string());
        if expected != **field
            || pk.fields.iter().any(|p| p.0[0] == f.id)
            || layout.is_some_and(|l| l.cluster_fields().iter().any(|p| p.0[0] == f.id))
        {
            return Err(invalid("assignment field identity or clustering"));
        }
        if f.logical_type == LogicalType::Dynamic {
            crate::storage::validate_stored_variant(field, array, &limits.validation_limits())
                .map_err(invalid)?;
        }
    }
    Ok(())
}

/// Hash normalized logical values, including all matched occurrences, independently
/// of their physical dictionary order or the file grouping used for admission.
pub(in crate::write) fn path_digest(
    def: &TableDef,
    effect: &crate::domain::path::PathEffect,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
    request: bool,
) -> Result<[u8; 32], EngineError> {
    let mut hash = BufferedSha256::new();
    if request {
        hash.update(b"kivodb.request-path/1");
    } else {
        hash.update(b"kivodb.logical-path/1");
    }
    hash.update(def.fingerprint());
    bytes(&mut hash, def.identity().table_id.as_bytes());
    bytes(&mut hash, def.identity().history_id.as_bytes());
    hash.update(def.schema_version().to_le_bytes());
    hash.update(effect.field.to_le_bytes());
    hash.update((effect.edits.len() as u64).to_le_bytes());
    for (path, set) in &effect.edits {
        bytes(&mut hash, path.encoded());
        hash.update([if *set { 1 } else { 2 }]);
    }
    hash.update((mutations.len() as u64).to_le_bytes());
    for (i, (mutation, ordinal)) in mutations.iter().zip(&effect.ordinals).enumerate() {
        bytes(&mut hash, &mutation.primary_key);
        hash.update(ordinal.to_le_bytes());
        hash.update((i as u32).to_le_bytes());
        if let Some(batch) = payload {
            for array in batch.columns() {
                let (m, v) = crate::storage::members::parts(array, i)?;
                super::variant(
                    parquet_variant::Variant::try_new(m, v).map_err(invalid)?,
                    &mut hash,
                )?;
            }
        }
    }
    Ok(hash.finalize())
}

pub(in crate::write) fn verify_paths(
    def: &TableDef,
    effect: &crate::domain::path::PathEffect,
    batch: Option<&RecordBatch>,
    limits: &crate::common::config::DynamicLimits,
) -> Result<(), EngineError> {
    use crate::domain::path::Shape;
    if !def
        .fields()
        .iter()
        .any(|f| f.id == effect.field && f.logical_type == LogicalType::Dynamic)
        || effect
            .ordinals
            .last()
            .is_some_and(|n| *n as usize >= limits.max_rows)
        || effect
            .edits
            .iter()
            .any(|(p, _)| p.depth() > limits.max_depth)
    {
        return Err(invalid("path assignment field or dimensions"));
    }
    let Some([n, d, f, k, l, s, w]) = effect.bound else {
        return Ok(());
    };
    let bound = Shape([n, d, f, k, l, s]);
    if bound.certificate(w, limits)?[6] != w {
        return Err(invalid("path replay width"));
    }
    if let Some(batch) = batch {
        let storage = limits.validation_limits();
        let mut nodes = 0u64;
        for row in 0..batch.num_rows() {
            for ((path, _), array) in effect.edits.iter().filter(|e| e.1).zip(batch.columns()) {
                let (value, _) = crate::storage::members::measure(array, row, &storage)?;
                nodes = nodes.saturating_add(value.0[0]);
                if nodes > limits.max_nodes as u64 || bound.join(value.at(path)?) != bound {
                    return Err(invalid("path certificate omits Set value"));
                }
            }
        }
    }
    Ok(())
}

/// Bound literal paths and their owned Set inputs.
pub(in crate::write) struct Paths {
    field: u64,
    edits: Vec<(CanonicalPath, Option<ArrayRef>)>,
}

impl Paths {
    pub(super) fn paths(&self) -> impl Iterator<Item = &CanonicalPath> {
        self.edits.iter().map(|(path, _)| path)
    }

    pub(in crate::write) fn revision_credit(
        &self,
        updates: &crate::index::UpdateSegment,
        rows: usize,
    ) -> u64 {
        let bytes = self
            .edits
            .iter()
            .map(|(p, _)| p.encoded().len() as u64)
            .sum();
        let chunks = crate::index::UpdateSegment::clustered_chunks(rows);
        updates.member_cost(chunks, self.edits.len(), bytes)
    }

    fn values(&self) -> impl Iterator<Item = &ArrayRef> {
        self.edits.iter().filter_map(|(_, a)| a.as_ref())
    }

    pub(in crate::write) fn measure(
        &self,
        shape: &mut crate::common::config::WriteShape,
    ) -> Result<u64, EngineError> {
        let mut sets = 0;
        for a in self.values() {
            crate::write::input_shape::measure_column(shape, a, 0, a.len(), true)?;
            sets += 1;
        }
        Ok(crate::write::input_shape::payload_bytes(shape, sets, 0))
    }

    pub(in crate::write) fn detach(&mut self, bytes: u64) -> Result<(), EngineError> {
        let values = self.values().cloned().collect::<Vec<_>>();
        let owned = crate::storage::owned_arrays::owned(
            &values,
            bytes.try_into().unwrap_or(usize::MAX),
            "accepted path values",
        )?;
        for (target, source) in self
            .edits
            .iter_mut()
            .filter_map(|(_, v)| v.as_mut())
            .zip(owned)
        {
            *target = source;
        }
        Ok(())
    }

    pub(in crate::write) fn bind(
        def: &TableDef,
        field: String,
        edits: Vec<PathEdit>,
        rows: usize,
        limits: &DynamicLimits,
    ) -> Result<Self, EngineError> {
        let target = def
            .fields()
            .iter()
            .find(|f| f.name == field && f.logical_type == LogicalType::Dynamic)
            .ok_or_else(|| invalid("expected Dynamic field"))?;
        if !(1..=MAX_EDITS).contains(&edits.len()) || rows > u32::MAX as usize {
            return Err(invalid("path edit count"));
        }
        let mut paths = Vec::with_capacity(edits.len());
        for edit in edits {
            let (path, array) = match edit {
                PathEdit::SetPath { path, values } => {
                    if values.len() != rows || values.null_count() != 0 {
                        return Err(invalid("Set needs one non-null value per key"));
                    }
                    (path, Some(values))
                }
                PathEdit::UnsetPath { path } => (path, None),
            };
            let path = CanonicalPath::new(path, limits.max_depth)?;
            if path.depth() > limits.max_fields
                || path.segments().map(str::len).sum::<usize>() > limits.max_name_bytes
            {
                return Err(invalid("path names exceed limits"));
            }
            paths.push((path, array));
        }
        paths.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        if paths.windows(2).any(|v| v[0].0.overlaps(&v[1].0)) {
            return Err(invalid("overlapping path edits"));
        }
        Ok(Self {
            field: target.id,
            edits: paths,
        })
    }

    pub(in crate::write) fn bytes(&self) -> u64 {
        crate::resources::arrow_memory::retained_bytes(self.values()) as u64
            + self
                .edits
                .iter()
                .map(|(p, _)| p.encoded().len() as u64 + 128)
                .sum::<u64>()
    }

    pub(in crate::write) fn prepare(
        self,
        def: &TableDef,
        keys: &[EncodedKey],
        limits: &DynamicLimits,
    ) -> Result<(PathEffect, Option<RecordBatch>, [u8; 32]), EngineError> {
        let mut fields = Vec::new();
        let mut arrays = Vec::new();
        let mut edits = Vec::new();
        let mut remaining = limits.clone();
        for (path, values) in self.edits {
            edits.push((path, values.is_some()));
            let Some(array) = values else { continue };
            let name = format!("s_{}", fields.len());
            let field = crate::storage::variant_field(&name, false);
            let source = if field.data_type() == array.data_type() {
                field.clone()
            } else {
                Field::new(name, array.data_type().clone(), false)
            };
            let (_, values) =
                crate::storage::convert_dynamic(&source, &array, &remaining).map_err(invalid)?;
            for i in 0..values.len() {
                let (shape, width) =
                    crate::storage::members::measure(&values, i, &limits.validation_limits())
                        .map_err(invalid)?;
                remaining.max_nodes = remaining
                    .max_nodes
                    .checked_sub(shape.0[0] as usize)
                    .ok_or_else(|| invalid("path nodes"))?;
                remaining.max_output_bytes = remaining
                    .max_output_bytes
                    .checked_sub(width as usize)
                    .ok_or_else(|| invalid("path bytes"))?;
            }
            fields.push(field);
            arrays.push(values);
        }
        let batch = (!fields.is_empty())
            .then(|| RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays))
            .transpose()
            .map_err(invalid)?;
        let effect = PathEffect {
            field: self.field,
            edits,
            ordinals: (0..keys.len() as u32).collect(),
            bound: None,
        };
        let mutations = keys
            .iter()
            .enumerate()
            .map(|(i, k)| Mutation {
                primary_key: k.as_bytes().to_vec(),
                kind: MutationKind::Patch,
                payload_row: Some(i as u64),
            })
            .collect::<Vec<_>>();
        let digest = path_digest(def, &effect, &mutations, batch.as_ref(), true)?;
        Ok((effect, batch, digest))
    }
}
