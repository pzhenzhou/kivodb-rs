//! The v4 effect binds canonical columns to matched logical keys in input order.
use arrow_array::RecordBatch;

use super::{BufferedSha256, bind, bytes, invalid, relation};
use crate::common::schema::{LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::wal::Mutation;

pub(in crate::write) fn digest(
    def: &TableDef,
    mutations: &[Mutation],
    payload: Option<&RecordBatch>,
) -> Result<[u8; 32], EngineError> {
    let mut hash = BufferedSha256::new();
    hash.update(b"kivodb.logical-assign/1");
    hash.update(def.fingerprint());
    bytes(&mut hash, def.identity().table_id.as_bytes());
    bytes(&mut hash, def.identity().history_epoch.as_bytes());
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
            .insert("kivodb.field_id".into(), f.id.to_string());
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
