//! Physical index and cluster tuples for a validated history.
use std::collections::BTreeMap;

use arrow_array::RecordBatch;

use super::{BoundKeys, EncodedKey, KeyBytes, KeyCodec, KeyError, PrimaryRow, scalar_layout};
use crate::common::schema::{FieldPath, PhysicalLayout, TableDef};

impl KeyCodec {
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
        let primary = bound.layout_slots(layout.primary_fields())?;
        let cluster = bound.layout_slots(layout.cluster_fields())?;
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
        let slots = bound.layout_slots(fields)?;
        (0..batch.num_rows())
            .map(|row| {
                Ok(PrimaryRow {
                    key: bound.tuple(&slots, row)?,
                    input_ordinal: row as u64,
                })
            })
            .collect()
    }
}

impl BoundKeys<'_> {
    fn layout_slots(&self, fields: &[FieldPath]) -> Result<Vec<usize>, KeyError> {
        fields
            .iter()
            .map(|path| {
                self.bindings
                    .iter()
                    .position(|(field, _)| field == path)
                    .ok_or(KeyError::InvalidInput("missing physical key binding"))
            })
            .collect()
    }

    pub(crate) fn cluster_slots(&self, layout: &PhysicalLayout) -> Result<Vec<usize>, KeyError> {
        self.layout_slots(layout.cluster_fields())
    }

    pub(crate) fn cluster_at(&self, slots: &[usize], row: usize) -> Result<EncodedKey, KeyError> {
        if row >= self.rows {
            return Err(KeyError::InvalidInput("cluster payload ordinal"));
        }
        self.tuple(slots, row)
    }
}
