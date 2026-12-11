//! Preparation-local key bytes and exact lengths for the same immutable batch.
use arrow_array::RecordBatch;
use thiserror::Error;

use super::{EncodedKey, KeyBuf, KeyCodec, KeyError, PrimaryRow};
use crate::common::schema::{FieldPath, PhysicalLayout, TableDef};

/// Preserve the existing rejection owner when a physical tuple exceeds its bound.
#[derive(Debug, Error)]
pub(crate) enum PreparationError {
    #[error(transparent)]
    Logical(#[from] KeyError),
    #[error(transparent)]
    Physical(KeyError),
}

struct PhysicalKeys {
    primary: Vec<usize>,
    cluster: Vec<usize>,
}

/// Own only logical PKs. Other access paths need validated lengths until admission.
pub(crate) struct PreparedKeys<'a> {
    definition: &'a TableDef,
    batch: &'a RecordBatch,
    layout: Option<&'a PhysicalLayout>,
    primary: Vec<PrimaryRow>,
    physical_bytes: Vec<u64>,
    index_bytes: u64,
}

impl PreparedKeys<'_> {
    pub(crate) fn definition(&self) -> &TableDef {
        self.definition
    }

    pub(crate) fn batch(&self) -> &RecordBatch {
        self.batch
    }

    pub(crate) fn physical_bytes(&self, layout: &PhysicalLayout) -> Result<&[u64], KeyError> {
        if self.layout != Some(layout) {
            return Err(KeyError::InvalidInput("prepared physical layout mismatch"));
        }
        Ok(&self.physical_bytes)
    }

    pub(crate) fn primary(&self) -> &[PrimaryRow] {
        &self.primary
    }

    pub(crate) fn index_bytes(&self) -> u64 {
        self.index_bytes
    }

    pub(crate) fn into_primary(self) -> Vec<PrimaryRow> {
        self.primary
    }
}

impl KeyCodec {
    pub(crate) fn prepare<'a>(
        &self,
        definition: &'a TableDef,
        batch: &'a RecordBatch,
        layout: Option<&'a PhysicalLayout>,
    ) -> Result<PreparedKeys<'a>, PreparationError> {
        let bound = self.bind(definition, batch)?;
        let physical = layout
            .map(|layout| {
                if !layout.matches(definition) {
                    return Err(KeyError::InvalidInput(
                        "physical layout schema/history mismatch",
                    ));
                }
                let slots = |paths: &[FieldPath]| {
                    paths
                        .iter()
                        .map(|path| {
                            bound
                                .bindings
                                .iter()
                                .position(|(field, _)| field == path)
                                .ok_or(KeyError::InvalidInput("missing physical key binding"))
                        })
                        .collect::<Result<Vec<_>, _>>()
                };
                Ok(PhysicalKeys {
                    primary: slots(layout.primary_fields())?,
                    cluster: slots(layout.cluster_fields())?,
                })
            })
            .transpose()
            .map_err(PreparationError::Physical)?;
        let mut result = PreparedKeys {
            definition,
            batch,
            layout,
            primary: Vec::with_capacity(batch.num_rows()),
            physical_bytes: Vec::with_capacity(if layout.is_some() {
                batch.num_rows()
            } else {
                0
            }),
            index_bytes: 0,
        };
        let mut fragments = vec![Vec::new(); bound.bindings.len()];
        for row in 0..batch.num_rows() {
            for (fragment, (_, value)) in fragments.iter_mut().zip(&bound.bindings) {
                fragment.clear();
                let mut output = KeyBuf {
                    bytes: fragment,
                    max: self.max_bytes.saturating_sub(1),
                };
                value
                    .encode(row, &mut output)
                    .map_err(|error| match error {
                        KeyError::ResourceExhausted { .. } => KeyError::ResourceExhausted {
                            limit: self.max_bytes,
                        },
                        error => error,
                    })?;
            }
            let length = |slots: &[usize]| -> Result<usize, KeyError> {
                let bytes = slots
                    .iter()
                    .try_fold(1usize, |bytes, &slot| {
                        bytes.checked_add(fragments[slot].len())
                    })
                    .filter(|&bytes| bytes <= self.max_bytes)
                    .ok_or(KeyError::ResourceExhausted {
                        limit: self.max_bytes,
                    })?;
                Ok(bytes)
            };
            let primary_length = length(&bound.primary)?;
            #[cfg(test)]
            super::work::tuple();
            let mut bytes = Vec::with_capacity(primary_length);
            bytes.push(1);
            for &slot in &bound.primary {
                bytes.extend_from_slice(&fragments[slot]);
            }
            result.primary.push(PrimaryRow {
                key: EncodedKey(bytes.into()),
                input_ordinal: row as u64,
            });
            let mut index_bytes =
                (primary_length as u64).saturating_add(length(&bound.timeline)? as u64);
            for slots in bound.keys.values() {
                index_bytes = index_bytes.saturating_add(length(slots)? as u64);
            }
            for slot in 0..fragments.len() {
                index_bytes = index_bytes.saturating_add(length(&[slot])? as u64);
            }
            result.index_bytes = result.index_bytes.saturating_add(index_bytes);
            if let Some(physical) = &physical {
                result.physical_bytes.push(
                    (length(&physical.primary).map_err(PreparationError::Physical)? as u64)
                        .saturating_add(
                            length(&physical.cluster).map_err(PreparationError::Physical)? as u64,
                        ),
                );
            }
        }
        #[cfg(test)]
        super::work::buffers(|| {
            fragments.capacity() * size_of::<Vec<u8>>()
                + fragments.iter().map(Vec::capacity).sum::<usize>()
                + result.primary.capacity() * size_of::<PrimaryRow>()
                + result
                    .primary
                    .iter()
                    .map(|row| row.key.as_bytes().len() + 2 * size_of::<usize>())
                    .sum::<usize>()
                + result.physical_bytes.capacity() * size_of::<u64>()
                + physical.as_ref().map_or(0, |physical| {
                    (physical.primary.capacity() + physical.cluster.capacity()) * size_of::<usize>()
                })
        });
        Ok(result)
    }
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
