//! Original results retain their decided outcome; constructors never reevaluate it.
use std::sync::Arc;

use super::{Coverage, FormatError, IpcBounds, ObjectKind, ObjectRef, PageShape, result_schema};
use crate::common::config::ArtifactCaps;
use crate::domain::record::{OperationResult, OperationStatus};

/// Fixed wire tags, independent of the in-memory enum representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ResultKind {
    Schema = 1,
    Data = 2,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OriginalResult {
    Schema {
        definition: Arc<ObjectRef>,
    },
    Data {
        operation_id: String,
        request_digest: [u8; 32],
        outcome: OperationResult,
    },
}

/// An immutable, individually representable revision record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RevisionRecord {
    revision: u64,
    schema: [u8; 32],
    body: OriginalResult,
}
impl RevisionRecord {
    pub fn new(
        revision: u64,
        schema: [u8; 32],
        body: OriginalResult,
        caps: ArtifactCaps,
    ) -> Result<Self, FormatError> {
        if revision == 0 {
            return Err(FormatError::Corruption("zero result revision"));
        }
        match &body {
            OriginalResult::Schema { definition } if definition.kind() != ObjectKind::Schema => {
                return Err(FormatError::Corruption("result schema reference"));
            }
            OriginalResult::Data {
                operation_id,
                outcome,
                ..
            } if operation_id.is_empty()
                || operation_id.len() > super::IDENTITY_CAP
                || outcome.revision != revision
                || outcome.observed_checkpoint > revision
                || (outcome.status == OperationStatus::ConditionNotMet
                    && outcome.affected_rows != 0) =>
            {
                return Err(FormatError::Corruption(
                    "original result identity or outcome",
                ));
            }
            _ => {}
        }
        // This includes both variant payloads and the maximum ObjectRef. NULL
        // fields cannot enlarge the bound, and all numeric fields use UInt64.
        let bound = IpcBounds::for_schema(
            &result_schema(),
            PageShape {
                rows: 1,
                file_keys: 0,
                key_bytes: 0,
                object_bytes: super::OBJECT_STRING_CAP as u64,
                selection_items: 0,
            },
        )?;
        if !bound.fits(caps.encoded, caps.decoded) {
            return Err(FormatError::ResourceExhausted("single original result"));
        }
        Ok(Self {
            revision,
            schema,
            body,
        })
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn schema(&self) -> &[u8; 32] {
        &self.schema
    }

    pub fn body(&self) -> &OriginalResult {
        &self.body
    }

    pub fn kind(&self) -> ResultKind {
        match self.body {
            OriginalResult::Schema { .. } => ResultKind::Schema,
            OriginalResult::Data { .. } => ResultKind::Data,
        }
    }

    pub fn coverage(&self) -> Result<Coverage, FormatError> {
        let data = u64::from(self.kind() == ResultKind::Data);
        Coverage::new(self.revision, self.revision, 1, data, 1 - data)
    }
}

/// Encode complete original records with the shared binary schema.
/// Segment order is strict and consecutive, including result-only revisions.
pub(crate) fn batch(
    records: &[RevisionRecord],
    caps: ArtifactCaps,
) -> Result<arrow_array::RecordBatch, FormatError> {
    use Cell::{Bytes, Null, Text, U};

    use super::page::arrays::{self, Cell};
    if records.is_empty()
        || records
            .windows(2)
            .any(|r| r[0].revision.checked_add(1) != Some(r[1].revision))
    {
        return Err(FormatError::Corruption("result segment coverage"));
    }
    let schema = result_schema();
    let object_bytes = records
        .iter()
        .map(|record| match record.body() {
            OriginalResult::Schema { definition } => {
                definition.key().len().max(definition.version().len())
            }
            OriginalResult::Data { operation_id, .. } => operation_id.len(),
        })
        .max()
        .unwrap_or(0) as u64;
    let shape = PageShape {
        rows: records.len() as u64,
        file_keys: 0,
        key_bytes: 0,
        object_bytes,
        selection_items: 0,
    };
    if !IpcBounds::for_schema(&schema, shape)?.fits(caps.encoded, caps.decoded) {
        return Err(FormatError::ResourceExhausted("result segment preflight"));
    }
    let mut columns = vec![Vec::with_capacity(records.len()); schema.fields().len()];
    for record in records {
        let mut row = vec![
            U(record.revision),
            Bytes(record.schema.to_vec()),
            U(record.kind() as u64),
        ];
        match &record.body {
            OriginalResult::Schema { definition } => {
                row.push(super::page::values::object(definition));
                row.extend(vec![Null; 6]);
            }
            OriginalResult::Data {
                operation_id,
                request_digest,
                outcome,
            } => {
                row.extend([
                    Null,
                    Text(operation_id.clone()),
                    Bytes(request_digest.to_vec()),
                    U(status_tag(outcome.status) as u64),
                    U(outcome.affected_rows),
                    U(outcome.revision),
                    U(outcome.observed_checkpoint),
                ]);
            }
        }
        for (column, value) in columns.iter_mut().zip(row) {
            column.push(value);
        }
    }
    let arrays = schema
        .fields()
        .iter()
        .zip(&columns)
        .map(|(field, cells)| arrays::array(field, cells))
        .collect::<Result<Vec<_>, _>>()?;
    let batch = arrow_array::RecordBatch::try_new(schema, arrays)
        .map_err(|_| FormatError::Corruption("result arrays"))?;
    if batch.get_array_memory_size() as u64 > caps.decoded {
        return Err(FormatError::ResourceExhausted("result segment decoded"));
    }
    Ok(batch)
}

/// Binary status tags preserve the existing WAL business meaning.
pub fn status_tag(status: OperationStatus) -> u8 {
    match status {
        OperationStatus::Succeeded => 1,
        OperationStatus::ConditionNotMet => 2,
    }
}
pub fn status_from_tag(tag: u8) -> Result<OperationStatus, FormatError> {
    match tag {
        1 => Ok(OperationStatus::Succeeded),
        2 => Ok(OperationStatus::ConditionNotMet),
        _ => Err(FormatError::Corruption("original result status tag")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn full_width_original_outcomes_have_explicit_resource_checks() {
        let caps =
            crate::common::config::AnalyticsFormatLimits::correctness_profile().result_segment;
        for status in [OperationStatus::Succeeded, OperationStatus::ConditionNotMet] {
            let outcome = OperationResult {
                status,
                revision: u64::MAX,
                observed_checkpoint: u64::MAX,
                affected_rows: if status == OperationStatus::Succeeded {
                    u64::MAX
                } else {
                    0
                },
            };
            let body = OriginalResult::Data {
                operation_id: "o".repeat(super::super::IDENTITY_CAP),
                request_digest: [255; 32],
                outcome,
            };
            let record = RevisionRecord::new(u64::MAX, [255; 32], body.clone(), caps).unwrap();
            assert_eq!(record.body(), &body);
            assert_eq!(
                record.coverage().unwrap().fields(),
                [u64::MAX, u64::MAX, 1, 1, 0]
            );
            assert_eq!(status_from_tag(status_tag(status)).unwrap(), status);
            assert!(RevisionRecord::new(u64::MAX - 1, [255; 32], body.clone(), caps).is_err());
            assert!(matches!(
                RevisionRecord::new(
                    u64::MAX,
                    [255; 32],
                    body,
                    ArtifactCaps {
                        encoded: 1,
                        decoded: 1
                    }
                ),
                Err(FormatError::ResourceExhausted(_))
            ));
        }
        assert!(status_from_tag(0).is_err());
        assert!(status_from_tag(255).is_err());
    }
}
