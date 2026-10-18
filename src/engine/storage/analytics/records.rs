//! Original results retain their decided outcome; constructors never reevaluate it.
use std::sync::Arc;

use super::{Coverage, FormatError, IpcBounds, ObjectKind, ObjectRef, PageShape, result_schema};
use crate::common::config::ArtifactCaps;
use crate::wal::{OperationResult, OperationStatus};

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
