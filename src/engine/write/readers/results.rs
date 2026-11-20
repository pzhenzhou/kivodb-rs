use arrow_array::{Array, FixedSizeBinaryArray, RecordBatch, StringArray, UInt8Array, UInt64Array};

use super::*;
use crate::format::page::LeafValue;
use crate::format::zonemap::codec;
use crate::format::{
    DirectoryKind, OriginalResult, ResultKind, RevisionRecord, result_schema, status_from_tag,
};
use crate::index::base::{OperationRequest, OperationSource};
use crate::wal::OperationResult;

fn column<T: Array + 'static>(batch: &RecordBatch, index: usize) -> Result<&T, EngineError> {
    batch
        .column(index)
        .as_any()
        .downcast_ref()
        .ok_or_else(|| corrupt("result column type"))
}

impl<S: MetadataObjects> OperationSource for Reader<S> {
    fn lookup(
        &self,
        r: OperationRequest,
    ) -> BoxFuture<'_, Result<Option<RevisionRecord>, EngineError>> {
        Box::pin(async move {
            r.snapshot.validate(&self.schema)?;
            let Some(entry) = self
                .find(
                    DirectoryKind::Operation,
                    r.snapshot.operations.clone(),
                    r.operation.as_bytes(),
                    r.deadline,
                    &r.lease,
                )
                .await?
            else {
                return Ok(None);
            };
            let LeafValue::Operation {
                segment,
                record_index,
                revision,
            } = entry
            else {
                return Err(corrupt("operation directory entry"));
            };
            let Some(LeafValue::Revision {
                segment: other,
                record_index: index,
                kind: ResultKind::Data,
                schema,
            }) = self
                .find(
                    DirectoryKind::Revision,
                    r.snapshot.revisions.clone(),
                    &revision.to_be_bytes(),
                    r.deadline,
                    &r.lease,
                )
                .await?
            else {
                return Err(corrupt("missing operation revision"));
            };
            if other != segment || index != record_index || revision > r.snapshot.checkpoint {
                return Err(corrupt("operation revision association"));
            }
            let mut caps = self.format.limits().result_segment;
            caps.decoded = caps.decoded.min(r.output_bytes);
            let bytes = self
                .object(&segment, caps.encoded.min(r.output_bytes), r.deadline)
                .await?;
            let batch = codec::decode_authenticated(bytes, result_schema(), caps, usize::MAX)
                .map_err(format_error)?;
            decode_record(&batch, index, revision, schema, r.operation, caps).map(Some)
        })
    }
}

fn decode_record(
    batch: &RecordBatch,
    index: u64,
    revision: u64,
    schema: [u8; 32],
    operation: String,
    caps: crate::common::config::ArtifactCaps,
) -> Result<RevisionRecord, EngineError> {
    let n = usize::try_from(index).map_err(corrupt)?;
    if n >= batch.num_rows()
        || !batch.column(3).is_null(n)
        || (0..10).any(|i| i != 3 && batch.column(i).is_null(n))
    {
        return Err(corrupt("operation result record index or validity"));
    }
    let integer = |i| column::<UInt64Array>(batch, i).map(|c| c.value(n));
    let tag = |i| column::<UInt8Array>(batch, i).map(|c| c.value(n));
    if integer(0)? != revision
        || tag(2)? != ResultKind::Data as u8
        || column::<FixedSizeBinaryArray>(batch, 1)?.value(n) != schema
        || column::<StringArray>(batch, 4)?.value(n) != operation
    {
        return Err(corrupt("operation result identity"));
    }
    RevisionRecord::new(
        revision,
        schema,
        OriginalResult::Data {
            operation_id: operation,
            request_digest: column::<FixedSizeBinaryArray>(batch, 5)?
                .value(n)
                .try_into()
                .map_err(corrupt)?,
            outcome: OperationResult {
                status: status_from_tag(tag(6)?).map_err(format_error)?,
                affected_rows: integer(7)?,
                revision: integer(8)?,
                observed_checkpoint: integer(9)?,
            },
        },
        caps,
    )
    .map_err(format_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn authenticated_result_rejects_invalid_index_and_identity() {
        let caps =
            crate::common::config::AnalyticsFormatLimits::correctness_profile().result_segment;
        let record = RevisionRecord::new(
            1,
            [7; 32],
            OriginalResult::Data {
                operation_id: "put".into(),
                request_digest: [5; 32],
                outcome: OperationResult {
                    status: crate::wal::OperationStatus::Succeeded,
                    revision: 1,
                    affected_rows: 2,
                    observed_checkpoint: 0,
                },
            },
            caps,
        )
        .unwrap();
        let segment = crate::format::records::batch(std::slice::from_ref(&record), caps).unwrap();
        assert_eq!(
            decode_record(&segment, 0, 1, [7; 32], "put".into(), caps).unwrap(),
            record
        );
        for (index, revision, operation) in [
            (1, 1, "put"),
            (u64::MAX, 1, "put"),
            (0, 2, "put"),
            (0, 1, "other"),
        ] {
            assert!(matches!(
                decode_record(&segment, index, revision, [7; 32], operation.into(), caps),
                Err(EngineError::Corruption { .. })
            ));
        }
    }
}
