use super::*;
use crate::storage::{ValidatedBatch, batch_validation_probe};

#[test]
fn trusted_wal_skips_only_array_validation_and_preserves_wire_bytes() {
    for materialized in [false, true] {
        let record = fixtures().remove(0);
        let RecordBody::Data {
            operation_id,
            request_digest,
            mutations,
            payload,
            result,
            ..
        } = record.body
        else {
            unreachable!()
        };
        let payload = payload.unwrap();
        let columns = payload.num_columns();
        let (validated, boundary_calls) =
            batch_validation_probe::measure(|| ValidatedBatch::try_new(payload.clone()).unwrap());
        assert_eq!(boundary_calls, columns);
        let config = WalConfig::default();
        let effect_digest = materialized.then_some([17; 32]);
        let input = codec::DataInput {
            identity: identity(),
            schema_version: 1,
            operation_id: operation_id.clone(),
            request_digest,
            effect_digest,
            mutations: mutations.clone(),
            payload: Some(validated),
        };
        let (prepared, calls) = batch_validation_probe::measure(|| {
            codec::PreparedData::validated(input, &config).unwrap()
        });
        assert_eq!(calls, 0);
        let input = codec::DataInput {
            identity: identity(),
            schema_version: 1,
            operation_id,
            request_digest,
            effect_digest,
            mutations,
            payload: Some(payload),
        };
        let (ordinary, calls) =
            batch_validation_probe::measure(|| codec::PreparedData::new(input, &config).unwrap());
        assert_eq!(calls, columns);
        assert_eq!(
            prepared.finalize(result.clone()).unwrap(),
            ordinary.finalize(result).unwrap()
        );
        assert_eq!(prepared.size_hint().unwrap(), ordinary.size_hint().unwrap());
    }
}

#[test]
fn trusted_wal_still_rejects_mutation_payload_mismatch() {
    let record = fixtures().remove(0);
    let RecordBody::Data {
        operation_id,
        request_digest,
        mutations,
        payload,
        ..
    } = record.body
    else {
        unreachable!()
    };
    let validated = ValidatedBatch::try_new(payload.unwrap()).unwrap();
    for fault in 0..4 {
        let mut input = codec::DataInput {
            identity: identity(),
            schema_version: 1,
            operation_id: operation_id.clone(),
            request_digest,
            effect_digest: None,
            mutations: mutations.clone(),
            payload: Some(validated.clone()),
        };
        match fault {
            0 => input.mutations[0].payload_row = Some(0),
            1 => input.mutations[0].payload_row = Some(100),
            2 => input.operation_id.clear(),
            3 => input.schema_version = 0,
            _ => unreachable!(),
        }
        assert!(matches!(
            codec::PreparedData::validated(input, &WalConfig::default()),
            Err(WalError::InvalidInput { .. })
        ));
    }
}

#[test]
fn malformed_arrow_cannot_enter_trusted_batch_or_ordinary_wal() {
    use arrow_buffer::Buffer;
    use arrow_data::ArrayData;
    // SAFETY: The test never reads the deliberately invalid UTF-8 value. Both
    // entry points must reject it through validate_full before encoding IPC.
    let data = unsafe {
        ArrayData::builder(DataType::Utf8)
            .len(1)
            .add_buffer(Buffer::from_slice_ref([0_i32, 1]))
            .add_buffer(Buffer::from_vec(vec![0xff]))
            .build_unchecked()
    };
    let batch =
        RecordBatch::try_from_iter([("value", Arc::new(StringArray::from(data)) as ArrayRef)])
            .unwrap();
    assert!(ValidatedBatch::try_new(batch.clone()).is_err());
    let input = codec::DataInput {
        identity: identity(),
        schema_version: 1,
        operation_id: "invalid".into(),
        request_digest: [0; 32],
        effect_digest: None,
        mutations: vec![Mutation {
            primary_key: vec![1],
            kind: MutationKind::Put,
            payload_row: Some(0),
        }],
        payload: Some(batch),
    };
    assert!(matches!(
        codec::PreparedData::new(input, &WalConfig::default()),
        Err(WalError::InvalidInput { .. })
    ));
}

#[test]
fn ordinary_wal_rejects_bad_headers_before_scanning_arrays() {
    let record = fixtures().remove(0);
    let RecordBody::Data {
        request_digest,
        mutations,
        payload,
        ..
    } = record.body
    else {
        unreachable!()
    };
    let input = codec::DataInput {
        identity: identity(),
        schema_version: 1,
        operation_id: String::new(),
        request_digest,
        effect_digest: None,
        mutations,
        payload,
    };
    let (result, arrays) =
        batch_validation_probe::measure(|| codec::PreparedData::new(input, &WalConfig::default()));
    assert!(matches!(result, Err(WalError::InvalidInput { .. })));
    assert_eq!(
        arrays, 0,
        "reject the malformed header before payload-sized validation"
    );
}
