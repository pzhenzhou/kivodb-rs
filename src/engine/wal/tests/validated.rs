use super::*;
use crate::storage::{ValidatedBatch, batch_validation_probe};

#[test]
fn trusted_wal_skips_only_array_validation_and_preserves_wire_bytes() {
    for materialized in [false, true] {
        let record = fixtures().remove(0);
        let CommitBody::Data {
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
            path_effect: None,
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
            path_effect: None,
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
    let CommitBody::Data {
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
            path_effect: None,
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
        path_effect: None,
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
    let CommitBody::Data {
        request_digest,
        mutations,
        payload,
        ..
    } = record.body
    else {
        unreachable!()
    };
    let input = codec::DataInput {
        path_effect: None,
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

#[test]
fn selected_payload_transfers_the_original_mutation_allocation() {
    let CommitBody::Data {
        operation_id,
        request_digest,
        mutations,
        payload,
        result,
        ..
    } = fixtures().remove(0).body
    else {
        unreachable!()
    };
    let allocation = mutations.as_ptr();
    let key = mutations[0].primary_key.as_ptr();
    let input = codec::DataInput {
        path_effect: None,
        identity: identity(),
        schema_version: 1,
        operation_id,
        request_digest,
        effect_digest: Some([17; 32]),
        mutations,
        payload: Some(ValidatedBatch::try_new(payload.unwrap()).unwrap()),
    };
    let prepared = PutPayload::validated(input, &WalConfig::default()).unwrap();
    assert_eq!(prepared.primary_keys().next().unwrap().as_ptr(), key);
    prepared.finalize(result.clone()).unwrap();
    let CommitBody::Data { mutations, .. } = prepared.into_record(result).body else {
        unreachable!()
    };
    assert_eq!(mutations.as_ptr(), allocation);
    assert_eq!(mutations[0].primary_key.as_ptr(), key);
}

#[test]
fn assignment_envelope_requires_identity_bijection_and_matching_count() {
    let mut record = fixtures().remove(0);
    let config = WalConfig::default();
    let CommitBody::Data {
        mutations,
        effect_digest,
        payload,
        ..
    } = &mut record.body
    else {
        unreachable!()
    };
    mutations.truncate(2);
    for (i, m) in mutations.iter_mut().enumerate() {
        m.kind = MutationKind::Patch;
        m.primary_key = vec![1];
        m.payload_row = Some(i as u64);
    }
    *effect_digest = Some([9; 32]);
    let field = Field::new("score", DataType::Int64, false)
        .with_metadata(HashMap::from([("kivodb.field_id".into(), "3".into())]));
    *payload = Some(
        RecordBatch::try_new(
            Arc::new(Schema::new(vec![field])),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .unwrap(),
    );
    let bytes = codec::encode(&identity(), &record, &config).unwrap();
    assert_eq!(u16::from_le_bytes(bytes[8..10].try_into().unwrap()), 4);
    codec::decode(&identity(), 1, &bytes, &config).unwrap();
    for fault in 0..4 {
        let mut bad = record.clone();
        let CommitBody::Data {
            mutations,
            result,
            payload,
            ..
        } = &mut bad.body
        else {
            unreachable!()
        };
        match fault {
            0 => mutations[1].payload_row = Some(0),
            1 => mutations[1].kind = MutationKind::Put,
            2 => {
                *payload = Some(
                    RecordBatch::try_from_iter([(
                        "score",
                        Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
                    )])
                    .unwrap(),
                )
            }
            _ => result.affected_rows = 1,
        }
        assert!(
            codec::encode(&identity(), &bad, &config).is_err(),
            "fault {fault}"
        );
    }
}
