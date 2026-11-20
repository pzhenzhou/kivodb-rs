use super::*;

#[test]
fn codec_round_trip_and_validation() {
    let config = WalConfig::default();
    let id = identity();
    for record in fixtures() {
        let bytes = codec::encode(&id, &record, &config).unwrap();
        assert_eq!(
            codec::decode(&id, record.revision, &bytes, &config).unwrap(),
            record
        );
        let mut corrupt = bytes.clone();
        corrupt[24] ^= 1;
        assert!(matches!(
            codec::decode(&id, record.revision, &corrupt, &config),
            Err(WalError::Corruption { .. })
        ));
        assert!(codec::decode(&id, record.revision, &bytes[..bytes.len() - 1], &config).is_err());
    }
    let mut record = fixtures().remove(0);
    if let RecordBody::Data { mutations, .. } = &mut record.body {
        mutations[0].payload_row = Some(0);
    }
    assert!(matches!(
        codec::encode(&id, &record, &config),
        Err(WalError::InvalidInput { .. })
    ));
    let mut tiny = config.clone();
    tiny.max_record_bytes = 1024;
    let large = DecidedRecord {
        revision: 1,
        schema_version: 1,
        body: RecordBody::Schema {
            definition: SchemaDefinition {
                format_version: 1,
                definition: json!({"big": "x".repeat(2048)}),
            },
        },
    };
    assert!(matches!(
        codec::encode(&id, &large, &tiny),
        Err(WalError::ResourceExhausted { .. })
    ));
    assert!(
        codec::parse_json::<SchemaDefinition>(
            br#"{"format_version":1,"definition":{"x":1,"x":2}}"#,
            &config
        )
        .is_err()
    );
    assert!(
        codec::parse_json::<SchemaDefinition>(
            br#"{"format_version":1,"definition":{},"extra":1}"#,
            &config
        )
        .is_err()
    );
}
