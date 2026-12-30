use super::*;

#[test]
fn codec_rejects_unknown_formats_and_incomplete_ipc_with_valid_crc() {
    fn checksum(bytes: &mut [u8]) {
        let end = bytes.len() - 4;
        let crc = crc32c::crc32c(&bytes[..end]);
        bytes[end..].copy_from_slice(&crc.to_le_bytes());
    }
    let config = WalConfig::default();
    let record = fixtures().remove(0);
    let original = codec::encode(&identity(), &record, &config).unwrap();
    let mut unknown = original.clone();
    unknown[8..10].copy_from_slice(&6u16.to_le_bytes());
    checksum(&mut unknown);
    assert!(matches!(
        codec::decode(&identity(), 1, &unknown, &config),
        Err(WalError::UnsupportedVersion {
            format: "envelope",
            version: 6
        })
    ));
    for version in [3u16, 4, 5] {
        unknown[8..10].copy_from_slice(&version.to_le_bytes());
        checksum(&mut unknown);
        assert!(matches!(
            codec::decode(&identity(), 1, &unknown, &config),
            Err(WalError::Corruption { .. })
        ));
    }
    let mut incomplete = original.clone();
    // Remove the IPC end marker, then rebuild envelope lengths and CRC. The
    // logical checksum is valid; IPC completeness must still reject the entry.
    let end = incomplete.len();
    incomplete.drain(end - 12..end - 4);
    let total = incomplete.len() as u32;
    let payload_len = u32::from_le_bytes(incomplete[20..24].try_into().unwrap()) - 8;
    incomplete[12..16].copy_from_slice(&total.to_le_bytes());
    incomplete[20..24].copy_from_slice(&payload_len.to_le_bytes());
    checksum(&mut incomplete);
    assert!(matches!(
        codec::decode(&identity(), 1, &incomplete, &config),
        Err(WalError::Corruption { .. })
    ));
    let tight = WalConfig {
        max_decode_bytes: original.len() as u64,
        ..config
    };
    assert!(matches!(
        codec::decode(&identity(), 1, &original, &tight),
        Err(WalError::ResourceExhausted { .. })
    ));
    assert!(matches!(
        codec::encode(&identity(), &record, &tight),
        Err(WalError::ResourceExhausted { .. })
    ));
}
