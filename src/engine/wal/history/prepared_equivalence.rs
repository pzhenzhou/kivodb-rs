use super::super::{ordered_tests, tests};
use super::*;
#[test]
fn phased_and_synchronous_envelopes_share_bytes_and_limits() {
    let config = WalConfig::default();
    let mut records = tests::fixtures();
    records[0] = ordered_tests::ordered_record(1, true);
    let group = AppendGroup {
        identity: tests::identity(),
        records,
    };
    let direct = PreparedAppend::new(group.clone(), &config).unwrap();
    let phased = PreparedGroup::new(group.clone(), &config)
        .unwrap()
        .finalize()
        .unwrap();
    assert_eq!(direct.entries, phased.entries);
    assert_eq!(direct.encoded_bytes, phased.encoded_bytes);
    let tight = WalConfig {
        max_group_bytes: direct.encoded_bytes - 1,
        ..config
    };
    assert!(matches!(
        PreparedAppend::new(group.clone(), &tight),
        Err(WalError::ResourceExhausted { .. })
    ));
    assert!(matches!(
        PreparedGroup::new(group, &tight).and_then(PreparedGroup::finalize),
        Err(WalError::ResourceExhausted { .. })
    ));
}
