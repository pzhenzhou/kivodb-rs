use super::*;
use crate::index::PostingPage;

#[test]
fn persisted_postings_check_u64_domains_ranges_and_versions() {
    let rows = (1u64 << 32) + 65_536;
    let page = (1u64 << 32) / 65_536;
    let mut full = PostingPage::empty_for(rows, page).unwrap();
    let offsets = (0..=u16::MAX).collect::<Vec<_>>();
    for o in &offsets {
        full.set_member(u64::from(*o), true).unwrap();
    }
    let (encoding, bytes) = physical::encode_posting(&offsets, &full).unwrap();
    assert_eq!(encoding, 2);
    let decoded =
        physical::decode_posting(encoding, 1, &bytes, rows, page, 65_536, 65_536).unwrap();
    assert!(decoded.contains(u16::MAX));
    assert!(physical::decode_posting(encoding, 1, &bytes, rows - 1, page, 65_536, 65_536).is_err());
    assert!(physical::decode_posting(encoding, 1, &bytes, rows, u64::MAX, 65_536, 65_536).is_err());
    assert!(matches!(
        physical::decode_posting(encoding, 2, &bytes, rows, page, 65_536, 65_536),
        Err(crate::api::EngineError::Unsupported { .. })
    ));
    let mut malformed = bytes.clone();
    malformed.extend_from_slice(&[0]);
    assert!(physical::decode_posting(encoding, 1, &malformed, rows, page, 65_536, 65_536).is_err());
    let array = [2u64.to_be_bytes().as_slice(), &[0, 1, 0, 1]].concat();
    assert!(physical::decode_posting(1, 1, &array, rows, page, 65_536, 2).is_err());
}
