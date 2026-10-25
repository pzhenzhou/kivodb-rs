use super::super::super::preflight;
use super::*;

pub(super) fn binding(directory: DirectoryKind, level: u8) -> PageSchema {
    PageSchema {
        directory,
        level,
        table: "t".into(),
        history: "h".into(),
        comparator: [7; 32],
    }
}
pub(super) fn object(kind: ObjectKind) -> Arc<ObjectRef> {
    Arc::new(
        ObjectRef::new(
            format!("rust-analytics-1/{}", kind as u8),
            "v".repeat(4096),
            10000,
            [1; 32],
            kind,
        )
        .unwrap(),
    )
}
pub(super) fn file() -> Arc<DataFileRef> {
    Arc::new(
        DataFileRef::new(
            "f".into(),
            object(ObjectKind::Data),
            100,
            [2; 32],
            1,
            [7; 32],
            vec![0],
            vec![255],
            object(ObjectKind::Integrity),
            object(ObjectKind::FileMetadata),
            100,
        )
        .unwrap(),
    )
}
/// What a parent reference records about this frozen page.
pub(super) fn expect(f: &FrozenPage) -> PageExpectation {
    PageExpectation {
        rows: f.shape().rows,
        decoded_bytes: f.bounds().decoded,
    }
}
pub(super) fn roundtrip(page: &Page, key_cap: usize) {
    let frozen = page.encode().unwrap();
    assert!(frozen.bytes().len() as u64 <= page.bounds().encoded);
    // A reader observes exactly the shape that the writer sized.
    assert_eq!(
        preflight::observe_shape(frozen.bytes(), &page_schema(page.binding()).unwrap()).unwrap(),
        page.shape()
    );
    let decoded = Page::decode(
        frozen.bytes(),
        frozen.digest(),
        frozen.schema(),
        page.binding().clone(),
        expect(&frozen),
        key_cap,
        AnalyticsFormatLimits::correctness_profile().directory_page,
    )
    .unwrap();
    assert_eq!(page.entries(), decoded.entries());
    assert_eq!(page.summary(), decoded.summary());
}
