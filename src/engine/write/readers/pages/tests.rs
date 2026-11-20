use super::*;
use crate::format::page::{ChildEntry, LeafEntry, Page};
use crate::format::{ObjectKind, PackRef, schema_identity};
use crate::object_store::{ObjectBytes, ObjectKey, WriteCondition};
use crate::write::publication_tests::{Memory, configured};

async fn put_page(store: &Memory, page: Page, name: &str) -> Arc<PageRef> {
    let batch = page.to_batch().unwrap();
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &batch.schema()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let end = bytes.len() - 10;
    let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = &bytes[end - len..end];
    let block = arrow_ipc::root_as_footer(footer)
        .unwrap()
        .recordBatches()
        .unwrap()
        .get(0);
    let offset = block.offset() as usize;
    let size = block.metaDataLength() as usize + block.bodyLength() as usize;
    let whole = bytes.len() as u64;
    let block_hash = digest(&bytes[offset..offset + size]);
    let footer_hash = digest(footer);
    let object = store
        .put(
            ObjectKey::new(format!("rust-analytics-1/pack/{name}")).unwrap(),
            ObjectBytes::new(bytes, 1 << 20).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let pack = PackRef::new(
        Arc::new(
            ObjectRef::new(
                object.key.as_str().into(),
                object.version.0,
                whole,
                object.sha256,
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        ),
        ByteRange::new((end - len) as u64, len as u64, whole).unwrap(),
        footer_hash,
    )
    .unwrap();
    Arc::new(
        PageRef::new(
            Arc::new(pack),
            ByteRange::new(offset as u64, size as u64, whole).unwrap(),
            block_hash,
            schema_identity(&batch.schema()).unwrap(),
            page.bounds().decoded,
            batch.num_rows() as u64,
            page.summary().clone(),
        )
        .unwrap(),
    )
}

#[tokio::test]
async fn operation_lookup_checks_subtree_interval_before_returning_absence() {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(store.clone(), configured(&dir), "db".into())
        .await
        .unwrap();
    let table = crate::write::analytics_checkpoint_tests::availability::create(&db, "ops").await;
    let reader = Reader {
        objects: store.clone(),
        schema: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
    };
    let caps = reader.format.limits().directory_page;
    let binding = |level| PageSchema {
        table: table.identity().table_id.clone(),
        history: table.identity().history_epoch.clone(),
        directory: DirectoryKind::Operation,
        comparator: digest(b"kivodb.operation-utf8/1"),
        level,
    };
    let segment = Arc::new(
        ObjectRef::new(
            "rust-analytics-1/segment".into(),
            "v".into(),
            1,
            [0; 32],
            ObjectKind::Results,
        )
        .unwrap(),
    );
    let leaf = |key: u8| {
        Page::new(
            binding(0),
            Entries::Leaf(vec![LeafEntry {
                key: vec![key],
                value: LeafValue::Operation {
                    segment: segment.clone(),
                    record_index: 0,
                    revision: 1,
                },
            }]),
            256,
            caps,
        )
        .unwrap()
    };
    let a = put_page(&store, leaf(b'z'), "left").await;
    let b = put_page(&store, leaf(b'a'), "right").await;
    let parent = |left, right| {
        Page::new(
            binding(1),
            Entries::Internal(vec![
                ChildEntry {
                    lower: None,
                    page: left,
                },
                ChildEntry {
                    lower: Some(b"m".to_vec()),
                    page: right,
                },
            ]),
            256,
            caps,
        )
        .unwrap()
    };
    let healthy = put_page(&store, parent(b.clone(), a.clone()), "healthy").await;
    for (key, present) in [(b"z", true), (b"n", false)] {
        assert_eq!(
            reader
                .find(
                    DirectoryKind::Operation,
                    Some(healthy.clone()),
                    key,
                    Instant::now() + std::time::Duration::from_secs(10),
                    &Retained::new(())
                )
                .await
                .unwrap()
                .is_some(),
            present
        );
    }
    let root = put_page(&store, parent(a, b), "crossed").await;
    let result = reader
        .find(
            DirectoryKind::Operation,
            Some(root),
            b"z",
            Instant::now() + std::time::Duration::from_secs(10),
            &Retained::new(()),
        )
        .await;
    db.close().await.unwrap();
    assert!(matches!(result, Err(EngineError::Corruption { .. })));
}
