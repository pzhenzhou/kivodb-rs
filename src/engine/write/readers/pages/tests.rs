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
        selection_cache: None,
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

#[tokio::test]
async fn page_source_load_deduplicates_pack_footer_reads() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use crate::object_store::{Object, ObjectError, ObjectIdentity, ObjectKey, ReadTarget};

    struct CountingStore {
        inner: Arc<Memory>,
        range_reads: AtomicUsize,
    }
    impl MetadataObjects for CountingStore {
        fn supports_pinned_range(&self) -> bool {
            self.inner.supports_pinned_range()
        }

        fn read(
            &self,
            target: ReadTarget,
            max_bytes: usize,
        ) -> impl std::future::Future<Output = Result<Object, ObjectError>> + Send {
            self.inner.read(target, max_bytes)
        }

        fn read_range(
            &self,
            target: &ObjectIdentity,
            start: u64,
            end: u64,
            max_bytes: usize,
        ) -> impl std::future::Future<Output = Result<Bytes, ObjectError>> + Send {
            self.range_reads.fetch_add(1, Ordering::Relaxed);
            self.inner.read_range(target, start, end, max_bytes)
        }

        fn put(
            &self,
            key: ObjectKey,
            bytes: ObjectBytes,
            condition: WriteCondition,
        ) -> impl std::future::Future<Output = Result<ObjectIdentity, ObjectError>> + Send {
            self.inner.put(key, bytes, condition)
        }

        fn close(&self) -> impl std::future::Future<Output = ()> + Send {
            self.inner.close()
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let mem = Arc::new(Memory::default());
    let db = crate::database::Database::initialize(mem.clone(), configured(&dir), "db".into())
        .await
        .unwrap();
    let table = crate::write::analytics_checkpoint_tests::availability::create(&db, "pack").await;
    let caps = table
        .inner
        .history_format
        .as_ref()
        .unwrap()
        .limits()
        .directory_page;
    let binding = PageSchema {
        table: table.identity().table_id.clone(),
        history: table.identity().history_epoch.clone(),
        directory: DirectoryKind::Operation,
        comparator: digest(b"kivodb.operation-utf8/1"),
        level: 0,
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
    let make_page = |key: u8| {
        Page::new(
            binding.clone(),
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
    let p1 = make_page(b'a');
    let p2 = make_page(b'b');
    let b1 = p1.to_batch().unwrap();
    let b2 = p2.to_batch().unwrap();
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &b1.schema()).unwrap();
    writer.write(&b1).unwrap();
    writer.write(&b2).unwrap();
    writer.finish().unwrap();
    drop(writer);
    let end = bytes.len() - 10;
    let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap()) as usize;
    let footer = &bytes[end - len..end];
    let blocks = arrow_ipc::root_as_footer(footer)
        .unwrap()
        .recordBatches()
        .unwrap();
    let whole = bytes.len() as u64;
    let footer_hash = digest(footer);
    let object = mem
        .put(
            ObjectKey::new("rust-analytics-1/pack/shared").unwrap(),
            ObjectBytes::new(bytes.clone(), 1 << 20).unwrap(),
            WriteCondition::IfAbsent,
        )
        .await
        .unwrap();
    let pack = Arc::new(
        PackRef::new(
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
        .unwrap(),
    );
    let page_ref = |idx: usize, page: &Page, batch: &arrow_array::RecordBatch| {
        let block = blocks.get(idx);
        let offset = block.offset() as usize;
        let size = block.metaDataLength() as usize + block.bodyLength() as usize;
        Arc::new(
            PageRef::new(
                pack.clone(),
                ByteRange::new(offset as u64, size as u64, whole).unwrap(),
                digest(&bytes[offset..offset + size]),
                schema_identity(&batch.schema()).unwrap(),
                page.bounds().decoded,
                batch.num_rows() as u64,
                page.summary().clone(),
            )
            .unwrap(),
        )
    };
    let r1 = page_ref(0, &p1, &b1);
    let r2 = page_ref(1, &p2, &b2);
    let counting = Arc::new(CountingStore {
        inner: mem,
        range_reads: AtomicUsize::new(0),
    });
    let reader = Reader {
        objects: counting.clone(),
        schema: table.inner.definition.clone(),
        format: table.inner.history_format.clone().unwrap(),
        selection_cache: None,
    };
    let loaded = reader
        .load(PageRequest {
            references: vec![r1.clone(), r2.clone()],
            binding,
            decoded_bytes: r1.decoded_bytes() + r2.decoded_bytes(),
            deadline: Instant::now() + std::time::Duration::from_secs(10),
            cancellation: crate::storage::analytics::read::ReadCancellation::default(),
            lease: Retained::new(()),
        })
        .await
        .unwrap();
    assert_eq!(loaded.len(), 2);
    assert_eq!(loaded[0].reference(), &r1);
    assert_eq!(loaded[1].reference(), &r2);
    // 1 shared pack footer read + 2 page body reads = 3 range reads (not 4).
    assert_eq!(counting.range_reads.load(Ordering::Relaxed), 3);
    db.close().await.unwrap();
}
