use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use super::*;
use crate::catalog::MetadataObjects;
use crate::object_store::*;

#[derive(Default)]
struct Store {
    objects: Mutex<HashMap<ObjectKey, Object>>,
    unknown: AtomicBool,
}
impl MetadataObjects for Store {
    async fn read(&self, target: ReadTarget, _: usize) -> Result<Object, ObjectError> {
        self.objects
            .lock()
            .unwrap()
            .get(target.key())
            .cloned()
            .ok_or(ObjectError::NotFound)
    }

    async fn put(
        &self,
        key: ObjectKey,
        bytes: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        let mut objects = self.objects.lock().unwrap();
        if objects.contains_key(&key) {
            return Err(ObjectError::PreconditionFailed);
        }
        let identity = ObjectIdentity {
            key: key.clone(),
            version: ObjectVersion(format!("v{}", objects.len())),
            length: bytes.len() as u64,
            sha256: digest(bytes.as_slice()),
        };
        objects.insert(
            key,
            Object {
                identity: identity.clone(),
                bytes: ObjectBytes::new(bytes.as_slice().to_vec(), usize::MAX)?,
            },
        );
        if self.unknown.load(Ordering::Acquire) {
            return Err(ObjectError::OutcomeUnknown("fixture lost response".into()));
        }
        Ok(identity)
    }

    async fn close(&self) {}
}
impl DataObjects for Store {
    async fn put_data(
        &self,
        key: ObjectKey,
        bytes: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        self.put(key, bytes.bytes().clone(), WriteCondition::IfAbsent)
            .await
    }

    async fn verify_data(
        &self,
        key: ObjectKey,
        length: u64,
        sha256: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        if self.unknown.load(Ordering::Acquire) {
            return Err(ObjectError::Transient("fixture read outage".into()));
        }
        let object = self.read(ReadTarget::Latest(key), usize::MAX).await?;
        if object.identity.length != length || object.identity.sha256 != sha256 {
            return Err(ObjectError::Corruption("fixture identity".into()));
        }
        Ok(object.identity)
    }
}
#[tokio::test]
async fn pack_unknown_reuses_bytes_and_identity_and_freezes_children_first() {
    use super::super::page::LeafValue;
    use super::super::tree::{Mutation, PageSet, Tree};
    use crate::common::config::{AnalyticsFormatLimits, FileWriteConfig};
    use crate::common::identity::LogIdentity;
    let tree = Tree::empty(
        PageSchema {
            directory: DirectoryKind::Operation,
            level: 0,
            table: "t".into(),
            history: "h".into(),
            comparator: [1; 32],
        },
        AnalyticsFormatLimits::correctness_profile(),
    )
    .unwrap();
    let segment = Arc::new(
        // A worst-case version string keeps leaves small enough for depth.
        ObjectRef::new(
            "rust-analytics-1/result".into(),
            "v".repeat(4096),
            64,
            [0; 32],
            ObjectKind::Results,
        )
        .unwrap(),
    );
    let changes = (0..1500)
        .map(|i| Mutation {
            expected: Default::default(),
            key: format!("{i:04}").into_bytes(),
            value: Some(LeafValue::Operation {
                segment: segment.clone(),
                record_index: i,
                revision: i + 1,
            }),
        })
        .collect::<Vec<_>>();
    let candidate = tree.apply(&changes, &PageSet::default(), 1 << 30).unwrap();
    assert!(candidate.tree.binding().level > 0);
    let mut proposal = PackProposal::new(candidate).unwrap();
    let store = Arc::new(Store::default());
    let ledger = Arc::new(crate::resources::Ledger::default());
    let dir = tempfile::tempdir().unwrap();
    let writer = FileWriter::new(
        store.clone(),
        ledger.clone(),
        FileWriteConfig {
            retry_attempts: 1,
            ..Default::default()
        },
        dir.path().into(),
        LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
    )
    .unwrap();
    store.unknown.store(true, Ordering::Release);
    assert!(matches!(
        proposal.finish(&writer).await,
        Err(EngineError::Object(ObjectError::OutcomeUnknown(_)))
    ));
    let first_key = proposal.pending.as_ref().unwrap().key.clone();
    let original = store.objects.lock().unwrap()[&first_key].clone();
    assert!(ledger.used("file temporary") > 0);
    store.unknown.store(false, Ordering::Release);
    let packed = proposal.finish(&writer).await.unwrap();
    assert_eq!(
        store.objects.lock().unwrap()[&first_key].identity,
        original.identity
    );
    let root = packed.root.clone().unwrap();
    {
        let values = store.objects.lock().unwrap();
        let object = &values[&ObjectKey::new(root.pack().object().key()).unwrap()];
        let reader = arrow_ipc::reader::FileReader::try_new(
            std::io::Cursor::new(object.bytes.as_slice()),
            None,
        )
        .unwrap();
        assert_eq!(
            reader.schema(),
            page_schema(proposal.candidate.tree.binding()).unwrap()
        );
        for page in &packed.new_pages {
            let pack = &values[&ObjectKey::new(page.pack().object().key()).unwrap()];
            let range = page.range();
            assert_eq!(
                digest(&pack.bytes.as_slice()[range.offset() as usize..range.end() as usize]),
                *page.digest()
            );
        }
        let mut cold_pages = PageSet::default();
        let mut decoded_pages = Vec::new();
        for node in &proposal.candidate.pages {
            let reference = &proposal.references[&node.id()];
            let expected = node
                .freeze(
                    proposal.candidate.tree.binding(),
                    proposal.candidate.tree.key_cap(),
                    proposal.candidate.tree.limits(),
                    |id| Ok(proposal.references[&id].clone()),
                )
                .unwrap();
            let object = &values[&ObjectKey::new(reference.pack().object().key()).unwrap()];
            let range = reference.range();
            let decoded = super::super::page::VerifiedPage::decode(
                reference.clone(),
                bytes::Bytes::copy_from_slice(
                    &object.bytes.as_slice()[range.offset() as usize..range.end() as usize],
                ),
                expected.binding().clone(),
                proposal.candidate.tree.key_cap(),
                proposal.candidate.tree.limits().directory_page,
            )
            .unwrap();
            decoded_pages.push(decoded.page().unwrap().as_ref().clone());
            cold_pages.insert(decoded);
        }
        let cold = Tree::reopen(
            proposal.candidate.tree.binding().clone(),
            root,
            proposal.candidate.tree.limits().clone(),
        )
        .unwrap();
        assert_eq!(
            cold.scan(None, None, &cold_pages, 2000).unwrap().len(),
            1500
        );
        // Pages group by level: each level fits one pack budget here, so the
        // candidate uploads exactly one pack per level.
        let levels = proposal
            .candidate
            .pages
            .iter()
            .map(|n| n.level())
            .collect::<std::collections::BTreeSet<_>>();
        let packs = packed
            .new_pages
            .iter()
            .map(|p| p.pack().object().key().to_owned())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(levels.len() >= 3);
        assert_eq!(packs.len(), levels.len());
        // Internal and leaf pages cannot share an IPC file schema.
        assert!(
            encode_pack(
                &proposal.candidate.pages,
                &decoded_pages,
                proposal.candidate.tree.limits(),
                EdgeRecording::Skip,
            )
            .is_err()
        );
    }
    assert!(tree.root().is_none());
    assert_eq!(ledger.used("file upload"), 0);
    assert_eq!(ledger.used("file temporary"), 0);
    use super::super::row_selection::{
        Domain, DomainKind, Membership, RowSelection, SelectionPage,
    };
    let domain = Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), 70000).unwrap();
    let selection = RowSelection::new(
        domain,
        Membership::Positions(Arc::new(vec![1, 65535, 65536])),
    )
    .unwrap();
    let caps = AnalyticsFormatLimits::correctness_profile().selection_page;
    let page = SelectionPage::from_selection(&selection, 0, caps)
        .unwrap()
        .unwrap();
    let expected = page.encode(caps).unwrap().0;
    let file = writer
        .encode_selection(page, caps)
        .unwrap()
        .wait()
        .await
        .unwrap();
    let selection_ref = writer
        .upload_object(
            file,
            ObjectKey::new("rust-analytics-1/selection").unwrap(),
            ObjectKind::Selection,
        )
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(selection_ref.digest(), &digest(&expected));
    writer.close().await.unwrap();
    // A parent cannot freeze when its local child is missing from the list.
    let mut bad = tree.apply(&changes, &PageSet::default(), 1 << 30).unwrap();
    bad.pages.retain(|n| n.level() != 0);
    assert!(PackProposal::new(bad).is_err());
}
