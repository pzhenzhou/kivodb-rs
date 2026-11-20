use std::collections::BTreeSet;
use std::sync::Arc;

use super::*;
use crate::common::config::{AnalyticsFormatLimits, ArtifactCaps};
use crate::domain::error::EngineError;
use crate::storage::analytics::{
    DirectoryKind, FormatError, ObjectKind, ObjectRef, PageRef, PageSchema,
};

pub(super) fn tree() -> Tree {
    let limits = AnalyticsFormatLimits {
        directory_page: ArtifactCaps {
            encoded: 128 << 10,
            decoded: 1 << 20,
        },
        ..AnalyticsFormatLimits::correctness_profile()
    };
    Tree::empty(
        PageSchema {
            directory: DirectoryKind::Operation,
            level: 0,
            table: "t".into(),
            history: "h".into(),
            comparator: [8; 32],
        },
        limits,
    )
    .unwrap()
}
pub(super) fn mutation(key: u64, rev: u64) -> Mutation {
    Mutation {
        expected: Default::default(),
        key: format!("{key:06}").into_bytes(),
        value: Some(LeafValue::Operation {
            segment: Arc::new(
                // Worst-case version strings keep these pages small, so the
                // fixtures exercise multi-level trees.
                ObjectRef::new(
                    "rust-analytics-1/results".into(),
                    "v".repeat(4096),
                    100,
                    [1; 32],
                    ObjectKind::Results,
                )
                .unwrap(),
            ),
            record_index: key,
            revision: rev,
        }),
    }
}
pub(super) fn entries(tree: &Tree, pages: &PageSet) -> BTreeMap<Vec<u8>, LeafValue> {
    tree.scan(None, None, pages, 10000)
        .unwrap()
        .into_iter()
        .map(|e| (e.key, e.value))
        .collect()
}
/// Freeze a candidate child first into fixture packs and reopen it cold.
/// The returned page set holds every page decoded from its exact IPC bytes.
pub(super) fn freeze(candidate: &Candidate) -> (Tree, PageSet, StoredPages) {
    let mut refs = BTreeMap::new();
    let mut stored = StoredPages::new(
        candidate.tree.key_cap(),
        candidate.tree.limits().directory_page,
    );
    let mut seen = BTreeSet::new();
    for node in &candidate.pages {
        if let Contents::Internal(children) = node.contents() {
            for child in children {
                if let Link::Local(child) = &child.link {
                    assert!(seen.contains(&child.id()));
                }
            }
        }
        assert!(seen.insert(node.id()));
        let page = node
            .freeze(
                candidate.tree.binding(),
                candidate.tree.key_cap(),
                candidate.tree.limits(),
                |id| {
                    refs.get(&id)
                        .cloned()
                        .ok_or(FormatError::Corruption("parent before child"))
                },
            )
            .unwrap();
        assert!(node.bounds.fits(
            candidate.tree.limits.directory_page.encoded,
            candidate.tree.limits.directory_page.decoded
        ));
        let reference = stored.store(&page);
        assert!(reference.range().length() <= node.bounds.encoded);
        refs.insert(node.id, reference);
    }
    let root = match candidate.tree.root().unwrap() {
        Link::Local(n) => refs[&n.id].clone(),
        Link::Remote(p) => p.clone(),
    };
    (
        Tree::reopen(
            candidate.tree.binding.clone(),
            root,
            candidate.tree.limits.clone(),
        )
        .unwrap(),
        stored.page_set(),
        stored,
    )
}
/// Decode each requested page from the fixture store, in request order.
pub(super) fn verified(
    stored: &StoredPages,
    references: &[Arc<PageRef>],
) -> Result<Vec<VerifiedPage>, EngineError> {
    references
        .iter()
        .map(|r| {
            stored.verified(r).map_err(|e| EngineError::Corruption {
                reason: e.to_string(),
            })
        })
        .collect()
}
