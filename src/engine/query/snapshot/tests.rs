//! Selection materialization uses the smaller set and validates page domains.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};

use super::{Visible, increment_tests, merge};
use crate::common::config::{AnalyticsFormatLimits, QueryConfig};
use crate::domain::error::EngineError;
use crate::format::row_selection::{Domain, DomainKind, Membership, RowSelection, SelectionPage};
use crate::query::memory::QueryMemory;

#[test]
fn b2_selection_model_and_reservation() {
    let rows = 67;
    for excluded in [
        Vec::new(),
        vec![0, 3, 66],
        (0..51).collect(),
        (0..rows).collect(),
    ] {
        let domain =
            Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), rows).unwrap();
        let selection =
            RowSelection::new(domain, Membership::Positions(Arc::new(excluded.clone()))).unwrap();
        let pages: BTreeMap<_, _> = SelectionPage::from_selection(
            &selection,
            0,
            AnalyticsFormatLimits::correctness_profile().selection_page,
        )
        .unwrap()
        .into_iter()
        .map(|page| (page.number(), page))
        .collect();
        let memory = QueryMemory::new(&QueryConfig::default()).unwrap();
        let pool: Arc<dyn MemoryPool> = memory.view("selection".into(), rows * 4);
        let charge = MemoryConsumer::new("selection").register(&pool);
        let visible = merge(rows, &pages, None, &[], &charge).unwrap();
        let excluded: BTreeSet<_> = excluded.into_iter().collect();
        let expected: Vec<_> = (0..rows).filter(|row| !excluded.contains(row)).collect();
        let actual: Vec<_> = match visible {
            Visible::Nothing => Vec::new(),
            Visible::Rows(selection) => (0..rows)
                .filter(|row| selection.row_count_in_range(&(*row..row + 1)) == 1)
                .collect(),
        };
        assert_eq!(actual, expected);
        assert_eq!(
            charge.size(),
            expected.len().min(excluded.len()) * size_of::<u64>()
        );
        drop(charge);
        assert_eq!(pool.reserved(), 0);
    }
}

#[test]
fn b2_selection_rejects_invalid_page_and_small_budget() {
    let domain = Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), 10).unwrap();
    let selection = RowSelection::new(domain, Membership::All).unwrap();
    let page = SelectionPage::from_selection(
        &selection,
        0,
        AnalyticsFormatLimits::correctness_profile().selection_page,
    )
    .unwrap()
    .unwrap();
    let pages = BTreeMap::from([(u64::MAX, page)]);
    let memory = QueryMemory::new(&QueryConfig::default()).unwrap();
    let pool: Arc<dyn MemoryPool> = memory.view("selection".into(), 40);
    let charge = MemoryConsumer::new("selection").register(&pool);
    assert!(matches!(
        merge(10, &pages, None, &[], &charge),
        Err(EngineError::Corruption { .. })
    ));
    drop(charge);
    assert_eq!(pool.reserved(), 0);
    let pool: Arc<dyn MemoryPool> = memory.view("small".into(), 1);
    let charge = MemoryConsumer::new("selection").register(&pool);
    assert!(matches!(
        merge(10, &BTreeMap::new(), None, &[], &charge),
        Err(EngineError::ResourceExhausted {
            resource: "query memory"
        })
    ));
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn t7_covered_deletion_and_overlay_union_matches_model() {
    use crate::common::identity::MutationStamp;
    use crate::format::page::FileKey;
    use crate::index::IndexSnapshot;
    use crate::index::base::BaseLocation;
    use crate::storage::analytics::{
        DataFileRef, FileState, ObjectKind, ObjectRef, SelectionMode, SelectionRoot,
    };

    let definition = increment_tests::definition();
    for rows in [67, 8191, 8192, 8193, 65535, 65536, 65537, 131_079] {
        for seed in 0..4 {
            let object = |name: &str, kind| {
                Arc::new(
                    ObjectRef::new(
                        format!("rust-analytics-1/{name}"),
                        "v1".into(),
                        64,
                        [1; 32],
                        kind,
                    )
                    .unwrap(),
                )
            };
            let data = Arc::new(
                DataFileRef::new(
                    "f".into(),
                    object("data", ObjectKind::Data),
                    rows,
                    [2; 32],
                    1,
                    [3; 32],
                    vec![1],
                    vec![2],
                    object("metadata", ObjectKind::FileMetadata),
                    64,
                )
                .unwrap(),
            );
            let state = FileState::new(
                "t",
                "h",
                data,
                Arc::new(
                    SelectionRoot::new(
                        "t".into(),
                        "h".into(),
                        "f".into(),
                        rows,
                        0,
                        SelectionMode::None,
                    )
                    .unwrap(),
                ),
            )
            .unwrap();
            let domain =
                Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), rows).unwrap();
            let mut random = seed + 991_u64;
            let mut sets = [BTreeSet::new(), BTreeSet::new(), BTreeSet::new()];
            for set in &mut sets {
                for _ in 0..100 {
                    random = random.wrapping_mul(6364136223846793005).wrapping_add(1);
                    set.insert((random >> 32) % rows);
                }
            }
            for ordinal in [0, 65_535, 65_536, rows - 1]
                .into_iter()
                .filter(|row| *row < rows)
            {
                sets[0].insert(ordinal);
                sets[2].insert(ordinal);
            }
            if rows > 65_536 {
                match seed {
                    0 => sets[0].extend(0..65_536),
                    1 => sets[0].extend(100..8_211),
                    2 => sets[0].extend((0..65_536).step_by(2)),
                    _ => (),
                }
            }
            let selection = RowSelection::new(
                domain,
                Membership::Positions(Arc::new(sets[0].iter().copied().collect())),
            )
            .unwrap();
            let mut pages = BTreeMap::new();
            for number in 0..rows.div_ceil(65_536) {
                if let Some(page) = SelectionPage::from_selection(
                    &selection,
                    number,
                    AnalyticsFormatLimits::correctness_profile().selection_page,
                )
                .unwrap()
                {
                    pages.insert(number, page);
                }
            }
            let prior = IndexSnapshot::empty(&definition);
            let mut roots = prior.clone();
            for &ordinal in &sets[1] {
                roots
                    .hide_base(
                        &definition,
                        &BaseLocation {
                            stamp: MutationStamp {
                                csn: 1,
                                mutation_ordinal: 0,
                            },
                            file_key: FileKey::from_file(state.data()),
                            state: state.clone(),
                            ordinal,
                        },
                        &prior,
                    )
                    .unwrap();
            }
            let overlay = roots
                .overlay_for(&FileKey::from_file(state.data()))
                .unwrap();
            let covered = sets[2].iter().copied().collect::<Vec<_>>();
            let memory = QueryMemory::new(&QueryConfig::default()).unwrap();
            let pool: Arc<dyn MemoryPool> = memory.view("union".into(), rows * 8);
            let charge = MemoryConsumer::new("union").register(&pool);
            let visible = merge(rows, &pages, Some(overlay), &covered, &charge).unwrap();
            let expected = (0..rows)
                .filter(|row| sets.iter().all(|set| !set.contains(row)))
                .collect::<Vec<_>>();
            let actual = match visible {
                Visible::Nothing => Vec::new(),
                Visible::Rows(selection) => (0..rows)
                    .filter(|row| selection.row_count_in_range(&(*row..row + 1)) == 1)
                    .collect(),
            };
            super::block::check_block_masks(rows, &pages, overlay, &covered, &expected, &charge);
            assert_eq!(actual, expected, "covered union: rows={rows}, seed={seed}");
            assert_eq!(
                charge.size(),
                expected.len().min(rows as usize - expected.len()) * size_of::<u64>()
            );
            drop(charge);
            assert_eq!(pool.reserved(), 0);
        }
    }
}

#[test]
fn covered_ordinals_reject_duplicates_descending_and_out_of_domain() {
    for covered in [vec![1, 1], vec![2, 1], vec![10]] {
        let memory = QueryMemory::new(&QueryConfig::default()).unwrap();
        let pool: Arc<dyn MemoryPool> = memory.view("invalid covered".into(), 1024);
        let charge = MemoryConsumer::new("invalid covered").register(&pool);
        assert!(matches!(
            merge(10, &BTreeMap::new(), None, &covered, &charge),
            Err(EngineError::Corruption { .. })
        ));
        drop(charge);
        assert_eq!(pool.reserved(), 0);
    }
}
