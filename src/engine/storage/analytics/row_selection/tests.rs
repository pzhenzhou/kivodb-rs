use arrow_buffer::BooleanBuffer;

use super::*;
use crate::common::config::AnalyticsFormatLimits;
use crate::storage::analytics::tree::PageSet;
use crate::storage::analytics::{ObjectKind, ObjectRef};
fn domain(rows: u64) -> Domain {
    Domain::new("t".into(), "h".into(), DomainKind::File("f".into()), rows).unwrap()
}

#[test]
fn scattered_deletions_choose_fixed_bitmap() {
    let caps = AnalyticsFormatLimits::correctness_profile().selection_page;
    let positions = (0..30_000).map(|ordinal| ordinal * 2).collect();
    let selection =
        RowSelection::new(domain(65536), Membership::Positions(Arc::new(positions))).unwrap();
    let page = SelectionPage::from_selection(&selection, 0, caps)
        .unwrap()
        .unwrap();
    let crate::storage::analytics::SelectionPayload::Bitmap(bitmap) = page.payload() else {
        panic!("scattered deletions must choose Bitmap");
    };
    assert_eq!(bitmap.len(), 8192);
    assert!(bitmap[..7500].iter().all(|byte| *byte == 0x55));
    assert!(bitmap[7500..].iter().all(|byte| *byte == 0));
    assert_eq!(page.cardinality(), 30_000);
    let (bytes, shape) = page.encode(caps).unwrap();
    assert_eq!(
        SelectionPage::decode(
            &bytes,
            crate::object_store::digest(&bytes),
            shape,
            selection.domain(),
            0,
            caps,
        )
        .unwrap(),
        page
    );
}
#[test]
fn domain_algebra_and_page_boundaries_preserve_old_values() {
    let d = domain((1 << 32) + 7);
    let all = RowSelection::new(d.clone(), Membership::All).unwrap();
    let positions = RowSelection::new(
        d.clone(),
        Membership::Positions(Arc::new(vec![0, 65535, 65536, 1 << 32, (1 << 32) + 6])),
    )
    .unwrap();
    let remainder = all.difference(&positions, 16).unwrap();
    assert_eq!(remainder.cardinality(), d.rows - 5);
    assert_eq!(all.intersection(&positions, 16).unwrap().cardinality(), 5);
    assert_eq!(all.cardinality(), d.rows);
    assert_eq!(positions.page(0).unwrap().cardinality(), 2);
    assert_eq!(positions.page(1).unwrap().cardinality(), 1);
    assert_eq!(positions.page(65536).unwrap().cardinality(), 2);
    assert!(
        SelectionPage::from_selection(
            &positions.page(0).unwrap(),
            0,
            AnalyticsFormatLimits::correctness_profile().selection_page
        )
        .is_err()
    );
    assert!(
        positions
            .page(0)
            .unwrap()
            .intersection(&positions.page(1).unwrap(), 16)
            .is_err()
    );
    let empty = RowSelection::new(domain(0), Membership::None).unwrap();
    assert_eq!(empty.pages().count(), 0);
    let tail = RowSelection::new(domain(u64::MAX), Membership::All)
        .unwrap()
        .page(u64::MAX / 65536)
        .unwrap();
    assert_eq!(tail.cardinality(), 65535);
    let mut other = d.clone();
    other.kind = DomainKind::File("other".into());
    assert!(
        positions
            .intersection(&RowSelection::new(other, Membership::All).unwrap(), 16)
            .is_err()
    );
    let memory = Domain::new(
        "t".into(),
        "h".into(),
        DomainKind::Memory {
            run: crate::common::identity::RunId::fresh(),
            revision: 1,
        },
        d.rows,
    )
    .unwrap();
    assert!(
        all.difference(&RowSelection::new(memory, Membership::All).unwrap(), 16)
            .is_err()
    );
    // Independent finite-set oracle across mixed representations.
    for seed in 0..20u64 {
        let a: Vec<_> = (0..200).filter(|n| (n * 13 + seed) % 7 < 3).collect();
        let b: Vec<_> = (0..200).filter(|n| (n * 7 + seed) % 11 < 5).collect();
        let left = RowSelection::new(
            domain(200),
            Membership::Bitmap(BooleanBuffer::from_iter((0..200).map(|n| a.contains(&n)))),
        )
        .unwrap();
        let right =
            RowSelection::new(domain(200), Membership::Positions(Arc::new(b.clone()))).unwrap();
        let bitmap_right = RowSelection::new(
            domain(200),
            Membership::Bitmap(BooleanBuffer::from_iter((0..200).map(|n| b.contains(&n)))),
        )
        .unwrap();
        let intersection = left.intersection(&right, 200).unwrap();
        let difference = left.difference(&right, 200).unwrap();
        let bitmap_intersection = left.intersection(&bitmap_right, 200).unwrap();
        let bitmap_difference = left.difference(&bitmap_right, 200).unwrap();
        for n in 0..200 {
            assert_eq!(
                intersection.contains(n).unwrap(),
                a.contains(&n) && b.contains(&n)
            );
            assert_eq!(
                difference.contains(n).unwrap(),
                a.contains(&n) && !b.contains(&n)
            );
            assert_eq!(bitmap_intersection.contains(n), intersection.contains(n));
            assert_eq!(bitmap_difference.contains(n), difference.contains(n));
        }
    }
    let bits = BooleanBuffer::from_iter((0..65543).map(|n| [0, 65535, 65536, 65542].contains(&n)));
    let selected = RowSelection::new(domain(65543), Membership::Bitmap(bits)).unwrap();
    let page = selected.page(1).unwrap();
    assert_eq!(page.cardinality(), 2);
    assert!(page.contains(0).unwrap());
    assert!(page.contains(6).unwrap());
    assert!(!page.contains(1).unwrap());
    assert_eq!(selected.page(0).unwrap().cardinality(), 2);
    assert!(RowSelection::new(domain(7), Membership::Bitmap(BooleanBuffer::new_unset(8))).is_err());
}
#[test]
fn binary_page_choice_and_sparse_cow_directory() {
    let limits = AnalyticsFormatLimits::correctness_profile();
    let d = domain(65536 * 100 + 7);
    let mut directory = SelectionDirectory::empty(d.clone(), limits.clone()).unwrap();
    let pages = PageSet::default();
    let receipt = |page: &SelectionPage| {
        let (bytes, _) = page.encode(limits.selection_page).unwrap();
        Arc::new(
            ObjectRef::new(
                format!("rust-analytics-1/selection-{}", page.number()),
                "v".into(),
                bytes.len() as u64,
                crate::object_store::digest(&bytes),
                ObjectKind::Selection,
            )
            .unwrap(),
        )
    };
    for number in 0..100 {
        let value = RowSelection::new(
            d.clone(),
            Membership::Positions(Arc::new(vec![number * 65536])),
        )
        .unwrap();
        let p = SelectionPage::from_selection(&value, number, limits.selection_page)
            .unwrap()
            .unwrap();
        let (bytes, shape) = p.encode(limits.selection_page).unwrap();
        let decoded = SelectionPage::decode(
            &bytes,
            crate::object_store::digest(&bytes),
            shape,
            &d,
            number,
            limits.selection_page,
        )
        .unwrap();
        assert_eq!(p, decoded);
        directory = directory
            .with_page(number, Some((&p, receipt(&p))), &pages, 64 << 20)
            .unwrap()
            .0;
    }
    assert_eq!(directory.cardinality(), 100);
    let old = directory.clone();
    let (next, candidate) = directory.with_page(50, None, &pages, 64 << 20).unwrap();
    assert_eq!(next.cardinality(), 99);
    assert!(next.page_ref(50, &pages).unwrap().is_none());
    assert!(old.page_ref(50, &pages).unwrap().is_some());
    assert_eq!(
        candidate.tree.summary(),
        Some(&crate::storage::analytics::SubtreeSummary::Count(99))
    );
    for (rows, membership) in [
        (65536, Membership::All),
        (
            65536,
            Membership::Positions(Arc::new((0..65536).step_by(2).collect())),
        ),
        (7, Membership::Ranges(Arc::new(vec![(1, 6)]))),
    ] {
        let selection = RowSelection::new(domain(rows), membership).unwrap();
        let p = SelectionPage::from_selection(&selection, 0, limits.selection_page)
            .unwrap()
            .unwrap();
        let (bytes, shape) = p.encode(limits.selection_page).unwrap();
        assert_eq!(
            SelectionPage::decode(
                &bytes,
                crate::object_store::digest(&bytes),
                shape,
                selection.domain(),
                0,
                limits.selection_page
            )
            .unwrap(),
            p
        );
        assert!(
            SelectionPage::decode(
                &bytes,
                [0; 32],
                shape,
                selection.domain(),
                0,
                limits.selection_page
            )
            .is_err()
        );
    }
    let full = RowSelection::new(domain(65536), Membership::All).unwrap();
    assert!(matches!(
        SelectionPage::from_selection(&full, 0, limits.selection_page)
            .unwrap()
            .unwrap()
            .payload(),
        crate::storage::analytics::SelectionPayload::All
    ));
}
