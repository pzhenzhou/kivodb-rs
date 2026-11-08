//! Selection materialization uses the smaller set and validates page domains.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};

use super::{Visible, merge};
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
        let visible = merge(rows, &pages, None, &charge).unwrap();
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
        merge(10, &pages, None, &charge),
        Err(EngineError::Corruption { .. })
    ));
    drop(charge);
    assert_eq!(pool.reserved(), 0);
    let pool: Arc<dyn MemoryPool> = memory.view("small".into(), 1);
    let charge = MemoryConsumer::new("selection").register(&pool);
    assert!(matches!(
        merge(10, &BTreeMap::new(), None, &charge),
        Err(EngineError::ResourceExhausted {
            resource: "query memory"
        })
    ));
    assert_eq!(pool.reserved(), 0);
}
