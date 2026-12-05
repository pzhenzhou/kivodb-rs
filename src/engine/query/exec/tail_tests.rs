//! Structural task bounds and deterministic page-boundary cancellation.
use std::num::NonZeroUsize;
use std::sync::Arc;

use futures_util::StreamExt;

use super::tail;
use crate::common::identity::RunId;
use crate::domain::error::EngineError;
use crate::format::SELECTION_PAGE_ROWS;
use crate::index::{LivePage, MemPageId};
use crate::query::access::FileProjection;
use crate::query::request::QueryLimits;
use crate::query::snapshot::{QuerySnapshot, TailPage};
use crate::query::source::filter::ScanFilter;
use crate::query::{QueryService, error, tests};

pub(crate) async fn cancellation_between_pages(service: &QueryService, snapshot: QuerySnapshot) {
    let registration = tests::registration();
    let context = service.context(
        &registration,
        &Arc::new(snapshot),
        QueryLimits {
            memory_bytes: 1 << 20,
            threads: NonZeroUsize::MIN,
        },
    );
    let pages = context.snapshot.visible_rows().tail();
    assert_eq!(pages.len(), 2);
    let mut stream = tail::scan(
        context.snapshot.clone(),
        context.base.reads.registration.clone(),
        context.tail_cache.clone(),
        context.cpu_slots.clone(),
        pages.into(),
        FileProjection::from_indices(None, None),
        context.schema.clone(),
        Arc::new(ScanFilter::default()),
        1,
    );
    assert_eq!(stream.next().await.unwrap().unwrap().num_rows(), 1);
    registration.cancel();
    let result = stream.next().await.unwrap().map_err(error::from_datafusion);
    assert!(matches!(result, Err(EngineError::Cancelled)), "{result:?}");
}

#[test]
fn tail_groups_bound_work_and_preserve_order() {
    let run = RunId::fresh();
    let mut pages = Vec::new();
    for (revision, count) in [1, SELECTION_PAGE_ROWS - 1, SELECTION_PAGE_ROWS, 1, 2]
        .into_iter()
        .enumerate()
    {
        let mut live = LivePage::empty_for(SELECTION_PAGE_ROWS as u64, 0).unwrap();
        for offset in 0..count {
            live.set_member(offset as u64, true).unwrap();
        }
        pages.push(TailPage {
            id: MemPageId {
                run,
                revision: revision as u64,
                page: 0,
            },
            live: Arc::new(live),
        });
    }
    let ids: Vec<_> = pages.iter().map(|page| page.id).collect();
    let groups = tail::groups(pages);
    assert_eq!(groups.len(), 3);
    for group in &groups {
        assert!(
            group
                .iter()
                .map(|page| page.live.cardinality())
                .sum::<u64>()
                <= SELECTION_PAGE_ROWS as u64
        );
    }
    assert_eq!(
        groups
            .iter()
            .flat_map(|group| group.iter().map(|page| page.id))
            .collect::<Vec<_>>(),
        ids
    );
}
