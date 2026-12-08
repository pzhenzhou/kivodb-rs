use arrow_buffer::{BooleanBuffer, Buffer};

use super::*;
use crate::format::row_selection::{Domain, DomainKind, Membership, RowSelection};
use crate::format::zonemap::selection;
use crate::format::{SelectionMode, SelectionPayload, selection_span};
use crate::index::base::{DeletionRequest, DeletionSource};

impl<S: MetadataObjects> DeletionSource for ObjectReader<S> {
    fn page(&self, r: DeletionRequest) -> BoxFuture<'_, Result<RowSelection, EngineError>> {
        Box::pin(async move {
            r.snapshot.validate(&self.schema)?;
            let file = r.file.data();
            let (start, end) = selection_span(file.row_count(), r.number).map_err(format_error)?;
            let domain = Domain::new(
                r.snapshot.identity.table_id.clone(),
                r.snapshot.identity.history_epoch.clone(),
                DomainKind::File(file.file_id().into()),
                file.row_count(),
            )
            .map_err(format_error)?;
            let membership = match r.file.deleted().mode() {
                SelectionMode::None => Membership::None,
                SelectionMode::All => Membership::Ranges(Arc::new(vec![(start, end)])),
                SelectionMode::Flat(object) => {
                    let mut caps = self.format.limits().zonemap;
                    caps.decoded = caps.decoded.min(r.output_bytes);
                    let encoded_cap = caps.encoded.min(r.output_bytes);
                    bound("analytics object", object.length(), encoded_cap)?;
                    let pages = match &self.selection_cache {
                        Some(cache) => {
                            cache
                                .load_selection_pages(
                                    crate::query::SelectionLoad {
                                        object,
                                        domain: &domain,
                                        page_limits: self.format.limits().selection_page,
                                        caps,
                                        deadline: r.deadline,
                                        lease: r.lease.clone(),
                                    },
                                    expired,
                                    || self.object(object, encoded_cap, r.deadline),
                                )
                                .await?
                        }
                        None => {
                            let bytes = self.object(object, encoded_cap, r.deadline).await?;
                            Arc::new(
                                selection::decode(
                                    bytes,
                                    object,
                                    &domain,
                                    self.format.limits().selection_page,
                                    caps,
                                )
                                .map_err(format_error)?
                                .into(),
                            )
                        }
                    };
                    if pages.values().map(|p| p.cardinality()).sum::<u64>()
                        != r.file.deleted().cardinality()
                    {
                        return Err(corrupt("file deletion cardinality"));
                    }
                    match pages.get(&r.number).map(|p| p.payload()) {
                        None => Membership::None,
                        Some(SelectionPayload::All) => {
                            Membership::Ranges(Arc::new(vec![(start, end)]))
                        }
                        Some(SelectionPayload::Positions(items)) => Membership::Positions(
                            Arc::new(items.iter().map(|&i| start + u64::from(i)).collect()),
                        ),
                        Some(SelectionPayload::Ranges(items)) => Membership::Ranges(Arc::new(
                            items
                                .iter()
                                .map(|&(a, b)| (start + u64::from(a), start + u64::from(b)))
                                .collect(),
                        )),
                        Some(SelectionPayload::Bitmap(bits)) => Membership::Ranges(Arc::new(
                            BooleanBuffer::new(
                                Buffer::from_slice_ref(bits),
                                0,
                                (end - start) as usize,
                            )
                            .set_slices()
                            .map(|(a, b)| (start + a as u64, start + b as u64))
                            .collect(),
                        )),
                    }
                }
            };
            RowSelection::new(domain, membership).map_err(format_error)
        })
    }
}

impl<S: MetadataObjects> DeletionSource for Reader<S> {
    fn page(&self, r: DeletionRequest) -> BoxFuture<'_, Result<RowSelection, EngineError>> {
        let reader = self.object_reader();
        Box::pin(async move { DeletionSource::page(reader.as_ref(), r).await })
    }
}
