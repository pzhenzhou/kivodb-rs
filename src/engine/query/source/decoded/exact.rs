//! Assemble sorted exact rows from detached cache selections and an ordered missing projection.
use std::collections::HashMap;
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};
use arrow_schema::SchemaRef;
use datafusion::execution::SendableRecordBatchStream;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use futures_util::{StreamExt, stream};
use tokio::sync::OnceCell;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::expr::pack;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::file::VortexFile;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::selection::Selection;
use super::{BaseScan, FieldRead, FileScan, WINDOW, canonical_batch, materialize, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::ReadCache;
use crate::query::cache::columns::{BorrowedColumn, ColumnCache, ColumnFill};
use crate::query::cache::observation::ColumnPhase;
use crate::query::error::{from_datafusion, from_vortex};
use crate::query::memory;
use crate::storage::Provenance;

/// Positions index the sorted request, independent of file ordinals or Vortex batch boundaries.
struct Part {
    positions: Range<usize>,
    columns: Vec<Option<ArrayRef>>,
}

impl Part {
    fn same_projection(&self, other: &Self) -> bool {
        self.columns
            .iter()
            .map(Option::is_none)
            .eq(other.columns.iter().map(Option::is_none))
    }
}

struct MissingRows {
    rows: usize,
    columns: Vec<ArrayRef>,
}

struct ExactRows {
    schema: SchemaRef,
    reads: Vec<FieldRead>,
    charge: MemoryReservation,
    parts: Vec<Part>,
}

impl BaseScan {
    pub(super) async fn exact_columns(
        &self,
        file: &FileScan,
        cache: &Arc<ColumnCache>,
        ordinals: &StrictSortedBuffer<u64>,
        reads: Vec<FieldRead>,
        options: &super::ScanOptions<'_>,
        charge: MemoryReservation,
    ) -> Result<Option<SendableRecordBatchStream>, EngineError> {
        let schema = options.output;
        let slots = options
            .projection
            .slots_or_all(options.stored.fields().len());
        let mut exact = ExactRows {
            schema: schema.clone(),
            reads,
            charge,
            parts: Vec::new(),
        };
        let aliases = {
            let mut first = HashMap::new();
            exact
                .reads
                .iter()
                .enumerate()
                .map(|(i, read)| *first.entry(&read.key).or_insert(i))
                .collect::<Vec<_>>()
        };
        let provenance = memory::provenance(self.reads.registration.memory());
        let mut position = 0;
        let mut input = None;
        let mut elected = false;
        let mut any_hit = false;
        let mut any_miss = false;
        for ids in ordinals.chunk_by(|a, b| a / WINDOW as u64 == b / WINDOW as u64) {
            let block = ids[0] / WINDOW as u64;
            let mut hit = Vec::<Option<BorrowedColumn>>::with_capacity(exact.reads.len());
            for (i, read) in exact.reads.iter_mut().enumerate() {
                read.key.block = block;
                let column = if i == aliases[i] {
                    let mut resident = cache.lookup(&read.key, self.reads.registration.memory())?;
                    if resident.is_none()
                        && let Some(owner) = cache.exact_miss(&read.key, !elected)?
                    {
                        elected = true;
                        resident = self
                            .promote_exact(
                                file,
                                cache,
                                read,
                                owner,
                                input.get_or_insert_with(|| Arc::new(OnceCell::new())),
                            )
                            .await?;
                    }
                    resident
                } else {
                    hit[aliases[i]].clone()
                };
                hit.push(column);
            }
            if !any_hit && hit.iter().any(Option::is_some) {
                self.validate_exact(file, ordinals, &exact.charge).await?;
                any_hit = true;
            }
            any_miss |= hit.iter().any(Option::is_none);
            exact.detach(&self.cache, provenance.as_ref(), ids, &hit, position)?;
            position += ids.len();
        }
        if !any_hit {
            if input.as_ref().and_then(|cell| cell.get()).is_none()
                && !exact.reads.iter().any(|r| {
                    file.visibility
                        .file()
                        .overrides()
                        .fields()
                        .contains(&r.key.field)
                })
            {
                return Ok(None);
            }
            // A veto after opening still uses that handle for the narrow read.
            self.validate_exact(file, ordinals, &exact.charge).await?;
        }
        let batches = if any_miss {
            exact
                .charge
                .try_grow(std::mem::size_of_val(&ordinals[..]))
                .map_err(from_datafusion)?;
            let ordinals = ordinals.clone();
            let base = self.clone();
            let file = file.clone();
            let prepared = self.prepare(async move {
                let charge = Arc::new(
                    MemoryConsumer::new("exact input segments")
                        .register(base.reads.registration.memory()),
                );
                let refs = file.visibility.file().overrides();
                let missing = |dense| {
                    exact.reads.iter().enumerate().any(|(i, r)| {
                        refs.fields().contains(&r.key.field) == dense
                            && exact.parts.iter().any(|p| p.columns[i].is_none())
                    })
                };
                let opened = if missing(false) {
                    Some(match input.and_then(|cell| cell.get().cloned()) {
                        Some(opened) => opened,
                        None => base.open(&file, charge.clone()).await?,
                    })
                } else {
                    None
                };
                let dense = if missing(true) {
                    let handle = base
                        .open_object(
                            refs.fixed().expect("fixed projection"),
                            &file.footers.fixed,
                            charge,
                        )
                        .await?;
                    if handle.row_count() != file.visibility.file().data().row_count() {
                        return Err(failure::corrupt("dense row count"));
                    }
                    Some(handle)
                } else {
                    None
                };
                base.finish_exact(
                    &exact,
                    file.visibility.schema.identity(),
                    &ordinals,
                    opened.as_ref(),
                    dense.as_ref().map(|f| (f, refs.fields())),
                )
                .await
            });
            tokio::select! {
                biased;
                _ = self.reads.registration.cancelled() => return Err(self.reads.registration.stop_reason()),
                result = prepared => result.map_err(|error| EngineError::ComponentFailed {
                    component: "PK file preparation",
                    reason: error.to_string(),
                })??,
            }
        } else {
            self.finish_exact(
                &exact,
                file.visibility.schema.identity(),
                ordinals,
                None,
                None,
            )
            .await?
        };
        let Some(batches) = batches else {
            return Ok(None);
        };
        let mut offset = 0;
        let batches = batches
            .into_iter()
            .map(|batch| {
                let first = offset;
                offset += batch.num_rows();
                file.visibility
                    .assign_batch(batch, &slots, &ordinals[first..offset])
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Some(Box::pin(RecordBatchStreamAdapter::new(
            schema.clone(),
            stream::iter(batches.into_iter().map(Ok)),
        ))))
    }

    async fn promote_exact(
        &self,
        file: &FileScan,
        cache: &Arc<ColumnCache>,
        read: &FieldRead,
        owner: ColumnFill,
        input: &Arc<OnceCell<VortexFile>>,
    ) -> Result<Option<BorrowedColumn>, EngineError> {
        // Publication can race the lookup that preceded election.
        if let Some(hit) = cache.lookup(&read.key, self.reads.registration.memory())? {
            return Ok(Some(hit));
        }
        let base = self.clone();
        let file = file.clone();
        let cache = cache.clone();
        let input = input.clone();
        let fields = vec![(0, owner, read.clone())];
        let task = self.prepare(async move {
            base.fill_elected(&file, cache, fields, input, ColumnPhase::Output)
                .await
        });
        let filled = tokio::select! {
            biased;
            _ = self.reads.registration.cancelled() => return Err(self.reads.registration.stop_reason()),
            result = task => result.map_err(|error| EngineError::ComponentFailed {component:"exact column promotion",reason:error.to_string()})?,
        };
        match filled {
            Ok(Some(mut columns)) => Ok(columns.pop().map(|(_, c)| c)),
            Ok(None) | Err(EngineError::ResourceExhausted { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    async fn validate_exact(
        &self,
        file: &FileScan,
        ordinals: &[u64],
        reservation: &MemoryReservation,
    ) -> Result<(), EngineError> {
        let scratch = reservation.new_empty();
        scratch.try_grow(WINDOW / 8 + 64).map_err(from_datafusion)?;
        let visible = self.block_visibility(file).await?;
        for ids in ordinals.chunk_by(|a, b| a / WINDOW as u64 == b / WINDOW as u64) {
            let first = ids[0] as usize;
            let last = ids[ids.len() - 1] as usize;
            let mask = visible.mask(first..last + 1)?;
            if ids.iter().any(|&id| !mask.value(id as usize - first)) {
                return Err(failure::corrupt("exact PK references an invisible row"));
            }
        }
        Ok(())
    }
}

impl ExactRows {
    /// One block's leases end after this gather. Only selected Arrow data crosses the block boundary.
    fn detach(
        &mut self,
        cache: &ReadCache,
        provenance: Option<&Arc<Provenance>>,
        mut ids: &[u64],
        hits: &[Option<BorrowedColumn>],
        mut position: usize,
    ) -> Result<(), EngineError> {
        while let Some(&first) = ids.first() {
            let local = first as usize % WINDOW;
            let limit = hits
                .iter()
                .flatten()
                .map(|c| c.locate(local).2)
                .min()
                .unwrap_or(WINDOW);
            let count = ids.partition_point(|id| id - first < (limit - local) as u64);
            let width = (ids[count - 1] - first) as usize + 1;
            self.charge
                .try_grow(size_of::<Part>() + hits.len() * size_of::<Option<ArrayRef>>() + 64)
                .map_err(from_datafusion)?;
            let mut columns = Vec::with_capacity(hits.len());
            if hits.iter().all(Option::is_none) {
                columns.resize(hits.len(), None);
            } else {
                let scratch = self.charge.new_empty();
                scratch
                    .try_grow(width.div_ceil(8) + 64)
                    .map_err(from_datafusion)?;
                let mask = if count == width {
                    BooleanBuffer::new_set(width)
                } else {
                    let mut builder = BooleanBufferBuilder::new(width);
                    builder.append_n(width, false);
                    for id in &ids[..count] {
                        builder.set_bit((id - first) as usize, true);
                    }
                    builder.finish()
                };
                let selection =
                    Selection::output(mask, usize::MAX, &self.charge, self.schema.fields())?;
                for ((hit, read), field) in hits.iter().zip(&self.reads).zip(self.schema.fields()) {
                    columns.push(
                        hit.as_ref()
                            .map(|c| {
                                let (part, offset, _) = c.locate(local);
                                materialize::selected(
                                    c.part(part).slice(offset, width),
                                    &selection,
                                    read,
                                    field.data_type(),
                                    &self.charge,
                                    cache,
                                    ColumnPhase::Output,
                                    provenance,
                                )
                            })
                            .transpose()?,
                    );
                }
            }
            self.parts.push(Part {
                positions: position..position + count,
                columns,
            });
            position += count;
            ids = &ids[count..];
        }
        Ok(())
    }
}

impl BaseScan {
    async fn finish_exact(
        &self,
        exact: &ExactRows,
        history: &crate::common::identity::LogIdentity,
        ids: &StrictSortedBuffer<u64>,
        base: Option<&VortexFile>,
        dense: Option<(&VortexFile, &[u64])>,
    ) -> Result<Option<Vec<RecordBatch>>, EngineError> {
        let mut output = Vec::new();
        let provenance = memory::provenance(self.reads.registration.memory());
        for group in exact.parts.chunk_by(Part::same_projection) {
            let indices: Vec<_> = group[0]
                .columns
                .iter()
                .enumerate()
                .filter_map(|(i, c)| c.is_none().then_some(i))
                .collect();
            if indices.is_empty() {
                for part in group {
                    let arrays = part.columns.iter().flatten().cloned().collect();
                    output.push(canonical_batch(
                        arrays,
                        &exact.schema,
                        &exact.charge,
                        provenance.as_ref(),
                    )?);
                }
                continue;
            }
            let start = group[0].positions.start;
            let end = group[group.len() - 1].positions.end;
            let mut streams = Vec::new();
            for (fixed, opened) in [(false, base), (true, dense.map(|(f, _)| f))] {
                let selected: Vec<_> = indices
                    .iter()
                    .copied()
                    .filter(|&i| {
                        dense.is_some_and(|(_, fields)| fields.contains(&exact.reads[i].key.field))
                            == fixed
                    })
                    .collect();
                if selected.is_empty() {
                    continue;
                }
                let Some(chunks) = self
                    .read_missing(
                        exact,
                        opened.expect("opened missing projection"),
                        ids.slice(start..end),
                        &selected,
                        history,
                    )
                    .await?
                else {
                    return Ok(None);
                };
                streams.push((selected, chunks.into_iter().peekable(), 0usize));
            }
            // Independent objects can split at different rows. Each ordered
            // stream advances by the same number of selected positions.
            for part in group {
                let mut offset = 0;
                while offset < part.positions.len() {
                    let mut n = part.positions.len() - offset;
                    for (_, chunks, used) in &mut streams {
                        n = n.min(chunks.peek().expect("checked exact length").rows - *used);
                    }
                    let mut arrays: Vec<_> = part
                        .columns
                        .iter()
                        .map(|hit| hit.as_ref().map(|a| a.slice(offset, n)))
                        .collect();
                    for (fields, chunks, used) in &mut streams {
                        let chunk = chunks.peek().expect("checked exact length");
                        for (&field, array) in fields.iter().zip(&chunk.columns) {
                            arrays[field] = Some(array.slice(*used, n));
                        }
                        *used += n;
                        if *used == chunk.rows {
                            chunks.next();
                            *used = 0;
                        }
                    }
                    output.push(canonical_batch(
                        arrays
                            .into_iter()
                            .map(|a| a.expect("complete exact projection"))
                            .collect(),
                        &exact.schema,
                        &exact.charge,
                        provenance.as_ref(),
                    )?);
                    offset += n;
                }
            }
        }
        Ok(Some(output))
    }

    async fn read_missing(
        &self,
        exact: &ExactRows,
        opened: &VortexFile,
        ids: Buffer<u64>,
        indices: &[usize],
        _history: &crate::common::identity::LogIdentity,
    ) -> Result<Option<Vec<MissingRows>>, EngineError> {
        let work = exact.charge.new_empty();
        work.try_grow(indices.len() * 256)
            .map_err(from_datafusion)?;
        let mut sources = Vec::<usize>::new();
        let mapping: Vec<_> = indices
            .iter()
            .map(|&i| {
                if let Some(k) = sources
                    .iter()
                    .position(|&j| exact.reads[j].key == exact.reads[i].key)
                {
                    k
                } else {
                    sources.push(i);
                    sources.len() - 1
                }
            })
            .collect();
        let mut last = vec![0; sources.len()];
        for (slot, &source) in mapping.iter().enumerate() {
            last[source] = slot;
        }
        let projection = pack(
            sources.iter().map(|&i| {
                let r = &exact.reads[i];
                (r.field.name().as_str(), r.expr.clone())
            }),
            Nullability::NonNullable,
        );
        #[cfg(test)]
        crate::query::dynamic::probe::physical_projection(_history, &projection);
        let mut remaining = ids.len();
        let mut stream = opened
            .scan()
            .map_err(from_vortex)?
            .with_projection(projection.bind(opened.dtype()).map_err(from_vortex)?)
            .with_row_indices(StrictSortedBuffer::try_new(ids).map_err(failure::corrupt)?)
            .with_ordered(true)
            .into_array_stream()
            .map_err(from_vortex)?;
        let provenance = memory::provenance(self.reads.registration.memory());
        let mut batches = Vec::new();
        while let Some(chunk) = stream.next().await {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let chunk = chunk.map_err(from_vortex)?;
            let count = chunk.len();
            remaining = remaining
                .checked_sub(count)
                .ok_or_else(|| failure::corrupt("long ordered exact read"))?;
            if count == 0 {
                continue;
            }
            let mut ctx = self.executor.session().create_execution_ctx();
            let record = chunk
                .execute::<StructArray>(&mut ctx)
                .map_err(from_vortex)?;
            let stage = work.new_empty();
            let mut physical = Vec::with_capacity(sources.len());
            if record.iter_unmasked_fields().count() != sources.len() {
                return Err(failure::corrupt("ordered exact field count"));
            }
            for (&i, encoded) in sources.iter().zip(record.iter_unmasked_fields()) {
                let field = &exact.reads[i].field;
                stage
                    .try_grow(count.saturating_mul(96) + 1024)
                    .map_err(from_datafusion)?;
                let bytes = sizing::exact_payload(
                    encoded,
                    field.data_type(),
                    self.executor.session(),
                    &mut ctx,
                )?;
                #[cfg(test)]
                let bytes =
                    bytes.filter(|_| !crate::query::dynamic::probe::unknown_exact_size(_history));
                let Some(bytes) = bytes else {
                    return Ok(None);
                };
                stage
                    .try_grow(bytes.saturating_mul(4))
                    .map_err(from_datafusion)?;
                physical.push(Some(
                    self.executor
                        .session()
                        .arrow()
                        .execute_arrow(encoded.clone(), Some(field), &mut ctx)
                        .map_err(from_vortex)?,
                ));
            }

            drop(record);
            let mut columns = Vec::with_capacity(indices.len());
            for (slot, (&i, &source)) in indices.iter().zip(&mapping).enumerate() {
                let array = if last[source] == slot {
                    physical[source].take()
                } else {
                    physical[source].clone()
                }
                .expect("decoded physical slot");
                columns.push(materialize::exported(
                    array,
                    &exact.reads[i],
                    exact.schema.field(i).data_type(),
                    &work,
                    &self.cache,
                    provenance.as_ref(),
                )?);
            }
            batches.push(MissingRows {
                rows: count,
                columns,
            });
        }
        if remaining != 0 {
            return Err(failure::corrupt("short ordered exact read"));
        }
        Ok(Some(batches))
    }
}

#[cfg(test)]
#[path = "exact_tests.rs"]
mod tests;
