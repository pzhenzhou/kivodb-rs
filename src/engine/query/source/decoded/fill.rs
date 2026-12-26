//! Fill the missing physical fields of one block in source order.
use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use futures_util::StreamExt;
use tokio::sync::OnceCell;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::arrow::ExecuteArrowExt;
use vortex::buffer::Buffer;
use vortex::dtype::Nullability;
use vortex::expr::pack;
use vortex::file::VortexFile;
use vortex::layout::scan::split_by::SplitBy;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::{BaseScan, FieldRead, FileScan, WINDOW, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::{BorrowedColumn, ColumnFill, PhysicalColumn};
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::strings::private_strings;
use crate::query::error::{from_datafusion, from_vortex};
use crate::query::memory;

type Elected = (usize, ColumnFill, FieldRead);
type Filled = (usize, BorrowedColumn);

/// Buffer headers, alignment, validity and view descriptors can dominate an
/// encoded zero-length payload. Struct children have the same row domain.
/// A variable-cardinality child needs its own certified length.
fn conversion_space(dtype: &DataType, rows: usize) -> Option<usize> {
    let header = 2048usize.saturating_add(rows.div_ceil(8));
    match dtype {
        DataType::Struct(fields) => fields.iter().try_fold(header, |size, field| {
            Some(size.saturating_add(conversion_space(field.data_type(), rows)?))
        }),
        DataType::Utf8 | DataType::Utf8View | DataType::Binary | DataType::BinaryView => {
            Some(header.saturating_add(rows.saturating_mul(16)))
        }
        DataType::Boolean => Some(header.saturating_add(rows.div_ceil(8))),
        _ => dtype
            .primitive_width()
            .map(|w| header.saturating_add(rows.saturating_mul(w))),
    }
}

// Only variable-width sizing inspects offsets, masks and dictionary codes.
fn metadata_space(target: &DataType, rows: usize) -> usize {
    if target.primitive_width().is_some() || target == &DataType::Boolean {
        1024
    } else {
        rows * 96 + 1024
    }
}

impl BaseScan {
    pub(super) async fn fill_elected(
        &self,
        file: &FileScan,
        elected: Vec<Elected>,
        input: Arc<tokio::sync::OnceCell<VortexFile>>,
        phase: ColumnPhase,
    ) -> Result<Vec<Filled>, EngineError> {
        let mut result = Vec::new();
        let mut groups = std::collections::BTreeMap::new();
        for item in elected {
            groups
                .entry((item.2.key.digest, item.2.key.block))
                .or_insert_with(Vec::new)
                .push(item);
        }
        for ((digest, block), group) in groups {
            let first = &group[0].2;
            let start = block * WINDOW as u64;
            let pack = file.visibility.file().patches().packs().find(|p| {
                p.dense() && p.field() == first.key.field && *p.source().0.digest() == digest
            });
            let dense = pack.is_some() || first.fixed(file);
            let (opened, end) = if let Some(p) = pack {
                (
                    self.pack_input(file, p).await?,
                    (start + WINDOW as u64).min(p.rows()),
                )
            } else {
                (
                    self.block_input(file, &input, dense).await?,
                    (start + WINDOW as u64).min(file.visibility.file().data().row_count()),
                )
            };

            #[cfg(test)]
            if dense {
                crate::query::dynamic::probe::fixed_projection(
                    file.visibility.schema.identity(),
                    (end - start) as usize,
                );
            }
            let columns = self
                .fill_span(
                    opened,
                    &group,
                    start..end,
                    phase,
                    file.visibility.schema.identity(),
                )
                .await?;
            for ((i, owner, _), column) in group.into_iter().zip(columns) {
                if let Some(column) = column {
                    match owner.publish(column) {
                        Ok(c) => result.push((i, c)),
                        Err(EngineError::ResourceExhausted { .. }) => {}
                        Err(e) => return Err(e),
                    }
                }
            }
        }
        Ok(result)
    }

    pub(super) async fn block_input<'a>(
        &self,
        file: &'a FileScan,
        input: &'a OnceCell<VortexFile>,
        dense: bool,
    ) -> Result<&'a VortexFile, EngineError> {
        if dense {
            return self.open_fixed(file).await;
        }
        let opened = input
            .get_or_try_init(|| async {
                let charge = MemoryConsumer::new("decoded input segments")
                    .register(self.reads.registration.memory());
                self.open(file, Arc::new(charge)).await
            })
            .await?;
        if opened.row_count() != file.visibility.file().data().row_count() {
            return Err(failure::corrupt("base row count"));
        }
        Ok(opened)
    }

    async fn fill_span(
        &self,
        opened: &VortexFile,
        fields: &[Elected],
        range: Range<u64>,
        phase: ColumnPhase,
        _history: &crate::common::identity::TableHistory,
    ) -> Result<Vec<Option<PhysicalColumn>>, EngineError> {
        let staging =
            MemoryConsumer::new("ordered block fill").register(self.reads.registration.memory());
        let _fill_timer = self.cache.column_fill(phase);
        // Different SQL targets or residual paths can share one physical
        // export. Keep each cache owner and its refusal independent.
        let mut groups: Vec<Vec<usize>> = Vec::new();
        let mut sources = std::collections::HashMap::new();
        for (index, (_, _, read)) in fields.iter().enumerate() {
            let group = *sources
                .entry((&read.expr, read.field.data_type()))
                .or_insert_with(|| {
                    groups.push(Vec::new());
                    groups.len() - 1
                });
            groups[group].push(index);
        }
        let projection = pack(
            groups.iter().map(|group| {
                let read = &fields[group[0]].2;
                (read.field.name().as_str(), read.expr.clone())
            }),
            Nullability::NonNullable,
        );
        #[cfg(test)]
        crate::query::dynamic::probe::physical_projection(_history, &projection);
        let mut stream = opened
            .scan()
            .map_err(from_vortex)?
            .with_row_range(range.clone())
            .with_projection(projection.bind(opened.dtype()).map_err(from_vortex)?)
            .with_ordered(true)
            .with_concurrency(1)
            .with_split_by(SplitBy::LayoutSubSplitting {
                max_rows: WINDOW as u64,
            })
            .into_array_stream()
            .map_err(from_vortex)?;
        let total = usize::try_from(range.end - range.start).map_err(failure::corrupt)?;
        let mut columns: Vec<_> = fields
            .iter()
            .map(|_| {
                Some(PhysicalColumn::new(
                    self.reads.registration.memory(),
                    &staging,
                ))
            })
            .collect();
        let mut pos = 0usize;
        while let Some(chunk) = stream.next().await {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let chunk = chunk.map_err(from_vortex)?;
            let count = chunk.len();
            if count == 0 {
                continue;
            }
            if count > WINDOW || count > total - pos {
                return Err(failure::corrupt("ordered block fill row count"));
            }
            let mut ctx = self.executor.session().create_execution_ctx();
            let record = chunk
                .execute::<StructArray>(&mut ctx)
                .map_err(from_vortex)?;
            if record.iter_unmasked_fields().count() != groups.len() {
                return Err(failure::corrupt("block projection width"));
            }
            for (group, input) in groups.iter().zip(record.iter_unmasked_fields()) {
                if group.iter().all(|&i| columns[i].is_none()) {
                    continue;
                }
                let work = staging.new_empty();
                let read = &fields[group[0]].2;
                let target = read.field.data_type();
                let export = (|| -> Result<Option<ArrayRef>, EngineError> {
                    if work.try_grow(metadata_space(target, count)).is_err() {
                        return Ok(None);
                    }
                    let Some(bytes) = sizing::payload(input, target, &mut ctx)? else {
                        return Ok(None);
                    };
                    #[cfg(test)]
                    if crate::query::dynamic::probe::unknown_exact_size(_history) {
                        return Ok(None);
                    }
                    let Some(headers) = conversion_space(target, count) else {
                        return Ok(None);
                    };
                    if group.iter().all(|&i| {
                        let (_, owner, read) = &fields[i];
                        columns[i].as_ref().is_none_or(|column| {
                            read.extraction().is_none()
                                && bytes.saturating_add(column.weight()) > owner.payload_limit()
                        })
                    }) || work
                        .try_grow(bytes.saturating_add(headers).saturating_mul(4))
                        .is_err()
                    {
                        return Ok(None);
                    }
                    let a = input
                        .clone()
                        .execute_arrow(Some(&read.field), &mut ctx)
                        .map_err(from_vortex)?;
                    #[cfg(test)]
                    self.cache.observations().decoded(&a);
                    Ok(Some(a))
                })()?;
                for &i in group {
                    let (Some(a), Some(column)) = (&export, &mut columns[i]) else {
                        columns[i] = None;
                        continue;
                    };
                    let (_, owner, read) = &fields[i];
                    let charge = staging.new_empty();
                    let accepted =
                        super::materialize::for_cache(a.clone(), read, &charge, &self.cache, phase)
                            .and_then(private_strings)
                            .and_then(|array| {
                                self.cache.append_column(
                                    column,
                                    &array,
                                    phase,
                                    owner.payload_limit(),
                                )
                            });
                    match accepted {
                        Ok(true) => {}
                        Ok(false) | Err(EngineError::ResourceExhausted { .. }) => columns[i] = None,
                        Err(e) => return Err(e),
                    }
                }
            }
            pos += count;
        }
        if pos != total {
            return Err(failure::corrupt("short ordered block fill"));
        }
        Ok(columns)
    }

    /// Read only unresolved ordinals. No cache publication or recursive retry.
    pub(super) async fn stream_field(
        &self,
        opened: &VortexFile,
        read: &FieldRead,
        ids: Vec<u64>,
        target: &DataType,
        work: &MemoryReservation,
    ) -> Result<ArrayRef, EngineError> {
        let mut fields = self
            .stream_fields(
                opened,
                &[(read, target)],
                ids,
                work,
                #[cfg(test)]
                None,
            )
            .await?;
        fields
            .pop()
            .ok_or_else(|| failure::corrupt("missing selected column"))
    }

    pub(super) async fn stream_fields(
        &self,
        opened: &VortexFile,
        fields: &[(&FieldRead, &DataType)],
        ids: Vec<u64>,
        work: &MemoryReservation,
        #[cfg(test)] history: Option<&crate::common::identity::TableHistory>,
    ) -> Result<Vec<ArrayRef>, EngineError> {
        let expected = ids.len();
        let projection = pack(
            fields
                .iter()
                .map(|(f, _)| (f.field.name().as_str(), f.expr.clone())),
            Nullability::NonNullable,
        );
        #[cfg(test)]
        if let Some(history) = history {
            crate::query::dynamic::probe::physical_projection(history, &projection);
        }
        let selection = StrictSortedBuffer::try_new(Buffer::from(ids)).map_err(failure::corrupt)?;
        let mut stream = opened
            .scan()
            .map_err(from_vortex)?
            .with_projection(projection.bind(opened.dtype()).map_err(from_vortex)?)
            .with_row_indices(selection)
            .with_ordered(true)
            .with_concurrency(1)
            .with_split_by(SplitBy::LayoutSubSplitting {
                max_rows: WINDOW as u64,
            })
            .into_array_stream()
            .map_err(from_vortex)?;
        let mut parts = vec![Vec::new(); fields.len()];
        let mut rows = 0;
        let provenance = memory::provenance(self.reads.registration.memory());
        while let Some(chunk) = stream.next().await {
            if self.reads.registration.is_cancelled() {
                return Err(self.reads.registration.stop_reason());
            }
            let chunk = chunk.map_err(from_vortex)?;
            let count = chunk.len();
            if count == 0 {
                continue;
            }
            rows += count;
            if rows > expected {
                return Err(failure::corrupt("long selected read"));
            }
            let mut ctx = self.executor.session().create_execution_ctx();
            let record = chunk
                .execute::<StructArray>(&mut ctx)
                .map_err(from_vortex)?;
            if record.iter_unmasked_fields().count() != fields.len() {
                return Err(failure::corrupt("selected projection width"));
            }
            for (((read, target), input), chunks) in fields
                .iter()
                .zip(record.iter_unmasked_fields())
                .zip(&mut parts)
            {
                let stage = work.new_empty();
                stage
                    .try_grow(metadata_space(read.field.data_type(), count))
                    .map_err(from_datafusion)?;
                let bytes = sizing::exact_payload(input, read.field.data_type(), &mut ctx)?.ok_or(
                    EngineError::ResourceExhausted {
                        resource: "selected column conversion",
                    },
                )?;
                stage
                    .try_grow(bytes.saturating_mul(4))
                    .map_err(from_datafusion)?;
                let array = input
                    .clone()
                    .execute_arrow(Some(&read.field), &mut ctx)
                    .map_err(from_vortex)?;
                #[cfg(test)]
                self.cache.observations().decoded(&array);
                chunks.push(super::materialize::exported(
                    array,
                    read,
                    target,
                    work,
                    &self.cache,
                    provenance.as_ref(),
                )?);
            }
        }
        if rows != expected {
            return Err(failure::corrupt("short selected read"));
        }
        parts
            .into_iter()
            .map(|chunks| Self::combine(chunks, work, provenance.as_ref()))
            .collect()
    }

    fn combine(
        mut chunks: Vec<ArrayRef>,
        work: &MemoryReservation,
        provenance: Option<&Arc<crate::storage::Provenance>>,
    ) -> Result<ArrayRef, EngineError> {
        if chunks.len() == 1 {
            return Ok(chunks.pop().unwrap());
        }
        let charge = work.new_empty();
        let bytes = chunks.iter().fold(4096usize, |n, a| {
            n.saturating_add(a.get_array_memory_size())
        });
        charge
            .try_grow(bytes.saturating_mul(2))
            .map_err(from_datafusion)?;
        let arrays = chunks.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
        let output = arrow_select::concat::concat(&arrays).map_err(failure::corrupt)?;
        super::selection::own(output, charge, provenance)
    }
}

#[cfg(test)]
#[test]
fn fill_reserves_view_descriptors_even_for_an_empty_string_payload() {
    assert!(conversion_space(&DataType::Utf8, WINDOW).unwrap() >= WINDOW * 16);
}
