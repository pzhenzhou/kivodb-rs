//! Fill consecutive missing blocks with the same input projection in one ordered scan.
use std::collections::{BTreeMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryConsumer;
use futures_util::StreamExt;
use vortex::array::VortexSessionExecute;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::array::expr::pack;
use vortex::arrow::ArrowSessionExt;
use vortex::dtype::Nullability;
use vortex::file::VortexFile;
use vortex::layout::scan::split_by::SplitBy;

use super::{BaseScan, FieldRead, FileScan, WINDOW, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::{
    BorrowedColumn, ColumnCache, ColumnFill, ColumnKey, PhysicalColumn,
};
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::strings::private_strings;
use crate::query::error::from_vortex;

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

impl BaseScan {
    pub(super) async fn fill_elected(
        &self,
        file: &FileScan,
        cache: Arc<ColumnCache>,
        elected: Vec<Elected>,
        input: Arc<tokio::sync::OnceCell<VortexFile>>,
        phase: ColumnPhase,
    ) -> Result<Option<Vec<Filled>>, EngineError> {
        let pool = self.reads.registration.memory();
        let charge = Arc::new(MemoryConsumer::new("decoded input segments").register(pool));
        let refs = file.visibility.file().overrides();
        let mut groups = BTreeMap::<(bool, u64), Vec<Elected>>::new();
        let mut result = Vec::new();
        for (index, owner, read) in elected {
            groups
                .entry((refs.fields().contains(&read.key.field), read.key.block))
                .or_default()
                .push((index, owner, read));
        }
        if groups.is_empty() {
            return Ok(Some(result));
        }
        let dense = tokio::sync::OnceCell::new();
        let footer = tokio::sync::OnceCell::new();
        let mut groups: VecDeque<_> = groups.into_iter().collect();
        while let Some(((overridden, first), group)) = groups.pop_front() {
            let opened = if overridden {
                dense
                    .get_or_try_init(|| {
                        self.open_object(
                            refs.fixed().expect("dense fields"),
                            &footer,
                            charge.clone(),
                        )
                    })
                    .await?
            } else {
                input
                    .get_or_try_init(|| self.open(file, charge.clone()))
                    .await?
            };
            if opened.row_count() != file.visibility.file().data().row_count() {
                return Err(failure::corrupt("dense row count"));
            }
            let mut span = vec![group];
            while groups.front().is_some_and(|((other, block), next)| {
                *other == overridden
                    && *block == first + span.len() as u64
                    && next
                        .iter()
                        .map(|(_, _, r)| r.field.name())
                        .eq(span[0].iter().map(|(_, _, r)| r.field.name()))
            }) {
                if let Some((_, next)) = groups.pop_front() {
                    span.push(next);
                }
            }
            let total = file.visibility.file().data().row_count();
            let end = ((first + span.len() as u64) * WINDOW as u64).min(total);
            let range = first * WINDOW as u64..end;
            let reads: Vec<_> = span[0].iter().map(|(_, _, r)| r.clone()).collect();
            let promotion = span[0]
                .first_mut()
                .and_then(|(_, owner, _)| owner.speculative().then_some(owner));
            let Some(columns) = self
                .fill_span(opened, &reads, range, &cache, phase, promotion)
                .await?
            else {
                return Ok(None);
            };
            for ((i, mut owner, _), column) in span.into_iter().flatten().zip(columns) {
                if !owner.admit_column(&column)? {
                    return Ok(None);
                }
                result.push((i, owner.publish(column)?));
            }
        }
        Ok(Some(result))
    }

    async fn fill_span(
        &self,
        opened: &VortexFile,
        fields: &[FieldRead],
        range: Range<u64>,
        cache: &ColumnCache,
        phase: ColumnPhase,
        mut promotion: Option<&mut ColumnFill>,
    ) -> Result<Option<Vec<PhysicalColumn>>, EngineError> {
        let staging =
            MemoryConsumer::new("ordered block fill").register(self.reads.registration.memory());
        let _fill_timer = self.cache.column_fill(phase);
        let projection = pack(
            fields
                .iter()
                .map(|f| (f.field.name().as_str(), f.expr.clone())),
            Nullability::NonNullable,
        );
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
        let mut columns: Vec<_> = (0..total.div_ceil(WINDOW))
            .flat_map(|_| {
                fields
                    .iter()
                    .map(|_| PhysicalColumn::new(self.reads.registration.memory(), &staging))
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
            for (i, (read, input)) in fields.iter().zip(record.iter_unmasked_fields()).enumerate() {
                let work = staging.new_empty();
                if work.try_grow(count * 96 + 1024).is_err() {
                    return Ok(None);
                }
                let Some(bytes) = sizing::payload(
                    input,
                    read.field.data_type(),
                    self.executor.session(),
                    &mut ctx,
                )?
                else {
                    return Ok(None);
                };
                if bytes > cache.entry_limit {
                    cache.exclude(&ColumnKey {
                        block: range.start / WINDOW as u64 + (pos / WINDOW) as u64,
                        ..read.key.clone()
                    })?;
                    return Ok(None);
                }
                if let Some(owner) = promotion.as_deref_mut() {
                    let Some(headers) = conversion_space(read.field.data_type(), count) else {
                        return Ok(None);
                    };
                    // Export, canonical strings and the owned physical copy may coexist.
                    let bound = columns[0]
                        .weight()
                        .saturating_add(read.key.resident_bytes())
                        .saturating_add(bytes.saturating_add(headers).saturating_mul(3));
                    if !owner.reserve_promotion(bound)? {
                        return Ok(None);
                    }
                }
                if work.try_grow(bytes.saturating_mul(4)).is_err() {
                    return Ok(None);
                }
                let a = self
                    .executor
                    .session()
                    .arrow()
                    .execute_arrow(input.clone(), Some(&read.field), &mut ctx)
                    .map_err(from_vortex)?;
                let a = private_strings(a)?;
                let mut offset = 0;
                while offset < count {
                    let row = pos + offset;
                    let len = (WINDOW - row % WINDOW).min(count - offset);
                    let column = &mut columns[row / WINDOW * fields.len() + i];
                    if !self
                        .cache
                        .append_column(column, &a.slice(offset, len), phase)?
                    {
                        return Ok(None);
                    }
                    offset += len;
                }
            }
            pos += count;
        }
        if pos != total {
            return Err(failure::corrupt("short ordered block fill"));
        }
        Ok(Some(columns))
    }
}

#[cfg(test)]
#[test]
fn promotion_reserves_view_descriptors_even_for_an_empty_string_payload() {
    assert!(conversion_space(&DataType::Utf8, WINDOW).unwrap() >= WINDOW * 16);
}
