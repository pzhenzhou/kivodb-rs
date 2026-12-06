//! Fill consecutive missing blocks with the same input projection in one ordered scan.
use std::collections::{BTreeMap, VecDeque};

use super::*;
use crate::query::cache::strings::private_strings;

type Elected = (usize, ColumnFill, FieldRead);
type Filled = (usize, Arc<PhysicalColumn>);

impl BaseScan {
    pub(super) async fn fill_elected(
        &self,
        file: &FileScan,
        cache: Arc<ColumnCache>,
        elected: Vec<Elected>,
    ) -> Result<Option<Vec<Filled>>, EngineError> {
        let pool = self.reads.registration.memory();
        let charge = Arc::new(MemoryConsumer::new("decoded input segments").register(pool));
        let mut groups = BTreeMap::<u64, Vec<Elected>>::new();
        let mut result = Vec::new();
        let staging = MemoryConsumer::new("ordered block fill").register(pool);
        for (index, owner, read) in elected {
            // A cached canonical Variant already contains every path in this block.
            if let Conversion::Path(root, spec) = &read.conversion {
                let key = ColumnKey {
                    path: Vec::new(),
                    target: root.data_type().clone(),
                    ..read.key.clone()
                };
                if let Some(column) = cache.lookup(&key) {
                    let mut derived = PhysicalColumn::for_key(&read.key);
                    let mut pos = 0;
                    while pos < column.rows() {
                        let (i, _, next) = column.locate(pos);
                        let Some(array) = column.pin_part(i, pool) else {
                            return Ok(None);
                        };
                        let out = private_strings(extract::extract_from_unshredded(&array, spec)?)?;
                        if !cache.append(&mut derived, &out, &staging)? {
                            return Ok(None);
                        }
                        pos = next;
                    }
                    result.push((index, owner.publish(derived)?));
                    continue;
                }
            }
            groups
                .entry(read.key.block)
                .or_default()
                .push((index, owner, read));
        }
        if groups.is_empty() {
            return Ok(Some(result));
        }
        let opened = self.open(file, charge).await?;
        let mut groups: VecDeque<_> = groups.into_iter().collect();
        while let Some((first, group)) = groups.pop_front() {
            let mut span = vec![group];
            while groups.front().is_some_and(|(block, next)| {
                *block == first + span.len() as u64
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
            let Some(columns) = self
                .fill_span(
                    &opened,
                    &reads,
                    range,
                    &staging,
                    &cache,
                    #[cfg(test)]
                    file.visibility.schema.identity(),
                )
                .await?
            else {
                return Ok(None);
            };
            for ((i, owner, _), column) in span.into_iter().flatten().zip(columns) {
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
        staging: &MemoryReservation,
        cache: &ColumnCache,
        #[cfg(test)] history: &crate::common::identity::LogIdentity,
    ) -> Result<Option<Vec<PhysicalColumn>>, EngineError> {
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
            .flat_map(|_| fields.iter().map(|r| PhysicalColumn::for_key(&r.key)))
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
            let mut ctx = self.session.create_execution_ctx();
            let record = chunk
                .execute::<StructArray>(&mut ctx)
                .map_err(from_vortex)?;
            for (i, (read, input)) in fields.iter().zip(record.iter_unmasked_fields()).enumerate() {
                let work = staging.new_empty();
                if work.try_grow(count * 96 + 1024).is_err() {
                    return Ok(None);
                }
                let Some(bytes) =
                    sizing::payload(input, read.field.data_type(), &self.session, &mut ctx)?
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
                if work.try_grow(bytes.saturating_mul(4)).is_err() {
                    return Ok(None);
                }
                let a = self
                    .session
                    .arrow()
                    .execute_arrow(input.clone(), Some(&read.field), &mut ctx)
                    .map_err(from_vortex)?;
                #[cfg(test)]
                if let Conversion::Declared(field) | Conversion::Path(field, _) = &read.conversion
                    && storage::shredding::is_shredded(field, a.data_type())
                {
                    crate::query::dynamic::probe::record_unshred(history);
                }
                let a = match &read.conversion {
                    Conversion::Declared(field) => {
                        storage::shredding::decode(a, field).map_err(failure::corrupt)?
                    }
                    Conversion::Typed
                        if a.data_type() == &DataType::Utf8View
                            && read.key.target == DataType::Utf8 =>
                    {
                        a
                    }
                    Conversion::Typed => extract::widen_typed_array(&a, &read.key.target)?,
                    Conversion::Path(field, spec) => {
                        let root =
                            storage::shredding::decode(a, field).map_err(failure::corrupt)?;
                        extract::extract_from_unshredded(&root, spec)?
                    }
                    Conversion::Partial(spec) => {
                        let parts = a
                            .as_any()
                            .downcast_ref::<arrow_array::StructArray>()
                            .ok_or_else(|| failure::corrupt("partial path struct"))?;
                        extract::extract_from_partial_shredded(
                            parts.column(0),
                            parts.column(1),
                            spec,
                        )?
                        .0
                    }
                };
                let a = private_strings(a)?;
                let mut offset = 0;
                while offset < count {
                    let row = pos + offset;
                    let len = (WINDOW - row % WINDOW).min(count - offset);
                    let column = &mut columns[row / WINDOW * fields.len() + i];
                    if !cache.append(column, &a.slice(offset, len), staging)? {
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
