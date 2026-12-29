//! Rewrite only changed stream windows. A surviving stream keeps its original slot.
use super::*;
use crate::domain::path::{Cell, Shape, Stamp};
use crate::format::Selector;
use crate::storage::analytics::member_stream::{self, Rows};

type Streams = BTreeMap<(u64, Selector), Rows>;

pub(super) fn absorb_dynamic(count: usize, rows: usize) -> bool {
    count > rows / 8
}

fn directory(rows: &Rows, n: u64) -> Option<Vec<(u32, u32, u16)>> {
    let mut spans = Vec::new();
    let mut offset = 0;
    let mut keys = rows.0.keys().peekable();
    while let Some(&&first) = keys.peek() {
        let block = first / PATCH_ROWS;
        let mut count = 0;
        while keys.next_if(|&&i| i / PATCH_ROWS == block).is_some() {
            count += 1;
        }
        let width = n.saturating_sub(block * PATCH_ROWS).min(PATCH_ROWS);
        if u64::from(count) >= width {
            return None;
        }
        spans.push((u32::try_from(block).ok()?, offset, count as u16));
        offset += count;
    }
    Some(spans)
}

pub(super) fn pack(
    streams: Streams,
    n: u64,
    remaining: &mut u64,
) -> Result<Option<(RecordBatch, Vec<Binding>)>, EngineError> {
    let extent = streams.values().map(|r| r.0.len()).max().unwrap_or(0);
    let mut bindings = Vec::new();
    let mut fields = Vec::new();
    let mut arrays = Vec::new();
    let mut variant = false;
    for ((field, selector), rows) in streams {
        let Some(spans) = directory(&rows, n) else {
            return Ok(None);
        };
        let (stream, batch) = member_stream::encode(selector, bindings.len() as u16, &rows)?;
        debit(remaining, batch.get_array_memory_size() as u64)?;
        for (f, a) in batch.schema_ref().fields().iter().zip(batch.columns()) {
            let f = if f.metadata().contains_key("kivodb.variant_encoding")
                && std::mem::replace(&mut variant, true)
            {
                Arc::new(
                    f.as_ref()
                        .clone()
                        .with_metadata(arrow_schema::Metadata::default()),
                )
            } else {
                f.clone()
            };
            let pad = extent - batch.num_rows();
            let array = if pad == 0 {
                a.clone()
            } else {
                debit(remaining, 64 * pad as u64 + 512)?;
                let filler = if f.is_nullable() {
                    arrow_array::new_null_array(f.data_type(), pad)
                } else {
                    packing::padding(f.data_type(), pad)?
                };
                arrow_select::concat::concat(&[a.as_ref(), filler.as_ref()]).map_err(corrupt)?
            };
            fields.push(f);
            arrays.push(array);
        }
        bindings.push(Binding {
            field,
            dense: false,
            spans,
            rows: batch.num_rows() as u32,
            stream,
        });
    }
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(corrupt)?;
    Ok(Some((batch, bindings)))
}

pub(super) fn widen(
    statistics: &mut RecordBatch,
    id: u64,
    maximum: u64,
) -> Result<(), EngineError> {
    let mut arrays = statistics.columns().to_vec();
    let schema = statistics.schema();
    let i = schema
        .index_of(&format!("max_bytes_{id}"))
        .map_err(corrupt)?;
    let width = arrays[i]
        .as_primitive::<arrow_array::types::UInt64Type>()
        .value(0)
        .max(maximum);
    arrays[i] = Arc::new(arrow_array::UInt64Array::from(vec![width]));
    *statistics = RecordBatch::try_new(schema, arrays).map_err(corrupt)?;
    Ok(())
}

impl<S: DataObjects> Builder<'_, S> {
    pub(super) async fn members(
        &self,
        c: &Container,
        entry: &zonemap::Entry,
        mut plan: Replacement,
        remaining: &mut u64,
    ) -> Result<Option<Replacement>, EngineError> {
        let Container::Base(file) = c else {
            return Err(corrupt("member address"));
        };
        let updates = self.view.roots().updates();

        let mut streams = Streams::new();
        let n = entry.file.row_count();
        let proof = Arc::make_mut(&mut plan.proof);
        let mut counts = BTreeMap::new();
        for &field in proof.fields.keys() {
            for (_, path, _, _) in updates.member_rows(c, field) {
                *counts.entry((field, path.clone())).or_insert(0usize) += 1;
            }
        }
        let mut counts = counts.into_iter().collect::<Vec<_>>();
        counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        for (key, _) in counts {
            if proof.members.len() == 16 || proof.filter.is_some() {
                break;
            }
            proof.members.entry(key).or_default();
        }
        for (&id, shape) in &mut proof.fields {
            if !updates.touches(c, id) {
                continue;
            }
            for (ord, array, i) in updates.patched_rows(id, c) {
                debit(remaining, ceiling::contribution(array, i, i + 1) + 128)?;
                let stamp = updates
                    .root(id, c, ord)
                    .ok_or_else(|| corrupt("root stamp"))?
                    .2;
                let (s, w) = crate::storage::members::stored_shape(array, i)?;
                shape.root = (shape.root.0.join(s), shape.root.1.max(w));
                streams
                    .entry((id, Selector::Root))
                    .or_default()
                    .0
                    .entry(ord)
                    .or_default()
                    .0 = Some(Cell {
                    stamp,
                    last_set: Stamp::default(),
                    value: Some((array.clone(), i as u32)),
                });
            }
            for (ord, path, cell, maximum) in updates.member_rows(c, id) {
                debit(
                    remaining,
                    256 + cell.value.as_ref().map_or(0, |(a, i)| {
                        ceiling::contribution(a, *i as usize, *i as usize + 1)
                    }),
                )?;
                let selector = if let Some(max) = proof.members.get_mut(&(id, path.clone())) {
                    *max = max.join(maximum);
                    Selector::Member(path.clone())
                } else {
                    zonemap::bloom::include_path(proof.filter.get_or_insert([0; 4]), id, path);
                    Selector::Residual
                };
                streams
                    .entry((id, selector))
                    .or_default()
                    .0
                    .entry(ord)
                    .or_default()
                    .1
                    .insert(path.clone(), cell.clone());
            }
            widen(&mut plan.statistics, id, updates.maximum(id, Some(c)))?;
        }
        let mut read = Vec::new();
        let mut groups = Vec::new();
        for group in entry.patches.groups() {
            if group[0].stream().selector == Selector::Fixed {
                continue;
            }
            let mut kept = Vec::new();
            for p in group {
                let target = streams.get(&(p.field(), p.stream().selector.clone()));
                let changed = |block: u32| {
                    let start = u64::from(block) * PATCH_ROWS;
                    target.is_some_and(|rows| {
                        rows.0.range(start..start + PATCH_ROWS).next().is_some()
                    })
                };
                for (b, _, _) in p.spans().filter(|s| changed(s.0)) {
                    read.push((p.clone(), b));
                }
                if let Some(rest) = p.retain(|b| !changed(b)) {
                    kept.push(rest);
                }
            }
            if !kept.is_empty() {
                groups.push(kept);
            }
        }
        loop {
            let full = groups.len() >= MAX_PATCH_OBJECTS - 1;
            let victim = groups
                .iter()
                .enumerate()
                .filter(|(_, g)| full || PatchPack::needs_repack(g))
                .min_by_key(|(_, g)| {
                    let object = g[0].source().0;
                    (object.length(), *object.digest())
                })
                .map(|(i, _)| i);
            let Some(i) = victim else {
                if full {
                    return Ok(None);
                }
                break;
            };
            for p in groups.remove(i) {
                for (block, _, _) in p.spans() {
                    read.push((p.clone(), block));
                }
            }
        }
        plan.kept = groups.into_iter().flatten().collect();
        for (p, b) in read {
            let saved =
                readers::project_block(&self.reader, &p, u64::from(b), *remaining, self.deadline)
                    .await?;
            debit(
                remaining,
                saved.get_array_memory_size() as u64 + saved.num_rows() as u64 * 256,
            )?;
            let mut previous = Rows::default();
            p.decode_members(
                &mut previous,
                &saved,
                u64::from(b),
                n,
                self.view.checkpoint_csn(),
                entry.patches.residual_validator(),
            )?;
            let incoming = streams
                .entry((p.field(), p.stream().selector.clone()))
                .or_default();
            for (ord, (root, edits)) in previous.0 {
                let row = incoming.0.entry(ord).or_default();
                if row.0.is_none() {
                    row.0 = root;
                }
                for (path, cell) in edits {
                    row.1
                        .entry(path)
                        .and_modify(|v| v.fold(&cell))
                        .or_insert(cell);
                }
            }
        }
        for rows in streams.values_mut() {
            rows.0
                .retain(|&ord, _| !self.view.roots().hidden_at(file, ord));
        }
        streams.retain(|_, r| !r.0.is_empty());
        let mut total = plan
            .kept
            .iter()
            .filter(|p| p.stream().selector != Selector::Fixed)
            .flat_map(PatchPack::spans)
            .map(|s| u64::from(s.2))
            .sum::<u64>();
        for ((id, selector), rows) in &streams {
            total += rows.0.len() as u64;
            if absorb_dynamic(total as usize, n as usize) {
                return Ok(None);
            }
            if selector == &Selector::Residual {
                let shape = proof
                    .fields
                    .get_mut(id)
                    .ok_or_else(|| corrupt("residual field"))?;
                let mut block_bytes = BTreeMap::<u64, u64>::new();
                for (ord, (_, edits)) in &rows.0 {
                    if edits.len() > 64 {
                        return Ok(None);
                    }
                    let mut maximum = Shape::default();
                    for (path, cell) in edits {
                        let bytes = block_bytes.entry(ord / PATCH_ROWS).or_default();
                        *bytes += path.encoded().len() as u64 + 25;
                        if cell.last_set != Stamp::default() {
                            let v = if let Some((a, i)) = &cell.value {
                                let (v, w) = crate::storage::members::stored_shape(a, *i as usize)?;
                                *bytes += w;
                                v
                            } else {
                                Shape::default()
                            };
                            maximum = maximum.combine(v.at(path)?)?;
                        }
                        if *bytes > 1 << 20 {
                            return Ok(None);
                        }
                    }
                    shape.residual = shape.residual.join(maximum);
                }
            }
        }
        if !streams.keys().any(|(_, s)| *s == Selector::Residual)
            && !plan
                .kept
                .iter()
                .any(|p| p.stream().selector == Selector::Residual)
        {
            proof.filter = None;
        }
        if !streams.is_empty() {
            let Some((batch, bindings)) = pack(streams, n, remaining)? else {
                return Ok(None);
            };
            let extent = (
                batch.num_rows() as u32,
                bindings.iter().map(|b| b.spans.len() as u32).sum(),
            );
            let Some(file) = self
                .encode(batch, EncodePurpose::SparseDynamic(bindings.len()))
                .await?
            else {
                return Ok(None);
            };
            plan.pending.push(PendingPack {
                extent,
                bindings,
                file: Some(file),
            });
        }
        Ok(Some(plan))
    }
}
