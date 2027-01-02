//! Pack differences relative to one staged output. A replacement never
//! inherits an input file's patch references or ordinal domain.
use super::members::absorb_dynamic;
use super::*;
use crate::checkpoint::analytics::data::LocalFile;
use crate::common::schema::TableDef;
use crate::domain::path::{Cell, Stamp};
use crate::format::Selector;
use crate::resources::arrow_memory;
use crate::storage::analytics::member_stream::Rows;

pub(in crate::write::checkpoint_build) type EditsByField =
    BTreeMap<u64, BTreeMap<usize, (ArrayRef, usize)>>;

pub(in crate::write::checkpoint_build) struct Patches {
    packs: Vec<(String, PendingPack)>,
    removed: BTreeSet<u64>,
    statistics: RecordBatch,
    _lease: Arc<crate::resources::Lease>,
}

impl Patches {
    pub(in crate::write::checkpoint_build) fn bind(
        &self,
        objects: &BTreeMap<String, Arc<ObjectRef>>,
        rows: u64,
    ) -> Result<FilePatches, EngineError> {
        let mut bindings = Vec::new();
        for (name, pack) in &self.packs {
            let object = objects
                .get(name)
                .ok_or_else(|| corrupt("missing physical patch receipt"))?;
            bindings.extend(pack.bind(object));
        }
        FilePatches::default()
            .bind(bindings, rows)
            .map_err(format_error)
    }

    pub(in crate::write::checkpoint_build) fn removed(&self) -> &BTreeSet<u64> {
        &self.removed
    }

    pub(in crate::write::checkpoint_build) fn apply(&self, entry: &mut zonemap::Entry) {
        entry.statistics = self.statistics.clone();
        entry.blooms.retain(|key, _| !self.removed.contains(key));
    }

    pub(in crate::write::checkpoint_build) fn stage(
        &mut self,
        files: &mut BTreeMap<String, Arc<EncodedFile>>,
    ) {
        for (name, pack) in &mut self.packs {
            files.insert(name.clone(), pack.file.take().expect("new physical patch"));
        }
    }
}

fn dense(values: &ArrayRef, width: usize, nullable: bool) -> bool {
    values.len() == width || prefer_dense(values, width, nullable)
}

fn differences(base: &ArrayRef, edits: &mut BTreeMap<usize, (ArrayRef, usize)>) {
    edits.retain(|&row, (array, index)| {
        base.slice(row, 1).to_data() != array.slice(*index, 1).to_data()
    });
}

pub(in crate::write::checkpoint_build) fn changed(
    def: &TableDef,
    base: &RecordBatch,
    edits: &mut EditsByField,
) {
    for (field, column) in def.fields().iter().zip(base.columns()) {
        if let Some(values) = edits.get_mut(&field.id) {
            differences(column, values);
        }
    }
    edits.retain(|_, values| !values.is_empty());
}

fn gather(edits: impl Iterator<Item = (ArrayRef, usize)>) -> Result<ArrayRef, EngineError> {
    let mut arrays = Vec::new();
    let mut indices = Vec::new();
    for (a, i) in edits {
        if arrays.last().is_none_or(|p| !Arc::ptr_eq(p, &a)) {
            arrays.push(a)
        }
        indices.push((arrays.len() - 1, i));
    }
    arrow_select::interleave::interleave(
        &arrays.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
        &indices,
    )
    .map_err(corrupt)
}

pub(in crate::write::checkpoint_build) fn replace(
    def: &TableDef,
    base: &RecordBatch,
    changes: &EditsByField,
) -> Result<RecordBatch, EngineError> {
    let mut columns = base.columns().to_vec();
    for (field, column) in def.fields().iter().zip(&mut columns) {
        if let Some(edits) = changes.get(&field.id) {
            *column = gather((0..column.len()).map(|row| {
                edits
                    .get(&row)
                    .cloned()
                    .unwrap_or_else(|| (column.clone(), row))
            }))?;
        }
    }
    RecordBatch::try_new(base.schema(), columns).map_err(corrupt)
}

pub(in crate::write::checkpoint_build) async fn prepare<S: DataObjects>(
    view: &ReadView,
    writer: &Arc<FileWriter<S>>,
    file: &mut LocalFile,
    base: &RecordBatch,
    edits: &EditsByField,
    mut remaining: u64,
    checkpoint: u64,
) -> Result<Option<Patches>, EngineError> {
    let def = view.schema();
    let format = view
        .history_format()
        .ok_or_else(|| corrupt("patch history"))?;
    let caps = format.limits().file_descriptor;
    let source = file.statistics.clone();
    let block = file.statistics_block.clone();
    let schema = metadata::statistics_schema(def);
    let mut statistics = crate::resources::pressure::blocking(move || {
        let bytes = source.verified()?;
        crate::format::page::decode_batch(bytes::Bytes::from(bytes).slice(block), schema)
            .map_err(format_error)
    })
    .await
    .map_err(crate::checkpoint::worker_error)??;
    let mut outputs = Outputs::new();
    let mut streams = BTreeMap::new();
    let mut proof = file.proof.as_ref().clone();
    for shape in proof.fields.values_mut() {
        shape.root = Default::default();
    }
    let mut replacements = 0;
    for (field, column) in def.fields().iter().zip(base.columns()) {
        let Some(values) = edits.get(&field.id) else {
            continue;
        };
        if field.logical_type == LogicalType::Dynamic {
            replacements += values.len();
            if absorb_dynamic(replacements, base.num_rows()) {
                return Ok(None);
            }
            let shape = proof
                .fields
                .get_mut(&field.id)
                .ok_or_else(|| corrupt("remap Dynamic shape"))?;
            let mut rows = Rows::default();
            let mut maximum = 0;
            for (&row, (a, i)) in values {
                let bytes = ceiling::contribution(a, *i, *i + 1);
                maximum = maximum.max(bytes);
                debit(&mut remaining, bytes + 128)?;
                let (s, w) = crate::storage::members::stored_shape(a, *i)?;
                shape.root = (shape.root.0.join(s), shape.root.1.max(w));
                // The new ordinal has no inherited edits. This replacement
                // includes every action through the rebased checkpoint.
                rows.0.entry(row as u64).or_default().0 = Some(Cell {
                    stamp: Stamp(checkpoint, 0),
                    last_set: Stamp::default(),
                    value: Some((a.clone(), *i as u32)),
                });
            }
            members::widen(&mut statistics, field.id, maximum)?;
            streams.insert((field.id, Selector::Root), rows);
            continue;
        }
        let mut changes = ChangesByBlock::default();
        for (&row, (a, i)) in values {
            changes.insert(row as u64, a, *i, &mut remaining)?;
        }
        for (block, items) in changes.blocks {
            let start = block as u64 * PATCH_ROWS;
            let width = (file.rows - start).min(PATCH_ROWS) as usize;
            let pos = arrow_array::UInt16Array::from_iter_values(items.keys().copied());
            let array = gather(items.into_values())?;
            let dense = dense(&array, width, field.nullable);

            let logical = RecordBatch::try_new(
                Arc::new(Schema::new(vec![crate::storage::relation::arrow_field(
                    field,
                )])),
                vec![array.clone()],
            )
            .map_err(corrupt)?;
            statistics = metadata::widened(def, &statistics, &logical, caps)?;
            let columns = if dense {
                vec![materialize(
                    &column.slice(start as usize, width),
                    &array,
                    pos.values(),
                )?]
            } else {
                vec![Arc::new(pos) as ArrayRef, array]
            };
            let batch = RecordBatch::try_new(
                Arc::new(columns::block_schema(def, field.id, dense)?),
                columns,
            )
            .map_err(corrupt)?;
            debit(&mut remaining, batch.get_array_memory_size() as u64)?;
            outputs
                .entry(Domain::of(field))
                .or_default()
                .entry((field.id, dense))
                .or_default()
                .insert(block, batch);
        }
    }
    let mut packs = Vec::new();
    let dynamic = if streams.is_empty() {
        None
    } else {
        let Some(pack) = members::pack(streams, file.rows, &mut remaining)? else {
            return Ok(None);
        };
        Some(pack)
    };
    let slots = MAX_PATCH_OBJECTS - usize::from(dynamic.is_some());
    let fixed = packing::plan(outputs, slots, &mut remaining)?;
    for packed in dynamic
        .into_iter()
        .map(Ok)
        .chain(fixed.into_iter().map(packing::pack_fields))
    {
        let (batch, bindings) = packed?;
        let extent = (
            batch.num_rows() as u32,
            bindings.iter().map(|b| b.spans.len() as u32).sum(),
        );
        let mut files = writer.encode(batch)?.wait().await?;
        if files.len() != 1 {
            return Ok(None);
        }
        packs.push((
            format!(
                "data-block-{}-{}",
                packs.len(),
                crate::common::identity::fresh_id()
            ),
            PendingPack {
                extent,
                bindings,
                file: files.pop(),
            },
        ));
    }
    let mut removed = BTreeSet::new();
    for &key in format.layout().bloom_keys() {
        if def
            .key(key)
            .ok_or_else(|| corrupt("patch bloom key"))?
            .fields
            .iter()
            .any(|p| edits.contains_key(&p.0[0]))
        {
            removed.insert(key);
        }
    }
    let bytes = arrow_memory::retained_bytes(statistics.columns())
        + packs.iter().map(|(_, p)| p.index_bytes()).sum::<usize>();
    file.proof = Arc::new(proof);
    Ok(Some(Patches {
        packs,
        removed,
        statistics,
        _lease: writer.reserve_artifact_metadata(bytes as u64)?,
    }))
}

#[cfg(test)]
mod tests {
    use arrow_array::Int64Array;

    use super::*;
    #[tokio::test(start_paused = true)]
    async fn m9_s7_interleaved_dense_reversion_and_clipped_block() {
        let a = |v: Vec<Option<i64>>| Arc::new(Int64Array::from(v)) as ArrayRef;
        let latest = a(vec![Some(10), Some(20), None, Some(10)]);
        let first = a(vec![Some(10), None]);
        let second = a(vec![Some(10), Some(10)]);
        for (base, start, expected) in [(&first, 0, 0), (&second, 1, 1)] {
            let mut changes = BTreeMap::from([
                (0, (latest.clone(), start)),
                (1, (latest.clone(), start + 2)),
            ]);
            differences(base, &mut changes);
            assert_eq!(changes.len(), expected);
        }
        let mut revert = BTreeMap::from([(0, (latest.clone(), 0))]);
        differences(&latest.slice(1, 1), &mut revert);
        assert_eq!(revert.len(), 1);
        differences(&first, &mut revert);
        assert!(revert.is_empty());
        assert!(dense(&first, 2, true));
        assert!(!dense(&first, PATCH_ROWS as usize, true));
    }
    #[tokio::test(start_paused = true)]
    async fn m9_s8_dynamic_strict_threshold() {
        assert!(!absorb_dynamic(2, 16));
        assert!(absorb_dynamic(3, 16));
        assert!(absorb_dynamic(1, 7));
    }
}
