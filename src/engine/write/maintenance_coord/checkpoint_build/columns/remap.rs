//! Pack differences relative to one staged output. A replacement never
//! inherits an input file's patch references or ordinal domain.
use super::*;
use crate::checkpoint::analytics::data::LocalFile;
use crate::common::schema::TableDef;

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

fn absorb_dynamic(count: usize, rows: usize) -> bool {
    count > rows / 8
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
    file: &LocalFile,
    base: &RecordBatch,
    edits: &EditsByField,
    mut remaining: u64,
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
    for (field, column) in def.fields().iter().zip(base.columns()) {
        let Some(values) = edits.get(&field.id) else {
            continue;
        };
        let dynamic = matches!(field.logical_type, LogicalType::Dynamic);
        if dynamic && absorb_dynamic(values.len(), base.num_rows()) {
            return Ok(None);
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
            if dense && dynamic {
                return Ok(None);
            }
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
    for fields in packing::plan(outputs, MAX_PATCH_OBJECTS, &mut remaining)? {
        let (batch, bindings) = packing::pack_fields(fields)?;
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
    let bytes = statistics.get_array_memory_size()
        + packs.iter().map(|(_, p)| p.index_bytes()).sum::<usize>();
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
