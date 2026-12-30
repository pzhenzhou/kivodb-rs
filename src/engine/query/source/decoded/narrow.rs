//! Stream an identical ordinal selection once per physical source and span.
use std::collections::BTreeMap;

use arrow_array::ArrayRef;

use super::{BaseScan, Cursor, OutputBlock, WINDOW, selection};
use crate::domain::error::EngineError;
use crate::query::error::from_datafusion;

impl BaseScan {
    pub(super) async fn stream_output(
        &self,
        cursor: &Cursor,
        block: &OutputBlock,
        start: usize,
        selected: &selection::Selection,
    ) -> Result<Vec<Option<ArrayRef>>, EngineError> {
        let mut groups = BTreeMap::new();
        let patches = cursor.file.visibility.file().patches();
        for (i, ready) in block.windows.columns.iter().enumerate() {
            if ready.is_some() {
                continue;
            }
            #[cfg(test)]
            crate::query::dynamic::probe::sparse_work(
                cursor.file.visibility.schema.identity(),
                "stream",
            );
            let key = &cursor.reads[i].key;
            let source = match patches.block(key.field, key.block) {
                Some((pack, span)) if pack.dense() => (*pack.source().0.digest(), span.start),
                _ => (key.digest, key.block * WINDOW as u64),
            };
            groups.entry(source).or_insert_with(Vec::new).push(i);
        }
        let mut result = vec![None; block.windows.columns.len()];
        for ((_, origin), slots) in groups {
            let first = &cursor.reads[slots[0]];
            let opened = match patches.block(first.key.field, first.key.block) {
                Some((pack, _)) if pack.dense() => self.pack_input(&cursor.file, pack).await?,
                _ => {
                    self.block_input(&cursor.file, &cursor.input, first.fixed(&cursor.file))
                        .await?
                }
            };
            let scratch = block.work.new_empty();
            scratch
                .try_grow(selected.count() * size_of::<u64>())
                .map_err(from_datafusion)?;
            let ids = selected
                .ordinals(start)
                .map(|i| origin + i % WINDOW as u64)
                .collect::<Vec<_>>();
            let fields = slots
                .iter()
                .map(|&i| {
                    (
                        &cursor.reads[i],
                        cursor.reads[i].output_type(cursor.output.field(i).data_type()),
                    )
                })
                .collect::<Vec<_>>();
            self.cache.observations().record_packed(ids.len());
            let arrays = self
                .stream_fields(
                    opened,
                    &fields,
                    ids,
                    &scratch,
                    #[cfg(test)]
                    Some(cursor.file.visibility.schema.identity()),
                )
                .await?;
            for (slot, array) in slots.into_iter().zip(arrays) {
                result[slot] = Some(array);
            }
        }
        Ok(result)
    }
}
