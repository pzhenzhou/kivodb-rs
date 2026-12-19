//! Elect and publish one phase without holding another phase's flights.
use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::OnceCell;
use vortex::file::VortexFile;

use super::{BaseScan, FieldRead, FileScan};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::{self, BorrowedColumn, ColumnCache, ColumnRead};
use crate::query::cache::observation::ColumnPhase;

pub(super) struct Phase<'a> {
    pub file: &'a FileScan,
    pub cache: &'a Arc<ColumnCache>,
    pub input: Arc<OnceCell<VortexFile>>,
}

impl BaseScan {
    pub(super) async fn load_columns(
        &self,
        context: &Phase<'_>,
        reads: Vec<(usize, FieldRead)>,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
        if reads.is_empty() {
            return Ok(());
        }
        // Logical aliases of a root share one physical election. A leader must
        // never join its own duplicate key before it can publish that key.
        let mut unique = Vec::<FieldRead>::new();
        let mut positions = HashMap::new();
        let mut aliases = Vec::with_capacity(reads.len());
        for (index, read) in reads {
            let position = *positions.entry(read.key.clone()).or_insert_with(|| {
                let position = unique.len();
                unique.push(read);
                position
            });
            aliases.push((index, position));
        }
        let mut values = vec![None; unique.len()];
        let mut owners = Vec::new();
        let mut waits = Vec::new();
        for (i, field) in unique.into_iter().enumerate() {
            let read = match context
                .cache
                .acquire(&field.key, self.reads.registration.memory())
            {
                Ok(Some(read)) => read,
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => continue,
                Err(e) => return Err(e),
            };
            match read {
                ColumnRead::Ready(value) => values[i] = Some(value),
                ColumnRead::Wait(wait) => waits.push((i, wait)),
                ColumnRead::Fill(owner) => owners.push((i, owner, field)),
            }
        }
        if !owners.is_empty() {
            let base = self.clone();
            let file = context.file.clone();
            let input = context.input.clone();
            let work =
                self.prepare(async move { base.fill_elected(&file, owners, input, phase).await });
            let result = tokio::select! {
                biased;
                _ = self.reads.registration.cancelled() => return Err(self.reads.registration.stop_reason()),
                result = work => result.map_err(|_| failure::corrupt("block fill task stopped"))?,
            };
            for (i, value) in result? {
                values[i] = Some(value);
            }
        }
        for (i, wait) in waits {
            let _timer = self.cache.column_wait(phase);
            match columns::join(wait, &self.reads.registration).await {
                Ok(value) => values[i] = value,
                Err(EngineError::ResourceExhausted { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        for (index, position) in aliases {
            ready[index] = values[position].clone();
        }
        Ok(())
    }
}
