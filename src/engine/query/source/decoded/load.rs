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
    pub lookup_only: bool,
}

impl BaseScan {
    pub(super) async fn load_columns(
        &self,
        context: &Phase<'_>,
        reads: Vec<(usize, FieldRead)>,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<bool, EngineError> {
        if reads.is_empty() {
            return Ok(true);
        }
        // Logical aliases of a root share one physical election. A leader must
        // never join its own duplicate key before it can publish that key.
        let mut unique = Vec::<FieldRead>::new();
        let mut positions = HashMap::new();
        let mut aliases = Vec::with_capacity(reads.len());
        for (index, read) in reads {
            // A resident block needs neither a flight nor alias-election state.
            // Pin it before considering any misses in this phase.
            if let Some(column) = context
                .cache
                .lookup(&read.key, self.reads.registration.memory())?
            {
                ready[index] = Some(column);
                continue;
            }
            if context.lookup_only {
                return Ok(false);
            }
            let position = *positions.entry(read.key.clone()).or_insert_with(|| {
                let position = unique.len();
                unique.push(read);
                position
            });
            aliases.push((index, position));
        }
        if unique.is_empty() {
            return Ok(true);
        }
        let keys: Vec<_> = unique.iter().map(|r| r.key.clone()).collect();
        let election = context
            .cache
            .elect(&keys, self.reads.registration.memory())?;
        let Some(election) = election else {
            return Ok(false);
        };
        let mut values = vec![None; unique.len()];
        let mut owners = Vec::new();
        let mut waits = Vec::new();
        for (i, read) in election.into_iter().enumerate() {
            match read {
                ColumnRead::Ready(value) => values[i] = Some(value),
                ColumnRead::Wait(wait) => waits.push((i, wait)),
                ColumnRead::Fill(owner) => owners.push((i, owner, unique[i].clone())),
            }
        }
        if !owners.is_empty() {
            let base = self.clone();
            let file = context.file.clone();
            let cache = context.cache.clone();
            let input = context.input.clone();
            let work =
                self.prepare(
                    async move { base.fill_elected(&file, cache, owners, input, phase).await },
                );
            let result = tokio::select! {
                biased;
                _ = self.reads.registration.cancelled() => return Err(self.reads.registration.stop_reason()),
                result = work => result.map_err(|_| failure::corrupt("block fill task stopped"))?,
            };
            match result {
                Ok(Some(filled)) => {
                    for (i, value) in filled {
                        values[i] = Some(value);
                    }
                }
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => return Ok(false),
                Err(error) => return Err(error),
            }
        }
        for (i, wait) in waits {
            let _timer = self.cache.column_wait(phase);
            let Some(value) = columns::join(wait, &self.reads.registration).await? else {
                return Ok(false);
            };
            values[i] = Some(value);
        }
        for (index, position) in aliases {
            ready[index] = values[position].clone();
        }
        Ok(true)
    }
}
