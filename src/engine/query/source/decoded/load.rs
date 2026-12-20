//! Elect and publish one phase without holding another phase's flights.
use std::collections::{HashMap, VecDeque};

use tokio::sync::watch;

use super::{BaseScan, Cursor, FieldRead};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::{self, BorrowedColumn, ColumnRead};
use crate::query::cache::observation::ColumnPhase;

type Wait = (usize, watch::Receiver<Option<BorrowedColumn>>);

impl BaseScan {
    pub(super) async fn phase(
        &self,
        cursor: &mut Cursor,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
        let predicate = matches!(phase, ColumnPhase::Predicate);
        let mut physical = Vec::new();
        let mut legacy = false;
        for i in 0..cursor.reads.len() {
            if cursor.predicate[i] != predicate {
                continue;
            }
            legacy |= cursor.needs_sparse(i);
            let read = cursor.block_read(i);
            if !predicate
                && let Some(j) = cursor
                    .predicate
                    .iter()
                    .enumerate()
                    .position(|(j, p)| *p && cursor.cached_read(j).key == read.key)
            {
                ready[i] = ready[j].clone();
            } else {
                physical.push((i, read));
            }
        }
        if legacy {
            self.sparse_input(&cursor.file).await?;
        }
        self.load_columns(cursor, physical, ready, phase).await?;
        for (i, value) in ready.iter().enumerate() {
            if cursor.predicate[i] == predicate
                && value.is_none()
                && cursor.resolved[i].take().is_some()
            {
                self.load_patch(cursor, i).await?;
            }
        }
        Ok(())
    }

    async fn load_columns(
        &self,
        cursor: &mut Cursor,
        reads: Vec<(usize, FieldRead)>,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
        if reads.is_empty() {
            return Ok(());
        }
        // One position per physical key, including clean dependencies shared
        // by different typed projections of the same Variant root.
        let mut unique = VecDeque::new();
        let mut positions = HashMap::new();
        let mut aliases = Vec::with_capacity(reads.len());
        for (index, read) in reads {
            let position = *positions.entry(read.key.clone()).or_insert_with(|| {
                let position = unique.len();
                unique.push_back((index, read));
                position
            });
            aliases.push((index, position));
        }
        let mut values = Vec::with_capacity(unique.len());
        let mut owners = Vec::new();
        let mut waits = Vec::new();
        let mut resolutions = Vec::new();
        let mut resolved_waits = Vec::new();
        while let Some((slot, field)) = unique.pop_front() {
            let i = values.len();
            values.push(None);
            let read = match cursor
                .cache
                .acquire(&field.key, self.reads.registration.memory())
            {
                Ok(Some(read)) => read,
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => continue,
                Err(e) => return Err(e),
            };
            let sparse = field.key.sparse.is_some();
            match read {
                ColumnRead::Ready(value) => values[i] = Some(value),
                ColumnRead::Wait(wait) if sparse => resolved_waits.push((i, wait)),
                ColumnRead::Wait(wait) => waits.push((i, wait)),
                ColumnRead::Fill(owner) if sparse => {
                    let source = &cursor.reads[slot];
                    debug_assert!(source.key.sparse.is_none());
                    let clean = *positions.entry(source.key.clone()).or_insert_with(|| {
                        let position = values.len() + unique.len();
                        unique.push_back((slot, source.clone()));
                        position
                    });
                    resolutions.push((i, slot, owner, clean));
                }
                ColumnRead::Fill(owner) => owners.push((i, owner, field)),
            }
        }
        if !owners.is_empty() {
            let base = self.clone();
            let file = cursor.file.clone();
            let input = cursor.input.clone();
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
        // A resolved owner only waits on clean keys. Complete all owned
        // resolutions before joining any peer at the same level.
        self.join_columns(waits, &mut values, phase).await?;
        for (i, slot, owner, clean) in resolutions {
            if let Some(column) = &values[clean] {
                match self.load_patch(cursor, slot).await {
                    Ok(()) => {}
                    Err(EngineError::ResourceExhausted { .. }) => continue,
                    Err(error) => return Err(error),
                }
                match self.resolve_column(cursor, slot, owner, column, phase) {
                    Ok(value) => values[i] = value,
                    Err(EngineError::ResourceExhausted { .. }) => {}
                    Err(e) => return Err(e),
                }
            }
        }
        self.join_columns(resolved_waits, &mut values, phase)
            .await?;
        for (index, position) in aliases {
            ready[index] = values[position].clone();
        }
        Ok(())
    }

    async fn join_columns(
        &self,
        waits: Vec<Wait>,
        values: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
        for (i, wait) in waits {
            let _timer = self.cache.column_wait(phase);
            match columns::join(wait, &self.reads.registration).await {
                Ok(value) => values[i] = value,
                Err(EngineError::ResourceExhausted { .. }) => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}
