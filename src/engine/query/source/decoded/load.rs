//! Elect and publish one phase without holding another phase's flights.
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use tokio::sync::watch;

use super::resolved::BlockLoad;
use super::{BaseScan, Cursor, FieldRead};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::columns::{self, BorrowedColumn, ColumnFill, ColumnKey, ColumnRead};
use crate::query::cache::observation::ColumnPhase;

type Wait = (usize, watch::Receiver<Option<BorrowedColumn>>);

impl BaseScan {
    pub(super) async fn phase(
        &self,
        cursor: &mut Cursor,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
        surviving: usize,
    ) -> Result<(), EngineError> {
        if cursor.clean_block {
            return self.clean_phase(cursor, ready, phase).await;
        }
        let predicate = matches!(phase, ColumnPhase::Predicate);
        let mut physical = Vec::new();
        let mut legacy = false;
        for i in 0..cursor.reads.len() {
            if cursor.predicate[i] != predicate {
                continue;
            }
            legacy |= cursor.needs_sparse(i);
            let (read, load) = cursor.block_read(i, surviving);
            if !predicate
                && let Some(j) = cursor
                    .predicate
                    .iter()
                    .enumerate()
                    .position(|(j, p)| *p && cursor.cached_read(j).key == read.key)
            {
                ready[i] = ready[j].clone();
            } else if matches!(load, BlockLoad::ReadyOnly) {
                match cursor
                    .cache
                    .ready(Arc::new(read.key), self.reads.registration.memory())
                {
                    Ok(Some(value)) => ready[i] = Some(value),
                    Ok(None) | Err(EngineError::ResourceExhausted { .. }) => {
                        // Output gathers the clean rows first. Reset the binding
                        // so Cursor::overlay applies persisted edits before Q.
                        match self.load_patch(cursor, i).await {
                            Ok(()) => {
                                cursor.resolved[i] = None;
                                physical.push((i, cursor.reads[i].clone()));
                            }
                            // Leave the binding pending. Once owners have drained,
                            // the streaming path still needs the immutable edits.
                            Err(EngineError::ResourceExhausted { .. }) => continue,
                            Err(error) => return Err(error),
                        }
                    }
                    Err(error) => return Err(error),
                }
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
        self.cache.observations().record_regroup();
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
            let read = match cursor.cache.acquire_shared(
                Arc::new(field.key.clone()),
                self.reads.registration.memory(),
            ) {
                Ok(Some(read)) => read,
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => continue,
                Err(e) => return Err(e),
            };
            let sparse = field.key.sparse.is_some();
            match read {
                ColumnRead::Ready(value) => {
                    #[cfg(test)]
                    self.cache.observations().column_hit();
                    values[i] = Some(value);
                }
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
        self.cache.observations().record_phase(
            phase,
            values.len(),
            owners.len(),
            resolutions.len(),
            waits.len() + resolved_waits.len(),
        );
        self.complete_phase(cursor, owners, &mut values, phase)
            .await?;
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
                match cursor
                    .resolve_column(
                        &self.reads.registration,
                        &self.cache,
                        slot,
                        owner,
                        column,
                        phase,
                    )
                    .await
                {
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

    async fn complete_phase(
        &self,
        cursor: &Cursor,
        owners: Vec<(usize, ColumnFill, FieldRead)>,
        values: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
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

/// Shared physical keys are grouped once in predicate-first order. A key
/// retained by a cold fill is copied on the next block. Hits keep one Arc.
#[derive(Default)]
pub(super) struct PhasePlan {
    unique: Vec<(usize, Arc<ColumnKey>)>,
    aliases: Vec<(usize, usize)>,
}

impl PhasePlan {
    pub(super) fn build(reads: &[FieldRead], predicate: &[bool]) -> [Self; 2] {
        let mut positions = HashMap::new();
        [true, false].map(|wanted| {
            let mut plan = Self::default();
            for (i, read) in reads.iter().enumerate() {
                if predicate[i] != wanted {
                    continue;
                }
                match positions.entry(&read.key) {
                    std::collections::hash_map::Entry::Occupied(entry) => {
                        plan.aliases.push((i, *entry.get()))
                    }
                    std::collections::hash_map::Entry::Vacant(entry) => {
                        entry.insert(i);
                        plan.unique.push((i, Arc::new(read.key.clone())));
                    }
                }
            }
            plan
        })
    }
}

impl BaseScan {
    async fn clean_phase(
        &self,
        cursor: &mut Cursor,
        ready: &mut [Option<BorrowedColumn>],
        phase: ColumnPhase,
    ) -> Result<(), EngineError> {
        let plan = &mut cursor.phases[usize::from(matches!(phase, ColumnPhase::Output))];
        let mut owners = Vec::new();
        let mut waits = Vec::new();
        for (slot, key) in &mut plan.unique {
            let field = &cursor.reads[*slot];
            Arc::make_mut(key).block = field.key.block;
            match cursor
                .cache
                .acquire_shared(key.clone(), self.reads.registration.memory())
            {
                Ok(Some(ColumnRead::Ready(column))) => {
                    #[cfg(test)]
                    self.cache.observations().column_hit();
                    ready[*slot] = Some(column);
                }
                Ok(Some(ColumnRead::Wait(wait))) => waits.push((*slot, wait)),
                Ok(Some(ColumnRead::Fill(owner))) => owners.push((*slot, owner, field.clone())),
                Ok(None) | Err(EngineError::ResourceExhausted { .. }) => {}
                Err(error) => return Err(error),
            }
        }
        self.cache.observations().record_phase(
            phase,
            plan.unique.len(),
            owners.len(),
            0,
            waits.len(),
        );
        self.complete_phase(cursor, owners, ready, phase).await?;
        self.join_columns(waits, ready, phase).await?;
        for &(slot, source) in
            &cursor.phases[usize::from(matches!(phase, ColumnPhase::Output))].aliases
        {
            ready[slot] = ready[source].clone();
        }
        Ok(())
    }
}
