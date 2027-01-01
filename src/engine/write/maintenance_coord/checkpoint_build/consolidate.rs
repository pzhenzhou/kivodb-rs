//! Prepare the cut's own endpoint, then materialize only surviving Assign rows.
//! The sorted stream carries compact coordinates. WAL records stay immutable.
use std::sync::Arc;

use tokio::time::Instant;

use super::Table;
use crate::checkpoint::analytics::sort::{Assignments, Row, Sorter};
use crate::checkpoint::build::{BuildExit, Directory, Input};
use crate::checkpoint::{corrupt, key_error};
use crate::common::config::CheckpointConfig;
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, IndexSnapshot, KeyCodec};
use crate::visibility::ReadView;

pub(super) fn endpoint(
    table: &Table,
    input: &Input,
    deadline: Instant,
) -> Result<Option<Arc<ReadView>>, EngineError> {
    let captured = input.capture();
    if !captured.tail().records.iter().any(|r| r.record.is_patch()) {
        return Ok(None);
    }
    let mut view = captured.as_ref().clone();
    if matches!(input, Input::HistoricalCut(_)) {
        if Instant::now() >= deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "cut endpoint",
            });
        }
        let indexed = table
            .publication
            .lock()
            .map_err(|_| crate::write::failed())?
            .index
            .view
            .clone();
        let roots = IndexSnapshot::cut_endpoint(
            view.schema(),
            view.directories().ok_or_else(|| corrupt("cut directory"))?,
            view.tail(),
            (indexed.indexed_csn() >= view.indexed_csn()).then_some(indexed.roots()),
            table.service.config.write.index_workspace_bytes,
        )?;
        view.roots = Arc::new(roots);
    }
    Ok(Some(Arc::new(view)))
}

pub(super) struct Pending<'a> {
    table: &'a Table,
    view: &'a Arc<ReadView>,
    deadline: Instant,
    rows: Vec<(EncodedKey, Row)>,
    values: Assignments,
}
impl<'a> Pending<'a> {
    pub(super) fn new(
        table: &'a Table,
        view: &'a Arc<ReadView>,
        cfg: &CheckpointConfig,
        deadline: Instant,
    ) -> Self {
        Self {
            table,
            view,
            deadline,
            rows: vec![],
            values: Assignments::new(view, cfg),
        }
    }

    pub(super) fn push(
        &mut self,
        key: EncodedKey,
        row: Row,
        data: &mut Sorter,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<(), BuildExit> {
        self.rows.push((key, row));
        if self.rows.len() == self.values.chunk_rows() {
            self.flush(data, dir, cfg)?;
        }
        Ok(())
    }

    pub(super) fn finish(
        mut self,
        data: &mut Sorter,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<Assignments, BuildExit> {
        self.flush(data, dir, cfg)?;
        Ok(self.values)
    }

    fn flush(
        &mut self,
        data: &mut Sorter,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<(), BuildExit> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let mut pending = self.rows.drain(..);
        let mut width = pending.len();
        while !pending.as_slice().is_empty() {
            let count = width.min(pending.len());
            let keys = pending.as_slice()[..count]
                .iter()
                .map(|(key, _)| key.clone())
                .collect();
            let fetched =
                tokio::runtime::Handle::current().block_on(self.table.service.queries.consolidate(
                    self.view.clone(),
                    keys,
                    self.deadline,
                    || {
                        let gate = self
                            .table
                            .gate
                            .lock()
                            .map_err(|_| crate::write::table_core::poisoned(self.table))?;
                        gate.check_lifecycle()
                    },
                ));
            let (batch, _grant) = match fetched {
                Err(BuildExit::Failed(EngineError::ResourceExhausted { .. })) if count > 1 => {
                    width = count / 2;
                    continue;
                }
                result => result?,
            };
            let def = self.view.schema();
            let layout = self
                .view
                .history_format()
                .ok_or_else(|| corrupt("assignment layout"))?
                .layout();
            let codec = KeyCodec::new(def.limits());
            let keys = codec.bind(def, &batch).map_err(key_error)?;
            let slots = keys.cluster_slots(layout).map_err(key_error)?;
            for (i, mut winner) in pending.by_ref().take(count).map(|(_, row)| row).enumerate() {
                let original = self
                    .view
                    .tail()
                    .record(winner.csn)
                    .expect("winner revision");
                let crate::wal::CommitBody::Data { mutations, .. } = &original.record.body else {
                    return Err(corrupt("assignment winner").into());
                };
                if keys.logical_primary_at(i).map_err(key_error)?.as_bytes()
                    != mutations[winner.mutation as usize].primary_key
                {
                    return Err(corrupt("assignment cut primary").into());
                }
                winner.cluster = keys
                    .cluster_at(&slots, i)
                    .map_err(key_error)?
                    .as_bytes()
                    .to_vec();
                winner.payload_row = self.values.next_offset() + i as u64;
                data.push(winner, dir, cfg)?;
            }
            self.values.append(batch, dir, cfg)?;
        }
        Ok(())
    }
}
