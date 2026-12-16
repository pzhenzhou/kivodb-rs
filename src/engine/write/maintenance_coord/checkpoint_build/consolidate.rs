//! Prepare the cut's own endpoint, then materialize only surviving Assign rows.
//! The sorted stream carries compact coordinates. WAL records stay immutable.
use std::sync::Arc;

use tokio::time::Instant;

use super::Table;
use crate::checkpoint::analytics::sort::{Assignments, Row, Sorter};
use crate::checkpoint::build::{Directory, Input};
use crate::checkpoint::{corrupt, key_error};
use crate::common::config::CheckpointConfig;
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, IndexSnapshot, KeyCodec, snapshot};
use crate::visibility::ReadView;

pub(super) fn endpoint(
    table: &Table,
    input: &Input,
    deadline: Instant,
) -> Result<Option<Arc<ReadView>>, EngineError> {
    let captured = input.capture();
    if !captured
        .tail()
        .records
        .iter()
        .any(|r| r.record.is_assignment())
    {
        return Ok(None);
    }
    let mut view = captured.as_ref().clone();
    if matches!(input, Input::HistoricalCut(_)) {
        let mut roots = IndexSnapshot::empty(view.schema());
        let mut through = view.checkpoint();
        while through < view.queryable() {
            let pin = view.tail().subinterval(through, view.queryable())?;
            let built = snapshot::build_at(
                &roots,
                view.schema(),
                view.directories().map(AsRef::as_ref),
                &pin,
                &table.service.config.write,
                || tokio::time::Instant::now() >= deadline,
            )?;
            through = built.through;
            roots = built.roots;
        }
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
    ) -> Result<(), EngineError> {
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
    ) -> Result<Assignments, EngineError> {
        self.flush(data, dir, cfg)?;
        Ok(self.values)
    }

    fn flush(
        &mut self,
        data: &mut Sorter,
        dir: &mut Directory,
        cfg: &CheckpointConfig,
    ) -> Result<(), EngineError> {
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
            let fetched = tokio::runtime::Handle::current().block_on(async {
                tokio::time::timeout_at(
                    self.deadline,
                    self.table
                        .service
                        .queries
                        .consolidate(self.view.clone(), keys),
                )
                .await
                .map_err(|_| EngineError::MaintenanceDeadline {
                    phase: "patch consolidation",
                })?
            });
            let (batch, _grant) = match fetched {
                Err(EngineError::ResourceExhausted { .. }) if count > 1 => {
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
                    .record(winner.revision)
                    .expect("winner revision");
                let crate::wal::RecordBody::Data { mutations, .. } = &original.record.body else {
                    return Err(corrupt("assignment winner"));
                };
                if keys.logical_primary_at(i).map_err(key_error)?.as_bytes()
                    != mutations[winner.mutation as usize].primary_key
                {
                    return Err(corrupt("assignment cut primary"));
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
