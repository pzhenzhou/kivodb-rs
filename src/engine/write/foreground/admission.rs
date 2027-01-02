//! Write admission and request ownership transfer.
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::input_shape::{self, UpdateShape};
use super::mutation::Kind;
use super::table::WriteTable;
use super::table_core::{Accepted, check_available};
use crate::api::{CommitResult, PendingWrite, Put, Writer};
use crate::common::config;
use crate::common::schema::{TableDef, ValueMode};
use crate::domain::error::{EngineError, ResourceRejection};
use crate::domain::record::RemapDemand;
use crate::index::snapshot::FileOverlay;
use crate::resources::{Claim, Lease, write_credit};
use crate::write::{failed, input, worker};

impl Writer for WriteTable {
    fn try_submit_put(&self, input: Put) -> Result<PendingWrite, EngineError> {
        self.try_submit(input.records, None, None)
            .inspect_err(|error| self.log_rejection("try_submit_put -> try_submit", error))
    }

    async fn submit_put(&self, input: Put) -> Result<PendingWrite, EngineError> {
        self.submit_async(input.records, None, None, input.timeout)
            .await
            .inspect_err(|error| self.log_rejection("submit_put -> submit", error))
    }

    fn try_submit_delete(&self, input: crate::api::Delete) -> Result<PendingWrite, EngineError> {
        self.try_submit(input.keys, Some(crate::write::mutation::Kind::Delete), None)
            .inspect_err(|error| self.log_rejection("try_submit_delete -> try_submit", error))
    }

    async fn submit_delete(&self, input: crate::api::Delete) -> Result<PendingWrite, EngineError> {
        self.submit_async(
            input.keys,
            Some(crate::write::mutation::Kind::Delete),
            None,
            input.timeout,
        )
        .await
        .inspect_err(|error| self.log_rejection("submit_delete -> submit", error))
    }

    fn try_submit_update(&self, input: crate::api::Update) -> Result<PendingWrite, EngineError> {
        self.try_submit(
            input.records,
            Some(crate::write::mutation::Kind::Update),
            None,
        )
        .inspect_err(|error| self.log_rejection("try_submit_update -> try_submit", error))
    }

    async fn submit_update(&self, input: crate::api::Update) -> Result<PendingWrite, EngineError> {
        self.submit_async(
            input.records,
            Some(crate::write::mutation::Kind::Update),
            None,
            input.timeout,
        )
        .await
        .inspect_err(|error| self.log_rejection("submit_update -> submit", error))
    }

    fn try_submit_update_paths(
        &self,
        input: crate::api::UpdatePaths,
    ) -> Result<PendingWrite, EngineError> {
        self.try_submit(
            input.keys,
            Some(crate::write::mutation::Kind::Delete),
            Some((input.field, input.edits)),
        )
        .inspect_err(|e| self.log_rejection("try_submit_update_paths", e))
    }

    async fn submit_update_paths(
        &self,
        input: crate::api::UpdatePaths,
    ) -> Result<PendingWrite, EngineError> {
        self.submit_async(
            input.keys,
            Some(crate::write::mutation::Kind::Delete),
            Some((input.field, input.edits)),
            input.timeout,
        )
        .await
        .inspect_err(|e| self.log_rejection("submit_update_paths", e))
    }

    async fn exec(&self, _sql: String) -> Result<CommitResult, EngineError> {
        self.available()
            .and(Err(EngineError::Unsupported {
                operation: "SQL write",
            }))
            .inspect_err(|error| self.log_rejection("exec", error))
    }
}

enum Revision {
    Put {
        keys: u64,
    },
    Delete {
        keys: u64,
    },
    Paths {
        primary: u64,
        tiles: u64,
        payload: u64,
    },
    Update(UpdateShape),
}

impl Revision {
    fn remap_keys(&self) -> u64 {
        match self {
            Self::Put { keys } | Self::Delete { keys } => *keys,
            Self::Paths { primary, .. } => *primary,
            Self::Update(update) => update.full.max(update.primary),
        }
    }

    // Only the key estimate changes on a measured retry. Stored secondary
    // keys can be unknown even when the primary and patch are fully supplied.
    fn cost(
        &self,
        def: &TableDef,
        rows: u64,
        write: &config::WriteConfig,
        measure: Option<&arrow_array::RecordBatch>,
    ) -> Result<(u64, u64), EngineError> {
        let retained = write.index_retained_bytes;
        let raw = write.retained_bytes;
        let primary = |keys| {
            if let Some(batch) = measure
                && let Ok(cost) = input::delete_input_cost(def, batch, retained, raw)
            {
                return cost;
            }
            let (state, scratch) = config::index_revision_cost(rows, keys, 0, 0, 0, retained, raw);
            let extra = if matches!(self, Self::Delete { .. }) {
                rows.saturating_mul(64)
            } else {
                0
            };
            (state, scratch.saturating_add(extra))
        };
        let full = |keys| {
            let measured = match self {
                Self::Put { .. } => input::index_cost,
                _ => input::update_input_cost,
            };
            if let Some(batch) = measure
                && let Ok(cost) = measured(def, batch, retained, raw)
            {
                return Ok(cost);
            }
            input::index_cost_from_totals(def, rows as usize, rows, keys, retained, raw)
        };
        let masked = |(state, scratch): (u64, u64)| {
            (
                state.saturating_add(FileOverlay::reservation(rows)),
                scratch,
            )
        };
        Ok(match self {
            Self::Put { keys } => masked(full(*keys)?),
            Self::Delete { keys } => masked(primary(*keys)),
            Self::Paths {
                primary: keys,
                tiles,
                payload,
            } => {
                let (state, scratch) = primary(*keys);
                (
                    state.saturating_add(*tiles).saturating_add(*payload),
                    scratch.saturating_add(*tiles),
                )
            }
            Self::Update(update) => {
                let (state, scratch) = masked(full(update.full)?);
                let Some(tiles) = update.patch_tiles else {
                    return Ok((state, scratch));
                };
                let (patch, work) = primary(update.primary);
                (
                    state.max(patch.saturating_add(tiles)),
                    scratch.max(work.saturating_add(tiles)),
                )
            }
        })
    }
}

struct PreparedSubmit {
    columns: input::Columns,
    raw_bytes: u64,
    bytes: u64,
    q_work: u64,
    remap: RemapDemand,
    claims: Vec<Claim>,
}

impl WriteTable {
    #[track_caller]
    fn log_rejection(&self, path: &'static str, error: &EngineError) {
        crate::common::log::failure("kivodb::write", path, self.identity(), "admission", error);
    }

    fn prepare_submit(
        &self,
        records: &arrow_array::RecordBatch,
        kind: Option<crate::write::mutation::Kind>,
        members: Option<(String, Vec<crate::api::PathEdit>)>,
    ) -> Result<PreparedSubmit, EngineError> {
        self.available()?;
        let config = &self.inner.service.config;
        let request = members
            .map(|(field, edits)| {
                input::assignment::Paths::bind(
                    &self.inner.definition,
                    field,
                    edits,
                    records.num_rows(),
                    &config.dynamic,
                )
            })
            .transpose()?;
        let path_bytes = request.as_ref().map_or(0, |p| p.bytes());
        let retained = input::input_bytes(records).saturating_add(path_bytes);
        if retained > config.dynamic.max_input_bytes as u64 {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "input bytes",
                    history: Some(self.identity().clone()),
                    required: retained,
                    available: config.dynamic.max_input_bytes as u64,
                    limit: config.dynamic.max_input_bytes as u64,
                    phase: "submit",
                },
            )));
        }
        if records.num_rows() == 0 || records.num_rows() > config.dynamic.max_rows {
            return Err(input::invalid("empty or oversized write batch"));
        }
        let mut columns =
            match input::Columns::bind(&self.inner.definition, records.schema_ref(), kind) {
                Ok(columns) => columns,
                Err(error) => {
                    // A malformed batch within the input limits still costs one rate token.
                    self.inner.service.admission.check()?;
                    return Err(error);
                }
            };
        let def = &self.inner.definition;
        let key_fields = def.keys().iter().map(|k| k.fields.len() as u64).sum();
        let (shape, revision) = match (kind, request.as_ref()) {
            (Some(Kind::Update), None) => {
                let cluster = self
                    .inner
                    .history_format
                    .as_ref()
                    .map_or(&[][..], |format| format.layout().cluster_fields());
                let (shape, update) = input_shape::update_shape(
                    def,
                    records,
                    retained,
                    columns.supplied(def, records),
                    cluster,
                    key_fields,
                )?;
                (shape, Revision::Update(update))
            }
            (Some(Kind::Delete), Some(paths)) => {
                // Only locator roots are bound here. Account for SetPath values separately.
                let mut shape = input::shape(def, records, retained)?;
                let primary = input_shape::primary_bytes(def, shape.rows, shape.expanded);
                let payload = paths.measure(&mut shape)?;
                let tiles =
                    paths.revision_credit(&self.read_view()?.roots().updates(), records.num_rows());
                (
                    shape,
                    Revision::Paths {
                        primary,
                        tiles,
                        payload,
                    },
                )
            }
            (kind, None) => {
                let shape = input::shape(def, records, retained)?;
                let keys = input_shape::key_bytes(shape.rows, shape.expanded, key_fields);
                let revision = if kind.is_none() {
                    Revision::Put { keys }
                } else {
                    Revision::Delete { keys }
                };
                (shape, revision)
            }
            (_, Some(_)) => return Err(input::invalid("unexpected path edits")),
        };
        columns.1 = request;
        let bytes = shape.reservation(
            def.value_mode() == ValueMode::Dynamic,
            key_fields,
            config.wal.max_record_bytes,
        );
        let (q_state, q_work) = revision.cost(def, shape.rows, &config.write, None)?;
        let mut global = Claim::global(
            "Q retained",
            q_state,
            config.write.index_retained_global_bytes,
        );
        let mut history = Claim::history(
            "Q retained",
            self.identity(),
            q_state,
            config.write.index_retained_bytes,
        );
        let resources = self.inner.service.resources.lock();
        // Measure known keys only when the coarse bound would exclude the request.
        // The final reservation checks both balances again under the ledger lock.
        let q_work = if q_work.saturating_add(bytes) > config.write.index_workspace_bytes
            || q_state > resources.available(&global)
            || q_state > resources.available(&history)
        {
            drop(resources);
            let (state, work) = revision.cost(def, shape.rows, &config.write, Some(records))?;
            global.amount = state;
            history.amount = state;
            work
        } else {
            drop(resources);
            q_work
        };
        let q_work = q_work.saturating_add(bytes);
        if q_work > self.inner.service.config.write.index_workspace_bytes {
            return Err(EngineError::ReservationRejected(Arc::new(
                ResourceRejection {
                    dimension: "Q workspace",
                    history: Some(self.identity().clone()),
                    required: q_work,
                    available: self.inner.service.config.write.index_workspace_bytes,
                    limit: self.inner.service.config.write.index_workspace_bytes,
                    phase: "submit",
                },
            )));
        }
        let claims = vec![
            Claim::global(
                "accepted requests",
                1,
                self.inner.service.config.write.queue_capacity as u64,
            ),
            Claim::global(
                "accepted bytes",
                bytes,
                self.inner.service.config.write.accepted_bytes,
            ),
            Claim::history(
                "raw retained",
                self.identity(),
                bytes,
                self.inner.service.config.write.retained_bytes,
            ),
            global,
            history,
        ];
        let remap = columns.remap_demand(def, kind, &shape, revision.remap_keys(), bytes)?;
        Ok(PreparedSubmit {
            remap,
            columns,
            raw_bytes: retained,
            bytes,
            q_work,
            claims,
        })
    }

    fn try_submit(
        &self,
        records: arrow_array::RecordBatch,
        kind: Option<crate::write::mutation::Kind>,
        members: Option<(String, Vec<crate::api::PathEdit>)>,
    ) -> Result<PendingWrite, EngineError> {
        let demand = self.inner.service.pressure.enter();
        let prepared = self.prepare_submit(&records, kind, members)?;
        let mut resources = self.inner.service.resources.lock();
        let mut gate = self
            .inner
            .gate
            .lock()
            .map_err(|_| super::table_core::poisoned(&self.inner))?;
        check_available(&self.inner, &gate)?;
        self.inner.service.admission.check()?;
        self.admit_backlog(&gate, prepared.bytes)?;
        let lease =
            self.inner
                .service
                .resources
                .reserve(&mut resources, prepared.claims, "submit")?;
        drop(resources);
        let (completion, receiver) = watch::channel(None);
        match reserve_suffix(&mut gate, prepared.remap) {
            Ok(None) => {}
            blocked => {
                drop(gate);
                return Err(blocked.err().unwrap_or_else(suffix_backlog));
            }
        }
        gate.accepted += 1;
        gate.pending_bytes += prepared.bytes;
        let accepted = Arc::new(Accepted {
            _demand: demand,
            table: self.inner.clone(),
            operation: OnceLock::new(),
            completion,
            lease,
            bytes: AtomicU64::new(prepared.bytes),
            remap: prepared.remap,
            q_workspace: AtomicU64::new(prepared.q_work),
            accepted: Instant::now(),
            wal_started: Arc::new(AtomicBool::new(false)),
        });
        drop(gate);
        self.finish_submit(
            accepted,
            receiver,
            records,
            kind,
            prepared.columns,
            prepared.bytes,
        )
    }

    async fn submit_async(
        &self,
        records: arrow_array::RecordBatch,
        kind: Option<crate::write::mutation::Kind>,
        members: Option<(String, Vec<crate::api::PathEdit>)>,
        timeout: Option<Duration>,
    ) -> Result<PendingWrite, EngineError> {
        let started = Instant::now();
        let effective_timeout =
            timeout.unwrap_or(self.inner.service.config.write.admission_timeout);
        if effective_timeout.is_zero() {
            return self.try_submit(records, kind, members);
        }
        let demand = self.inner.service.pressure.enter();
        let prepared = self.prepare_submit(&records, kind, members)?;
        {
            let gate = self
                .inner
                .gate
                .lock()
                .map_err(|_| super::table_core::poisoned(&self.inner))?;
            check_available(&self.inner, &gate)?;
            self.admit_backlog(&gate, prepared.bytes)?;
        }
        let lease: Lease = match write_credit::admit_write(
            &self.inner.service.resources,
            self.identity(),
            prepared.claims,
            prepared.raw_bytes,
            effective_timeout,
            "submit",
        )? {
            write_credit::WriteAdmission::Granted(lease) => lease,
            write_credit::WriteAdmission::Wait { waiter } => {
                let _queued = self.inner.service.pressure.waiting();
                waiter.acquire().await?
            }
        };
        let mut suffix_waited = false;
        let (accepted, receiver) = loop {
            let mut retired = {
                let mut gate = self
                    .inner
                    .gate
                    .lock()
                    .map_err(|_| super::table_core::poisoned(&self.inner))?;
                check_available(&self.inner, &gate)?;
                if !suffix_waited {
                    self.inner.service.admission.check()?;
                }
                self.admit_backlog(&gate, prepared.bytes)?;
                if let Some(retired) = reserve_suffix(&mut gate, prepared.remap)? {
                    retired
                } else {
                    let (completion, receiver) = watch::channel(None);
                    gate.accepted += 1;
                    gate.pending_bytes += prepared.bytes;
                    let accepted = Arc::new(Accepted {
                        _demand: demand,
                        table: self.inner.clone(),
                        operation: OnceLock::new(),
                        completion,
                        lease,
                        bytes: AtomicU64::new(prepared.bytes),
                        remap: prepared.remap,
                        q_workspace: AtomicU64::new(prepared.q_work),
                        accepted: Instant::now(),
                        wal_started: Arc::new(AtomicBool::new(false)),
                    });
                    break (accepted, receiver);
                }
            };
            if !suffix_waited {
                crate::common::metrics::Pressure::Suffix.add(1);
                suffix_waited = true;
            }
            // The write-credit lease bounds waiters. No table lock or
            // operation ID is held while accepted indexing drains.
            let remaining = effective_timeout.saturating_sub(started.elapsed());
            let _queued = self.inner.service.pressure.waiting();
            if tokio::time::timeout(remaining, retired.changed())
                .await
                .is_err()
            {
                return Err(suffix_backlog());
            }
        };
        self.finish_submit(
            accepted,
            receiver,
            records,
            kind,
            prepared.columns,
            prepared.bytes,
        )
    }

    fn finish_submit(
        &self,
        accepted: Arc<Accepted>,
        receiver: watch::Receiver<Option<Result<CommitResult, EngineError>>>,
        records: arrow_array::RecordBatch,
        kind: Option<crate::write::mutation::Kind>,
        mut columns: input::Columns,
        bytes: u64,
    ) -> Result<PendingWrite, EngineError> {
        // Arrow does not expose the allocation backing a custom buffer. Copy
        // under the accepted byte lease and release caller-owned arrays here.
        let detached = crate::storage::owned_arrays::owned(
            records.columns(),
            bytes.try_into().unwrap_or(usize::MAX),
            "accepted bytes",
        )
        .and_then(|arrays| {
            if let Some(paths) = &mut columns.1 {
                paths.detach(bytes)?;
            }
            arrow_array::RecordBatch::try_new(records.schema(), arrays).map_err(input::invalid)
        });
        let records = match detached {
            Ok(records) => records,
            Err(error) => {
                accepted.finish(Err(error.clone()));
                return Err(error);
            }
        };

        let operation = match self.inner.service.operation_ids.generate() {
            Ok(operation) => operation,
            Err(error) => {
                accepted.finish(Err(error.clone()));
                return Err(error);
            }
        };
        let mut gate = self
            .inner
            .gate
            .lock()
            .map_err(|_| super::table_core::poisoned(&self.inner))?;
        if gate.pending.contains_key(&operation) {
            let error = EngineError::Conflict {
                reason: "operation ID collision".into(),
            };
            drop(gate);
            accepted.finish(Err(error.clone()));
            return Err(error);
        }
        if accepted.operation.set(operation.clone()).is_err() {
            let error = failed();
            drop(gate);
            accepted.finish(Err(error.clone()));
            return Err(error);
        }
        gate.pending
            .insert(operation.clone(), accepted.completion.clone());
        drop(gate);
        match kind {
            None => worker::prepare(accepted, records, columns),
            Some(kind) => super::mutation::dispatch(accepted, kind, records, columns),
        }
        Ok(PendingWrite {
            identity: self.identity().clone(),
            operation,
            completion: receiver,
        })
    }
}

fn suffix_backlog() -> EngineError {
    EngineError::Backlog {
        reason: "physical install suffix",
    }
}

fn reserve_suffix(
    gate: &mut super::table_core::Gate,
    demand: RemapDemand,
) -> Result<Option<watch::Receiver<()>>, EngineError> {
    use std::sync::atomic::Ordering;
    let next = gate.pending_remap.checked_add(demand).ok_or_else(failed)?;
    if let Some(suffix) = gate.suffix.upgrade()
        && suffix
            .remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_sub(suffix.pricing.quote(demand)?)
            })
            .is_err()
    {
        return Ok(Some(suffix.retired.subscribe()));
    }
    gate.pending_remap = next;
    Ok(None)
}
