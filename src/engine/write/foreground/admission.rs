//! Put admission and request ownership transfer.
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};

use tokio::sync::watch;

use super::table::WriteTable;
use super::table_core::{Accepted, check_available};
use crate::api::{CommitResult, PendingWrite, Put, Writer};
use crate::common::config;
use crate::common::schema::ValueMode;
use crate::domain::error::{EngineError, ResourceRejection};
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

struct PreparedSubmit {
    columns: input::Columns,
    raw_bytes: u64,
    bytes: u64,
    q_work: u64,
    remap: u64,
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
        let path_credit = if let Some(p) = &request {
            let view = self.read_view()?;
            p.revision_credit(&view.roots().updates(), records.num_rows())
        } else {
            0
        };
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
        columns.1 = request;
        let mut shape = input::shape(&self.inner.definition, records, retained)?;
        if let Some(request) = &columns.1 {
            request.measure(&mut shape)?;
        }
        let key_fields = self
            .inner
            .definition
            .keys()
            .iter()
            .map(|k| k.fields.len() as u64)
            .sum::<u64>();
        let bytes = shape.reservation(
            self.inner.definition.value_mode() == ValueMode::Dynamic,
            key_fields,
            self.inner.service.config.wal.max_record_bytes,
        );
        let (fields, paths, path_depth) = if kind == Some(crate::write::mutation::Kind::Delete) {
            // A Delete has only primary-key tombstones, even when all keys match.
            (0, 0, 0)
        } else {
            let definition = &self.inner.definition;
            let fields = definition
                .keys()
                .iter()
                .flat_map(|k| &k.fields)
                .collect::<BTreeSet<_>>();
            let depth = fields.iter().map(|p| p.0.len() as u64).max().unwrap_or(1);
            (fields.len() as u64, definition.keys().len() as u64, depth)
        };
        let key_bound = shape
            .expanded
            .saturating_mul(key_fields + 3)
            .saturating_mul(2)
            .saturating_add(
                (records.num_rows() as u64)
                    .saturating_mul(key_fields + 3)
                    .saturating_mul(128),
            );
        let (q_state, q_work) = config::index_revision_cost(
            records.num_rows() as u64,
            key_bound,
            fields,
            paths,
            path_depth,
            self.inner.service.config.write.index_retained_bytes,
            self.inner.service.config.write.retained_bytes,
        );
        let masks = crate::index::snapshot::FileOverlay::reservation(records.num_rows() as u64)
            .saturating_add(path_credit);
        let q_state = q_state.saturating_add(masks);
        let q_work = q_work.saturating_add((records.num_rows() as u64).saturating_mul(64));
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
            let measured = match kind {
                Some(crate::write::mutation::Kind::Delete) => input::delete_input_cost,
                Some(crate::write::mutation::Kind::Update) => input::update_input_cost,
                None => input::index_cost,
            };
            let (state, work) = measured(
                &self.inner.definition,
                records,
                config.write.index_retained_bytes,
                config.write.retained_bytes,
            )
            .map(|(state, work)| (state.saturating_add(masks), work))
            .unwrap_or((q_state, q_work));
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
        // Assignments use only submitted columns. A materialized update
        // becomes a Put and can add only one mask bit per input row.
        let remap = if kind == Some(crate::write::mutation::Kind::Update) {
            crate::index::snapshot::FileOverlay::suffix_reservation(
                records.num_rows() as u64,
                records.num_columns() as u64,
                shape.expanded.saturating_add(retained),
            )
        } else {
            crate::index::snapshot::FileOverlay::reservation(records.num_rows() as u64)
        };
        Ok(PreparedSubmit {
            remap: remap.saturating_add(path_credit),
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
            lease: Mutex::new(lease),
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
            write_credit::WriteAdmission::Wait {
                waiter,
                heaviest_floating,
            } => {
                // Strictly outside Ledger (Rank 0) and all table locks:
                // drive the heaviest floating borrower to checkpoint first.
                let target = heaviest_floating.unwrap_or_else(|| self.identity().clone());
                self.tables.request_urgent_checkpoint(&target);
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
                self.inner.service.admission.check()?;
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
                        lease: Mutex::new(lease),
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
    bytes: u64,
) -> Result<Option<watch::Receiver<()>>, EngineError> {
    use std::sync::atomic::Ordering;
    let next = gate.pending_remap.checked_add(bytes).ok_or_else(failed)?;
    if let Some(suffix) = gate.suffix.upgrade()
        && suffix
            .remaining
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                n.checked_sub(bytes)
            })
            .is_err()
    {
        return Ok(Some(suffix.retired.subscribe()));
    }
    gate.pending_remap = next;
    Ok(None)
}
