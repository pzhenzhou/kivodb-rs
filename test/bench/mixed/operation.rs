use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use kivodb::api::{
    Delete, EngineError, IndexTracker, OperationState, OperationTracker, Put, Reader, RecordCursor,
    Update, Visibility, Writer,
};
use kivodb::write::WriteTable;
use tokio::sync::oneshot;
use tokio::time::timeout_at;

use crate::Result;
use crate::settings::Policy;
use crate::workload::{Generator, SchemaPhase, WriteBatch};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Mutation {
    Insert,
    Update,
    Correct,
    Delete,
}

impl Mutation {
    pub fn name(self) -> &'static str {
        match self {
            Self::Insert => "insert",
            Self::Update => "update",
            Self::Correct => "correct",
            Self::Delete => "delete",
        }
    }
}

#[derive(Debug)]
pub enum Job {
    Write {
        op: Mutation,
        ids: Vec<i64>,
        phase: SchemaPhase,
    },
    Read {
        query: usize,
        policy: Policy,
        ordinal: u64,
        end: i64,
        row_clock: i64,
    },
}

impl Job {
    pub fn name(&self, generator: &Generator) -> String {
        match self {
            Self::Write { op, .. } => format!("write/{}", op.name()),
            Self::Read { query, policy, .. } => {
                format!(
                    "query/{}/{}",
                    generator.workload.queries[*query].id,
                    policy.name()
                )
            }
        }
    }

    pub fn estimated_bytes(&self, generator: &Generator) -> usize {
        match self {
            Self::Write { op, ids, .. } => generator.estimated_write_bytes(ids.len(), *op),
            Self::Read { .. } => 256,
        }
    }
}

#[derive(Default)]
pub struct Output {
    pub query: Option<RequestTrace>,
    pub rows: u64,
    pub bytes: u64,
    pub preparation: Option<Duration>,
    pub engine_latency: Option<Duration>,
    pub first: Option<Duration>,
    pub index_wait: Option<Duration>,
    pub lag: Option<u64>,
    pub timeout: bool,
    pub admission_timeout: bool,
    pub unresolved: bool,
    pub late_commit: bool,
}

pub struct RequestTrace {
    pub id: String,
    pub window_hot: bool,
    pub progress_us: u64,
    pub query_open_us: u64,
    pub cursor_to_eof_us: u64,
    pub first_batch_exec_us: Option<u64>,
    pub stream_drain_us: Option<u64>,
}

pub struct Completion {
    pub name: String,
    pub planned: Instant,
    pub submitted_at: Option<Instant>,
    pub keys: Vec<i64>,
    pub finished: Instant,
    pub output: Output,
    pub error: Option<String>,
}

pub struct ExecutionContext {
    pub sample: Option<oneshot::Sender<Vec<RecordBatch>>>,
    pub table: WriteTable,
    pub generator: Arc<Generator>,
    pub deadline: Duration,
    pub drain: Duration,
    pub analytical_query_threads: Option<std::num::NonZeroUsize>,
    pub hot_window_percent: u32,
    pub active_rows: usize,
    pub submissions: Arc<AtomicU64>,
}

pub async fn execute(context: ExecutionContext, job: Job, planned: Instant) -> Completion {
    let name = job.name(&context.generator);
    let mut submitted_at = None;
    let mut keys = Vec::new();
    let mut output = Output::default();
    let end = planned + context.deadline;
    let result: Result<()> = match job {
        Job::Write { op, ids, phase } => {
            let result = execute_write(
                &context,
                op,
                &ids,
                phase,
                end,
                &mut output,
                &mut submitted_at,
            )
            .await;
            keys = ids;
            result
        }
        Job::Read {
            query,
            policy,
            ordinal,
            end: clock,
            row_clock,
        } => {
            let template = &context.generator.workload.queries[query];
            let (mut request, window_hot) = context.generator.request(
                template,
                ordinal,
                clock,
                row_clock,
                context.hot_window_percent,
                context.active_rows,
            );
            apply_analytical_threads(&mut request, &template.id, context.analytical_query_threads);
            let read_future = async {
                let submitted = Instant::now();
                submitted_at = Some(submitted);
                context.submissions.fetch_add(1, Ordering::Relaxed);
                let progress_start = Instant::now();
                let progress = context.table.watermarks()?;
                let progress_us = progress_start.elapsed().as_micros() as u64;
                output.lag = Some(
                    progress
                        .committed()
                        .csn
                        .saturating_sub(progress.indexed().csn),
                );
                if policy != Policy::RealTime {
                    request.visibility = Visibility::Indexed;
                }
                if policy == Policy::WaitIndexed {
                    let wait_start = Instant::now();
                    context.table.await_indexed(progress.committed()).await?;
                    output.index_wait = Some(wait_start.elapsed());
                }
                let open_start = Instant::now();
                let mut cursor = context.table.query(request).await?;
                let opened = Instant::now();
                let mut sample = context.sample.map(|send| (send, Vec::new()));
                while let Some(batch) = cursor.next().await? {
                    output.first.get_or_insert_with(|| planned.elapsed());
                    output.rows += batch.num_rows() as u64;
                    output.bytes += batch.get_array_memory_size() as u64;
                    if output.bytes > 65536 || output.rows > 4 {
                        sample = None;
                    } else if let Some((_, batches)) = &mut sample {
                        batches.push(batch);
                    }
                }
                let exhausted = Instant::now();
                if let Some((send, batches)) = sample {
                    let _ = send.send(batches);
                }
                let first = output.first.map(|elapsed| planned + elapsed);
                output.engine_latency = Some(exhausted - submitted);
                output.query = Some(RequestTrace {
                    id: cursor.id().to_string(),
                    window_hot,
                    progress_us,
                    query_open_us: (opened - open_start).as_micros() as u64,
                    cursor_to_eof_us: (exhausted - opened).as_micros() as u64,
                    first_batch_exec_us: first.map(|at| (at - opened).as_micros() as u64),
                    stream_drain_us: first.map(|at| (exhausted - at).as_micros() as u64),
                });
                Ok(())
            };
            match timeout_at(end.into(), read_future).await {
                Ok(result) => result,
                Err(_) => {
                    output.timeout = true;
                    Err("read deadline expired".into())
                }
            }
        }
    };
    Completion {
        name,
        planned,
        submitted_at,
        keys,
        finished: Instant::now(),
        output,
        error: result.err().map(|err| err.to_string()),
    }
}

pub(crate) fn apply_analytical_threads(
    request: &mut kivodb::api::QueryRequest,
    template: &str,
    threads: Option<std::num::NonZeroUsize>,
) {
    if threads.is_some()
        && matches!(
            template,
            "distinct-devices"
                | "device-timeline"
                | "wide-site-summary"
                | "error-prefix-scan"
                | "experiment-version"
                | "fault-distribution"
        )
    {
        request.threads = threads;
    }
}

impl WriteBatch {
    pub async fn submit(
        self,
        table: &WriteTable,
        timeout: Option<Duration>,
    ) -> std::result::Result<kivodb::api::PendingWrite, EngineError> {
        match self {
            Self::Delete(keys) => table.submit_delete(Delete { keys, timeout }).await,
            Self::Update(records) => table.submit_update(Update { records, timeout }).await,
            Self::Put(records) => table.submit_put(Put { records, timeout }).await,
            Self::Paths(mut input) => {
                input.timeout = timeout;
                table.submit_update_paths(input).await
            }
        }
    }
}

async fn execute_write(
    context: &ExecutionContext,
    op: Mutation,
    ids: &[i64],
    phase: SchemaPhase,
    end: Instant,
    output: &mut Output,
    submitted_at: &mut Option<Instant>,
) -> Result<()> {
    if Instant::now() >= end {
        output.timeout = true;
        return Err("deadline before write admission".into());
    }
    let prep_start = Instant::now();
    let generator = context.generator.clone();
    let batch_ids = ids.to_vec();
    let batch = tokio::task::spawn_blocking(move || generator.prepare(&batch_ids, op, phase))
        .await
        .map_err(|err| format!("batch builder task failed: {err}"))??;
    output.preparation = Some(prep_start.elapsed());
    if Instant::now() >= end {
        output.timeout = true;
        return Err("write batch preparation exceeded its deadline".into());
    }
    let submitted = Instant::now();
    *submitted_at = Some(submitted);
    context.submissions.fetch_add(1, Ordering::Relaxed);
    let remaining = end.saturating_duration_since(submitted);
    if remaining.is_zero() {
        output.timeout = true;
        return Err("write deadline expired before submission".into());
    }
    let submit_result = batch.submit(&context.table, Some(remaining)).await;
    let ticket = match submit_result {
        Ok(ticket) => ticket,
        Err(error @ EngineError::AdmissionTimeout { .. }) => {
            output.timeout = true;
            output.admission_timeout = true;
            return Err(error.into());
        }
        Err(error) => return Err(error.into()),
    };
    match ticket.wait_until(end).await {
        Ok(commit) => {
            output.rows = commit.original.affected_rows;
            output.engine_latency = Some(submitted.elapsed());
            Ok(())
        }
        Err(error @ EngineError::OutcomeUnknown { .. }) => {
            output.timeout = Instant::now() >= end;
            output.unresolved = true;
            let resolve = async {
                loop {
                    match context
                        .table
                        .resolve_operation(ticket.operation_id().clone())
                        .await?
                        .state
                    {
                        OperationState::Committed(resolved) => {
                            output.rows = resolved.result.original.affected_rows;
                            output.late_commit = true;
                            break;
                        }
                        OperationState::NotCommitted => break,
                        OperationState::Pending => {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                }
                Ok::<_, EngineError>(())
            };
            if matches!(
                timeout_at((end + context.drain).into(), resolve).await,
                Ok(Ok(()))
            ) {
                output.unresolved = false;
            }
            Err(error.into())
        }
        Err(error) => Err(error.into()),
    }
}
