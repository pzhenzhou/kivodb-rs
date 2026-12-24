//! Validate input row identity, order and complete EOF coverage.
use super::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::checkpoint::floor::CanonicalFloor;
use crate::domain::error::EngineError;
use crate::resources::Retained;
/// Consumer validation spans batch boundaries. EOF is a checked coverage claim,
/// including for a fully deleted file. Partial reads never authorize removal.
pub(crate) struct Cursor {
    pub request: CompactionRequest,
    input: Box<dyn CompactionInput>,
    pending: Option<(CompactionBatch, usize)>,
    last: Option<(u64, Vec<u8>)>,
    emitted: u64,
    ended: bool,
}
impl Cursor {
    pub(crate) async fn open(
        source: &dyn CompactionSource,
        request: CompactionRequest,
    ) -> Result<Self, EngineError> {
        request.snapshot.validate(&request.schema)?;
        let file = request.file.data();
        let format = &request.snapshot.format;
        if file.schema() != request.schema.fingerprint()
            || file.comparator()
                != &format
                    .layout()
                    .cluster_comparator(&request.schema)
                    .map_err(crate::checkpoint::corrupt)?
                    .identity()
                    .map_err(crate::checkpoint::corrupt)?
            || file.layout_version() != u64::from(format.layout().version())
        {
            return Err(crate::checkpoint::corrupt("compaction file binding"));
        }
        let input = tokio::time::timeout_at(
            request.deadline,
            source.open(CompactionRequest {
                snapshot: request.snapshot.clone(),
                file: request.file.clone(),
                schema: request.schema.clone(),
                output_bytes: request.output_bytes,
                workspace_bytes: request.workspace_bytes,
                deadline: request.deadline,
                lease: request.lease.clone(),
            }),
        )
        .await
        .map_err(|_| EngineError::MaintenanceDeadline {
            phase: "compaction open",
        })??;
        Ok(Self {
            request,
            input,
            last: None,
            pending: None,
            emitted: 0,
            ended: false,
        })
    }

    pub(crate) async fn next(
        &mut self,
    ) -> Result<
        Option<(
            CompactionBatch,
            Vec<crate::checkpoint::analytics::sort::Row>,
        )>,
        EngineError,
    > {
        if self.ended {
            return Ok(None);
        }
        if tokio::time::Instant::now() >= self.request.deadline {
            return Err(EngineError::MaintenanceDeadline {
                phase: "compaction input",
            });
        }
        if let Some((batch, offset)) = self.pending.take() {
            return self.head(batch, offset).map(Some);
        }
        match tokio::time::timeout_at(self.request.deadline, self.input.next())
            .await
            .map_err(|_| EngineError::MaintenanceDeadline {
                phase: "compaction input",
            })?? {
            CompactionItem::End {
                physical_rows,
                live_rows,
            } => {
                let expected = self
                    .request
                    .file
                    .data()
                    .row_count()
                    .checked_sub(self.request.file.deleted().cardinality())
                    .ok_or_else(|| crate::checkpoint::corrupt("compaction deletion cardinality"))?;
                if physical_rows != self.request.file.data().row_count()
                    || live_rows != expected
                    || self.emitted != expected
                {
                    return Err(crate::checkpoint::corrupt("compaction EOF coverage"));
                }
                self.ended = true;
                Ok(None)
            }
            CompactionItem::Batch(batch) => {
                let n = batch.rows.num_rows();
                if n == 0 || batch.ordinals.len() != n || batch.stamps.len() != n {
                    return Err(crate::checkpoint::corrupt("compaction batch shape"));
                }
                crate::checkpoint::bound(
                    "compaction input batch",
                    batch.rows.get_array_memory_size() as u64 + n as u64 * 32,
                    self.request.workspace_bytes,
                )?;
                self.head(batch, 0).map(Some)
            }
        }
    }

    /// Keep the source allocation pinned while successive heads share its
    /// columns. Each head pays for the entire backing and its own encoded keys.
    fn head(&mut self, batch: CompactionBatch, offset: usize) -> Result<Head, EngineError> {
        let total = batch.rows.num_rows();
        let source_bytes = batch.rows.get_array_memory_size() as u64
            + (batch.ordinals.capacity() * size_of::<u64>()
                + batch.stamps.capacity() * size_of::<crate::common::identity::MutationStamp>())
                as u64;
        let mut limit = self.request.output_bytes;
        let mut footprint = source_bytes;
        let mut slice = batch.rows.slice(offset, total - offset);
        // Compact a head only when the shared input page would consume
        // the key budget. Resume from the number of keys actually encoded.
        if source_bytes > limit / 2 {
            let mut count =
                (total - offset).min((limit * total as u64 / source_bytes / 2).max(1) as usize);
            loop {
                let indices = arrow_array::UInt32Array::from_iter_values(
                    offset as u32..(offset + count) as u32,
                );
                slice = arrow_select::take::take_record_batch(&batch.rows, &indices)
                    .map_err(crate::checkpoint::corrupt)?;
                footprint = slice.get_array_memory_size() as u64 + count as u64 * 32;
                if count == 1 {
                    limit = self.request.workspace_bytes;
                    break;
                }
                if footprint <= limit / 2 {
                    break;
                }
                count /= 2;
            }
        }
        let free = limit.saturating_sub(footprint);
        let codec = crate::index::KeyCodec::new(self.request.schema.limits());
        let mut rows = Vec::new();
        let result = codec.visit_layout_bounded(
            &self.request.schema,
            &slice,
            self.request.snapshot.format.layout(),
            free as usize,
            super::HEAD_ROW_BYTES as usize,
            |key, ordering| {
                let stamp = batch.stamps[offset + rows.len()];
                rows.push(crate::checkpoint::analytics::sort::Row {
                    cluster: ordering.key.as_bytes().to_vec(),
                    primary: key.key.as_bytes().to_vec(),
                    csn: stamp.csn,
                    mutation: stamp.mutation_ordinal,
                    payload_row: 0,
                });
            },
        );
        match result {
            Err(crate::index::KeyError::ResourceExhausted { .. }) if !rows.is_empty() => {}
            other => other.map_err(crate::checkpoint::key_error)?,
        }
        let end = offset + rows.len();
        let file = self.request.file.data();
        for (&ordinal, row) in batch.ordinals[offset..end].iter().zip(&rows) {
            let cluster = row.cluster.as_slice();
            if ordinal >= file.row_count()
                || row.csn == 0
                || row.csn > self.request.snapshot.checkpoint
                || self
                    .last
                    .as_ref()
                    .is_some_and(|(o, k)| ordinal <= *o || cluster < k.as_slice())
                || cluster < file.cluster_bounds().0
                || cluster > file.cluster_bounds().1
            {
                return Err(crate::checkpoint::corrupt(
                    "compaction row identity or order",
                ));
            }
            self.last = Some((ordinal, cluster.to_vec()));
        }
        self.emitted = self
            .emitted
            .checked_add(rows.len() as u64)
            .ok_or_else(|| crate::checkpoint::corrupt("compaction count overflow"))?;
        if self.emitted > file.row_count() - self.request.file.deleted().cardinality() {
            return Err(crate::checkpoint::corrupt("compaction live count"));
        }
        if offset == 0 && end == total && source_bytes <= limit / 2 {
            return Ok((batch, rows));
        }
        let head = CompactionBatch {
            rows: slice.slice(0, rows.len()),
            ordinals: batch.ordinals[offset..end].to_vec(),
            stamps: batch.stamps[offset..end].to_vec(),
            lease: batch.lease.clone(),
        };
        if end < total {
            self.pending = Some((batch, end));
        }
        Ok((head, rows))
    }
}

pub(crate) type Head = (
    CompactionBatch,
    Vec<crate::checkpoint::analytics::sort::Row>,
);
/// Two permits cover both the consumer's head and the producer's next batch.
/// The enclosing build joins every producer, including on failure.
pub(crate) fn prefetch(
    source: std::sync::Arc<dyn CompactionSource>,
    entry: std::sync::Arc<super::catalog::Entry>,
    target: u64,
    request: CompactionRequest,
    job: Option<std::sync::Arc<crate::resources::pressure::Job>>,
    owners: &mut tokio::task::JoinSet<Result<(), EngineError>>,
) -> tokio::sync::mpsc::Receiver<Result<Head, EngineError>> {
    let (send, receive) = tokio::sync::mpsc::channel(1);
    let stream = job.clone();
    let producer = async move {
        let schema = request.schema.clone();
        let mut observed = CanonicalFloor::default();
        let result = async {
            let capacity = std::sync::Arc::new(tokio::sync::Semaphore::new(2));
            if let Some(job) = &job {
                job.step().await?;
            }
            let mut cursor = Cursor::open(source.as_ref(), request).await?;
            while !send.is_closed() {
                let permit = capacity
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(crate::checkpoint::worker_error)?;
                if send.is_closed() {
                    break;
                }
                if let Some(job) = &job {
                    tokio::select! {
                        _=send.closed()=>break,
                        result=job.step()=>result?,
                    }
                }
                #[cfg(test)]
                if let Some(job) = &job {
                    job.record_prefetch();
                }
                let Some((mut batch, rows)) = cursor.next().await? else {
                    break;
                };
                observed.append(CanonicalFloor::batch(&schema, &batch.rows, false));
                batch.lease = Retained::new((batch.lease, permit));
                if send.send(Ok((batch, rows))).await.is_err() {
                    break;
                }
            }
            Ok::<_, EngineError>(())
        }
        .await;
        // Only validated, non-overlapping live heads contribute. Unread
        // positions contribute just the schema minimum, including on abort.
        if result.is_ok() {
            entry.observe(observed, target);
        }
        if let Err(error) = &result {
            let _ = send.send(Err(error.clone())).await;
        }
        result
    };
    owners.spawn(async move {
        match stream {
            Some(job) => job.run(producer).await,
            None => producer.await,
        }
    });
    receive
}
