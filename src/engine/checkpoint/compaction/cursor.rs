//! Validate input row identity, order and complete EOF coverage.
use super::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::domain::error::EngineError;
use crate::resources::Retained;
/// Consumer validation spans batch boundaries. EOF is a checked coverage claim,
/// including for a fully deleted file. Partial reads never authorize removal.
pub(crate) struct Cursor {
    pub request: CompactionRequest,
    input: Box<dyn CompactionInput>,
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
                    self.request.output_bytes,
                )?;
                let schema = self.request.schema.clone();
                let format = self.request.snapshot.format.clone();
                let output_bytes = self.request.output_bytes;
                // The independent worker slot bounds these CPU jobs. Move the
                // batch lease into the job and await actual completion.
                let (batch, keys, cluster) = tokio::task::spawn_blocking(move || {
                    let codec = crate::index::KeyCodec::new(schema.limits());
                    let layout = format.layout();
                    let retained = batch.rows.get_array_memory_size() as u64 + n as u64 * 256;
                    crate::checkpoint::bound("compaction key buffers", retained, output_bytes)?;
                    let mut keys = Vec::with_capacity(n);
                    let mut cluster = Vec::with_capacity(n);
                    codec
                        .visit_layout_bounded(
                            &schema,
                            &batch.rows,
                            layout,
                            (output_bytes - retained) as usize,
                            |key, ordering| {
                                keys.push(key);
                                cluster.push(ordering);
                            },
                        )
                        .map_err(crate::checkpoint::key_error)?;
                    Ok::<_, EngineError>((batch, keys, cluster))
                })
                .await
                .map_err(crate::checkpoint::worker_error)??;
                let mut rows = Vec::with_capacity(n);
                for i in 0..n {
                    let ordinal = batch.ordinals[i];
                    let stamp = batch.stamps[i];
                    let cluster = cluster[i].key.as_bytes();
                    if ordinal >= self.request.file.data().row_count()
                        || stamp.revision == 0
                        || stamp.revision > self.request.snapshot.checkpoint
                        || self
                            .last
                            .as_ref()
                            .is_some_and(|(o, k)| ordinal <= *o || cluster < k.as_slice())
                        || cluster < self.request.file.data().cluster_bounds().0
                        || cluster > self.request.file.data().cluster_bounds().1
                    {
                        return Err(crate::checkpoint::corrupt(
                            "compaction row identity or order",
                        ));
                    }
                    self.last = Some((ordinal, cluster.to_vec()));
                    rows.push(crate::checkpoint::analytics::sort::Row {
                        cluster: cluster.to_vec(),
                        primary: keys[i].key.as_bytes().to_vec(),
                        revision: stamp.revision,
                        mutation: stamp.mutation_ordinal,
                        payload_row: 0,
                    });
                }
                self.emitted = self
                    .emitted
                    .checked_add(n as u64)
                    .ok_or_else(|| crate::checkpoint::corrupt("compaction count overflow"))?;
                if self.emitted
                    > self.request.file.data().row_count()
                        - self.request.file.deleted().cardinality()
                {
                    return Err(crate::checkpoint::corrupt("compaction live count"));
                }
                Ok(Some((batch, rows)))
            }
        }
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
    request: CompactionRequest,
    owners: &mut tokio::task::JoinSet<Result<(), EngineError>>,
) -> tokio::sync::mpsc::Receiver<Result<Head, EngineError>> {
    let (send, receive) = tokio::sync::mpsc::channel(1);
    owners.spawn(async move {
        let result = async {
            let capacity = std::sync::Arc::new(tokio::sync::Semaphore::new(2));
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
                let Some((mut batch, rows)) = cursor.next().await? else {
                    break;
                };
                batch.lease = Retained::new((batch.lease, permit));
                if send.send(Ok((batch, rows))).await.is_err() {
                    break;
                }
            }
            Ok::<_, EngineError>(())
        }
        .await;
        if let Err(error) = &result {
            let _ = send.send(Err(error.clone())).await;
        }
        result
    });
    receive
}
