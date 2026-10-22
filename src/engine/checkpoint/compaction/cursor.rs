//! Validate input row identity, order and complete EOF coverage.
use super::{
    CompactionBatch, CompactionInput, CompactionItem, CompactionRequest, CompactionSource,
};
use crate::api::EngineError;
use crate::index::base::{PkRequest, PkSnapshot};
use crate::storage::analytics::page::FileKey;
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
        primary: &dyn PkSnapshot,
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
                    let keys = codec
                        .encode_layout_primary(&schema, &batch.rows, layout)
                        .map_err(crate::checkpoint::key_error)?;
                    let cluster = codec
                        .encode_layout_cluster(&schema, &batch.rows, layout)
                        .map_err(crate::checkpoint::key_error)?;
                    let key_bytes = keys
                        .iter()
                        .chain(&cluster)
                        .map(|k| k.key.as_bytes().len() as u64 + 64)
                        .sum::<u64>();
                    crate::checkpoint::bound(
                        "compaction keys",
                        key_bytes + batch.rows.get_array_memory_size() as u64 + n as u64 * 128,
                        output_bytes,
                    )?;
                    Ok::<_, EngineError>((batch, keys, cluster))
                })
                .await
                .map_err(crate::checkpoint::worker_error)??;
                let old = tokio::time::timeout_at(
                    self.request.deadline,
                    primary.lookup_batch(PkRequest {
                        snapshot: self.request.snapshot.clone(),
                        keys: keys.iter().map(|k| k.key.clone()).collect(),
                        output_bytes: self.request.output_bytes,
                        deadline: self.request.deadline,
                        lease: self.request.lease.clone(),
                    }),
                )
                .await
                .map_err(|_| EngineError::MaintenanceDeadline {
                    phase: "compaction PK",
                })??;
                if old.len() != n {
                    return Err(crate::checkpoint::corrupt("compaction PK count"));
                }
                let file_key = FileKey::from_file(self.request.file.data());
                let mut rows = Vec::with_capacity(n);
                for i in 0..n {
                    let ordinal = batch.ordinals[i];
                    let stamp = batch.stamps[i];
                    let cluster = cluster[i].key.as_bytes();
                    let location = old[i]
                        .1
                        .as_ref()
                        .ok_or_else(|| crate::checkpoint::corrupt("missing live compaction PK"))?;
                    if ordinal >= self.request.file.data().row_count()
                        || stamp.revision == 0
                        || stamp.revision > self.request.snapshot.checkpoint
                        || self
                            .last
                            .as_ref()
                            .is_some_and(|(o, k)| ordinal <= *o || cluster < k.as_slice())
                        || cluster < self.request.file.data().cluster_bounds().0
                        || cluster > self.request.file.data().cluster_bounds().1
                        || old[i].0 != keys[i].key
                        || location.stamp != stamp
                        || location.file_key != file_key
                        || location.ordinal != ordinal
                        || location.state != self.request.file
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
