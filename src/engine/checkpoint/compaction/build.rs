//! Ordered merge and verified physical output.
use std::sync::Arc;

use arrow_array::RecordBatch;

use super::fanout::Bounds;
use super::mapping::{Mapping, Position, Record};
use super::plan::{Candidate, Evidence, LiveWitness};
use super::{CompactionRequest, Readers, cursor};
use crate::common::config::CompactionConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::resources::Retained;

/// Fixed compaction selection and retained workspace. The live check preserves
/// runtime disable semantics at each merge iteration.
pub(crate) struct Input<'a> {
    pub settings: CompactionConfig,
    pub deadline: tokio::time::Instant,
    pub snapshot: Arc<DirectorySnapshot>,
    pub lease: Retained,
    pub candidate: Arc<Candidate>,
    pub check_enabled: &'a (dyn Fn() -> Result<(), EngineError> + Send + Sync),
}

pub(crate) struct Built {
    pub commit_lease: Arc<crate::resources::Lease>,
    pub data: crate::checkpoint::analytics::data::LocalData,
    pub removed: Vec<FileKey>,
    pub evidence: Evidence,
    pub mapping: Arc<super::mapping::Mapping>,
}

pub(crate) async fn build<S: crate::storage::analytics::file_write::DataObjects + 'static>(
    input: Input<'_>,
    view: Arc<crate::visibility::ReadView>,
    directory: &mut crate::checkpoint::build::Directory,
    config: &crate::common::config::CheckpointConfig,
    writer: Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    readers: Readers,
) -> Result<Built, EngineError> {
    let mut owners = tokio::task::JoinSet::new();
    let result = build_inner(input, view, directory, config, writer, readers, &mut owners).await;
    let mut failure = None;
    while let Some(joined) = owners.join_next().await {
        if let Err(error) = joined
            .map_err(crate::checkpoint::worker_error)
            .and_then(|value| value)
        {
            failure.get_or_insert(error);
        }
    }
    match result {
        Err(error) => Err(error),
        Ok(built) => failure.map_or(Ok(built), Err),
    }
}
#[allow(clippy::too_many_arguments)]
async fn build_inner<S: crate::storage::analytics::file_write::DataObjects + 'static>(
    input: Input<'_>,
    view: Arc<crate::visibility::ReadView>,
    directory: &mut crate::checkpoint::build::Directory,
    config: &crate::common::config::CheckpointConfig,
    writer: Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    readers: Readers,
    owners: &mut tokio::task::JoinSet<Result<(), EngineError>>,
) -> Result<Built, EngineError> {
    let Input {
        settings,
        deadline,
        snapshot,
        lease,
        candidate,
        check_enabled,
    } = input;
    let files: Vec<_> = candidate.inputs.iter().map(|f| f.state.clone()).collect();
    let removed = candidate.inputs.iter().map(|f| f.key.clone()).collect();
    let mut moved = vec![0u64; files.len()];
    let mut overlap = None;
    let batch_budget = config.analytics_sort_chunk_bytes() / (2 * settings.max_inputs) as u64;
    let mut cursors = Vec::new();
    let mut heads = Vec::new();
    let mapping = Mapping {
        paths: (0..files.len())
            .map(|index| directory.path.join(format!("mapping-{index}.bin")))
            .collect(),
        counts: vec![0; files.len()],
        inputs: files.clone(),
    };
    for file in files {
        cursors.push(cursor::prefetch(
            readers.rows.clone(),
            CompactionRequest {
                snapshot: snapshot.clone(),
                file,
                schema: view.schema().clone(),
                output_bytes: batch_budget,
                deadline,
                lease: lease.clone(),
            },
            owners,
        ));
    }
    for cursor in &mut cursors {
        heads.push(cursor.recv().await.transpose()?);
    }
    let path = directory.path.clone();
    tokio::task::spawn_blocking(move || std::fs::create_dir_all(path))
        .await
        .map_err(crate::checkpoint::worker_error)?
        .map_err(crate::checkpoint::io)?;
    let mut positions = vec![0usize; heads.len()];
    let mut output = Output {
        mapping: Some(mapping),
        ..Default::default()
    };
    loop {
        (check_enabled)()?;
        if output.rows.len() == config.rows_per_file {
            output.emit(&view, directory, config, &writer).await?;
        }
        let remaining = config.rows_per_file - output.rows.len();
        let mut selected = Vec::new();
        let mut rows = Vec::new();
        let mut origins = Vec::new();
        loop {
            let next = heads
                .iter()
                .enumerate()
                .filter_map(|(i, head)| {
                    head.as_ref()
                        .and_then(|(_, rows)| rows.get(positions[i]))
                        .map(|r| (i, r))
                })
                .min_by(|a, b| a.1.cmp(b.1))
                .map(|(i, r)| (i, r.clone()));
            let Some((i, row)) = next else { break };
            let group = candidate.cuts.partition_point(|cut| cut <= &row.cluster);
            if rows
                .last()
                .is_some_and(|prior: &crate::checkpoint::analytics::sort::Row| {
                    candidate.cuts.partition_point(|cut| cut <= &prior.cluster) != group
                })
            {
                break;
            }
            if rows.is_empty()
                && output.rows.last().is_some_and(|prior| {
                    candidate.cuts.partition_point(|cut| cut <= &prior.cluster) != group
                })
            {
                output.emit(&view, directory, config, &writer).await?;
            }
            moved[i] += 1;
            if overlap.is_none()
                && candidate
                    .inputs
                    .iter()
                    .filter(|input| {
                        input.live() > 0
                            && input.bounds().0 <= row.cluster.as_slice()
                            && row.cluster.as_slice() <= input.bounds().1
                    })
                    .count()
                    > 1
            {
                let ordinal = heads[i].as_ref().expect("selected head").0.ordinals[positions[i]];
                overlap = Some(LiveWitness {
                    cluster: row.cluster.clone(),
                    file: candidate.inputs[i].key.clone(),
                    ordinal,
                });
            }
            origins.push((
                i,
                heads[i].as_ref().expect("selected head").0.ordinals[positions[i]],
            ));
            selected.push((i, positions[i]));
            rows.push(row);
            positions[i] += 1;
            if positions[i] == heads[i].as_ref().expect("selected head").1.len()
                || rows.len() >= remaining
            {
                break;
            }
        }
        if rows.is_empty() {
            break;
        }
        // Borrow batches only while the merged output is materialized. The
        // source leases stay in heads until file encoding finishes.
        let batches: Vec<_> = heads
            .iter()
            .map(|h| h.as_ref().map(|(b, _)| b.rows.clone()))
            .collect();
        let batch = tokio::task::spawn_blocking(move || {
            let exemplar = batches
                .iter()
                .flatten()
                .next()
                .ok_or_else(|| crate::checkpoint::corrupt("empty merge"))?;
            let sources: Vec<_> = batches
                .iter()
                .map(|b| b.as_ref().unwrap_or(exemplar))
                .collect();
            arrow_select::interleave::interleave_record_batch(&sources, &selected)
                .map_err(crate::checkpoint::corrupt)
        })
        .await
        .map_err(crate::checkpoint::worker_error)??;
        let bytes = batch.get_array_memory_size() as u64
            + rows
                .iter()
                .map(|r| (r.cluster.len() + r.primary.len()) as u64 + 128)
                .sum::<u64>();
        crate::checkpoint::bound(
            "compaction output block",
            bytes,
            config.analytics_sort_chunk_bytes(),
        )?;
        if !output.rows.is_empty()
            && (output.bytes.saturating_add(bytes) > config.analytics_sort_chunk_bytes()
                || output.rows.len() + rows.len() > config.rows_per_file)
        {
            output.emit(&view, directory, config, &writer).await?;
        }
        output.bytes += bytes;
        output.rows.extend(rows);
        output.origins.extend(origins);
        output.batches.push(batch);
        for i in 0..heads.len() {
            if heads[i]
                .as_ref()
                .is_some_and(|(_, rows)| positions[i] == rows.len())
            {
                heads[i] = None;
                heads[i] = cursors[i].recv().await.transpose()?;
                positions[i] = 0;
            }
        }
    }
    output.emit(&view, directory, config, &writer).await?;
    let mut mapping = output.mapping.take().expect("build mapping");
    let limit = config.temp_bytes;
    output.mapping = Some(
        directory
            .blocking(move |directory| {
                mapping.append(vec![Vec::new(); mapping.inputs.len()], directory, limit)?;
                Ok(mapping)
            })
            .await?,
    );
    let work_config = config.clone();
    let runs = output.runs;
    let sorted = directory
        .blocking(move |directory| {
            crate::checkpoint::analytics::sort::concatenate(directory, &work_config, runs)
        })
        .await?;
    let outputs: Vec<_> = output
        .files
        .iter()
        .map(|file| Bounds {
            min: file.cluster_min.clone(),
            max: file.cluster_max.clone(),
        })
        .collect();
    let evidence = candidate.verify(&outputs, &moved, overlap, &settings)?;
    // One complete ordinal witness is sufficient while the capture parent is
    // required at commit. Its binary record is owned and charged as temp data.
    let temp_limit = config.temp_bytes;
    if let Some(witness) = &evidence.live_overlap {
        let key = witness.file.encoded();
        let ordinal = witness.ordinal;
        directory
            .blocking(move |directory| {
                let mut bytes = Vec::with_capacity(key.len() + 16);
                bytes.extend_from_slice(&(key.len() as u64).to_le_bytes());
                bytes.extend_from_slice(&key);
                bytes.extend_from_slice(&ordinal.to_le_bytes());
                crate::checkpoint::bound(
                    "compaction evidence temporary bytes",
                    directory.bytes + bytes.len() as u64,
                    temp_limit,
                )?;
                std::fs::write(directory.path.join("compaction-evidence.bin"), &bytes)
                    .map_err(crate::checkpoint::io)?;
                directory.bytes += bytes.len() as u64;
                Ok(())
            })
            .await?;
    }
    // Reserve commit metadata while build ownership is still independent of
    // publication. The allowance includes mapping buffers and per-row maps.
    let commit_bytes = moved
        .iter()
        .sum::<u64>()
        .saturating_mul(256)
        .saturating_add(candidate.inputs.len() as u64 * 24 * 1024);
    crate::checkpoint::bound(
        "compaction commit metadata",
        commit_bytes,
        config.memory_bytes,
    )?;
    let commit_lease = writer.reserve_artifact_metadata(commit_bytes)?;
    Ok(Built {
        commit_lease,
        data: crate::checkpoint::analytics::data::LocalData {
            files: output.files,
            sorted,
        },
        removed,
        evidence,
        mapping: Arc::new(output.mapping.expect("build mapping")),
    })
}

/// Keep a bounded output block across source-batch boundaries. A short input
/// batch must not force another Vortex file.
#[derive(Default)]
struct Output {
    files: Vec<crate::checkpoint::analytics::data::LocalFile>,
    runs: Vec<crate::checkpoint::analytics::sort::Run>,
    batches: Vec<RecordBatch>,
    rows: Vec<crate::checkpoint::analytics::sort::Row>,
    bytes: u64,
    origins: Vec<(usize, u64)>,
    mapping: Option<Mapping>,
}
impl Output {
    async fn emit<S: crate::storage::analytics::file_write::DataObjects + 'static>(
        &mut self,
        view: &Arc<crate::visibility::ReadView>,
        directory: &mut crate::checkpoint::build::Directory,
        config: &crate::common::config::CheckpointConfig,
        writer: &Arc<crate::storage::analytics::file_write::FileWriter<S>>,
    ) -> Result<(), EngineError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let batches = std::mem::take(&mut self.batches);
        let rows = std::mem::take(&mut self.rows);
        let definition = view.schema().clone();
        let (batch, physical, rows) = tokio::task::spawn_blocking(move || {
            let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches)
                .map_err(crate::checkpoint::corrupt)?;
            let physical = crate::checkpoint::analytics::data::physical(
                &definition,
                &batch,
                arrow_array::UInt64Array::from_iter_values(rows.iter().map(|r| r.revision)),
                arrow_array::UInt64Array::from_iter_values(rows.iter().map(|r| r.mutation)),
            )?;
            Ok::<_, EngineError>((batch, physical, rows))
        })
        .await
        .map_err(crate::checkpoint::worker_error)??;
        crate::checkpoint::bound(
            "compaction merge blocks",
            self.runs.len() as u64 + 1,
            config.max_files as u64,
        )?;
        let saved = rows.clone();
        let work_config = config.clone();
        let run = directory
            .blocking(move |directory| {
                let mut rows = saved.into_iter();
                crate::checkpoint::analytics::sort::emit(
                    directory,
                    &work_config,
                    work_config.analytics_sort_chunk_bytes(),
                    || Ok(rows.next()),
                )
            })
            .await?;
        self.runs.push(run);
        let first_output = self.files.len();
        crate::checkpoint::analytics::data::encode_block(
            view,
            writer,
            config,
            &mut self.files,
            rows,
            batch,
            physical,
        )
        .await?;
        let mut mapping = self.mapping.take().expect("build mapping");
        let mut records = vec![Vec::new(); mapping.inputs.len()];
        let mut origins = std::mem::take(&mut self.origins).into_iter();
        for (index, file) in self.files.iter().enumerate().skip(first_output) {
            for ordinal in 0..file.data.rows() {
                let (input, old_ordinal) = origins
                    .next()
                    .ok_or_else(|| crate::checkpoint::corrupt("mapping output count"))?;
                records[input].push(Record {
                    old_ordinal,
                    position: Position {
                        output: index,
                        ordinal,
                    },
                });
            }
        }
        if origins.next().is_some() {
            return Err(crate::checkpoint::corrupt("mapping excess rows"));
        }
        let limit = config.temp_bytes;
        self.mapping = Some(
            directory
                .blocking(move |directory| {
                    mapping.append(records, directory, limit)?;
                    Ok(mapping)
                })
                .await?,
        );
        self.bytes = 0;
        Ok(())
    }
}
