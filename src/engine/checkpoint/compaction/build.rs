//! Ordered merge and verified physical output.
use std::sync::Arc;

use arrow_array::RecordBatch;

use super::catalog::CommitLease;
use super::fanout::Bounds;
use super::mapping::{Mapping, Position, Record};
use super::plan::{Candidate, Evidence, LiveWitness};
use super::{AttemptStage, CompactionRequest, Readers, cursor};
use crate::checkpoint::floor::CanonicalFloor;
use crate::common::config::CompactionConfig;
use crate::directory::DirectorySnapshot;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::resources::Retained;
use crate::storage::analytics::file_write::{ClosingReason, RewritePolicy};

type CheckEnabled<'a> = &'a (dyn Fn() -> Result<(), EngineError> + Send + Sync);

/// Fixed compaction selection and retained workspace. The live check preserves
/// runtime disable semantics at each merge iteration.
pub(crate) struct Input<'a> {
    pub stage: &'a mut AttemptStage,
    pub settings: CompactionConfig,
    pub canonical_target: u64,
    pub deadline: tokio::time::Instant,
    pub snapshot: Arc<DirectorySnapshot>,
    pub lease: Retained,
    pub commit_lease: CommitLease,
    pub candidate: Arc<Candidate>,
    pub check_enabled: CheckEnabled<'a>,
}

pub(crate) struct Built {
    pub commit_lease: CommitLease,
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
    let mut settings = config.clone();
    settings.rows_per_file = settings.rows_per_file.min(
        crate::format::zonemap::selection::file_rows(input.snapshot.format.limits())
            .map_err(crate::format::format_error)?,
    );
    let config = &settings;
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
        stage,
        settings,
        canonical_target,
        deadline,
        snapshot,
        lease,
        commit_lease,
        candidate,
        check_enabled,
    } = input;
    *stage = AttemptStage::Merge;
    let files: Vec<_> = candidate.inputs.iter().map(|f| f.state.clone()).collect();
    let removed = candidate.inputs.iter().map(|f| f.key.clone()).collect();
    let mut moved = vec![0u64; files.len()];
    let mut overlap = None;
    let mut coverage = Vec::<(u64, usize)>::new();
    let mut merged = 0;
    let prove_overlap = candidate.reason == super::plan::Reason::Overlap;
    let batch_budget = config.analytics_sort_chunk_bytes() / (2 * settings.max_inputs) as u64;
    let mut cursors = Vec::new();
    let mut heads = Vec::new();
    let mapping = Mapping {
        paths: (0..files.len())
            .map(|index| directory.path.join(format!("mapping-{index}.bin")))
            .collect(),
        counts: vec![0; files.len()],
        coverage: Vec::new(),
        inputs: files.clone(),
    };
    let job = directory.job().cloned();
    // The cursor owns at most two heads, including the prefetched one.
    // Divide the retained lease across the active fan-in, even for wide rows.
    let workspace_bytes = settings.memory_bytes / (files.len() as u64 * 2);
    for (file, entry) in files.into_iter().zip(&candidate.inputs) {
        cursors.push(cursor::prefetch(
            readers.rows.clone(),
            entry.clone(),
            canonical_target,
            CompactionRequest {
                snapshot: snapshot.clone(),
                file,
                schema: view.schema().clone(),
                output_bytes: batch_budget,
                workspace_bytes,
                deadline,
                lease: lease.clone(),
            },
            job.clone(),
            owners,
        ));
    }
    for cursor in &mut cursors {
        heads.push(cursor.recv().await.transpose()?);
    }
    let path = directory.path.clone();
    crate::resources::pressure::blocking(move || std::fs::create_dir_all(path))
        .await
        .map_err(crate::checkpoint::worker_error)?
        .map_err(crate::checkpoint::io)?;
    let mut positions = vec![0usize; heads.len()];
    let mut starts = positions.clone();
    let mut output = Output {
        mapping: Some(mapping),
        remaining: candidate.inputs.iter().map(|f| f.live()).sum(),
        remaining_floors: candidate
            .inputs
            .iter()
            .map(|entry| {
                let floor = if entry.state.data().schema() == view.schema().fingerprint() {
                    entry.floor()
                } else {
                    CanonicalFloor::schema(view.schema())
                };
                (floor, entry.live())
            })
            .collect(),
        target: canonical_target,
        limit: candidate.max_outputs(&settings),
        ..Default::default()
    };
    loop {
        tokio::task::yield_now().await;
        if let Some(job) = &job {
            job.step().await?;
        }
        (check_enabled)()?;
        if output.rows.len() == config.rows_per_file {
            output
                .emit(
                    &view,
                    directory,
                    config,
                    &writer,
                    (stage, check_enabled),
                    ClosingReason::RowLimit,
                )
                .await?;
        }
        let remaining = config.rows_per_file - output.rows.len();
        starts.copy_from_slice(&positions);
        let mut selected = Vec::new();
        let mut rows = Vec::new();
        let mut origins = Vec::new();
        loop {
            if !rows.is_empty()
                && rows
                    .len()
                    .is_multiple_of(crate::format::SELECTION_PAGE_ROWS)
            {
                tokio::task::yield_now().await;
                if let Some(job) = &job {
                    job.step().await?;
                }
                (check_enabled)()?;
            }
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
                output
                    .emit(
                        &view,
                        directory,
                        config,
                        &writer,
                        (stage, check_enabled),
                        ClosingReason::SplitConstraint,
                    )
                    .await?;
            }
            moved[i] += 1;
            let mut fanout = 0;
            if prove_overlap || overlap.is_none() {
                fanout = candidate
                    .inputs
                    .iter()
                    .filter(|input| {
                        input.live() > 0
                            && input.bounds().0 <= row.cluster.as_slice()
                            && row.cluster.as_slice() <= input.bounds().1
                    })
                    .count();
            }
            if prove_overlap {
                merged += 1;
                if let Some(last) = coverage.last_mut()
                    && last.1 == fanout
                {
                    last.0 = merged;
                } else {
                    coverage.push((merged, fanout));
                }
            }
            if overlap.is_none() && fanout > 1 {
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
        let batch = {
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
                .map_err(crate::checkpoint::corrupt)?
        };
        let bytes = batch.get_array_memory_size() as u64
            + rows
                .iter()
                .map(|r| (r.cluster.len() + r.primary.len()) as u64 + 128)
                .sum::<u64>();
        crate::checkpoint::bound(
            "compaction output block",
            bytes,
            config.analytics_materialize_bytes(),
        )?;
        if !output.rows.is_empty()
            && (output.bytes.saturating_add(bytes) > config.analytics_materialize_bytes()
                || output.rows.len() + rows.len() > config.rows_per_file)
        {
            output
                .emit(
                    &view,
                    directory,
                    config,
                    &writer,
                    (stage, check_enabled),
                    ClosingReason::MaterializeLimit,
                )
                .await?;
        }
        // An emit above may have closed the previous block. Only now do
        // these selected prefixes transfer from the sources to this block.
        for (i, (floor, live)) in output.remaining_floors.iter_mut().enumerate() {
            let range = starts[i]..positions[i];
            if !range.is_empty() {
                *live = live
                    .checked_sub(range.len() as u64)
                    .ok_or_else(|| crate::checkpoint::corrupt("compaction input live count"))?;
                floor.consume(
                    view.schema(),
                    batches[i].as_ref().expect("selected batch"),
                    range,
                );
            }
        }
        output.remaining = output
            .remaining
            .checked_sub(rows.len() as u64)
            .ok_or_else(|| crate::checkpoint::corrupt("compaction live count"))?;
        output
            .block_floor
            .append(CanonicalFloor::batch(view.schema(), &batch, false));
        output.bytes += bytes;
        output.rows.extend(rows);
        output.origins.extend(origins);
        output.batches.push(batch);
        *stage = AttemptStage::Allowance;
        output.check_budget(config.rows_per_file)?;
        *stage = AttemptStage::Merge;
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
    output
        .emit(
            &view,
            directory,
            config,
            &writer,
            (stage, check_enabled),
            ClosingReason::EarlyFlush,
        )
        .await?;
    let mut mapping = output.mapping.take().expect("build mapping");
    let limit = config.temp_bytes;
    output.mapping = Some(
        directory
            .blocking(move |directory| {
                mapping.append(
                    vec![Vec::new(); mapping.inputs.len()],
                    &[],
                    directory,
                    limit,
                )?;
                Ok(mapping)
            })
            .await?,
    );
    let work_config = config.clone();
    let runs = output.runs;
    if let Some(job) = &job {
        job.step().await?;
    }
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
    if let Some(job) = &job {
        job.step().await?;
    }
    *stage = AttemptStage::Verify;
    let mut evidence = candidate.verify(&outputs, &moved, overlap, &settings)?;
    if prove_overlap {
        let mut start = 0;
        let mut opens = 0.0;
        for &(end, count) in &coverage {
            opens += (end - start) as f64 * count as f64;
            start = end;
        }
        evidence.read_gain = 1.0 - merged as f64 / opens;
        output.mapping.as_mut().expect("build mapping").coverage = coverage;
    }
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
    commit_lease.verify(moved.iter().sum(), candidate.inputs.len())?;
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
    remaining: u64,
    remaining_floors: Vec<(CanonicalFloor, u64)>,
    target: u64,
    limit: usize,
    block_floor: CanonicalFloor,
    files: Vec<crate::checkpoint::analytics::data::LocalFile>,
    runs: Vec<crate::checkpoint::analytics::sort::Run>,
    batches: Vec<RecordBatch>,
    rows: Vec<crate::checkpoint::analytics::sort::Row>,
    bytes: u64,
    origins: Vec<(usize, u64)>,
    mapping: Option<Mapping>,
}
impl Output {
    fn remaining_bytes(&self) -> u64 {
        self.remaining_floors
            .iter()
            .fold(0u64, |sum, (floor, live)| {
                sum.saturating_add(floor.bytes(*live, self.target))
            })
    }

    /// Rows outside this block may still join it until emit fixes a boundary.
    /// Never round up the two portions separately before that boundary.
    fn check_budget(&self, rows_per_file: usize) -> Result<(), EngineError> {
        let buffered = self.rows.len() as u64;
        let bytes = self
            .block_floor
            .bytes(buffered, self.target)
            .saturating_add(self.remaining_bytes());
        let required = bytes
            .div_ceil(self.target)
            .max((buffered + self.remaining).div_ceil(rows_per_file as u64));
        if required > self.limit.saturating_sub(self.files.len()) as u64 {
            return Err(EngineError::CompactionNoBenefit);
        }
        Ok(())
    }

    fn allowance(&self, rows_per_file: usize) -> Result<usize, EngineError> {
        let reserve = self
            .remaining
            .div_ceil(rows_per_file as u64)
            .max(self.remaining_bytes().div_ceil(self.target));
        let available = self
            .limit
            .saturating_sub(self.files.len())
            .saturating_sub(reserve as usize);
        if available == 0
            || self
                .block_floor
                .bytes(self.rows.len() as u64, self.target)
                .div_ceil(self.target)
                > available as u64
        {
            return Err(EngineError::CompactionNoBenefit);
        }
        Ok(available)
    }

    async fn emit<S: crate::storage::analytics::file_write::DataObjects + 'static>(
        &mut self,
        view: &Arc<crate::visibility::ReadView>,
        directory: &mut crate::checkpoint::build::Directory,
        config: &crate::common::config::CheckpointConfig,
        writer: &Arc<crate::storage::analytics::file_write::FileWriter<S>>,
        (stage, check_enabled): (&mut AttemptStage, CheckEnabled<'_>),
        closing: ClosingReason,
    ) -> Result<(), EngineError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        *stage = AttemptStage::Allowance;
        directory.step().await?;
        let available = self.allowance(config.rows_per_file)?;
        *stage = AttemptStage::Merge;
        self.block_floor = CanonicalFloor::default();
        let batches = std::mem::take(&mut self.batches);
        let rows = std::mem::take(&mut self.rows);
        let definition = view.schema().clone();
        let (batch, physical) = {
            let batch = arrow_select::concat::concat_batches(&batches[0].schema(), &batches)
                .map_err(crate::checkpoint::corrupt)?;
            let physical = crate::checkpoint::analytics::data::physical(
                &definition,
                &batch,
                arrow_array::UInt64Array::from_iter_values(rows.iter().map(|r| r.csn)),
                arrow_array::UInt64Array::from_iter_values(rows.iter().map(|r| r.mutation)),
            )?;
            (batch, physical)
        };
        let saved = rows.clone();
        let work_config = config.clone();
        directory.step().await?;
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
        directory.step().await?;
        *stage = AttemptStage::Encode;
        let rewrite = RewritePolicy::new(available, self.target);
        loop {
            match crate::checkpoint::analytics::data::encode_block(
                view,
                writer,
                &mut self.files,
                &rows,
                batch.clone(),
                physical.clone(),
                (closing, Some(rewrite)),
            )
            .await
            {
                Err(EngineError::ResourceExhausted {
                    resource: "checkpoint encoder reserve",
                }) => {
                    // Metadata encoding can yield after a split file was appended.
                    self.files.truncate(first_output);
                    directory.record_encoder_yields(1);
                    check_enabled()?;
                }
                result => break result?,
            }
        }
        *stage = AttemptStage::Merge;
        let mut mapping = self.mapping.take().expect("build mapping");
        let mut records = vec![Vec::new(); mapping.inputs.len()];
        let origins = std::mem::take(&mut self.origins);
        let mut source = origins.iter().copied();
        for (index, file) in self.files.iter().enumerate().skip(first_output) {
            for ordinal in 0..file.rows {
                let (input, old_ordinal) = source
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
        if source.next().is_some() {
            return Err(crate::checkpoint::corrupt("mapping excess rows"));
        }
        let limit = config.temp_bytes;
        self.mapping = Some(
            directory
                .blocking(move |directory| {
                    mapping.append(records, &origins, directory, limit)?;
                    Ok(mapping)
                })
                .await?,
        );
        self.bytes = 0;
        Ok(())
    }
}

#[test]
fn compaction_reserves_the_unconsumed_suffix_only_at_a_block_boundary() {
    use arrow_array::{Int64Array, StringArray};
    let schema = crate::ddl::parse_create_table(
        "CREATE TABLE t (id BIGINT PRIMARY KEY, s VARCHAR, value DYNAMIC)",
    )
    .unwrap()
    .spec
    .compile(
        crate::api::TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        },
        &Default::default(),
    )
    .unwrap();
    let fields = crate::storage::relation::table_schema(&schema);
    let arrays = fields
        .fields()
        .iter()
        .map(|f| -> arrow_array::ArrayRef {
            match f.name().as_str() {
                "id" => Arc::new(Int64Array::from(vec![1, 2])),
                "s" => Arc::new(StringArray::from(vec!["abc", "def"])),
                _ => arrow_array::new_null_array(f.data_type(), 2),
            }
        })
        .collect();
    let logical = RecordBatch::try_new(fields, arrays).unwrap();
    let mut suffix = CanonicalFloor::batch(&schema, &logical, false);
    suffix.consume(&schema, &logical, 0..1);
    let mut output = Output {
        remaining: 1,
        remaining_floors: vec![(suffix, 1)],
        target: crate::checkpoint::floor::minimum(&schema) * 2 + 1,
        limit: 1,
        block_floor: CanonicalFloor::batch(&schema, &logical.slice(0, 1), false),
        rows: vec![crate::checkpoint::analytics::sort::Row {
            cluster: vec![],
            primary: vec![],
            csn: 1,
            mutation: 0,
            payload_row: 0,
        }],
        ..Default::default()
    };
    assert!(matches!(
        output.check_budget(10),
        Err(EngineError::CompactionNoBenefit)
    ));
    output.target += 5;
    output.check_budget(10).unwrap();
    assert!(matches!(
        output.allowance(10),
        Err(EngineError::CompactionNoBenefit)
    ));
    output.limit = 2;
    assert_eq!(output.allowance(10).unwrap(), 1);
}
