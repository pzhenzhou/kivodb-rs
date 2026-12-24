//! Bounded external merge of winner references. Raw Arrow buffers remain pinned.
//! Scratch runs use Arrow IPC and never become remote authority.
use std::collections::VecDeque;
use std::fs::File;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{BinaryArray, RecordBatch, UInt64Array};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use super::super::{bound, corrupt, io};
use crate::checkpoint;
use crate::common::config::CheckpointConfig;
use crate::common::identity::CommitSeq;
use crate::domain::error::EngineError;
use crate::index::KeyCodec;
use crate::index::base::CutHit;
use crate::visibility::ReadView;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Row {
    pub cluster: Vec<u8>,
    pub primary: Vec<u8>,
    pub csn: CommitSeq,
    pub mutation: u64,
    pub payload_row: u64,
}
// Only the spill codec maps the directory position to numeric IPC columns.
impl From<CutHit> for Row {
    fn from(hit: CutHit) -> Self {
        Self {
            cluster: Vec::new(),
            primary: Vec::new(),
            csn: hit.position.shard as u64,
            mutation: hit.position.row as u64,
            payload_row: hit.ordinal,
        }
    }
}
impl Row {
    pub(crate) fn into_hit(self) -> Result<CutHit, EngineError> {
        if !self.primary.is_empty() || !self.cluster.is_empty() {
            return Err(corrupt("winner in cut hit stream"));
        }
        Ok(CutHit {
            position: crate::format::zonemap::FilePosition {
                shard: usize::try_from(self.csn).map_err(|_| corrupt("cut shard"))?,
                row: usize::try_from(self.mutation).map_err(|_| corrupt("cut row"))?,
            },
            ordinal: self.payload_row,
        })
    }

    fn bytes(&self) -> u64 {
        (self.cluster.len() + self.primary.len()) as u64 + 128
    }
}
#[derive(Clone)]
pub(crate) enum Run {
    Resident {
        directory: PathBuf,
        batch: RecordBatch,
    },
    Spill {
        path: PathBuf,
        rows: u64,
    },
}
pub(crate) struct Reader {
    reader: Option<StreamReader<File>>,
    batch: Option<RecordBatch>,
    index: usize,
    remaining: u64,
    chunk_bytes: u64,
}
impl Run {
    pub(crate) fn remove(
        self,
        dir: &mut super::super::build::Directory,
    ) -> Result<(), EngineError> {
        let Self::Spill { path, .. } = self else {
            return Ok(());
        };
        let length = std::fs::metadata(&path).map_err(io)?.len();
        std::fs::remove_file(path).map_err(io)?;
        dir.bytes = dir.bytes.saturating_sub(length);
        Ok(())
    }

    pub(crate) fn dir(&self) -> PathBuf {
        match self {
            Self::Resident { directory, .. } => directory.clone(),
            Self::Spill { path, .. } => path
                .parent()
                .expect("sort run has parent directory")
                .to_path_buf(),
        }
    }

    pub(crate) fn open(&self, chunk_bytes: u64) -> Result<Reader, EngineError> {
        let (path, rows) = match self {
            Self::Spill { path, rows } => (path, *rows),
            Self::Resident { batch, .. } => {
                return Ok(Reader {
                    reader: None,
                    batch: Some(batch.clone()),
                    index: 0,
                    remaining: batch.num_rows() as u64,
                    chunk_bytes,
                });
            }
        };
        let reader =
            StreamReader::try_new(File::open(path).map_err(io)?, None).map_err(ipc_error)?;
        if reader.schema() != schema() {
            return Err(corrupt("checkpoint sort schema"));
        }
        Ok(Reader {
            reader: Some(reader),
            batch: None,
            index: 0,
            remaining: rows,
            chunk_bytes,
        })
    }

    /// Open the spill file without blocking the publication worker.
    pub(crate) async fn open_async(&self, chunk_bytes: u64) -> Result<Reader, EngineError> {
        if matches!(self, Self::Resident { .. }) {
            return self.open(chunk_bytes);
        }
        let run = self.clone();
        crate::resources::pressure::blocking(move || run.open(chunk_bytes))
            .await
            .map_err(checkpoint::worker_error)?
    }
}
struct ReadBatch {
    reader: StreamReader<File>,
    batch: Result<Option<RecordBatch>, EngineError>,
}
impl Reader {
    fn needs_batch(&self) -> bool {
        self.batch
            .as_ref()
            .is_none_or(|batch| self.index == batch.num_rows())
    }

    fn install_batch(&mut self, batch: Option<RecordBatch>) -> Result<(), EngineError> {
        self.batch = batch;
        self.index = 0;
        if let Some(batch) = &self.batch {
            if batch.num_rows() == 0 || batch.num_rows() as u64 > self.remaining {
                return Err(corrupt("checkpoint sort row coverage"));
            }
            bound(
                "sort decoded batch",
                batch
                    .columns()
                    .iter()
                    .map(|a| {
                        a.to_data()
                            .buffers()
                            .iter()
                            .map(|b| b.len() as u64)
                            .sum::<u64>()
                    })
                    .sum::<u64>()
                    + 4096,
                self.chunk_bytes.saturating_add(8192),
            )?;
            if batch.columns().iter().any(|a| a.null_count() != 0) {
                return Err(corrupt("null checkpoint sort reference"));
            }
        }
        Ok(())
    }

    pub(crate) fn next(&mut self) -> Result<Option<Row>, EngineError> {
        if self.reader.is_none() && self.remaining == 0 {
            return Ok(None);
        }
        if self.needs_batch() {
            let batch = self
                .reader
                .as_mut()
                .ok_or_else(|| corrupt("sort reader has no file"))?
                .next()
                .transpose()
                .map_err(ipc_error)?;
            self.install_batch(batch)?;
        }
        self.row()
    }

    /// Only the next IPC batch crosses the blocking boundary. Row decoding
    /// consumes that bounded batch on the owning runtime worker. The caller
    /// owns completion; cancelling a batch read leaves this reader unusable.
    pub(crate) async fn next_async(&mut self) -> Result<Option<Row>, EngineError> {
        if self.reader.is_none() && self.remaining == 0 {
            return Ok(None);
        }
        if self.needs_batch() {
            let mut reader = self
                .reader
                .take()
                .ok_or_else(|| corrupt("sort reader has no file"))?;
            let ReadBatch { reader, batch } = crate::resources::pressure::blocking(move || {
                let batch = reader.next().transpose().map_err(ipc_error);
                ReadBatch { reader, batch }
            })
            .await
            .map_err(checkpoint::worker_error)?;
            self.reader = Some(reader);
            self.install_batch(batch?)?;
        }
        self.row()
    }

    fn row(&mut self) -> Result<Option<Row>, EngineError> {
        let Some(batch) = &self.batch else {
            return if self.remaining == 0 {
                Ok(None)
            } else {
                Err(corrupt("truncated sort run"))
            };
        };
        let bytes = |n: usize| -> Result<Vec<u8>, EngineError> {
            Ok(batch
                .column(n)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| corrupt("sort key type"))?
                .value(self.index)
                .to_vec())
        };
        let integer = |n: usize| -> Result<u64, EngineError> {
            Ok(batch
                .column(n)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("sort reference type"))?
                .value(self.index))
        };
        let row = Row {
            cluster: bytes(0)?,
            primary: bytes(1)?,
            csn: integer(2)?,
            mutation: integer(3)?,
            payload_row: integer(4)?,
        };
        self.index += 1;
        self.remaining -= 1;
        Ok(Some(row))
    }
}
fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("cluster", DataType::Binary, false),
        Field::new("primary", DataType::Binary, false),
        Field::new("revision", DataType::UInt64, false),
        Field::new("mutation", DataType::UInt64, false),
        Field::new("payload_row", DataType::UInt64, false),
    ]))
}
fn batch(rows: &[Row]) -> Result<RecordBatch, EngineError> {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(BinaryArray::from_iter_values(
                rows.iter().map(|r| r.cluster.as_slice()),
            )),
            Arc::new(BinaryArray::from_iter_values(
                rows.iter().map(|r| r.primary.as_slice()),
            )),
            Arc::new(UInt64Array::from_iter_values(rows.iter().map(|r| r.csn))),
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.mutation),
            )),
            Arc::new(UInt64Array::from_iter_values(
                rows.iter().map(|r| r.payload_row),
            )),
        ],
    )
    .map_err(corrupt)
}
struct Output<'a> {
    file: File,
    charged: &'a mut u64,
    limit: u64,
}
impl Write for Output<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.limit.saturating_sub(*self.charged) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "checkpoint sort temporary capacity",
            ));
        }
        // Charge before I/O; partial writes remain in the owning directory's debt.
        *self.charged += bytes.len() as u64;
        self.file.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}
/// Private compact rows for the winner stream. Only the resident prefix
/// consumes checkpoint RAM. Other chunks use the existing temporary lease.
#[derive(Default)]
pub(crate) struct Assignments {
    starts: Vec<u64>,
    rows: usize,
    next: u64,
    resident: Vec<RecordBatch>,
    used: u64,
    directory: PathBuf,
}
impl Assignments {
    pub(crate) fn new(view: &ReadView, cfg: &CheckpointConfig) -> Self {
        use crate::storage::analytics::ceiling;
        let updates = view.roots().updates();
        let files = view.directories().and_then(|dirs| dirs.files.as_ref());
        let width = view.schema().fields().iter().fold(128u64, |sum, field| {
            let bytes = if ceiling::variable(&field.logical_type) {
                let stored = files.map_or(0, |f| f.directory.maximum(field.id, None));
                // Unknown legacy maxima use adaptive materialization in Pending.
                let known = if stored == u64::MAX { 0 } else { stored };
                known.max(updates.maximum(field.id, None))
            } else {
                ceiling::fixed(&field.logical_type)
            };
            sum.saturating_add(bytes)
        });
        // The existing single-row admission proof covers an indivisible row.
        let rows = (cfg.analytics_materialize_bytes() / 2 / width)
            .clamp(1, crate::format::SELECTION_PAGE_ROWS as u64) as usize;
        Self {
            rows,
            ..Default::default()
        }
    }

    pub(crate) fn chunk_rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn next_offset(&self) -> u64 {
        self.next
    }

    pub(crate) fn append(
        &mut self,
        batch: RecordBatch,
        dir: &mut super::super::build::Directory,
        cfg: &CheckpointConfig,
    ) -> Result<(), EngineError> {
        let chunk = self.starts.len();
        self.starts.push(self.next);
        self.next += batch.num_rows() as u64;
        let bytes = batch.get_array_memory_size() as u64;
        if chunk == self.resident.len()
            && self.used.saturating_add(bytes) <= cfg.analytics_materialize_bytes() / 2
        {
            self.used += bytes;
            self.resident.push(batch);
        } else {
            self.directory.clone_from(&dir.path);
            let file = File::options()
                .write(true)
                .create_new(true)
                .open(self.path(chunk))
                .map_err(io)?;
            let output = Output {
                file,
                charged: &mut dir.bytes,
                limit: cfg.temp_bytes,
            };
            let mut writer =
                StreamWriter::try_new(output, batch.schema_ref()).map_err(ipc_error)?;
            writer.write(&batch).map_err(ipc_error)?;
            writer.finish().map_err(ipc_error)?;
        }
        Ok(())
    }

    fn path(&self, chunk: usize) -> PathBuf {
        self.directory.join(format!("assign-{chunk}.arrow"))
    }

    pub(super) async fn gather(
        &self,
        chunk: usize,
        indices: Vec<u64>,
    ) -> Result<RecordBatch, EngineError> {
        let take = move |batch: &RecordBatch| {
            arrow_select::take::take_record_batch(batch, &UInt64Array::from(indices))
                .map_err(corrupt)
        };
        if let Some(batch) = self.resident.get(chunk) {
            return take(batch);
        }
        let path = self.path(chunk);
        crate::resources::pressure::blocking(move || {
            let mut reader =
                StreamReader::try_new(File::open(path).map_err(io)?, None).map_err(ipc_error)?;
            let batch = reader
                .next()
                .ok_or_else(|| corrupt("missing assignment chunk"))?
                .map_err(ipc_error)?;
            take(&batch)
        })
        .await
        .map_err(checkpoint::worker_error)?
    }
}
pub(crate) fn emit(
    directory: &mut super::super::build::Directory,
    config: &CheckpointConfig,
    chunk: u64,
    mut next: impl FnMut() -> Result<Option<Row>, EngineError>,
) -> Result<Run, EngineError> {
    let path = directory.path.join(format!(
        "sort-{}.arrow",
        crate::common::identity::fresh_id()
    ));
    let file = File::options()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(io)?;
    let control = directory.job().cloned();
    let output = Output {
        file,
        charged: &mut directory.bytes,
        limit: config.temp_bytes,
    };
    let mut writer = StreamWriter::try_new(output, &schema()).map_err(ipc_error)?;
    let mut rows = Vec::new();
    let mut bytes = 0;
    let mut count = 0;
    while let Some(row) = next()? {
        if count % 1024 == 0
            && let Some(job) = &control
        {
            job.blocking_step()?;
        }
        bound("sort row", row.bytes(), chunk)?;
        if !rows.is_empty() && bytes + row.bytes() > chunk {
            writer.write(&batch(&rows)?).map_err(ipc_error)?;
            rows.clear();
            bytes = 0;
        }
        bytes += row.bytes();
        rows.push(row);
        count += 1;
    }
    if !rows.is_empty() {
        writer.write(&batch(&rows)?).map_err(ipc_error)?;
    }
    writer.finish().map_err(ipc_error)?;
    Ok(Run::Spill { path, rows: count })
}

/// Select only final Tail winners at captured Q, then sort their references.
/// Two-way merges bound decoded run buffers independently of total Tail size.
pub(crate) fn winners(
    view: &ReadView,
    directory: &mut super::super::build::Directory,
    config: &CheckpointConfig,
) -> Result<Run, EngineError> {
    let format = view
        .history_format()
        .ok_or_else(|| corrupt("missing analytics format"))?;
    let codec = KeyCodec::new(view.schema().limits());
    let mut sorter = Sorter::default();
    std::fs::create_dir_all(&directory.path).map_err(io)?;
    for (primary, winner) in view.roots().winners() {
        if winner.stamp.csn <= view.checkpoint_csn() || winner.stamp.csn > view.indexed_csn() {
            return Err(corrupt("checkpoint winner interval"));
        }
        let Some(location) = winner.location else {
            continue;
        };
        let raw = view
            .tail()
            .record(location.csn)
            .ok_or_else(|| corrupt("winner run absent"))?;
        let crate::domain::record::CommitBody::Data { mutations, .. } = &raw.record.body else {
            return Err(corrupt("winner in schema record"));
        };
        let mutation = mutations
            .get(winner.stamp.mutation_ordinal as usize)
            .ok_or_else(|| corrupt("winner mutation absent"))?;
        if raw.run != location.run
            || winner.stamp.csn != location.csn
            || mutation.payload_row != Some(location.row)
            || mutation.primary_key.as_slice() != primary.as_bytes()
            || mutation.kind != crate::domain::record::MutationKind::Put
        {
            return Err(corrupt("winner run or mutation identity"));
        }
        let keys = winner.keys.as_ref().ok_or_else(|| corrupt("winner keys"))?;
        let row = Row {
            cluster: codec
                .cluster_from_keys(format.layout(), keys)
                .map_err(super::super::key_error)?
                .as_bytes()
                .to_vec(),
            primary: codec
                .physical_primary(view.schema(), format.layout(), primary)
                .map_err(super::super::key_error)?
                .as_bytes()
                .to_vec(),
            csn: location.csn,
            mutation: winner.stamp.mutation_ordinal,
            payload_row: location.row,
        };
        sorter.push(row, directory, config)?;
    }
    sorter.finish_external(directory, config)
}

#[derive(Default)]
pub(crate) struct Sorter {
    runs: VecDeque<Run>,
    rows: Vec<Row>,
    bytes: u64,
}
impl Sorter {
    fn flush(
        &mut self,
        directory: &mut super::super::build::Directory,
        config: &CheckpointConfig,
    ) -> Result<(), EngineError> {
        let chunk = config.analytics_sort_chunk_bytes();
        self.rows.sort_unstable();
        let mut iter = self.rows.drain(..);
        self.runs
            .push_back(emit(directory, config, chunk, || Ok(iter.next()))?);
        self.bytes = 0;
        bound("sort run descriptors", self.runs.len() as u64 * 256, chunk)
    }

    pub(crate) fn push(
        &mut self,
        row: Row,
        directory: &mut super::super::build::Directory,
        config: &CheckpointConfig,
    ) -> Result<(), EngineError> {
        let chunk = config.analytics_sort_chunk_bytes();
        bound("sort single reference", row.bytes(), chunk)?;
        if self.bytes + row.bytes() > chunk {
            self.flush(directory, config)?;
        }
        self.bytes += row.bytes();
        self.rows.push(row);
        Ok(())
    }

    /// Cuts consume a bounded chunk in each stream. Reopen the same
    /// immutable Arrow batch on retry. Once a spill starts, merge on disk.
    pub(crate) fn finish(
        mut self,
        directory: &mut super::super::build::Directory,
        config: &CheckpointConfig,
    ) -> Result<Run, EngineError> {
        if self.runs.is_empty() {
            self.rows.sort_unstable();
            return Ok(Run::Resident {
                directory: directory.path.clone(),
                batch: batch(&self.rows)?,
            });
        }
        self.finish_external(directory, config)
    }

    fn finish_external(
        mut self,
        directory: &mut super::super::build::Directory,
        config: &CheckpointConfig,
    ) -> Result<Run, EngineError> {
        if !self.rows.is_empty() || self.runs.is_empty() {
            self.flush(directory, config)?;
        }
        let mut runs = self.runs;
        let chunk = config.analytics_sort_chunk_bytes();
        while runs.len() > 1 {
            let left = runs.pop_front().ok_or_else(|| corrupt("sort left run"))?;
            let right = runs.pop_front().ok_or_else(|| corrupt("sort right run"))?;
            let mut a = left.open(chunk)?;
            let mut b = right.open(chunk)?;
            let mut x = a.next()?;
            let mut y = b.next()?;
            let merged = emit(directory, config, chunk, || {
                if y.is_none() || x.as_ref().zip(y.as_ref()).is_some_and(|(x, y)| x <= y) {
                    let next = x.take();
                    x = a.next()?;
                    Ok(next)
                } else {
                    let next = y.take();
                    y = b.next()?;
                    Ok(next)
                }
            })?;
            drop((a, b));
            for run in [left, right] {
                run.remove(directory)?;
            }
            runs.push_back(merged);
        }
        runs.pop_front()
            .ok_or_else(|| corrupt("missing sorted run"))
    }
}
impl Assignments {
    pub(super) fn locate(&self, row: u64) -> (usize, u64) {
        let chunk = self.starts.partition_point(|&start| start <= row) - 1;
        (chunk, row - self.starts[chunk])
    }
}
fn ipc_error(error: arrow_schema::ArrowError) -> EngineError {
    if let arrow_schema::ArrowError::IoError(_, source) = error {
        if source.kind() != std::io::ErrorKind::StorageFull {
            return io(source);
        }
        return EngineError::ResourceExhausted {
            resource: "checkpoint sort temporary capacity",
        };
    }
    corrupt(error)
}

/// Concatenate already globally ordered bounded runs without loading all rows.
pub(crate) fn concatenate(
    directory: &mut super::super::build::Directory,
    config: &CheckpointConfig,
    runs: Vec<Run>,
) -> Result<Run, EngineError> {
    let chunk = config.analytics_sort_chunk_bytes();
    let mut runs = runs.into_iter();
    let mut current: Option<Reader> = None;
    emit(directory, config, chunk, || {
        loop {
            if let Some(reader) = current.as_mut()
                && let Some(row) = reader.next()?
            {
                return Ok(Some(row));
            }
            let Some(run) = runs.next() else {
                return Ok(None);
            };
            current = Some(run.open(chunk)?);
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fitting_cut_run_reopens_without_disk_and_overflow_matches() {
        let temp = tempfile::tempdir().unwrap();
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let mut dir =
            super::super::super::build::Directory::reserved(temp.path().to_owned(), permit);
        let mut cfg = CheckpointConfig::default();
        let input: Vec<_> = (0..4096)
            .map(|i| Row {
                cluster: vec![],
                primary: vec![i as u8; 192],
                csn: i,
                mutation: 0,
                payload_row: 0,
            })
            .collect();
        let mut expected = input.clone();
        expected.sort_unstable();
        for spill in [false, true] {
            if spill {
                cfg.memory_bytes = 8 << 20;
            }
            let mut sorter = Sorter::default();
            for row in input.iter().rev() {
                sorter.push(row.clone(), &mut dir, &cfg).unwrap();
            }
            let run = sorter.finish(&mut dir, &cfg).unwrap();
            assert_eq!(dir.bytes > 0, spill);
            for _ in 0..2 {
                let mut reader = run.open(cfg.analytics_sort_chunk_bytes()).unwrap();
                for row in &expected {
                    assert_eq!(reader.next().unwrap().as_ref(), Some(row));
                }
                assert!(reader.next().unwrap().is_none());
            }
            run.remove(&mut dir).unwrap();
            assert_eq!(dir.bytes, 0);
        }
    }

    #[test]
    fn ipc_spill_is_bounded_and_truncated_runs_are_errors() {
        let dir = tempfile::tempdir().unwrap();
        let permit = Arc::new(tokio::sync::Semaphore::new(1))
            .try_acquire_owned()
            .unwrap();
        let mut directory =
            super::super::super::build::Directory::reserved(dir.path().join("runs"), permit);
        std::fs::create_dir(&directory.path).unwrap();
        let config = CheckpointConfig::default();
        let expected = (0..100)
            .map(|i| Row {
                cluster: vec![i as u8; 128],
                primary: vec![i as u8; 16],
                csn: 2,
                mutation: i,
                payload_row: i,
            })
            .collect::<Vec<_>>();
        let mut input = expected.clone().into_iter();
        let run = emit(&mut directory, &config, 1024, || Ok(input.next())).unwrap();
        let mut reader = run.open(1024).unwrap();
        let mut actual = Vec::new();
        while let Some(row) = reader.next().unwrap() {
            actual.push(row);
        }
        assert_eq!(expected, actual);
        let Run::Spill { path, .. } = &run else {
            unreachable!()
        };
        let length = std::fs::metadata(path).unwrap().len();
        std::fs::OpenOptions::new()
            .write(true)
            .open(path)
            .unwrap()
            .set_len(length / 2)
            .unwrap();
        let mut reader = run.open(1024).unwrap();
        loop {
            match reader.next() {
                Err(_) => break,
                Ok(Some(_)) => {}
                Ok(None) => panic!("truncation became EOF"),
            }
        }
        let mut constrained = config;
        constrained.temp_bytes = directory.bytes;
        assert!(matches!(
            emit(&mut directory, &constrained, 1024, || Ok(None)),
            Err(EngineError::ResourceExhausted { .. })
        ));
        directory.cleanup().unwrap();
    }
}

#[cfg(test)]
#[path = "sort_tests.rs"]
mod async_tests;

#[test]
fn single_rep_cut_hit_order_and_identity() {
    use crate::format::zonemap::FilePosition;
    let mut records = [(1, 0, 2), (0, 3, 1), (0, 3, 0)].map(|(shard, row, ordinal)| {
        Row::from(CutHit {
            position: FilePosition { shard, row },
            ordinal,
        })
    });
    records.sort();
    let positions = records.map(|record| {
        let hit = record.into_hit().unwrap();
        (hit.position.shard, hit.position.row, hit.ordinal)
    });
    assert_eq!(positions, [(0, 3, 0), (0, 3, 1), (1, 0, 2)]);
    assert!(
        Row {
            cluster: vec![],
            primary: vec![1],
            csn: 1,
            mutation: 0,
            payload_row: 0
        }
        .into_hit()
        .is_err()
    );
}

#[test]
fn variable_assignment_coordinates_and_spill_io() {
    let chunks = Assignments {
        starts: vec![0, 4, 6, 7],
        ..Default::default()
    };
    assert_eq!(
        (0..10).map(|n| chunks.locate(n)).collect::<Vec<_>>(),
        [
            (0, 0),
            (0, 1),
            (0, 2),
            (0, 3),
            (1, 0),
            (1, 1),
            (2, 0),
            (3, 0),
            (3, 1),
            (3, 2)
        ]
    );
    let io = std::io::Error::other("spill volume");
    assert!(matches!(ipc_error(io.into()), EngineError::LocalIo(_)));
}
