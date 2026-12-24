//! Bounded external sort for exact primary-key directory mutations.
//! Keeps small checkpoints in memory and spills sorted Arrow IPC runs when
//! mutations exceed one chunk so `freeze_inner` memory stays O(chunk_bytes).
use std::collections::VecDeque;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::{Array, BinaryArray, BooleanArray, RecordBatch, StringArray, UInt64Array};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, SchemaRef};

use crate::common::identity::MutationStamp;
use crate::directory::{ExactLocation, ExactMutation};
use crate::domain::error::EngineError;
use crate::domain::failure::{bound, corrupt, io};
use crate::domain::key::EncodedKey;
use crate::format::page::FileKey;

#[derive(Clone, Debug)]
struct Row {
    primary: Vec<u8>,
    location: Option<ExactLocation>,
}

impl Row {
    fn bytes(&self) -> u64 {
        let loc_bytes = self.location.as_ref().map_or(0, |loc| {
            (loc.file.cluster_min().len() + loc.file.file_id().len() + 48) as u64
        });
        (self.primary.len() as u64)
            .saturating_add(loc_bytes)
            .saturating_add(64)
    }

    fn into_mutation(self) -> Result<ExactMutation, EngineError> {
        Ok(ExactMutation {
            key: EncodedKey::from_record(&self.primary)?,
            value: self.location,
        })
    }

    fn to_mutation(&self) -> Result<ExactMutation, EngineError> {
        Ok(ExactMutation {
            key: EncodedKey::from_record(&self.primary)?,
            value: self.location.clone(),
        })
    }
}

struct TempRun {
    path: PathBuf,
    rows: u64,
    bytes: u64,
}

impl Drop for TempRun {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

/// Bounded writer that sorts PK changes by `primary` and spills runs to `dir`.
pub(crate) struct PkChangeWriter {
    dir: PathBuf,
    chunk_bytes: u64,
    temp_limit: u64,
    temp_used: u64,
    rows: Vec<Row>,
    buffer_bytes: u64,
    runs: VecDeque<TempRun>,
}

impl PkChangeWriter {
    pub(crate) fn new(dir: PathBuf, chunk_bytes: u64, temp_limit: u64) -> Self {
        Self {
            dir,
            chunk_bytes: chunk_bytes.max(64 << 10),
            temp_limit,
            temp_used: 0,
            rows: Vec::new(),
            buffer_bytes: 0,
            runs: VecDeque::new(),
        }
    }

    pub(crate) fn push(
        &mut self,
        primary: Vec<u8>,
        location: Option<ExactLocation>,
    ) -> Result<(), EngineError> {
        let row = Row { primary, location };
        let row_bytes = row.bytes();
        bound("pk change row", row_bytes, self.chunk_bytes)?;
        if !self.rows.is_empty() && self.buffer_bytes.saturating_add(row_bytes) > self.chunk_bytes {
            self.flush_run()?;
        }
        self.buffer_bytes = self.buffer_bytes.saturating_add(row_bytes);
        self.rows.push(row);
        Ok(())
    }

    fn flush_run(&mut self) -> Result<(), EngineError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        self.rows.sort_by(|a, b| a.primary.cmp(&b.primary));
        check_unique(&self.rows)?;
        let mut drained = std::mem::take(&mut self.rows).into_iter();
        self.buffer_bytes = 0;
        let run = emit_run(
            &self.dir,
            self.chunk_bytes,
            &mut self.temp_used,
            self.temp_limit,
            || Ok(drained.next()),
        )?;
        self.runs.push_back(run);
        Ok(())
    }

    /// Produce a strictly sorted, duplicate-free `PkChangeRun`.
    pub(crate) fn finish(mut self) -> Result<PkChangeRun, EngineError> {
        if self.runs.is_empty() {
            self.rows.sort_by(|a, b| a.primary.cmp(&b.primary));
            check_unique(&self.rows)?;
            return Ok(PkChangeRun {
                storage: Storage::Memory(self.rows),
            });
        }
        self.flush_run()?;
        while self.runs.len() > 1 {
            let left = self.runs.pop_front().expect("checked len > 1");
            let right = self.runs.pop_front().expect("checked len > 1");
            let merged = merge_two(
                &self.dir,
                self.chunk_bytes,
                &mut self.temp_used,
                self.temp_limit,
                &left,
                &right,
            )?;
            let reclaimed = left.bytes.saturating_add(right.bytes);
            drop((left, right));
            self.temp_used = self.temp_used.saturating_sub(reclaimed);
            self.runs.push_back(merged);
        }
        let final_run = self.runs.pop_front().expect("at least one run");
        Ok(PkChangeRun {
            storage: Storage::File {
                run: final_run,
                chunk_bytes: self.chunk_bytes,
            },
        })
    }
}

pub(crate) struct Slot {
    pub file: FileKey,
    pub deleted: Vec<u64>,
}

enum Storage {
    Relocated {
        source: Arc<PkChangeRun>,
        slots: Vec<Slot>,
    },
    Memory(Vec<Row>),
    File {
        run: TempRun,
        chunk_bytes: u64,
    },
}

/// Strictly ascending, duplicate-free stream of `ExactMutation`s.
pub(crate) struct PkChangeRun {
    storage: Storage,
}

impl PkChangeRun {
    pub(crate) fn spill_bytes(&self) -> u64 {
        match &self.storage {
            Storage::Memory(_) => 0,
            Storage::File { run, .. } => run.bytes,
            Storage::Relocated { source, .. } => source.spill_bytes(),
        }
    }

    pub(crate) fn relocate(self: &Arc<Self>, slots: Vec<Slot>) -> Self {
        Self {
            storage: Storage::Relocated {
                source: self.clone(),
                slots,
            },
        }
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> u64 {
        match &self.storage {
            Storage::Relocated { .. } => {
                self.iter().expect("verified relocation run").count() as u64
            }
            Storage::Memory(rows) => rows.len() as u64,
            Storage::File { run, .. } => run.rows,
        }
    }

    pub(crate) fn iter(&self) -> Result<PkChangeIter<'_>, EngineError> {
        let inner = match &self.storage {
            Storage::Relocated { source, slots } => {
                PkChangeIterInner::Relocated(Box::new(source.iter()?), slots)
            }
            Storage::Memory(rows) => PkChangeIterInner::Memory(rows.iter()),
            Storage::File { run, chunk_bytes } => {
                PkChangeIterInner::File(Box::new(FileReader::open(run, *chunk_bytes)?))
            }
        };
        Ok(PkChangeIter { inner })
    }
}

pub(crate) struct PkChangeIter<'a> {
    inner: PkChangeIterInner<'a>,
}

enum PkChangeIterInner<'a> {
    Relocated(Box<PkChangeIter<'a>>, &'a [Slot]),
    Memory(std::slice::Iter<'a, Row>),
    File(Box<FileReader>),
}

impl Iterator for PkChangeIter<'_> {
    type Item = Result<ExactMutation, EngineError>;

    fn next(&mut self) -> Option<Self::Item> {
        match &mut self.inner {
            PkChangeIterInner::Relocated(iter, slots) => loop {
                let mut change = match iter.next()? {
                    Ok(change) => change,
                    Err(e) => return Some(Err(e)),
                };
                let Some(loc) = change.value.as_mut() else {
                    return Some(Err(corrupt("missing physical relocation")));
                };
                let Some(slot) = loc
                    .file
                    .file_id()
                    .parse::<usize>()
                    .ok()
                    .and_then(|i| slots.get(i))
                else {
                    return Some(Err(corrupt("physical output slot")));
                };
                if slot.deleted.binary_search(&loc.ordinal).is_err() {
                    loc.file = slot.file.clone();
                    return Some(Ok(change));
                }
            },
            PkChangeIterInner::Memory(iter) => iter.next().map(Row::to_mutation),
            PkChangeIterInner::File(reader) => match reader.next_row() {
                Ok(Some(row)) => Some(row.into_mutation()),
                Ok(None) => None,
                Err(error) => Some(Err(error)),
            },
        }
    }
}

pub(crate) struct FileReader {
    reader: StreamReader<File>,
    batch: Option<RecordBatch>,
    index: usize,
    remaining: u64,
    chunk_bytes: u64,
}

impl FileReader {
    fn open(run: &TempRun, chunk_bytes: u64) -> Result<Self, EngineError> {
        let reader =
            StreamReader::try_new(File::open(&run.path).map_err(io)?, None).map_err(corrupt)?;
        if reader.schema() != schema() {
            return Err(corrupt("pk change run schema"));
        }
        Ok(Self {
            reader,
            batch: None,
            index: 0,
            remaining: run.rows,
            chunk_bytes,
        })
    }

    fn next_row(&mut self) -> Result<Option<Row>, EngineError> {
        if self
            .batch
            .as_ref()
            .is_none_or(|batch| self.index == batch.num_rows())
        {
            self.batch = self.reader.next().transpose().map_err(corrupt)?;
            self.index = 0;
            if let Some(batch) = &self.batch {
                if batch.num_rows() == 0 || batch.num_rows() as u64 > self.remaining {
                    return Err(corrupt("pk change run row coverage"));
                }
                let decoded_bytes = batch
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
                    + 4096;
                bound(
                    "pk change decoded batch",
                    decoded_bytes,
                    self.chunk_bytes.saturating_add(16384),
                )?;
            }
        }
        let Some(batch) = &self.batch else {
            return if self.remaining == 0 {
                Ok(None)
            } else {
                Err(corrupt("truncated pk change run"))
            };
        };
        let primary = batch
            .column(0)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(|| corrupt("pk change key column"))?
            .value(self.index)
            .to_vec();
        let deleted = batch
            .column(1)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(|| corrupt("pk change deleted column"))?
            .value(self.index);
        let location = if deleted {
            None
        } else {
            let csn = batch
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("pk change revision column"))?
                .value(self.index);
            let mutation_ordinal = batch
                .column(3)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("pk change mutation column"))?
                .value(self.index);
            let cluster_min = batch
                .column(4)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .ok_or_else(|| corrupt("pk change cluster_min column"))?
                .value(self.index)
                .to_vec();
            let file_id = batch
                .column(5)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or_else(|| corrupt("pk change file_id column"))?
                .value(self.index)
                .to_string();
            let ordinal = batch
                .column(6)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("pk change ordinal column"))?
                .value(self.index);
            Some(ExactLocation {
                stamp: MutationStamp {
                    csn,
                    mutation_ordinal,
                },
                file: FileKey::new(cluster_min, file_id).map_err(crate::format::format_error)?,
                ordinal,
            })
        };
        self.index += 1;
        self.remaining -= 1;
        Ok(Some(Row { primary, location }))
    }
}

fn check_unique(rows: &[Row]) -> Result<(), EngineError> {
    if rows
        .windows(2)
        .any(|pair| pair[0].primary >= pair[1].primary)
    {
        return Err(corrupt("duplicate PK winner"));
    }
    Ok(())
}

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("primary", DataType::Binary, false),
        Field::new("deleted", DataType::Boolean, false),
        Field::new("revision", DataType::UInt64, true),
        Field::new("mutation_ordinal", DataType::UInt64, true),
        Field::new("cluster_min", DataType::Binary, true),
        Field::new("file_id", DataType::Utf8, true),
        Field::new("ordinal", DataType::UInt64, true),
    ]))
}

fn batch(rows: &[Row]) -> Result<RecordBatch, EngineError> {
    RecordBatch::try_new(
        schema(),
        vec![
            Arc::new(BinaryArray::from_iter_values(
                rows.iter().map(|r| r.primary.as_slice()),
            )),
            Arc::new(BooleanArray::from_iter(
                rows.iter().map(|r| Some(r.location.is_none())),
            )),
            Arc::new(UInt64Array::from_iter(
                rows.iter()
                    .map(|r| r.location.as_ref().map(|loc| loc.stamp.csn)),
            )),
            Arc::new(UInt64Array::from_iter(rows.iter().map(|r| {
                r.location.as_ref().map(|loc| loc.stamp.mutation_ordinal)
            }))),
            Arc::new(BinaryArray::from_iter(
                rows.iter()
                    .map(|r| r.location.as_ref().map(|loc| loc.file.cluster_min())),
            )),
            Arc::new(StringArray::from_iter(
                rows.iter()
                    .map(|r| r.location.as_ref().map(|loc| loc.file.file_id())),
            )),
            Arc::new(UInt64Array::from_iter(
                rows.iter()
                    .map(|r| r.location.as_ref().map(|loc| loc.ordinal)),
            )),
        ],
    )
    .map_err(corrupt)
}

struct BoundedOutput<'a> {
    file: File,
    charged: &'a mut u64,
    written: u64,
    limit: u64,
}

impl Write for BoundedOutput<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let len = bytes.len() as u64;
        if len > self.limit.saturating_sub(*self.charged) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::StorageFull,
                "pk change run temporary capacity",
            ));
        }
        *self.charged += len;
        self.written += len;
        self.file.write_all(bytes)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

fn ipc_error(error: arrow_schema::ArrowError) -> EngineError {
    match &error {
        arrow_schema::ArrowError::IoError(_, io_err)
            if io_err.kind() == std::io::ErrorKind::StorageFull =>
        {
            EngineError::ResourceExhausted {
                resource: "pk change run temporary capacity",
            }
        }
        _ => corrupt(error),
    }
}

fn emit_run(
    dir: &Path,
    chunk_bytes: u64,
    temp_used: &mut u64,
    temp_limit: u64,
    mut next: impl FnMut() -> Result<Option<Row>, EngineError>,
) -> Result<TempRun, EngineError> {
    fs::create_dir_all(dir).map_err(io)?;
    let path = dir.join(format!(
        "pk-change-{}.arrow",
        crate::common::identity::fresh_id()
    ));
    let file = File::options()
        .write(true)
        .create_new(true)
        .open(&path)
        .map_err(io)?;
    let output = BoundedOutput {
        file,
        charged: temp_used,
        written: 0,
        limit: temp_limit,
    };
    let mut writer = StreamWriter::try_new(output, &schema()).map_err(ipc_error)?;
    let mut rows = Vec::new();
    let mut bytes = 0u64;
    let mut count = 0u64;
    while let Some(row) = next()? {
        let row_bytes = row.bytes();
        if !rows.is_empty() && bytes.saturating_add(row_bytes) > chunk_bytes {
            writer.write(&batch(&rows)?).map_err(ipc_error)?;
            rows.clear();
            bytes = 0;
        }
        bytes = bytes.saturating_add(row_bytes);
        rows.push(row);
        count += 1;
    }
    if !rows.is_empty() {
        writer.write(&batch(&rows)?).map_err(ipc_error)?;
    }
    writer.finish().map_err(ipc_error)?;
    let written = writer.into_inner().map_err(ipc_error)?.written;
    Ok(TempRun {
        path,
        rows: count,
        bytes: written,
    })
}

fn merge_two(
    dir: &Path,
    chunk_bytes: u64,
    temp_used: &mut u64,
    temp_limit: u64,
    left: &TempRun,
    right: &TempRun,
) -> Result<TempRun, EngineError> {
    let mut left_reader = FileReader::open(left, chunk_bytes)?;
    let mut right_reader = FileReader::open(right, chunk_bytes)?;
    let mut left_head = left_reader.next_row()?;
    let mut right_head = right_reader.next_row()?;
    emit_run(dir, chunk_bytes, temp_used, temp_limit, || {
        match (&left_head, &right_head) {
            (Some(l), Some(r)) => match l.primary.cmp(&r.primary) {
                std::cmp::Ordering::Less => {
                    let out = left_head.take();
                    left_head = left_reader.next_row()?;
                    Ok(out)
                }
                std::cmp::Ordering::Greater => {
                    let out = right_head.take();
                    right_head = right_reader.next_row()?;
                    Ok(out)
                }
                std::cmp::Ordering::Equal => Err(corrupt("duplicate PK winner")),
            },
            (Some(_), None) => {
                let out = left_head.take();
                left_head = left_reader.next_row()?;
                Ok(out)
            }
            (None, Some(_)) => {
                let out = right_head.take();
                right_head = right_reader.next_row()?;
                Ok(out)
            }
            (None, None) => Ok(None),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn external_merge_sorts_and_streams_many_keys_under_small_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let mut writer = PkChangeWriter::new(dir.path().to_path_buf(), 64 << 10, 16 << 20);
        let file = FileKey::new(vec![1], "f1".into()).unwrap();
        for i in (0_u64..4_000).rev() {
            let mut key = vec![1_u8];
            key.extend_from_slice(&i.to_be_bytes());
            let loc = if i % 5 == 0 {
                None
            } else {
                Some(ExactLocation {
                    stamp: MutationStamp {
                        csn: i + 1,
                        mutation_ordinal: 0,
                    },
                    file: file.clone(),
                    ordinal: i,
                })
            };
            writer.push(key, loc).unwrap();
        }
        let run = writer.finish().unwrap();
        assert_eq!(run.len(), 4_000);
        // Verify two independent passes yield identical strictly ascending rows.
        for _ in 0..2 {
            let mut count = 0_u64;
            for item in run.iter().unwrap() {
                let m = item.unwrap();
                let mut expected = vec![1_u8];
                expected.extend_from_slice(&count.to_be_bytes());
                assert_eq!(m.key.as_bytes(), expected.as_slice());
                assert_eq!(m.value.is_none(), count.is_multiple_of(5));
                count += 1;
            }
            assert_eq!(count, 4_000);
        }
    }
}
