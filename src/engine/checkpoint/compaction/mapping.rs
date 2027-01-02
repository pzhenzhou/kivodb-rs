//! Fixed-width local relocation records. Input ordinals remain strictly ordered.
use std::cmp::Ordering;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Seek, Write};
use std::path::{Path, PathBuf};

use bytes::Bytes;
use memmap2::Mmap;

use crate::checkpoint;
use crate::domain::error::EngineError;
use crate::storage::analytics::FileState;

const RECORD_BYTES: u64 = 24;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Position {
    pub output: usize,
    pub ordinal: u64,
}
#[derive(Clone, Copy, Debug)]
pub(crate) struct Record {
    pub old_ordinal: u64,
    pub position: Position,
}
#[derive(Clone)]
pub(crate) struct Mapping {
    pub inputs: Vec<FileState>,
    pub paths: Vec<PathBuf>,
    pub counts: Vec<u64>,
    /// Exclusive merged ordinal and selected fanout. Runs change only at
    /// selected endpoints, so there are at most 4 * max_inputs - 1 runs.
    pub coverage: Vec<(u64, usize)>,
}
impl Mapping {
    pub fn append(
        &mut self,
        records: Vec<Vec<Record>>,
        origins: &[(usize, u64)],
        directory: &mut checkpoint::build::Directory,
        limit: u64,
    ) -> Result<(), EngineError> {
        if records.iter().map(Vec::len).sum::<usize>() != origins.len() {
            return Err(checkpoint::corrupt("incomplete mapping batch"));
        }
        let bytes = records
            .iter()
            .map(|rows| rows.len() as u64 * TEMP_PER_ROW)
            .sum::<u64>();
        checkpoint::bound(
            "compaction mapping temp",
            directory.bytes.saturating_add(bytes),
            limit,
        )?;
        // Charge before writes so failed partial writes remain accounted until cleanup.
        directory.bytes += bytes;
        let output = File::options()
            .create(true)
            .append(true)
            .open(self.reverse())
            .map_err(checkpoint::io)?;
        let mut writer = BufWriter::new(output);
        for &(input, ordinal) in origins {
            writer
                .write_all(&(input as u64).to_le_bytes())
                .map_err(checkpoint::io)?;
            writer
                .write_all(&ordinal.to_le_bytes())
                .map_err(checkpoint::io)?;
        }
        writer.flush().map_err(checkpoint::io)?;
        drop(writer);
        for (index, records) in records.into_iter().enumerate() {
            let mut file = File::options()
                .create(true)
                .append(true)
                .open(&self.paths[index])
                .map_err(checkpoint::io)?;
            let mut file = BufWriter::with_capacity(24 * 1024, &mut file);
            for record in records {
                file.write_all(&record.old_ordinal.to_le_bytes())
                    .map_err(checkpoint::io)?;
                file.write_all(&(record.position.output as u64).to_le_bytes())
                    .map_err(checkpoint::io)?;
                file.write_all(&record.position.ordinal.to_le_bytes())
                    .map_err(checkpoint::io)?;
                self.counts[index] += 1;
            }
            file.flush().map_err(checkpoint::io)?;
        }
        Ok(())
    }

    pub fn open(&self, index: usize) -> Result<MappingReader, EngineError> {
        let file = File::open(&self.paths[index]).map_err(checkpoint::io)?;
        if file.metadata().map_err(checkpoint::io)?.len() != self.counts[index] * RECORD_BYTES {
            return Err(checkpoint::corrupt("compaction mapping length"));
        }
        Ok(MappingReader {
            work: None,
            file: BufReader::with_capacity(24 * 1024, file),
            next: 0,
            last: None,
            count: self.counts[index],
        })
    }
}
pub(crate) struct MappingReader<R: Read + Seek = File> {
    pub work: Option<std::sync::Arc<crate::resources::WorkLimit>>,
    file: BufReader<R>,
    next: u64,
    last: Option<Record>,
    pub count: u64,
}
impl<R: Read + Seek> MappingReader<R> {
    pub fn record(&mut self, index: u64) -> Result<Record, EngineError> {
        if index >= self.count {
            return Err(checkpoint::corrupt("compaction mapping index"));
        }
        if index != self.next {
            let offset = (i128::from(index) - i128::from(self.next)) * i128::from(RECORD_BYTES);
            self.file
                .seek_relative(i64::try_from(offset).map_err(checkpoint::corrupt)?)
                .map_err(checkpoint::io)?;
        }
        if self.file.buffer().len() < RECORD_BYTES as usize
            && let Some(work) = &self.work
        {
            work.charge(1)?;
        }
        let mut bytes = [0; RECORD_BYTES as usize];
        self.file.read_exact(&mut bytes).map_err(checkpoint::io)?;
        self.next = index + 1;
        let number = |offset| {
            u64::from_le_bytes(
                bytes[offset..offset + 8]
                    .try_into()
                    .expect("fixed record field"),
            )
        };
        let record = Record {
            old_ordinal: number(0),
            position: Position {
                output: usize::try_from(number(8)).map_err(checkpoint::corrupt)?,
                ordinal: number(16),
            },
        };
        self.last = Some(record);
        Ok(record)
    }

    #[cfg(test)]
    pub fn lookup(&mut self, ordinal: u64) -> Result<Position, EngineError> {
        // Both remap passes visit ascending ordinals. Only a new pass or
        // an arbitrary directory lookup needs a backwards seek.
        if let Some(last) = self.last
            && last.old_ordinal == ordinal
        {
            return Ok(last.position);
        }
        if self.last.is_none_or(|last| last.old_ordinal < ordinal) {
            while self.next < self.count {
                let record = self.record(self.next)?;
                match record.old_ordinal.cmp(&ordinal) {
                    Ordering::Less => continue,
                    Ordering::Equal => return Ok(record.position),
                    Ordering::Greater => break,
                }
            }
            return Err(checkpoint::corrupt("missing compaction mapping"));
        }
        let mut start = 0;
        let mut end = self.next - 1;
        while start < end {
            let middle = start + (end - start) / 2;
            let record = self.record(middle)?;
            match record.old_ordinal.cmp(&ordinal) {
                Ordering::Equal => return Ok(record.position),
                Ordering::Less => start = middle + 1,
                Ordering::Greater => end = middle,
            }
        }
        Err(checkpoint::corrupt("missing compaction mapping"))
    }
}

// Files belong exclusively to the job directory. Mapping::append finishes
// before the first capture. Catch-up and publication only read sealed files.
fn mapped(path: &Path, bytes: u64) -> Result<Bytes, EngineError> {
    let file = File::open(path).map_err(checkpoint::io)?;
    if file.metadata().map_err(checkpoint::io)?.len() != bytes {
        return Err(checkpoint::corrupt("compaction map length"));
    }
    if bytes == 0 {
        return Ok(Bytes::new());
    }
    // SAFETY: the single writer has closed this private file. Cleanup only
    // unlinks it. No task can truncate, append to or reuse its inode.
    let map = unsafe { Mmap::map(&file) }.map_err(checkpoint::io)?;
    Ok(Bytes::from_owner(map))
}

fn number(bytes: &[u8], offset: usize) -> u64 {
    u64::from_le_bytes(
        bytes[offset..offset + 8]
            .try_into()
            .expect("fixed map record"),
    )
}

/// One input in old ordinal order. Only the pages touched by overlay lookups
/// need to be faulted back in after publication.
pub(crate) struct Positions(Bytes);
impl Positions {
    pub(crate) fn lookup(&self, ordinal: u64) -> Option<Position> {
        let width = RECORD_BYTES as usize;
        let mut low = 0;
        let mut high = self.0.len() / width;
        while low < high {
            let mid = low + (high - low) / 2;
            let row = &self.0[mid * width..];
            match number(row, 0).cmp(&ordinal) {
                Ordering::Less => low = mid + 1,
                Ordering::Greater => high = mid,
                Ordering::Equal => {
                    return Some(Position {
                        output: number(row, 8) as usize,
                        ordinal: number(row, 16),
                    });
                }
            }
        }
        None
    }
}

/// Output order is dense. One offset per output is sufficient for random
/// origin checks in primary-key order and across repeated catch-up rounds.
pub(crate) struct Origins {
    offsets: Vec<u64>,
    records: Bytes,
}
impl Origins {
    pub(crate) fn get(&self, output: usize, ordinal: u64) -> Result<(usize, u64), EngineError> {
        let missing = || checkpoint::corrupt("physical output domain");
        let offset = self.offsets.get(output).ok_or_else(missing)?;
        let index = offset.checked_add(ordinal).ok_or_else(missing)?;
        if index >= self.offsets.get(output + 1).copied().ok_or_else(missing)? {
            return Err(missing());
        }
        let record = &self.records[index as usize * 16..];
        Ok((number(record, 0) as usize, number(record, 8)))
    }

    pub(crate) fn len(&self) -> usize {
        self.records.len() / 16
    }
}

pub(crate) const TEMP_PER_ROW: u64 = RECORD_BYTES + 16;
impl Mapping {
    fn reverse(&self) -> PathBuf {
        self.paths[0].with_extension("origins")
    }

    pub(super) fn positions(&self, index: usize) -> Result<Positions, EngineError> {
        Ok(Positions(mapped(
            &self.paths[index],
            self.counts[index] * RECORD_BYTES,
        )?))
    }

    pub(super) fn origins(&self, outputs: &[u64]) -> Result<Origins, EngineError> {
        let mut offsets = vec![0u64];
        let mut end = 0u64;
        for rows in outputs {
            end = end
                .checked_add(*rows)
                .ok_or_else(|| checkpoint::corrupt("output count overflow"))?;
            offsets.push(end);
        }
        let records = mapped(
            &self.reverse(),
            end.checked_mul(16)
                .ok_or_else(|| checkpoint::corrupt("origin length"))?,
        )?;
        Ok(Origins { offsets, records })
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, SeekFrom};

    use super::*;
    #[test]
    fn media_capacity_million_relocations_are_file_backed() {
        use std::sync::Arc;
        let dir = tempfile::tempdir().unwrap();
        use tokio::sync::Semaphore;
        let permit = Arc::new(Semaphore::new(1)).try_acquire_owned().unwrap();
        let mut directory = checkpoint::build::Directory::reserved(dir.path().to_owned(), permit);
        let mut mapping = Mapping {
            inputs: Vec::new(),
            paths: vec![dir.path().join("forward")],
            counts: vec![0],
            coverage: Vec::new(),
        };
        let count = 1u64 << 20;
        let limit = count * TEMP_PER_ROW;
        for first in (0..count).step_by(1024) {
            let rows = first..first + 1024;
            let records = rows
                .clone()
                .map(|ordinal| Record {
                    old_ordinal: ordinal * 2,
                    position: Position { output: 0, ordinal },
                })
                .collect();
            let origins = rows.map(|ordinal| (0, ordinal * 2)).collect::<Vec<_>>();
            mapping
                .append(vec![records], &origins, &mut directory, limit)
                .unwrap();
        }
        assert_eq!(directory.bytes, limit);
        let forward = mapping.positions(0).unwrap();
        let reverse = mapping.origins(&[count]).unwrap();
        assert_eq!(reverse.len(), count as usize);
        for ordinal in [0, 1, 1023, 1024, count / 2, count - 1] {
            let pos = forward.lookup(ordinal * 2).unwrap();
            assert_eq!(
                reverse.get(pos.output, pos.ordinal).unwrap(),
                (0, ordinal * 2)
            );
            assert_eq!(forward.lookup(ordinal * 2 + 1), None);
        }
        assert!(reverse.get(0, count).is_err());
    }

    struct Counted {
        data: Cursor<Vec<u8>>,
        reads: usize,
        seeks: usize,
    }
    impl Read for Counted {
        fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
            self.reads += 1;
            self.data.read(buffer)
        }
    }
    impl Seek for Counted {
        fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
            self.seeks += 1;
            self.data.seek(position)
        }
    }
    #[test]
    fn ascending_lookup_reads_each_mapping_page_once() {
        let count = 16385_u64;
        let bytes = (0..count)
            .flat_map(|i| [i * 2, 0, i])
            .flat_map(u64::to_le_bytes)
            .collect::<Vec<_>>();
        let pages = count.div_ceil(1024);
        let mut reader = MappingReader {
            work: Some(std::sync::Arc::new(crate::resources::WorkLimit::new(
                "mapping", pages,
            ))),
            file: BufReader::with_capacity(
                24 * 1024,
                Counted {
                    data: Cursor::new(bytes),
                    reads: 0,
                    seeks: 0,
                },
            ),
            next: 0,
            last: None,
            count,
        };
        for index in (0..count).step_by(4) {
            assert_eq!(reader.lookup(index * 2).unwrap().ordinal, index);
        }
        assert_eq!(reader.file.get_ref().reads as u64, pages);
        assert_eq!(reader.file.get_ref().seeks, 0);
    }

    #[test]
    fn mapping_sequential_and_nearby_lookup_reuse_one_buffer() {
        let mut bytes = Vec::new();
        for ordinal in 0..1024u64 {
            bytes.extend_from_slice(&(ordinal * 2).to_le_bytes());
            bytes.extend_from_slice(&0u64.to_le_bytes());
            bytes.extend_from_slice(&ordinal.to_le_bytes());
        }
        let mut reader = MappingReader {
            work: None,
            file: BufReader::with_capacity(
                24 * 1024,
                Counted {
                    data: Cursor::new(bytes),
                    reads: 0,
                    seeks: 0,
                },
            ),
            next: 0,
            last: None,
            count: 1024,
        };
        for index in 0..1024 {
            assert_eq!(reader.record(index).unwrap().old_ordinal, index * 2);
        }
        for index in (0..1024).rev() {
            assert_eq!(reader.lookup(index * 2).unwrap().ordinal, index);
        }
        assert!(reader.lookup(3).is_err());
        assert_eq!(reader.file.get_ref().reads, 1);
        assert_eq!(reader.file.get_ref().seeks, 0);
    }
}
