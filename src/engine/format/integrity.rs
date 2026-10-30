//! Streaming data digests and binary integrity descriptors. Publication belongs
//! to the checkpoint owner; a descriptor freezes only after its data identity.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{ArrayRef, FixedSizeBinaryArray, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use sha2::{Digest, Sha256};

use super::{FormatError, IDENTITY_CAP, ObjectKind, ObjectRef};
use crate::common::config::{ANALYTICS_DATA_MAX_BYTES, INTEGRITY_BLOCK_BYTES};

/// Local encoding-source failures retain I/O errors separately from bad bytes.
#[derive(Debug, thiserror::Error)]
pub enum IntegrityFileError {
    #[error(transparent)]
    Format(#[from] FormatError),
    #[error("local integrity I/O: {0}")]
    Io(#[from] std::io::Error),
}

/// Hash a completed local encoding without buffering a whole file. The owner
/// must run this blocking operation off async workers, retain its file/space
/// lease, and join it before reclamation. This function does not acquire quota.
pub fn hash_encoded_file(
    source: &mut impl std::io::Read,
    expected_length: u64,
) -> Result<DataDigests, IntegrityFileError> {
    if expected_length == 0 || expected_length > ANALYTICS_DATA_MAX_BYTES {
        return Err(FormatError::ResourceExhausted("encoded data file length").into());
    }
    let mut builder = IntegrityBuilder::default();
    let mut buffer = [0; 64 << 10];
    let mut remaining = expected_length;
    while remaining != 0 {
        let length = remaining.min(buffer.len() as u64) as usize;
        let n = loop {
            match source.read(&mut buffer[..length]) {
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                result => break result?,
            }
        };
        if n == 0 {
            return Err(FormatError::Corruption("encoded data file shrank").into());
        }
        builder.update(&buffer[..n])?;
        remaining -= n as u64;
    }
    loop {
        match source.read(&mut buffer[..1]) {
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Ok(0) => break,
            Ok(_) => return Err(FormatError::Corruption("encoded data file grew").into()),
            Err(e) => return Err(e.into()),
        }
    }
    Ok(builder.finish())
}

/// Bounded streaming hash state. No data block is buffered or copied.
pub struct IntegrityBuilder {
    whole: Sha256,
    block: Sha256,
    length: u64,
    pending: u32,
    hashes: Vec<[u8; 32]>,
}
impl Default for IntegrityBuilder {
    fn default() -> Self {
        Self {
            whole: Sha256::new(),
            block: Sha256::new(),
            length: 0,
            pending: 0,
            hashes: Vec::with_capacity((ANALYTICS_DATA_MAX_BYTES / INTEGRITY_BLOCK_BYTES) as usize),
        }
    }
}
impl IntegrityBuilder {
    /// Reject an oversized append before changing any digest state.
    pub fn update(&mut self, mut bytes: &[u8]) -> Result<(), FormatError> {
        let length = self
            .length
            .checked_add(bytes.len() as u64)
            .filter(|n| *n <= ANALYTICS_DATA_MAX_BYTES)
            .ok_or(FormatError::ResourceExhausted("data integrity length"))?;
        #[cfg(test)]
        let _span = crate::object_store::hash_probe::measure(bytes.len() as u64 * 2);
        self.whole.update(bytes);
        self.length = length;
        while !bytes.is_empty() {
            let n = bytes
                .len()
                .min(INTEGRITY_BLOCK_BYTES as usize - self.pending as usize);
            self.block.update(&bytes[..n]);
            self.pending += n as u32;
            bytes = &bytes[n..];
            if u64::from(self.pending) == INTEGRITY_BLOCK_BYTES {
                self.hashes
                    .push(std::mem::take(&mut self.block).finalize().into());
                self.pending = 0;
            }
        }
        Ok(())
    }

    pub fn finish(mut self) -> DataDigests {
        #[cfg(test)]
        let _span = crate::object_store::hash_probe::measure(0);
        if self.pending != 0 {
            self.hashes.push(self.block.finalize().into());
        }
        DataDigests {
            length: self.length,
            whole: self.whole.finalize().into(),
            hashes: self.hashes,
        }
    }
}

/// Empty input has zero blocks and the standard empty SHA-256. It cannot be
/// published as a data file. Exact block multiples have no extra empty block.
#[derive(Clone)]
pub struct DataDigests {
    length: u64,
    whole: [u8; 32],
    hashes: Vec<[u8; 32]>,
}
impl DataDigests {
    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn whole_digest(&self) -> &[u8; 32] {
        &self.whole
    }

    pub fn block_digests(&self) -> &[[u8; 32]] {
        &self.hashes
    }

    /// Encode one uncompressed IPC batch. Hashes are binary values, never JSON
    /// arrays or hex-wrapped payloads. Metadata binds the confirmed data version.
    pub fn freeze(
        self,
        table: &str,
        history: &str,
        data: Arc<ObjectRef>,
    ) -> Result<IntegrityArtifact, FormatError> {
        if [table, history]
            .iter()
            .any(|s| s.is_empty() || s.len() > IDENTITY_CAP)
            || data.kind() != ObjectKind::Data
            || self.length == 0
            || data.length() != self.length
            || data.digest() != &self.whole
        {
            return Err(FormatError::Corruption("integrity data binding"));
        }
        let metadata = HashMap::from([
            ("format".into(), "kivodb.integrity".into()),
            ("version".into(), "1".into()),
            ("table_id".into(), table.into()),
            ("history".into(), history.into()),
            ("object_key".into(), data.key().into()),
            ("object_version".into(), data.version().into()),
            ("length".into(), self.length.to_string()),
            ("whole_sha256".into(), hex(&self.whole)),
            ("block_bytes".into(), INTEGRITY_BLOCK_BYTES.to_string()),
        ]);
        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("length", DataType::UInt32, false),
                Field::new("sha256", DataType::FixedSizeBinary(32), false),
            ],
            metadata,
        ));
        let lengths = UInt32Array::from_iter_values((0..self.hashes.len()).map(|i| {
            (self.length - i as u64 * INTEGRITY_BLOCK_BYTES).min(INTEGRITY_BLOCK_BYTES) as u32
        }));
        let hashes = FixedSizeBinaryArray::try_from_iter(self.hashes.iter())
            .map_err(|_| FormatError::Corruption("integrity digest array"))?;
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(lengths) as ArrayRef, Arc::new(hashes)],
        )
        .map_err(|_| FormatError::Corruption("integrity batch"))?;
        let mut bytes = Vec::new();
        let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &schema)
            .map_err(|_| FormatError::Corruption("integrity IPC header"))?;
        writer
            .write(&batch)
            .map_err(|_| FormatError::Corruption("integrity IPC batch"))?;
        writer
            .finish()
            .map_err(|_| FormatError::Corruption("integrity IPC footer"))?;
        drop(writer);
        // The 1024-row and bounded metadata shape has a conservative 256 KiB
        // encoded bound. This check detects a codec contract change.
        if bytes.len() > 256 << 10 {
            return Err(FormatError::ResourceExhausted(
                "integrity descriptor encoding",
            ));
        }
        Ok(IntegrityArtifact {
            data,
            bytes: bytes.into(),
        })
    }
}

fn hex(value: &[u8; 32]) -> String {
    use std::fmt::Write;
    let mut output = String::with_capacity(64);
    for byte in value {
        // Formatting into String cannot fail.
        let _ = write!(&mut output, "{byte:02x}");
    }
    output
}

/// Exact immutable bytes for create-only upload and all retries.
pub struct IntegrityArtifact {
    data: Arc<ObjectRef>,
    bytes: bytes::Bytes,
}
impl IntegrityArtifact {
    pub fn bytes(&self) -> &bytes::Bytes {
        &self.bytes
    }

    pub fn data(&self) -> &Arc<ObjectRef> {
        &self.data
    }

    /// Validate the upload receipt before installing its reference in a file
    /// descriptor. No invented remote identity can be obtained from this API.
    pub fn confirm(&self, receipt: Arc<ObjectRef>) -> Result<IntegrityRef, FormatError> {
        let digest: [u8; 32] = Sha256::digest(&self.bytes).into();
        if receipt.kind() != ObjectKind::Integrity
            || receipt.length() != self.bytes.len() as u64
            || receipt.digest() != &digest
            || receipt.key() == self.data.key()
        {
            return Err(FormatError::Corruption("integrity upload receipt"));
        }
        Ok(IntegrityRef {
            data: self.data.clone(),
            descriptor: receipt,
        })
    }
}

/// A validated data/descriptor pair for a manifest's DataFileRef.
pub struct IntegrityRef {
    data: Arc<ObjectRef>,
    descriptor: Arc<ObjectRef>,
}
impl IntegrityRef {
    pub fn data(&self) -> &Arc<ObjectRef> {
        &self.data
    }

    pub fn descriptor(&self) -> &Arc<ObjectRef> {
        &self.descriptor
    }
}

impl super::DataFileRef {
    /// Check the confirmed descriptor edge before a writer freezes this file
    /// reference into a directory page. Remote readers validate the same binding.
    pub fn validate_integrity(&self, confirmed: &IntegrityRef) -> Result<(), FormatError> {
        if self.data() != confirmed.data() || self.integrity() != confirmed.descriptor() {
            return Err(FormatError::Corruption("file integrity reference mismatch"));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::Array;

    use super::*;

    #[test]
    fn local_source_errors_and_length_changes_never_produce_a_descriptor() {
        for (bytes, length) in [(b"a".as_slice(), 2), (b"abc".as_slice(), 2)] {
            assert!(matches!(
                hash_encoded_file(&mut Cursor::new(bytes), length),
                Err(IntegrityFileError::Format(FormatError::Corruption(_)))
            ));
        }
        struct Failed;
        impl std::io::Read for Failed {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::other("injected read failure"))
            }
        }
        assert!(matches!(
            hash_encoded_file(&mut Failed, 1),
            Err(IntegrityFileError::Io(_))
        ));
        assert!(matches!(
            hash_encoded_file(&mut Failed, ANALYTICS_DATA_MAX_BYTES + 1),
            Err(IntegrityFileError::Format(FormatError::ResourceExhausted(
                _
            )))
        ));
    }

    #[test]
    fn maximum_local_source_has_exactly_1024_blocks_without_whole_file_buffer() {
        use std::io::Read;
        let mut source = std::io::repeat(7).take(ANALYTICS_DATA_MAX_BYTES);
        let digests = hash_encoded_file(&mut source, ANALYTICS_DATA_MAX_BYTES).unwrap();
        assert_eq!(digests.length(), 256 << 20);
        assert_eq!(digests.block_digests().len(), 1024);
        let expected: [u8; 32] = Sha256::digest(vec![7; 256 << 10]).into();
        assert!(digests.block_digests().iter().all(|hash| *hash == expected));
        let data = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/max".into(),
                "v".into(),
                digests.length(),
                *digests.whole_digest(),
                ObjectKind::Data,
            )
            .unwrap(),
        );
        assert!(digests.freeze("t", "h", data).unwrap().bytes().len() < 256 << 10);
    }

    #[test]
    fn streaming_digests_match_independent_whole_and_blocks() {
        for length in [0, 1, 262143, 262144, 262145, 524288] {
            let input: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
            let mut builder = IntegrityBuilder::default();
            for chunk in input.chunks(7919) {
                builder.update(chunk).unwrap();
            }
            let result = builder.finish();
            assert_eq!(result.length(), length as u64);
            assert_eq!(
                *result.whole_digest(),
                <[u8; 32]>::from(Sha256::digest(&input))
            );
            let expected: Vec<[u8; 32]> = input
                .chunks(262144)
                .map(|chunk| Sha256::digest(chunk).into())
                .collect();
            assert_eq!(result.block_digests(), expected);
        }
    }

    #[test]
    fn binary_descriptor_binds_version_and_tail_and_validates_receipt() {
        let input = vec![7; 262147];
        let mut builder = IntegrityBuilder::default();
        builder.update(&input).unwrap();
        let digests = builder.finish();
        let data = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/data".into(),
                "data-version".into(),
                input.len() as u64,
                *digests.whole_digest(),
                ObjectKind::Data,
            )
            .unwrap(),
        );
        assert!(
            IntegrityBuilder::default()
                .finish()
                .freeze("t", "h", data.clone())
                .is_err()
        );
        let artifact = digests.freeze("t", "h", data.clone()).unwrap();
        let mut reader =
            arrow_ipc::reader::FileReader::try_new(Cursor::new(artifact.bytes()), None).unwrap();
        assert_eq!(reader.schema().metadata()["object_version"], "data-version");
        assert_eq!(reader.schema().metadata()["history"], "h");
        let batch = reader.next().unwrap().unwrap();
        let lengths = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt32Array>()
            .unwrap();
        assert_eq!(lengths.values().as_ref(), &[262144, 3]);
        let hashes = batch
            .column(1)
            .as_any()
            .downcast_ref::<FixedSizeBinaryArray>()
            .unwrap();
        assert_eq!(hashes.value(1), Sha256::digest(&input[262144..]).as_slice());
        assert!(reader.next().is_none());
        let receipt = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/integrity".into(),
                "v".into(),
                artifact.bytes().len() as u64,
                Sha256::digest(artifact.bytes()).into(),
                ObjectKind::Integrity,
            )
            .unwrap(),
        );
        let confirmed = artifact.confirm(receipt.clone()).unwrap();
        assert_eq!(confirmed.data(), &data);
        assert_eq!(confirmed.descriptor(), &receipt);
        let metadata = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/meta".into(),
                "v".into(),
                1,
                [1; 32],
                ObjectKind::FileMetadata,
            )
            .unwrap(),
        );
        let file = super::super::DataFileRef::new(
            "f".into(),
            data.clone(),
            1,
            [2; 32],
            1,
            [3; 32],
            vec![1],
            vec![1],
            receipt.clone(),
            metadata.clone(),
            16,
        )
        .unwrap();
        file.validate_integrity(&confirmed).unwrap();
        let other_data = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/other".into(),
                "v".into(),
                data.length(),
                *data.digest(),
                ObjectKind::Data,
            )
            .unwrap(),
        );
        let other_file = super::super::DataFileRef::new(
            "f".into(),
            other_data,
            1,
            [2; 32],
            1,
            [3; 32],
            vec![1],
            vec![1],
            receipt,
            metadata,
            16,
        )
        .unwrap();
        assert!(other_file.validate_integrity(&confirmed).is_err());
        assert!(artifact.confirm(data).is_err());
    }
}
