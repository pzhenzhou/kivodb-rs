use std::fs;
use std::fs::OpenOptions;

use arrow_array::{BinaryArray, RecordBatch};

use super::{tests, *};
use crate::object_store::{Object, ObjectBytes, WriteCondition};
struct Unavailable;
impl MetadataObjects for Unavailable {
    async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
        Err(ObjectError::Unsupported("test adapter".into()))
    }

    async fn put(
        &self,
        _: ObjectKey,
        _: ObjectBytes,
        _: WriteCondition,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("test adapter".into()))
    }

    async fn close(&self) {}
}
impl DataObjects for Unavailable {
    async fn put_data(
        &self,
        _: ObjectKey,
        _: VerifiedBytes,
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("test adapter".into()))
    }

    async fn verify_data(
        &self,
        _: ObjectKey,
        _: u64,
        _: [u8; 32],
    ) -> Result<ObjectIdentity, ObjectError> {
        Err(ObjectError::Unsupported("test adapter".into()))
    }
}
fn batch(rows: usize, size: usize) -> RecordBatch {
    let values = vec![vec![7_u8; size]; rows];
    let array = BinaryArray::from_iter_values(values.iter().map(Vec::as_slice));
    RecordBatch::try_from_iter([("value", Arc::new(array) as arrow_array::ArrayRef)]).unwrap()
}
fn writer(
    directory: PathBuf,
    config: FileWriteConfig,
    ledger: Arc<Ledger>,
) -> Arc<FileWriter<Unavailable>> {
    FileWriter::new(
        Arc::new(Unavailable),
        ledger,
        config,
        directory,
        LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
    )
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_outputs_charge_actual_bytes_and_allow_next_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let writer = writer(
        dir.path().join("files"),
        FileWriteConfig::default(),
        ledger.clone(),
    );
    let first = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
    let first_bytes = first.iter().map(|f| f.length()).sum::<u64>();
    assert_eq!(ledger.used("file temporary"), first_bytes);
    let second = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
    let second_bytes = second.iter().map(|f| f.length()).sum::<u64>();
    let EncodedArtifact { file: metadata, .. } = writer
        .encode_artifact(4096, 4096, || {
            Ok(ArtifactBytes {
                bytes: vec![1; 128],
                metadata: (),
            })
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        ledger.used("file temporary"),
        first_bytes + second_bytes + 128
    );
    let retained = first[0].clone();
    drop(first);
    assert_eq!(
        ledger.used("file temporary"),
        first_bytes + second_bytes + 128
    );
    drop((retained, second, metadata));
    assert_eq!(ledger.used("file temporary"), 0);
    writer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_local_cleanup_retains_quota_until_retry_succeeds() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let owner = writer(
        dir.path().join("files"),
        FileWriteConfig::default(),
        ledger.clone(),
    );
    let mut files = owner.encode(batch(1, 64)).unwrap().wait().await.unwrap();
    let file = files.pop().unwrap();
    let path = file.path().to_owned();
    fs::remove_file(&path).unwrap();
    fs::create_dir(&path).unwrap();
    drop(file);
    assert!(!owner.registry.releasable());
    assert!(matches!(owner.close().await, Err(EngineError::LocalIo(_))));
    assert!(ledger.used("file temporary") > 0);
    fs::remove_dir(path).unwrap();
    owner.close().await.unwrap();
    assert!(owner.registry.releasable());
    assert_eq!(ledger.used("file temporary"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bounded_split_releases_scratch_but_retains_files_and_rejects_single_row() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let c = FileWriteConfig {
        target_bytes: 200 << 10,
        file_bytes: 256 << 10,
        temporary_bytes: 4 << 20,
        ..Default::default()
    };
    let writer = writer(dir.path().join("files"), c, ledger.clone());
    let files = writer
        .encode(batch(16, 64 << 10))
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(files.len() > 1);
    assert_eq!(files.iter().map(|f| f.rows()).sum::<u64>(), 16);
    assert!(
        files
            .iter()
            .all(|f| f.length() <= 256 << 10 && f.path().exists())
    );
    assert_eq!(ledger.used("file scratch"), 0);
    assert!(ledger.used("file temporary") > 0);
    let paths = files
        .iter()
        .map(|f| f.path().to_owned())
        .collect::<Vec<_>>();
    drop(files);
    assert!(paths.iter().all(|p| !p.exists()));
    assert_eq!(ledger.used("file temporary"), 0);
    assert!(matches!(
        writer.encode(batch(1, 512 << 10)).unwrap().wait().await,
        Err(EngineError::ResourceExhausted {
            resource: "single analytics row"
        })
    ));
    writer.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
    assert!(matches!(
        writer.encode(batch(1, 8)),
        Err(EngineError::Closed)
    ));
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cancellation_drains_encoding_and_source_mutation_is_detected_before_network() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let writer = writer(
        dir.path().join("files"),
        FileWriteConfig::default(),
        ledger.clone(),
    );
    let ticket = writer.encode(batch(64, 64 << 10)).unwrap();
    drop(ticket);
    writer.close().await.unwrap();
    assert_eq!(ledger.used("file encoding jobs"), 0);
    assert_eq!(ledger.used("file temporary"), 0);
    assert_eq!(fs::read_dir(dir.path().join("files")).unwrap().count(), 0);
    let writer = tests::writer(
        dir.path().join("more"),
        FileWriteConfig::default(),
        ledger.clone(),
    );
    let mut files = writer.encode(batch(1, 64)).unwrap().wait().await.unwrap();
    let file = files.pop().unwrap();
    let mut source = OpenOptions::new().write(true).open(file.path()).unwrap();
    source.write_all(b"mutated").unwrap();
    drop(source);
    assert!(matches!(
        writer
            .upload(
                file.clone(),
                ObjectKey::new("rust-analytics-1/data").unwrap()
            )
            .unwrap()
            .wait()
            .await,
        Err(EngineError::Corruption { .. })
    ));
    assert!(file.path().exists());
    assert_eq!(ledger.used("file upload"), 0);
    drop(file);
    writer.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
}
