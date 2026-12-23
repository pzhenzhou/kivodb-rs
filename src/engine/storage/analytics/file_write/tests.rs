use std::fs;
use std::fs::OpenOptions;

use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};

use super::{tests, *};
use crate::object_store::{Object, ObjectBytes, WriteCondition};
use crate::storage::data_write::DataInput;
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
        TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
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
    assert!(first[0].dynamic_stats.is_none());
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

/// One row in 1,000 columns. Each column has its own segments, so the file is
/// larger than the canonical input plus the per-file metadata allowance.
fn wide_row() -> RecordBatch {
    RecordBatch::try_from_iter((0..1000).map(|c| {
        (
            format!("c{c}"),
            Arc::new(Int64Array::from(vec![c])) as ArrayRef,
        )
    }))
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn file_sink_claims_bytes_beyond_admission_and_rejects_without_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let c = FileWriteConfig {
        target_bytes: 1 << 20,
        file_bytes: 1 << 20,
        temporary_bytes: 1 << 20,
        max_files: 1,
        ..Default::default()
    };
    let admitted =
        DataInput::inspect(&wide_row()).unwrap().canonical_bytes() + encode::FILE_METADATA_BYTES;
    let writer = writer(dir.path().join("files"), c, ledger.clone());
    let first = writer.encode(wide_row()).unwrap().wait().await.unwrap();
    let length = first[0].length();
    assert!(length > admitted, "{length} <= {admitted}");
    assert_eq!(ledger.used("file temporary"), length);

    // The retained file leaves room for the admission claim but not for the
    // whole second file.
    assert!(admitted <= (1 << 20) - length && 2 * length > 1 << 20);
    assert!(matches!(
        writer.encode(wide_row()).unwrap().wait().await,
        Err(EngineError::ResourceExhausted {
            resource: "analytics temporary files"
        })
    ));
    assert_eq!(ledger.used("file temporary"), length);
    assert_eq!(fs::read_dir(dir.path().join("files")).unwrap().count(), 1);
    drop(first);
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

    // Incompressible rows pass the canonical check at full size, but the file
    // adds segment structure, so the sink overflows and the rows are halved.
    let input = noise_batch(4, 64 << 10);
    let canonical = DataInput::inspect(&input).unwrap().canonical_bytes();
    let c = FileWriteConfig {
        target_bytes: canonical,
        file_bytes: canonical,
        ..Default::default()
    };
    let directory = dir.path().join("overflow");
    let writer = tests::writer(directory.clone(), c, ledger.clone());
    let files = writer.encode(input).unwrap().wait().await.unwrap();
    assert_eq!(files.iter().map(|f| f.rows()).collect::<Vec<_>>(), [2, 2]);
    assert!(files.iter().all(|f| f.length() <= canonical));
    assert_eq!(fs::read_dir(&directory).unwrap().count(), 2);
    assert_eq!(
        ledger.used("file temporary"),
        files.iter().map(|f| f.length()).sum::<u64>()
    );
    drop(files);
    assert_eq!(ledger.used("file temporary"), 0);
    writer.close().await.unwrap();
}

/// Rows of pseudo-random bytes that BtrBlocks cannot compress.
fn noise_batch(rows: usize, size: usize) -> RecordBatch {
    let mut state = 0_u64;
    let values = (0..rows)
        .map(|_| {
            (0..size / 8)
                .flat_map(|_| {
                    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                    let mut z = state;
                    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    (z ^ (z >> 31)).to_le_bytes()
                })
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let array = BinaryArray::from_iter_values(values.iter().map(Vec::as_slice));
    RecordBatch::try_from_iter([("value", Arc::new(array) as ArrayRef)]).unwrap()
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
    let observer = writer.encode(batch(64, 64 << 10)).unwrap();
    drop(observer);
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

#[tokio::test]
async fn transport_handoff_preserves_upload_budget_and_close_owner() {
    use futures_util::poll;

    let dir = tempfile::tempdir().unwrap();
    let original = writer(
        dir.path().into(),
        FileWriteConfig::default(),
        Arc::new(Ledger::default()),
    );
    let checkpoint = writer(
        dir.path().into(),
        FileWriteConfig::default(),
        Arc::new(Ledger::default()),
    );
    let publication = original.for_publication(&checkpoint);
    original
        .limit_upload_work(Arc::new(WorkLimit::new("handoff upload", 10)))
        .unwrap();
    original.charge_upload(6).unwrap();
    publication.charge_upload(4).unwrap();
    assert!(
        publication.charge_upload(1).is_err(),
        "handoff must not reset the upload allowance"
    );
    let accepted = original.registry.enter().unwrap();
    let mut close = Box::pin(publication.close());
    assert!(poll!(&mut close).is_pending());
    assert!(
        original.registry.enter().is_err(),
        "Close must seal both transports"
    );
    drop(accepted);
    close.await.unwrap();
    original.close().await.unwrap();
}

#[tokio::test]
async fn split_output_selects_paths_from_its_own_final_range() {
    use arrow_array::{Array, StructArray, UInt64Array};
    use arrow_schema::{DataType, Field};
    let dir = tempfile::tempdir().unwrap();
    let groups: Vec<_> = ["first", "other"]
        .into_iter()
        .map(|name| {
            let column = Arc::new(Int64Array::from(vec![1i64; 32])) as ArrayRef;
            let object = Arc::new(StructArray::from(vec![(
                Arc::new(Field::new(name, DataType::Int64, false)),
                column,
            )])) as ArrayRef;
            let (field, column) = crate::storage::convert_dynamic(
                &Field::new("f_2", object.data_type().clone(), true),
                &object,
                &Default::default(),
            )
            .unwrap();
            RecordBatch::try_new(
                Arc::new(arrow_schema::Schema::new(vec![field])),
                vec![column],
            )
            .unwrap()
        })
        .collect();
    let batch = arrow_select::concat::concat_batches(&groups[0].schema(), &groups).unwrap();
    let half = arrow_select::take::take_record_batch(&batch, &UInt64Array::from_iter_values(0..32))
        .unwrap();
    let config = FileWriteConfig {
        target_bytes: DataInput::inspect(&half).unwrap().canonical_bytes(),
        shred_max_fields: 1,
        shred_min_percent: 100,
        ..Default::default()
    };
    let writer = writer(dir.path().into(), config, Arc::default());
    let files = writer.encode(batch.clone()).unwrap().wait().await.unwrap();
    assert_eq!(files.iter().map(|f| f.rows()).collect::<Vec<_>>(), [32, 32]);
    for ((file, name), group) in files.iter().zip(["first", "other"]).zip(&groups) {
        let expected = crate::storage::shredding::statistics::collect(
            file.dynamic_layout.as_ref().unwrap(),
            group.column(0),
            16 << 10,
        )
        .unwrap();
        assert!(!expected.is_empty());
        assert_eq!(file.dynamic_stats.as_ref(), Some(&expected));
        let DataType::Struct(root) = file.dynamic_layout.as_ref().unwrap() else {
            panic!("shredded root")
        };
        let DataType::Struct(children) = root.find("typed_value").unwrap().1.data_type() else {
            panic!("typed object")
        };
        assert_eq!(children.len(), 1);
        assert_eq!(children[0].name(), name);
    }
    drop(files);
    let limited = writer
        .encode_with_stats(batch, 8, None)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        limited
            .iter()
            .all(|file| file.dynamic_stats.as_ref().is_some_and(Vec::is_empty))
    );
    drop(limited);
    writer.close().await.unwrap();
}

/// Build a realistic Variant column with 11 high-frequency scalar paths and
/// 128 sparse paths (one sparse key per row, well below `shred_min_percent`).
fn large_variant_batch(rows: usize) -> RecordBatch {
    use arrow_array::StructArray;
    use arrow_schema::DataType;
    use parquet_variant::VariantBuilderExt;
    use parquet_variant_compute::VariantArrayBuilder;

    let mut builder = VariantArrayBuilder::new(rows);
    let sparse_keys: Vec<String> = (0..128).map(|i| format!("sparse_{i}")).collect();
    for row in 0..rows {
        let mut obj = builder.new_object();
        obj.insert("p0", (row % 100) as i8);
        obj.insert("p1", (row % 500) as i16);
        obj.insert("p2", (row % 10_000) as i32);
        obj.insert("p3", row as i64);
        obj.insert("p4", (row % 1000) as f64 / 10.0);
        obj.insert("p5", row % 2 == 0);
        obj.insert("p6", "ok");
        obj.insert("p7", "region-us-east-1");
        obj.insert("p8", "v2.4.1");
        obj.insert("p9", "device-sensor-alpha");
        obj.insert("p10", (row % 64) as i64);
        obj.insert(&sparse_keys[row % sparse_keys.len()], row as i64);
        obj.finish();
    }
    let variant = builder.build();
    let metadata = arrow_cast::cast(variant.metadata_column(), &DataType::Binary).unwrap();
    let value = arrow_cast::cast(variant.value_column(), &DataType::Binary).unwrap();
    let field = crate::storage::variant_field("f_2", true);
    let DataType::Struct(children) = field.data_type() else {
        panic!("variant field must be struct");
    };
    let column: ArrayRef =
        Arc::new(StructArray::try_new(children.clone(), vec![metadata, value], None).unwrap());
    RecordBatch::try_new(
        Arc::new(arrow_schema::Schema::new(vec![field])),
        vec![column],
    )
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shredding_workspace_covers_large_variant_files() {
    use arrow_schema::DataType;

    let dir = tempfile::tempdir().unwrap();
    let batch = large_variant_batch(50_000);
    let config = FileWriteConfig {
        shred_max_fields: 16,
        ..Default::default()
    };
    let writer = writer(
        dir.path().join("files"),
        config,
        Arc::new(Ledger::default()),
    );
    let files = writer.encode(batch).unwrap().wait().await.unwrap();
    assert_eq!(files.len(), 1, "50k rows should fit in one data file");
    let layout = files[0]
        .dynamic_layout
        .as_ref()
        .expect("large Variant file must be shredded when within scratch_bytes");
    let DataType::Struct(root) = layout else {
        panic!("expected shredded root struct");
    };
    let DataType::Struct(children) = root.find("typed_value").unwrap().1.data_type() else {
        panic!("expected shredded typed_value struct");
    };
    let names: std::collections::BTreeSet<&str> =
        children.iter().map(|f| f.name().as_str()).collect();
    for i in 0..11 {
        let key = format!("p{i}");
        assert!(
            names.contains(key.as_str()),
            "expected high-frequency path {key} in shredded layout, got {names:?}"
        );
    }
    let stats = writer.upload_stats();
    assert_eq!(stats.data_files, 1);
    assert_eq!(stats.shredded_data_files, 1);
    assert_eq!(stats.shred_workspace_skips, 0);
    drop(files);
    writer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shredding_claim_matches_encoder_requirement() {
    let dir = tempfile::tempdir().unwrap();
    let config = FileWriteConfig {
        shred_max_fields: 16,
        ..Default::default()
    };
    let writer = writer(
        dir.path().join("files"),
        config.clone(),
        Arc::new(Ledger::default()),
    );

    // Non-Variant batches must not reserve shredding workspace.
    let plain = batch(128, 64);
    let plain_shape = DataInput::inspect(&plain).unwrap();
    assert_eq!(
        crate::storage::shredding::workspace_bytes(&plain, &config),
        0
    );
    assert_eq!(
        encode::scratch_claim(&plain_shape, &plain, &config),
        plain_shape
            .canonical_bytes()
            .saturating_mul(2)
            .saturating_add(4 << 20)
            .min(config.scratch_bytes)
    );

    for rows in [1usize, 4_096, 50_000, 65_536] {
        let input = large_variant_batch(rows);
        let shape = DataInput::inspect(&input).unwrap();
        let workspace = crate::storage::shredding::workspace_bytes(&input, &config);
        let required = shape
            .canonical_bytes()
            .saturating_mul(2)
            .saturating_add(workspace);
        assert!(
            required <= config.scratch_bytes,
            "test batch ({rows} rows) should fit within default scratch_bytes"
        );
        let claim = encode::scratch_claim(&shape, &input, &config);
        assert!(
            claim >= required,
            "rows={rows}: claim={claim} < required={required}"
        );
        writer.reset_upload_stats();
        let files = writer.encode(input).unwrap().wait().await.unwrap();
        let stats = writer.upload_stats();
        assert_eq!(stats.data_files, files.len() as u64, "rows={rows}");
        assert_eq!(
            stats.shredded_data_files,
            files.len() as u64,
            "rows={rows}: every file must be shredded"
        );
        assert_eq!(
            stats.shred_workspace_skips, 0,
            "rows={rows}: must not skip shredding for workspace"
        );
        assert!(files.iter().all(|f| f.dynamic_layout.is_some()));
        drop(files);
    }
    writer.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn t2_shared_ledger_upload_admission_waits_for_metadata_and_bytes() {
    use std::time::Duration;

    use tokio::sync::Semaphore;

    use crate::object_store::ObjectVersion;

    struct HoldStore {
        entered: Semaphore,
        release: Semaphore,
    }

    impl MetadataObjects for HoldStore {
        async fn read(&self, _: ReadTarget, _: usize) -> Result<Object, ObjectError> {
            Err(ObjectError::Unsupported("hold".into()))
        }

        async fn put(
            &self,
            _: ObjectKey,
            _: ObjectBytes,
            _: WriteCondition,
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::Unsupported("hold".into()))
        }

        async fn close(&self) {}
    }

    impl DataObjects for HoldStore {
        async fn put_data(
            &self,
            key: ObjectKey,
            bytes: VerifiedBytes,
        ) -> Result<ObjectIdentity, ObjectError> {
            self.entered.add_permits(1);
            let permit = self.release.acquire().await.unwrap();
            permit.forget();
            Ok(ObjectIdentity {
                key,
                version: ObjectVersion("v1".into()),
                length: bytes.bytes().len() as u64,
                sha256: bytes.sha256(),
            })
        }

        async fn verify_data(
            &self,
            _: ObjectKey,
            _: u64,
            _: [u8; 32],
        ) -> Result<ObjectIdentity, ObjectError> {
            Err(ObjectError::NotFound)
        }
    }

    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let store = Arc::new(HoldStore {
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mk_writer = |sub: &str| {
        FileWriter::new(
            store.clone(),
            ledger.clone(),
            FileWriteConfig::default(),
            dir.path().join(sub),
            TableHistory {
                table_id: "t".into(),
                history_id: "h".into(),
            },
        )
        .unwrap()
    };
    let compaction_writer = mk_writer("compaction");
    let checkpoint_writer = mk_writer("checkpoint");
    let deadline = Instant::now() + Duration::from_secs(10);

    // Hold 4 uploads on compaction_writer (saturating default 4 MiB upload metadata).
    let mut held_tickets = Vec::new();
    for i in 0..4 {
        let EncodedArtifact { file, .. } = compaction_writer
            .encode_artifact(1024, 4096, move || {
                Ok(ArtifactBytes {
                    bytes: vec![i as u8; 128],
                    metadata: (),
                })
            })
            .unwrap()
            .wait()
            .await
            .unwrap();
        let observer = compaction_writer
            .upload_object_owned(
                file,
                ObjectKey::new(format!("rust-analytics-1/compaction-{i}")).unwrap(),
                ObjectKind::PkShard,
                Some(deadline),
                None,
            )
            .unwrap();
        held_tickets.push(observer);
    }
    tokio::time::timeout(Duration::from_secs(5), store.entered.acquire_many(4))
        .await
        .unwrap()
        .unwrap()
        .forget();

    // A 5th upload with a deadline on checkpoint_writer must queue and succeed
    // once an earlier lease drops, rather than failing immediately with ReservationRejected.
    let EncodedArtifact { file: fifth, .. } = checkpoint_writer
        .encode_artifact(1024, 4096, || {
            Ok(ArtifactBytes {
                bytes: vec![9; 128],
                metadata: (),
            })
        })
        .unwrap()
        .wait()
        .await
        .unwrap();
    let fifth_ticket = checkpoint_writer
        .upload_object_owned(
            fifth.clone(),
            ObjectKey::new("rust-analytics-1/checkpoint-fifth").unwrap(),
            ObjectKind::PkShard,
            Some(deadline),
            None,
        )
        .expect("deadline-bearing upload must queue instead of failing immediately");

    // A non-waiting (deadline = None) upload must still fail immediately while saturated.
    assert!(matches!(
        checkpoint_writer.upload_object(
            fifth.clone(),
            ObjectKey::new("rust-analytics-1/checkpoint-nowait").unwrap(),
            ObjectKind::PkShard,
        ),
        Err(EngineError::ReservationRejected(_))
    ));

    // A short-deadline upload must fail with MaintenanceDeadline (Transient), not ReservationRejected.
    let expired_ticket = checkpoint_writer
        .upload_object_owned(
            fifth,
            ObjectKey::new("rust-analytics-1/checkpoint-expire").unwrap(),
            ObjectKind::PkShard,
            Some(Instant::now() + Duration::from_millis(20)),
            None,
        )
        .unwrap();
    assert!(matches!(
        expired_ticket.wait().await,
        Err(EngineError::MaintenanceDeadline { .. })
    ));

    store.release.add_permits(5);
    for observer in held_tickets {
        observer.wait().await.unwrap();
    }
    fifth_ticket.wait().await.unwrap();
    compaction_writer.close().await.unwrap();
    checkpoint_writer.close().await.unwrap();
    assert_eq!(ledger.used("file upload"), 0);
    assert_eq!(ledger.used("file upload metadata"), 0);
    assert_eq!(ledger.used("file temporary"), 0);
}

#[test]
fn t3_encode_artifact_offloads_closure_off_async_worker_and_detects_tamper() {
    use std::sync::{Barrier, mpsc};
    use std::time::Duration;

    let (done_tx, done_rx) = mpsc::channel();
    let handle = std::thread::spawn(move || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let ledger = Arc::new(Ledger::default());
            let writer = writer(
                dir.path().join("files"),
                FileWriteConfig::default(),
                ledger.clone(),
            );
            let barrier = Arc::new(Barrier::new(2));
            let worker_barrier = barrier.clone();
            let observer = writer
                .encode_artifact(1024, 4096, move || {
                    // If this closure ran on the single-threaded Tokio worker, this wait
                    // would deadlock because the sibling async task could never be polled.
                    worker_barrier.wait();
                    Ok(ArtifactBytes {
                        bytes: vec![42_u8; 256],
                        metadata: (),
                    })
                })
                .unwrap();
            let unblocker = tokio::spawn(async move {
                tokio::task::yield_now().await;
                barrier.wait();
            });
            let EncodedArtifact { file, .. } = observer.wait().await.unwrap();
            unblocker.await.unwrap();

            // Tampering with the encoded temp file must still be rejected on reread SHA-256.
            let mut source = OpenOptions::new().write(true).open(file.path()).unwrap();
            source.write_all(b"tampered").unwrap();
            drop(source);
            assert!(matches!(
                writer
                    .upload_object(
                        file.clone(),
                        ObjectKey::new("rust-analytics-1/tampered").unwrap(),
                        ObjectKind::PkShard,
                    )
                    .unwrap()
                    .wait()
                    .await,
                Err(EngineError::Corruption { .. })
            ));
            drop(file);
            writer.close().await.unwrap();
            assert_eq!(ledger.used("file encoding jobs"), 0);
            assert_eq!(ledger.used("file temporary"), 0);
            assert_eq!(ledger.used("file upload"), 0);
        });
        let _ = done_tx.send(());
    });
    done_rx
        .recv_timeout(Duration::from_secs(3))
        .expect("encode_artifact closure blocked the single-threaded Tokio async worker");
    handle.join().unwrap();
}

#[tokio::test]
async fn single_row_retry_discards_shredded_statistics() {
    let dir = tempfile::tempdir().unwrap();
    let input = large_variant_batch(1);
    let raw = writer(
        dir.path().join("raw"),
        FileWriteConfig::default(),
        Arc::default(),
    );
    let files = raw.encode(input.clone()).unwrap().wait().await.unwrap();
    let limit = files[0]
        .length()
        .max(DataInput::inspect(&input).unwrap().canonical_bytes());
    drop(files);
    raw.close().await.unwrap();

    // Measure the two encodings first so the test does not depend on a fixed Vortex size.
    let mut config = FileWriteConfig {
        shred_max_fields: 16,
        ..Default::default()
    };
    let full = writer(dir.path().join("full"), config.clone(), Arc::default());
    let files = full.encode(input.clone()).unwrap().wait().await.unwrap();
    assert!(files[0].length() > limit);
    assert!(files[0].dynamic_stats.is_some());
    drop(files);
    full.close().await.unwrap();

    config.file_bytes = limit;
    config.target_bytes = limit;
    let small = writer(dir.path().join("retry"), config, Arc::default());
    let files = small.encode(input).unwrap().wait().await.unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].dynamic_layout.is_none());
    assert!(files[0].dynamic_stats.is_none());
    drop(files);
    small.close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_split_cap_releases_partial_files_and_leases() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let path = dir.path().join("files");
    let owner = writer(
        path.clone(),
        FileWriteConfig {
            target_bytes: 200 << 10,
            file_bytes: 256 << 10,
            temporary_bytes: 4 << 20,
            ..Default::default()
        },
        ledger.clone(),
    );
    let result = owner
        .encode_with_stats(
            batch(16, 64 << 10),
            8,
            Some(RewritePolicy::new(2, 200 << 10)),
        )
        .unwrap()
        .wait()
        .await;
    assert!(matches!(result, Err(EngineError::CompactionNoBenefit)));
    owner.close().await.unwrap();
    assert_eq!(fs::read_dir(path).unwrap().count(), 0);
    for name in ["file temporary", "file scratch"] {
        assert_eq!(ledger.used(name), 0);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_packs_three_files_without_an_extra_split() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let owner = writer(
        dir.path().join("data"),
        FileWriteConfig {
            target_bytes: 150 << 10,
            file_bytes: 256 << 10,
            temporary_bytes: 4 << 20,
            ..Default::default()
        },
        ledger.clone(),
    );
    let files = owner
        .encode_with_stats(batch(100, 4096), 8, Some(RewritePolicy::new(3, 150 << 10)))
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(files.len(), 3);
    assert_eq!(files.iter().map(|f| f.rows()).sum::<u64>(), 100);
    drop(files);
    owner.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
    assert_eq!(ledger.used("file scratch"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_front_loaded_skew_preserves_order_and_leases() {
    use vortex::io::runtime::tokio::TokioRuntime;
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let owner = writer(
        dir.path().join("out"),
        FileWriteConfig {
            target_bytes: 128 << 10,
            file_bytes: 256 << 10,
            temporary_bytes: 4 << 20,
            ..Default::default()
        },
        ledger.clone(),
    );
    let payloads = (0..100u8)
        .map(|i| vec![i; if i == 0 { 160 << 10 } else { 256 }])
        .collect::<Vec<_>>();
    let binary = BinaryArray::from_iter_values(payloads.iter().map(Vec::as_slice));
    let input = RecordBatch::try_from_iter([("bytes", Arc::new(binary) as ArrayRef)]).unwrap();
    let encoded = owner
        .encode_with_stats(input.clone(), 8, Some(RewritePolicy::new(2, 128 << 10)))
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(
        encoded.iter().map(|f| f.rows()).collect::<Vec<_>>(),
        [1, 99]
    );
    let codec =
        crate::storage::VortexCodec::new(Default::default(), TokioRuntime::current()).unwrap();
    let mut start = 0;
    for f in encoded {
        let len = f.rows() as usize;
        let restored = codec
            .restore(fs::read(f.path()).unwrap(), input.schema(), len)
            .await
            .unwrap();
        assert_eq!(restored, input.slice(start, len));
        start += len;
    }
    owner.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
    assert_eq!(ledger.used("file scratch"), 0);
}

#[tokio::test]
async fn compaction_publication_uses_checkpoint_artifact_cap_and_shared_leases() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let data = writer(
        dir.path().into(),
        FileWriteConfig {
            target_bytes: 1024,
            file_bytes: 1024,
            ..Default::default()
        },
        ledger.clone(),
    );
    let checkpoint = writer(
        dir.path().into(),
        FileWriteConfig {
            target_bytes: 2048,
            file_bytes: 2048,
            ..Default::default()
        },
        ledger.clone(),
    );
    let publication = data.for_publication(&checkpoint);
    let artifact = || {
        Ok(ArtifactBytes {
            bytes: vec![0; 2048],
            metadata: (),
        })
    };
    assert!(data.encode_artifact(2048, 4096, artifact).is_err());
    assert!(publication.encode_artifact(2049, 4096, artifact).is_err());
    let encoded = publication
        .encode_artifact(2048, 4096, artifact)
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(ledger.used("file temporary"), 2048);
    drop(encoded);
    data.close().await.unwrap();
    assert_eq!(ledger.used("file temporary"), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compaction_canonical_and_encoded_boundaries_are_independent() {
    let dir = tempfile::tempdir().unwrap();
    let ledger = Arc::new(Ledger::default());
    let input = batch(1024, 1024);
    // Packing measures the compact take, not the original array capacity.
    let indices = arrow_array::UInt64Array::from_iter_values(0..input.num_rows() as u64);
    let compact = arrow_select::take::take_record_batch(&input, &indices).unwrap();
    let canonical = DataInput::inspect(&compact).unwrap().canonical_bytes();
    let owner = writer(
        dir.path().join("packed"),
        FileWriteConfig {
            target_bytes: 128 << 10,
            file_bytes: 128 << 10,
            ..Default::default()
        },
        ledger.clone(),
    );
    assert!(canonical > 128 << 10);
    for target in [canonical, canonical - 1] {
        let result = owner
            .encode_with_stats(input.clone(), 8, Some(RewritePolicy::new(1, target)))
            .unwrap()
            .wait()
            .await;
        if target == canonical {
            let files = result.unwrap();
            assert_eq!(files.len(), 1);
            assert!(files[0].length() <= 128 << 10);
        } else {
            assert!(matches!(result, Err(EngineError::CompactionNoBenefit)));
        }
    }
    // One highly compressible list exceeds the encoded limit in canonical form.
    let list = arrow_array::ListArray::from_iter_primitive::<arrow_array::types::Int64Type, _, _>(
        [Some(vec![Some(7); 32768])],
    );
    let nested = RecordBatch::try_from_iter([("list", Arc::new(list) as ArrayRef)]).unwrap();
    assert!(DataInput::inspect(&nested).unwrap().canonical_bytes() > 128 << 10);
    let packed = owner
        .encode_with_stats(nested, 8, Some(RewritePolicy::new(1, 2 << 20)))
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert_eq!(packed.len(), 1);
    assert!(packed[0].length() <= 128 << 10);
    drop(packed);
    let single = noise_batch(1, 64 << 10);
    let files = owner.encode(single.clone()).unwrap().wait().await.unwrap();
    let encoded = files[0].length();
    drop(files);
    owner.close().await.unwrap();
    for limit in [encoded, encoded - 1] {
        let writer = writer(
            dir.path().join(limit.to_string()),
            FileWriteConfig {
                target_bytes: limit,
                file_bytes: limit,
                ..Default::default()
            },
            ledger.clone(),
        );
        let result = writer
            .encode_with_stats(single.clone(), 8, Some(RewritePolicy::new(1, canonical)))
            .unwrap()
            .wait()
            .await;
        if limit == encoded {
            assert_eq!(result.unwrap()[0].length(), encoded);
        } else {
            assert!(matches!(
                result,
                Err(EngineError::ResourceExhausted {
                    resource: "single analytics row"
                })
            ));
        }
        writer.close().await.unwrap();
    }
    assert_eq!(ledger.used("file temporary"), 0);
    assert_eq!(ledger.used("file scratch"), 0);
}
