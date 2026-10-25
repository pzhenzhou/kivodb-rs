use std::io::{Error, Result};
use std::mem;

use tokio::fs;
use tokio::fs::File;
use tokio::runtime::Builder;
use tokio::sync::{Semaphore, oneshot};
use vortex::session::VortexSession;

use super::super::flat_probe;
use super::super::flat_probe::FlatInput;
use super::*;
use crate::common::config::FlatEncodingBound;

#[test]
fn flat_vortex_probe_writes_nested_variant_without_default_compressor() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let session = VortexSession::default().with_handle(TokioRuntime::current());
        let batch = physical_batch();
        let input = FlatInput::inspect(&batch).unwrap();
        assert!(
            input.retained_input > 0
                && input.array_nodes > 0
                && input.array_elements > 0
                && input.schema_bytes > 0
        );
        let bound = FlatEncodingBound::derive(
            input.retained_input,
            input.array_nodes,
            input.schema_bytes,
            input.depth,
        )
        .unwrap();
        let (bytes, rows) = flat_probe::encode(&session, batch.clone()).await.unwrap();
        assert_eq!(rows, batch.num_rows() as u64);
        assert!(!bytes.is_empty());
        assert!(bytes.len() as u64 <= bound.file_bytes);

        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        let restored = codec
            .restore(bytes, batch.schema(), batch.num_rows())
            .await
            .unwrap();
        assert_values(&batch, &restored);
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flat_file_probe_preserves_bytes_and_propagates_drained_io_failure() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    use vortex::io::{IoBuf, VortexWrite};
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let batch = physical_batch();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("probe.vortex");
    let mut file = File::create(&path).await.unwrap();
    let summary = flat_probe::encode_into(&session, batch.clone(), &mut file)
        .await
        .unwrap();
    file.sync_all().await.unwrap();
    drop(file);
    let bytes = fs::read(&path).await.unwrap();
    assert_eq!(bytes.len() as u64, summary.size());
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let restored = codec
        .restore(bytes, batch.schema(), batch.num_rows())
        .await
        .unwrap();
    assert_values(&batch, &restored);
    struct Failing {
        writes: usize,
    }
    impl VortexWrite for Failing {
        async fn write_all<B: IoBuf>(&mut self, buffer: B) -> Result<B> {
            self.writes += 1;
            if self.writes > 1 {
                Err(Error::other("injected payload I/O failure"))
            } else {
                Ok(buffer)
            }
        }

        async fn flush(&mut self) -> Result<()> {
            panic!("failed sink must not be flushed")
        }

        async fn shutdown(&mut self) -> Result<()> {
            Ok(())
        }
    }
    let mut sink = Failing { writes: 0 };
    let error = flat_probe::encode_into(&session, batch, &mut sink)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("injected payload I/O failure"));
    assert_eq!(sink.writes, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn flat_probe_owner_outlives_cancelled_observer_and_joins_file_io() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    use vortex::io::{IoBuf, VortexWrite};
    struct PausedFile {
        file: File,
        entered: Arc<Semaphore>,
        resume: Arc<Semaphore>,
        paused: bool,
    }
    impl VortexWrite for PausedFile {
        async fn write_all<B: IoBuf>(&mut self, buffer: B) -> Result<B> {
            if !self.paused {
                self.paused = true;
                self.entered.add_permits(1);
                self.resume.acquire().await.unwrap().forget();
            }
            self.file.write_all(buffer).await
        }

        async fn flush(&mut self) -> Result<()> {
            VortexWrite::flush(&mut self.file).await
        }

        async fn shutdown(&mut self) -> Result<()> {
            VortexWrite::shutdown(&mut self.file).await
        }
    }
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("owned.vortex");
    let file = File::create(&path).await.unwrap();
    let entered = Arc::new(Semaphore::new(0));
    let resume = Arc::new(Semaphore::new(0));
    let mut sink = PausedFile {
        file,
        entered: entered.clone(),
        resume: resume.clone(),
        paused: false,
    };
    let lease = Arc::new(());
    let retained = Arc::downgrade(&lease);
    let (reply, observer) = oneshot::channel();
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let owner = tokio::spawn(async move {
        let _lease = lease;
        let result = flat_probe::encode_into(&session, physical_batch(), &mut sink).await;
        sink.file.sync_all().await.unwrap();
        drop(sink);
        let success = result.is_ok();
        let _ = reply.send(success);
        success
    });
    entered.acquire().await.unwrap().forget();
    drop(observer);
    assert!(retained.upgrade().is_some());
    assert!(!owner.is_finished());
    resume.add_permits(1);
    assert!(owner.await.unwrap());
    assert!(retained.upgrade().is_none());
    assert!(fs::metadata(path).await.unwrap().len() > 0);
}

#[tokio::test]
async fn flat_probe_single_row_bound_covers_nulls_offsets_padding_and_max_stamps() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    for width in [0, 1, 7, 8, 63, 64, 65, 4095, 4096, 65535, 65536, 1 << 20] {
        let value = vec![255; width];
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("f_1", DataType::Binary, false),
                Field::new("f_2", DataType::Int64, true),
                Field::new("__kivo_revision", DataType::UInt64, false),
                Field::new("__kivo_mutation_ordinal", DataType::UInt64, false),
            ])),
            vec![
                Arc::new(BinaryArray::from(vec![value.as_slice()])),
                Arc::new(Int64Array::from(vec![None])),
                Arc::new(UInt64Array::from(vec![u64::MAX])),
                Arc::new(UInt64Array::from(vec![u64::MAX])),
            ],
        )
        .unwrap();
        let input = FlatInput::inspect(&batch).unwrap();
        let bound = FlatEncodingBound::derive(
            input.retained_input,
            input.array_nodes,
            input.schema_bytes,
            input.depth,
        )
        .unwrap();
        let (bytes, rows) = flat_probe::encode(&session, batch.clone()).await.unwrap();
        assert_eq!(rows, 1);
        assert!(bytes.len() as u64 <= bound.file_bytes);
        let decoded = codec.restore(bytes, batch.schema(), 1).await.unwrap();
        assert_eq!(batch, decoded);
    }
    let physical = physical_batch();
    for row in 0..physical.num_rows() {
        let single = physical.slice(row, 1);
        let (bytes, _) = flat_probe::encode(&session, single.clone()).await.unwrap();
        let decoded = codec.restore(bytes, single.schema(), 1).await.unwrap();
        assert_values(&single, &decoded);
    }
}

#[tokio::test]
async fn flat_probe_deep_schema_and_wide_names_remain_inside_structural_bounds() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;
    assert!(mem::size_of::<arrow_data::ArrayData>() <= 256);
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let mut array: ArrayRef = Arc::new(Int64Array::from(vec![None, Some(7)]));
    for depth in 1..=15 {
        let field = Field::new(
            format!("level_{depth}_{}", "x".repeat(256)),
            array.data_type().clone(),
            true,
        );
        array = Arc::new(StructArray::new(vec![field].into(), vec![array], None));
    }
    let schema = Arc::new(Schema::new(vec![Field::new(
        "f_1",
        array.data_type().clone(),
        true,
    )]));
    let batch = RecordBatch::try_new(schema, vec![array]).unwrap();
    let (bytes, rows) = flat_probe::encode(&session, batch.clone()).await.unwrap();
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let decoded = codec
        .restore(bytes, batch.schema(), rows as usize)
        .await
        .unwrap();
    assert_eq!(batch, decoded);
    let child = batch.column(0).clone();
    let too_deep = Arc::new(StructArray::new(
        vec![Field::new("extra", child.data_type().clone(), true)].into(),
        vec![child],
        None,
    ));
    let rejected = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "f_1",
            too_deep.data_type().clone(),
            true,
        )])),
        vec![too_deep],
    )
    .unwrap();
    assert!(matches!(
        FlatInput::inspect(&rejected),
        Err(StorageError::Unsupported(_))
    ));
    let fields: Vec<_> = (0..128)
        .map(|i| Field::new(format!("f_{i}_{}", "n".repeat(256)), DataType::Binary, true))
        .collect();
    let columns: Vec<ArrayRef> = (0..128)
        .map(|_| Arc::new(BinaryArray::from(vec![Some(b"x".as_slice()), None])) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let (bytes, rows) = flat_probe::encode(&session, batch.clone()).await.unwrap();
    let decoded = codec
        .restore(bytes, batch.schema(), rows as usize)
        .await
        .unwrap();
    assert_eq!(batch, decoded);
}

#[tokio::test]
async fn flat_probe_checks_all_capacities_before_encoding_or_output() {
    use vortex::VortexSessionDefault;
    use vortex::io::session::RuntimeSessionExt;

    use crate::common::config::FlatWriteLimits;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let batch = physical_batch().slice(0, 1);
    assert!(FlatInput::inspect(&batch.slice(0, 0)).is_err());
    let input = FlatInput::inspect(&batch).unwrap();
    let bound = FlatEncodingBound::derive(
        input.retained_input,
        input.array_nodes,
        input.schema_bytes,
        input.depth,
    )
    .unwrap();
    let exact = FlatWriteLimits {
        file_bytes: bound.file_bytes,
        scratch_bytes: bound.scratch_bytes,
        footer_bytes: bound.footer_bytes,
    };
    for limits in [
        FlatWriteLimits {
            file_bytes: exact.file_bytes - 1,
            ..exact
        },
        FlatWriteLimits {
            scratch_bytes: exact.scratch_bytes - 1,
            ..exact
        },
        FlatWriteLimits {
            footer_bytes: exact.footer_bytes - 1,
            ..exact
        },
    ] {
        let mut output = Vec::new();
        assert!(matches!(
            flat_probe::encode_bounded(&session, batch.clone(), &mut output, limits).await,
            Err(StorageError::ResourceExhausted { .. })
        ));
        assert!(output.is_empty());
    }
    let mut output = Vec::new();
    let written = flat_probe::encode_bounded(&session, batch, &mut output, exact)
        .await
        .unwrap();
    assert_eq!(output.len() as u64, written.size());
    assert!(written.size() <= exact.file_bytes);
    for args in [
        (u64::MAX, 1, 1, 1),
        (1, u64::MAX, 1, 1),
        (1, 1, u64::MAX, 1),
        (1, 1, 1, 17),
    ] {
        assert!(FlatEncodingBound::derive(args.0, args.1, args.2, args.3).is_err());
    }
}
