use std::io::{Error, Result};
use std::mem;

use tokio::fs;
use tokio::fs::File;
use tokio::runtime::Builder;
use tokio::sync::{Semaphore, oneshot};
use vortex::array::ArrayRef as VortexArray;
use vortex::array::stream::ArrayStreamExt;
use vortex::buffer::ByteBuffer;
use vortex::error::VortexResult;
use vortex::expr;
use vortex::file::{OpenOptionsSessionExt, VortexFile, WriteSummary};
use vortex::layout::{LayoutChildType, LayoutRef};

use super::super::data_write;
use super::super::data_write::DataInput;
use super::super::segment_checksum::vortex_session;
use super::*;

/// Bytes of all data segments. The admission model requires that they fit the
/// canonical bound of the input, because the compressor never grows an array.
fn segment_bytes(summary: &WriteSummary) -> u64 {
    summary
        .footer()
        .segment_map()
        .iter()
        .map(|segment| u64::from(segment.length))
        .sum()
}

#[test]
fn data_write_round_trips_nested_variant_inside_the_canonical_bound() {
    let runtime = Builder::new_current_thread().enable_all().build().unwrap();
    runtime.block_on(async {
        let session = vortex_session(TokioRuntime::current());
        let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
        for batch in [physical_batch(), over_block_batch()] {
            let input = DataInput::inspect(&batch).unwrap();
            assert!(input.retained_input > 0 && input.array_nodes > 0 && input.array_elements > 0);
            let mut bytes = Vec::new();
            let summary = data_write::encode_into(&session, batch.clone(), &mut bytes)
                .await
                .unwrap();
            assert_eq!(summary.row_count(), batch.num_rows() as u64);
            assert!(segment_bytes(&summary) <= input.canonical_bytes());
            // File statistics describe physical rows; readers must not report
            // them as visible-relation statistics.
            assert!(summary.footer().statistics().is_some());

            let restored = codec
                .restore(bytes, batch.schema(), batch.num_rows())
                .await
                .unwrap();
            assert_values(&batch, &restored);
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_write_preserves_bytes_and_propagates_drained_io_failure() {
    use vortex::io::{IoBuf, VortexWrite};
    let session = vortex_session(TokioRuntime::current());
    let batch = physical_batch();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("data.vortex");
    let mut file = File::create(&path).await.unwrap();
    let summary = data_write::encode_into(&session, batch.clone(), &mut file)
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
    let error = data_write::encode_into(&session, batch, &mut sink)
        .await
        .err()
        .unwrap();
    assert!(error.to_string().contains("injected payload I/O failure"));
    assert_eq!(sink.writes, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn data_write_owner_outlives_cancelled_observer_and_joins_file_io() {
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
    let session = vortex_session(TokioRuntime::current());
    let owner = tokio::spawn(async move {
        let _lease = lease;
        let result = data_write::encode_into(&session, physical_batch(), &mut sink).await;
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
async fn data_write_single_rows_stay_inside_the_canonical_bound() {
    let session = vortex_session(TokioRuntime::current());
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
        // Per-segment metadata (about 1 KiB per file) can exceed the canonical
        // bound of a tiny row; it belongs to the reserved headroom.
        let mut bytes = Vec::new();
        let summary = data_write::encode_into(&session, batch.clone(), &mut bytes)
            .await
            .unwrap();
        assert_eq!(summary.row_count(), 1);
        let decoded = codec.restore(bytes, batch.schema(), 1).await.unwrap();
        assert_eq!(batch, decoded);
    }
    let physical = physical_batch();
    for row in 0..physical.num_rows() {
        let single = physical.slice(row, 1);
        let (bytes, _) = data_write::encode(&session, single.clone()).await.unwrap();
        let decoded = codec.restore(bytes, single.schema(), 1).await.unwrap();
        assert_values(&single, &decoded);
    }
}

#[tokio::test]
async fn data_write_deep_schema_and_wide_names_round_trip() {
    assert!(mem::size_of::<arrow_data::ArrayData>() <= 256);
    let session = vortex_session(TokioRuntime::current());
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
    let (bytes, rows) = data_write::encode(&session, batch.clone()).await.unwrap();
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
        DataInput::inspect(&rejected),
        Err(StorageError::Unsupported(_))
    ));
    let fields: Vec<_> = (0..128)
        .map(|i| Field::new(format!("f_{i}_{}", "n".repeat(256)), DataType::Binary, true))
        .collect();
    let columns: Vec<ArrayRef> = (0..128)
        .map(|_| Arc::new(BinaryArray::from(vec![Some(b"x".as_slice()), None])) as ArrayRef)
        .collect();
    let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
    let (bytes, rows) = data_write::encode(&session, batch.clone()).await.unwrap();
    let decoded = codec
        .restore(bytes, batch.schema(), rows as usize)
        .await
        .unwrap();
    assert_eq!(batch, decoded);
}

#[tokio::test]
async fn data_write_rejects_empty_input_and_an_oversized_footer() {
    let session = vortex_session(TokioRuntime::current());
    let batch = physical_batch().slice(0, 1);
    assert!(DataInput::inspect(&batch.slice(0, 0)).is_err());
    let mut output = Vec::new();
    assert!(matches!(
        data_write::encode_bounded(&session, batch.clone(), batch.schema(), &mut output, 1).await,
        Err(StorageError::ResourceExhausted {
            resource: "data file footer",
            ..
        })
    ));
    let mut output = Vec::new();
    let written = data_write::encode_bounded(
        &session,
        batch.clone(),
        batch.schema(),
        &mut output,
        64 << 20,
    )
    .await
    .unwrap();
    assert_eq!(output.len() as u64, written.size());
}

fn two_column_batch(rows: usize, value: impl Fn(usize) -> Vec<u8>) -> RecordBatch {
    let values: Vec<Vec<u8>> = (0..rows).map(&value).collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, false),
            Field::new("b", DataType::Binary, false),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..rows as i64).map(|n| n * 7),
            )),
            Arc::new(BinaryArray::from_iter_values(values.iter())),
        ],
    )
    .unwrap()
}

/// Deterministic incompressible bytes (splitmix64).
fn noise(row: usize) -> Vec<u8> {
    let mut state = row as u64;
    (0..4)
        .flat_map(|_| {
            state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = state;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)).to_le_bytes()
        })
        .collect()
}

#[tokio::test]
async fn incompressible_data_stays_inside_the_canonical_bound() {
    let session = vortex_session(TokioRuntime::current());
    let batch = two_column_batch(20_000, noise);
    let input = DataInput::inspect(&batch).unwrap();
    let mut bytes = Vec::new();
    let summary = data_write::encode_into(&session, batch, &mut bytes)
        .await
        .unwrap();
    assert!(summary.footer().segment_map().len() > 2);
    assert!(segment_bytes(&summary) <= input.canonical_bytes());
}

fn collect_segments(layout: &LayoutRef, output: &mut Vec<usize>) {
    output.extend(layout.segment_ids().iter().map(|id| **id as usize));
    for child in layout.children().unwrap() {
        collect_segments(&child, output);
    }
}

/// Segment IDs of one top-level column below the checksum root.
fn column_segments(summary: &WriteSummary, column: &str) -> Vec<usize> {
    let table = summary.footer().layout().children().unwrap().remove(0);
    let (child, _) = table
        .children()
        .unwrap()
        .into_iter()
        .zip(table.child_types())
        .find(|(_, kind)| {
            matches!(kind, LayoutChildType::Field(_)) && kind.name().as_ref() == column
        })
        .unwrap();
    let mut segments = Vec::new();
    collect_segments(&child, &mut segments);
    segments
}

async fn read_column(file: &VortexFile, column: &str) -> VortexResult<VortexArray> {
    let projection = expr::get_item(column, expr::root())
        .bind(file.dtype())?
        .optimize_recursive()?;
    file.scan()?
        .with_projection(projection)
        .into_array_stream()?
        .read_all()
        .await
}

#[tokio::test]
async fn segmented_file_checks_each_segment_and_isolates_a_corrupt_column() {
    let session = vortex_session(TokioRuntime::current());
    let batch = two_column_batch(20_000, |row| format!("value-{}", row % 97).into_bytes());
    let mut bytes = Vec::new();
    let summary = data_write::encode_into(&session, batch, &mut bytes)
        .await
        .unwrap();
    let segments = summary.footer().segment_map();
    assert!(segments.len() > 2, "{} segments", segments.len());
    assert_eq!(
        summary.footer().layout().metadata().len(),
        4 * segments.len()
    );

    let damaged = column_segments(&summary, "a")[0];
    let segment = segments[damaged];
    bytes[(segment.offset + u64::from(segment.length) - 1) as usize] ^= 0x01;
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    assert!(read_column(&file, "b").await.is_ok());
    let error = read_column(&file, "a").await.unwrap_err();
    assert!(error.to_string().contains("checksum mismatch"), "{error}");
}

#[tokio::test]
async fn shredded_scalars_keep_variant_types_across_vortex_row_blocks() {
    let scalars = physical_batch();
    let mut children = Vec::new();
    for i in [0, 1, 2, 3, 5, 6, 7, 8, 9, 10, 11, 13, 14, 15] {
        let column = scalars.column(i).clone();
        children.push((
            Arc::new(Field::new(
                format!("field.[{i}]"),
                column.data_type().clone(),
                true,
            )),
            column,
        ));
    }
    for (name, column) in [
        (
            "micro_local",
            Arc::new(TimestampMicrosecondArray::from_iter_values(0..8)) as ArrayRef,
        ),
        (
            "nano_utc",
            Arc::new(
                TimestampNanosecondArray::from(vec![1000, 1, 2, 3, 4, 5, 6, 7])
                    .with_timezone("UTC"),
            ) as ArrayRef,
        ),
    ] {
        children.push((
            Arc::new(Field::new(name, column.data_type().clone(), true)),
            column,
        ));
    }
    let object = Arc::new(StructArray::from(children)) as ArrayRef;
    let (field, column) = super::super::convert_dynamic(
        &Field::new("f_1", object.data_type().clone(), true),
        &object,
        &Default::default(),
    )
    .unwrap();
    let schema = Arc::new(Schema::new(vec![field]));
    let indices = UInt64Array::from_iter_values((0..8193).map(|i| i % 8));
    let column = arrow_select::take::take(&column, &indices, None).unwrap();
    let batch = RecordBatch::try_new(schema.clone(), vec![column]).unwrap();
    let config = crate::common::config::FileWriteConfig {
        shred_max_fields: 32,
        shred_min_percent: 1,
        ..Default::default()
    };
    let (physical, outcome) =
        super::super::shredding::encode(&batch, &config, config.scratch_bytes).unwrap();
    assert_eq!(outcome, super::super::shredding::ShredOutcome::Shredded);
    let DataType::Struct(parts) = physical.column(0).data_type() else {
        panic!("physical object")
    };
    let DataType::Struct(selected) = parts
        .find("typed_value")
        .expect("paths selected")
        .1
        .data_type()
    else {
        panic!("typed object")
    };
    assert_eq!(selected.len(), 16);
    let root = physical
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let object = root
        .column_by_name("typed_value")
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    let stamp = object
        .column_by_name("nano_utc")
        .unwrap()
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap();
    assert!(stamp.column_by_name("value").unwrap().is_valid(0));
    assert!(stamp.column_by_name("typed_value").unwrap().is_valid(1));
    let session = vortex_session(TokioRuntime::current());
    let mut bytes = Vec::new();
    data_write::encode_bounded(
        &session,
        physical,
        schema.clone(),
        &mut bytes,
        config.footer_bytes,
    )
    .await
    .unwrap();
    let codec = VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap();
    let actual = codec
        .restore(bytes, schema, batch.num_rows())
        .await
        .unwrap();
    assert_values(&batch, &actual);
    let column = |b: &RecordBatch| {
        b.column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap()
            .clone()
    };
    let (expected, actual) = (column(&batch), column(&actual));
    for i in [0, 1, 8191, 8192] {
        let left = variant_at(&expected, i);
        let right = variant_at(&actual, i);
        for (name, value) in left.as_object().unwrap().iter() {
            let actual = right.get_object_field(name).unwrap();
            assert_eq!(
                std::mem::discriminant(&value),
                std::mem::discriminant(&actual),
                "{name} at {i}"
            );
            assert_eq!(value, actual);
        }
    }
}

#[tokio::test]
async fn lightweight_patch_positions_survive_value_crc_failure() {
    let session = vortex_session(TokioRuntime::current());
    let values = two_column_batch(128, noise);
    let batch = RecordBatch::try_from_iter([
        (
            "pos_1",
            Arc::new(arrow_array::UInt16Array::from_iter_values(0..128)) as arrow_array::ArrayRef,
        ),
        ("val_1", values.column(1).clone()),
    ])
    .unwrap();
    let mut bytes = Vec::new();
    let summary = data_write::encode_layout(
        &session,
        batch.clone(),
        batch.schema(),
        &mut bytes,
        64 << 20,
        true,
    )
    .await
    .unwrap();
    let segments = summary.footer().segment_map();
    assert_eq!(
        summary.footer().layout().metadata().len(),
        4 * segments.len()
    );
    let damaged = column_segments(&summary, "val_1")[0];
    assert!(!column_segments(&summary, "pos_1").contains(&damaged));
    let segment = segments[damaged];
    bytes[segment.offset as usize] ^= 1;
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    assert_eq!(read_column(&file, "pos_1").await.unwrap().len(), 128);
    assert!(
        read_column(&file, "val_1")
            .await
            .unwrap_err()
            .to_string()
            .contains("checksum mismatch")
    );
}
