use std::sync::Arc;

use vortex::VortexSessionDefault;
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::session::VortexSession;

use super::super::data_write;
use super::super::segment_checksum::{self, vortex_session};
use super::*;

fn codec() -> VortexCodec {
    VortexCodec::new(StorageLimits::default(), TokioRuntime::current()).unwrap()
}

#[tokio::test]
async fn checksummed_data_file_round_trips_with_one_checksum_per_segment() {
    let session = vortex_session(TokioRuntime::current());
    let batch = physical_batch();
    let mut bytes = Vec::new();
    let summary = data_write::encode_into(&session, batch.clone(), &mut bytes)
        .await
        .unwrap();
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes.clone()))
        .unwrap();
    segment_checksum::require_checksums(&file).unwrap();
    // The root layout stores 4 bytes per segment in the footer.
    let root = summary.footer().layout();
    assert_eq!(
        root.metadata().len(),
        4 * summary.footer().segment_map().len()
    );

    let restored = codec()
        .restore(bytes, batch.schema(), batch.num_rows())
        .await
        .unwrap();
    assert_values(&batch, &restored);
}

#[tokio::test]
async fn corrupted_segment_byte_fails_the_checksum_before_decode() {
    let session = vortex_session(TokioRuntime::current());
    let batch = physical_batch();
    let mut bytes = Vec::new();
    let summary = data_write::encode_into(&session, batch.clone(), &mut bytes)
        .await
        .unwrap();
    let segment = summary.footer().segment_map()[0];
    let last = (segment.offset + u64::from(segment.length) - 1) as usize;
    bytes[last] ^= 0x01;

    let error = codec()
        .restore(bytes, batch.schema(), batch.num_rows())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StorageError::Corruption(reason) if reason.contains("checksum mismatch")),
        "{error}"
    );
}

#[tokio::test]
async fn data_file_without_checksum_layout_is_rejected() {
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let batch = physical_batch();
    let schema = batch.schema();
    let array = vortex::arrow::ArrowSessionExt::arrow(&session)
        .from_arrow_record_batch(batch.clone(), &schema)
        .unwrap();
    let mut bytes = Vec::new();
    session
        .write_options()
        .with_file_statistics(Vec::new())
        .with_strategy(Arc::new(FlatLayoutStrategy::default()))
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();

    let error = codec()
        .restore(bytes, batch.schema(), batch.num_rows())
        .await
        .unwrap_err();
    assert!(
        matches!(&error, StorageError::Corruption(reason) if reason.contains("no segment checksums")),
        "{error}"
    );
}

#[tokio::test]
async fn session_without_checksum_layout_cannot_open_a_data_file() {
    let batch = physical_batch();
    let mut bytes = Vec::new();
    data_write::encode_into(&vortex_session(TokioRuntime::current()), batch, &mut bytes)
        .await
        .unwrap();

    let plain = VortexSession::default().with_handle(TokioRuntime::current());
    assert!(
        plain
            .open_options()
            .open_buffer(ByteBuffer::from(bytes))
            .is_err()
    );
}
