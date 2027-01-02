//! Scan boundary checks with the existing Memory range counters and bit flip.
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use datafusion::catalog::TableProvider;
use datafusion::physical_plan;
use datafusion::prelude::SessionContext;
use futures_util::future::BoxFuture;
use futures_util::{StreamExt, TryStreamExt};
use vortex::buffer::ByteBuffer;
use vortex::file::{OpenOptionsSessionExt, SegmentSpec};
use vortex::io::runtime::tokio::TokioRuntime;

use super::exec::{KivoTable, session};
use super::request::QueryLimits;
use super::snapshot::QuerySnapshot;
use super::{BatchStream, QueryService, tests};
use crate::domain::error::EngineError;
use crate::object_store::{ObjectError, ObjectKey};
use crate::storage::analytics::FileState;
use crate::storage::analytics::read::{
    ObjectRangeSource, RangeSource, ReadBytes, ReadError, ReadRequest, UnavailableRangeSource,
};
use crate::storage::segment_checksum;
use crate::write::publication_tests::Memory;

pub(crate) async fn assert_range_tasks(service: &QueryService, snapshot: QuerySnapshot) {
    let files = snapshot
        .view()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    let count = files
        .iter()
        .filter(|file| file.data().row_count() > 0)
        .count();
    assert!(
        files.iter().any(|file| file.data().row_count() > 16_384),
        "expected a file larger than one 16,384-row split"
    );
    let registration = tests::registration();
    let context = service.context(
        &registration,
        &Arc::new(snapshot),
        QueryLimits {
            memory_bytes: 1 << 20,
            threads: NonZeroUsize::MIN,
        },
    );
    let provider = KivoTable::new(context);
    let state = SessionContext::new().state();
    let plan = provider.scan(&state, None, &[], None).await.unwrap();
    let text = physical_plan::displayable(plan.as_ref())
        .one_line()
        .to_string();
    assert!(text.contains("lazy ranges, partitions=1"), "{text}");
    let sample = registration.metrics_sample();
    assert_eq!(sample.scan_selected_files, 0);
    assert_eq!(sample.scan_tasks, 0);
    let mut stream = plan.execute(0, state.task_ctx()).unwrap();
    stream.try_next().await.unwrap().unwrap();
    assert_eq!(
        registration.metrics_sample().scan_selected_files,
        count as u64
    );
}

async fn injected(
    service: &QueryService,
    snapshot: QuerySnapshot,
    source: Arc<dyn RangeSource>,
) -> BatchStream {
    super::cache_tests::clear(service).await;
    let mut context = service.context(
        &tests::registration(),
        &Arc::new(snapshot),
        QueryLimits {
            memory_bytes: 1 << 20,
            threads: NonZeroUsize::MIN,
        },
    );
    Arc::get_mut(&mut context).unwrap().base.reads.source = source;
    session::plan(context, "SELECT * FROM base_model")
        .await
        .unwrap()
}

pub(crate) async fn unavailable(service: &QueryService, snapshot: QuerySnapshot) {
    let mut stream = injected(service, snapshot, Arc::new(UnavailableRangeSource)).await;
    assert!(matches!(
        stream.next().await,
        Some(Err(EngineError::Object(ObjectError::Unsupported(_))))
    ));
}

struct Flip {
    remaining: usize,
    // The first data range starts at the segment that Memory flips.
    target: Option<usize>,
}
struct Flipping {
    objects: Arc<Memory>,
    inner: ObjectRangeSource<Memory>,
    segments: Arc<[SegmentSpec]>,
    key: ObjectKey,
    flip: Mutex<Flip>,
}
impl RangeSource for Flipping {
    fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
        Box::pin(async move {
            // Footer reads end at the object boundary. Change data reads only.
            if request.object.key() == self.key.as_str()
                && request.range.end() != request.object.length()
            {
                let mut flip = self.flip.lock().unwrap();
                if flip.remaining > 0 {
                    let id = self
                        .segments
                        .iter()
                        .position(|spec| spec.offset == request.range.offset())
                        .expect("data range starts at a segment");
                    flip.target.get_or_insert(id);
                    flip.remaining -= 1;
                    self.objects.ranges.lock().unwrap().flip_next = 1;
                }
            }
            // Memory's read_range completes without yielding. The existing hook
            // flips the first byte and records the exact pinned request.
            self.inner.read(request).await
        })
    }
}

pub(crate) async fn e7(
    service: &QueryService,
    snapshot: QuerySnapshot,
    objects: Arc<Memory>,
    flips: usize,
) -> Result<Vec<RecordBatch>, EngineError> {
    let files = snapshot
        .view()
        .directories()
        .unwrap()
        .files
        .as_ref()
        .unwrap()
        .files()
        .unwrap();
    assert_eq!(files.len(), 1);
    let object = files[0].data().data();
    let key = ObjectKey::new(object.key()).unwrap();
    let bytes = objects.objects.lock().unwrap()[&key]
        .bytes
        .as_slice()
        .to_vec();
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let file = session
        .open_options()
        .open_buffer(ByteBuffer::from(bytes))
        .unwrap();
    let source = Arc::new(Flipping {
        objects: objects.clone(),
        inner: ObjectRangeSource::new(objects.clone()),
        segments: file.footer().segment_map().clone(),
        key: key.clone(),
        flip: Mutex::new(Flip {
            remaining: flips,
            target: None,
        }),
    });
    objects.ranges.lock().unwrap().requests.clear();
    let result = injected(service, snapshot, source.clone())
        .await
        .try_collect()
        .await;
    let target = source
        .flip
        .lock()
        .unwrap()
        .target
        .expect("a data request was corrupted");
    let spec = source.segments[target];
    let reads = objects.ranges.lock().unwrap();
    let count = reads
        .requests
        .iter()
        .filter(|r| {
            r.key == key
                && r.range.end != object.length()
                && r.range.start <= spec.offset
                && r.range.end >= spec.offset + u64::from(spec.length)
        })
        .count();
    assert_eq!(
        count, 2,
        "the corrupted segment gets one initial read and one direct reread"
    );
    assert!(
        reads
            .requests
            .iter()
            .any(|r| r.key == key && r.range == spec.byte_range()),
        "direct reread uses the segment range"
    );
    result
}

pub(crate) fn check_segment_bytes(objects: &Memory, files: &[FileState], measured: u64) {
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let mut expected = 0;
    for file in files {
        let object = file.data().data();
        let key = ObjectKey::new(object.key()).unwrap();
        let bytes = objects.objects.lock().unwrap()[&key]
            .bytes
            .as_slice()
            .to_vec();
        let opened = session
            .open_options()
            .open_buffer(ByteBuffer::from(bytes))
            .unwrap();
        let requests = objects.ranges.lock().unwrap();
        for spec in opened.footer().segment_map().iter() {
            if requests.requests.iter().any(|r| {
                r.key == key
                    && r.range.end != object.length()
                    && r.range.start <= spec.offset
                    && r.range.end >= spec.offset + u64::from(spec.length)
            }) {
                expected += u64::from(spec.length);
            }
        }
    }
    assert!(expected > 0);
    assert_eq!(
        measured, expected,
        "scan_bytes counts returned segments, excluding footer bytes"
    );
}
