//! CRC32C per Vortex segment, stored in the same file.
//!
//! `ChecksumStrategy` wraps the root write strategy. Every data segment passes
//! through its sink, which records the CRC32C of the stored segment bytes. The
//! returned root layout `kivodb.crc32c` holds these values as layout metadata
//! in the footer. Its reader verifies each segment before the child decodes it.
//! The footer and metadata segments do not pass through the sink.
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, OnceLock, Weak};

use futures_util::future::{BoxFuture, Shared};
use futures_util::{FutureExt, TryFutureExt};
use vortex::VortexSessionDefault;
use vortex::array::RawMetadata;
use vortex::array::buffer::BufferHandle;
use vortex::buffer::ByteBuffer;
use vortex::dtype::DType;
use vortex::editions::{
    Edition, EditionDeclaration, EditionFamily, EditionId, EditionMember, EditionSessionExt,
};
use vortex::error::{SharedVortexResult, VortexError, VortexResult, vortex_bail, vortex_err};
use vortex::file::VortexFile;
use vortex::io::runtime::Handle;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::segments::{
    SegmentFuture, SegmentId, SegmentSink, SegmentSinkRef, SegmentSource,
};
use vortex::layout::sequence::{SendableSequentialStream, SequenceId, SequencePointer};
use vortex::layout::session::LayoutSessionExt;
use vortex::layout::{
    Layout, LayoutChildType, LayoutDeserializeArgs, LayoutId, LayoutParts, LayoutPlugin,
    LayoutReaderContext, LayoutReaderRef, LayoutRef, LayoutStrategy, LayoutWriterContext, VTable,
    layout_children,
};
use vortex::session::VortexSession;
use vortex::session::registry::CachedId;
use vortex::utils::aliases::dash_map::DashMap;

const CHECKSUM_BYTES: usize = size_of::<u32>();
const LAYOUT_ID: &str = "kivodb.crc32c";

// Vortex writers emit only layouts of an enabled edition. KivoDB declares its
// own edition family, as Vortex expects of crates with additional encodings.
static FAMILY: EditionFamily = EditionFamily {
    name: "kivodb",
    origin: "kivodb",
    doc: "Layouts that KivoDB writes into its own data files.",
};
static DECLARATION: EditionDeclaration = EditionDeclaration {
    edition: Edition {
        id: EditionId::new("kivodb", 2026, 10, 0),
        immutable: true,
        min_library_version: None,
    },
    added: &[EditionMember::layout(&LAYOUT_ID)],
};

/// Return a session that can read and write checksummed data files. Every
/// reader that relies on the root layout for verification uses this session.
pub(crate) fn vortex_session(runtime: Handle) -> VortexSession {
    build_session(runtime, &Checksummed as &dyn LayoutPlugin)
}

/// Use only with a segment source that verifies every untrusted read.
pub(crate) fn vortex_session_preverified(runtime: Handle) -> VortexSession {
    build_session(runtime, &PreverifiedChecksummed as &dyn LayoutPlugin)
}

fn build_session(runtime: Handle, layout: &'static dyn LayoutPlugin) -> VortexSession {
    let session = VortexSession::default().with_handle(runtime);
    session.layouts().register(layout);
    session
        .editions()
        .declare_family(&FAMILY)
        .and_then(|()| session.register_edition(&DECLARATION))
        .and_then(|()| session.enable_edition(DECLARATION.edition.id))
        .expect("the static kivodb edition is valid in a fresh session");
    session
}

/// Reject a data file whose root layout carries no segment checksums.
pub(crate) fn require_checksums(file: &VortexFile) -> VortexResult<()> {
    if file.footer().layout().encoding_id() != VTable::id(&Checksummed) {
        vortex_bail!("data file has no segment checksums");
    }
    Ok(())
}

/// Extract the checksum layout's per-segment CRC table. Only this module
/// knows how the checksum layout represents its metadata.
pub(crate) fn checksums(file: &VortexFile) -> VortexResult<Arc<[u32]>> {
    require_checksums(file)?;
    if let Some(layout) = file.footer().layout().as_opt::<Checksummed>() {
        return Ok(layout.checksums.clone());
    }
    if let Some(layout) = file.footer().layout().as_opt::<PreverifiedChecksummed>() {
        return Ok(layout.checksums.clone());
    }
    Err(vortex_err!("data file checksum layout type"))
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static VERIFIED_BYTES: std::cell::Cell<u64>;
}

/// Verify one segment slice against its expected CRC32C and record verified bytes.
pub(crate) fn verify_segment(slice: &[u8], expected: u32) -> bool {
    #[cfg(test)]
    let _ = VERIFIED_BYTES.try_with(|count| count.set(count.get() + slice.len() as u64));
    CRC_BYTES.fetch_add(slice.len() as u64, std::sync::atomic::Ordering::Relaxed);
    crc32c::crc32c(slice) == expected
}

/// Write strategy that records the CRC32C of every segment written by `child`.
pub(crate) struct ChecksumStrategy {
    child: Arc<dyn LayoutStrategy>,
}

impl ChecksumStrategy {
    pub(crate) fn new(child: Arc<dyn LayoutStrategy>) -> Self {
        Self { child }
    }
}

impl LayoutStrategy for ChecksumStrategy {
    // Expanded form of the `#[async_trait]` signature declared by Vortex.
    fn write_stream<'life0, 'life1, 'async_trait>(
        &'life0 self,
        ctx: LayoutWriterContext,
        segment_sink: SegmentSinkRef,
        stream: SendableSequentialStream,
        eof: SequencePointer,
        session: &'life1 VortexSession,
    ) -> Pin<Box<dyn Future<Output = VortexResult<LayoutRef>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            let sink = Arc::new(ChecksumSink {
                inner: segment_sink,
                checksums: Mutex::default(),
            });
            let child = self
                .child
                .write_stream(ctx, sink.clone(), stream, eof, session)
                .await?;
            let checksums = sink.finish()?;
            let layout = LayoutParts::new(
                Checksummed,
                child.dtype().clone(),
                child.row_count(),
                Vec::new(),
                layout_children(vec![child]),
                ChecksumData { checksums },
            )
            .into_typed();
            Ok(layout.into_layout())
        })
    }
}

/// Forwards segments and records their CRC32C under the assigned segment ID.
struct ChecksumSink {
    inner: SegmentSinkRef,
    checksums: Mutex<BTreeMap<u32, u32>>,
}

impl ChecksumSink {
    /// Return the checksums in segment ID order. The file sink assigns IDs
    /// from zero without gaps; any other sequence is a writer bug.
    fn finish(&self) -> VortexResult<Arc<[u32]>> {
        let checksums = std::mem::take(
            &mut *self
                .checksums
                .lock()
                .map_err(|_| vortex_err!("segment checksum state poisoned"))?,
        );
        if checksums.keys().copied().ne(0..checksums.len() as u32) {
            vortex_bail!("segment IDs are not contiguous from zero");
        }
        Ok(checksums.into_values().collect())
    }
}

impl SegmentSink for ChecksumSink {
    // Expanded form of the `#[async_trait]` signature declared by Vortex.
    fn write<'life0, 'async_trait>(
        &'life0 self,
        sequence_id: SequenceId,
        buffers: Vec<ByteBuffer>,
    ) -> Pin<Box<dyn Future<Output = VortexResult<SegmentId>> + Send + 'async_trait>>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            // The stored segment is the concatenation of `buffers`.
            let checksum = buffers.iter().fold(0, |crc, buffer| {
                crc32c::crc32c_append(crc, buffer.as_slice())
            });
            let id = self.inner.write(sequence_id, buffers).await?;
            let previous = self
                .checksums
                .lock()
                .map_err(|_| vortex_err!("segment checksum state poisoned"))?
                .insert(*id, checksum);
            if previous.is_some() {
                vortex_bail!("segment {id} written twice");
            }
            Ok(id)
        })
    }
}

/// Root layout `kivodb.crc32c`: one transparent child and no own segments.
#[derive(Clone, Debug)]
pub(crate) struct Checksummed;

/// Query-only reader variant of `kivodb.crc32c` for callers whose segment
/// source (`FileSegments`) already verifies CRC32C at the storage boundary.
#[derive(Clone, Debug)]
struct PreverifiedChecksummed;

/// CRC32C of every segment in the file, indexed by segment ID.
#[derive(Clone, Debug)]
pub(crate) struct ChecksumData {
    checksums: Arc<[u32]>,
}

fn layout_id() -> LayoutId {
    static ID: CachedId = CachedId::new(LAYOUT_ID);
    *ID
}

fn serialize_checksums(checksums: &[u32]) -> RawMetadata {
    RawMetadata(
        checksums
            .iter()
            .flat_map(|checksum| checksum.to_le_bytes())
            .collect(),
    )
}

fn deserialize_checksums(
    args: &LayoutDeserializeArgs<'_>,
    metadata: &[u8],
) -> VortexResult<ChecksumData> {
    if !args.segment_ids.is_empty() || args.children.nchildren() != 1 {
        vortex_bail!("checksum layout must have one child and no segments");
    }
    if !metadata.len().is_multiple_of(CHECKSUM_BYTES) {
        vortex_bail!("checksum layout metadata length");
    }
    let checksums = metadata
        .chunks_exact(CHECKSUM_BYTES)
        .map(|bytes| u32::from_le_bytes(bytes.try_into().expect("exact chunk")))
        .collect();
    Ok(ChecksumData { checksums })
}

impl VTable for Checksummed {
    type LayoutData = ChecksumData;
    type Metadata = RawMetadata;

    fn id(&self) -> LayoutId {
        layout_id()
    }

    fn metadata(layout: &Layout<Self>) -> Self::Metadata {
        serialize_checksums(&layout.checksums)
    }

    fn deserialize(
        &self,
        args: &LayoutDeserializeArgs<'_>,
        metadata: &Vec<u8>,
    ) -> VortexResult<Self::LayoutData> {
        deserialize_checksums(args, metadata)
    }

    fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
        if slot != 0 {
            vortex_bail!("checksum layout has no child {slot}");
        }
        Ok(layout.dtype().clone())
    }

    fn child_type(_layout: &Layout<Self>, _slot: usize) -> LayoutChildType {
        LayoutChildType::Transparent("data".into())
    }

    fn new_reader(
        layout: &Layout<Self>,
        name: Arc<str>,
        segment_source: Arc<dyn SegmentSource>,
        session: &VortexSession,
        ctx: &LayoutReaderContext,
    ) -> VortexResult<LayoutReaderRef> {
        let child = layout
            .slot(0)?
            .ok_or_else(|| vortex_err!("checksum layout has no child"))?;
        let source = verifying_source(segment_source, layout.checksums.clone());
        child.new_reader(name, source, session, ctx)
    }
}

impl VTable for PreverifiedChecksummed {
    type LayoutData = ChecksumData;
    type Metadata = RawMetadata;

    fn id(&self) -> LayoutId {
        layout_id()
    }

    fn metadata(layout: &Layout<Self>) -> Self::Metadata {
        serialize_checksums(&layout.checksums)
    }

    fn deserialize(
        &self,
        args: &LayoutDeserializeArgs<'_>,
        metadata: &Vec<u8>,
    ) -> VortexResult<Self::LayoutData> {
        deserialize_checksums(args, metadata)
    }

    fn child_dtype(layout: &Layout<Self>, slot: usize) -> VortexResult<DType> {
        if slot != 0 {
            vortex_bail!("checksum layout has no child {slot}");
        }
        Ok(layout.dtype().clone())
    }

    fn child_type(_layout: &Layout<Self>, _slot: usize) -> LayoutChildType {
        LayoutChildType::Transparent("data".into())
    }

    fn new_reader(
        layout: &Layout<Self>,
        name: Arc<str>,
        segment_source: Arc<dyn SegmentSource>,
        session: &VortexSession,
        ctx: &LayoutReaderContext,
    ) -> VortexResult<LayoutReaderRef> {
        let child = layout
            .slot(0)?
            .ok_or_else(|| vortex_err!("checksum layout has no child"))?;
        child.new_reader(name, segment_source, session, ctx)
    }
}

/// Wrap an untrusted source, including the origin fallback for a resident footer.
pub(crate) fn verifying_source(
    inner: Arc<dyn SegmentSource>,
    checksums: Arc<[u32]>,
) -> Arc<dyn SegmentSource> {
    // Vortex shares origin reads below this layer. Share verification too
    // while ordered sub-splits await the same physical segment.
    Arc::new(VerifyingSource {
        inner,
        checksums,
        in_flight: DashMap::default(),
    })
}

#[derive(Default)]
struct VerifiedRead {
    future: OnceLock<Shared<BoxFuture<'static, SharedVortexResult<BufferHandle>>>>,
}

impl VerifiedRead {
    fn request(
        self: Arc<Self>,
        id: SegmentId,
        expected: u32,
        source: &dyn SegmentSource,
    ) -> SegmentFuture {
        let future = self
            .future
            .get_or_init(|| {
                verify_read(id, expected, source.request(id))
                    .map_err(Arc::new)
                    .boxed()
                    .shared()
            })
            .clone();
        Box::pin(async move {
            // Keep the weak map entry joinable until the last waiter leaves.
            let _read = self;
            future.await.map_err(VortexError::from)
        })
    }
}

/// Verifies the CRC32C of each requested segment before returning it.
struct VerifyingSource {
    inner: Arc<dyn SegmentSource>,
    checksums: Arc<[u32]>,
    in_flight: DashMap<SegmentId, Weak<VerifiedRead>>,
}

static CRC_BYTES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Cumulative segment bytes verified by `segment_checksum` across this process.
pub(crate) fn crc_bytes() -> u64 {
    CRC_BYTES.load(std::sync::atomic::Ordering::Relaxed)
}

impl SegmentSource for VerifyingSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let Some(&expected) = self.checksums.get(*id as usize) else {
            return Box::pin(async move { vortex_bail!("segment {id} has no checksum") });
        };
        // Register eagerly for Vortex coalescing, outside the map guard. Only the
        // waiters own the read, so a later fetch must verify its own bytes.
        let read = {
            let mut slot = self.in_flight.entry(id).or_default();
            slot.upgrade().unwrap_or_else(|| {
                let read = Arc::new(VerifiedRead::default());
                *slot = Arc::downgrade(&read);
                read
            })
        };
        read.request(id, expected, self.inner.as_ref())
    }
}

async fn verify_read(
    id: SegmentId,
    expected: u32,
    segment: SegmentFuture,
) -> VortexResult<BufferHandle> {
    let handle = segment.await?;
    let bytes = handle
        .as_host_opt()
        .ok_or_else(|| vortex_err!("segment {id} is not in host memory"))?;
    if !verify_segment(bytes.as_slice(), expected) {
        vortex_bail!("segment {id} checksum mismatch");
    }
    Ok(handle)
}
