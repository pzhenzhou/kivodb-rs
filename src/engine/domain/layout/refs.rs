use std::sync::Arc;

use super::{FormatError, checked_sum};
use crate::domain::path::{CanonicalPath, Shape};

pub const OBJECT_STRING_CAP: usize = 4096;
pub const IDENTITY_CAP: usize = 256;
pub const ANALYTICS_PREFIX: &str = "rust-analytics-1/";
/// Directory pack keys are this prefix plus a 32-hex-digit fresh identity.
pub const PACK_KEY_PREFIX: &str = "rust-analytics-1/pack/";
pub const PACK_KEY_BYTES: usize = PACK_KEY_PREFIX.len() + 32;
/// GC metadata is outside the analytics collector's enumeration scope.
pub const GC_PACK_KEY_PREFIX: &str = "rust-analytics-1/gc/pack/";
pub const GC_PACK_KEY_BYTES: usize = GC_PACK_KEY_PREFIX.len() + 32;

/// Planned string lengths of a child reference that has no remote identity
/// yet. The pack key length is fixed by its format; the version tag length
/// is declared by the object-store adapter that will upload the pack. Freeze
/// rejects a page whose actual references exceed the planned bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReferenceBound {
    key_bytes: usize,
    version_bytes: usize,
}
impl ReferenceBound {
    /// Conservative bound for any adapter: the format cap.
    pub const CAP: Self = Self {
        key_bytes: PACK_KEY_BYTES,
        version_bytes: OBJECT_STRING_CAP,
    };

    pub fn new(version_bytes: usize) -> Result<Self, FormatError> {
        if version_bytes == 0 || version_bytes > OBJECT_STRING_CAP {
            return Err(FormatError::ResourceExhausted("reference version bound"));
        }
        Ok(Self {
            key_bytes: PACK_KEY_BYTES,
            version_bytes,
        })
    }

    /// The longest object string of a planned local child reference.
    pub fn object_bytes(self) -> usize {
        self.key_bytes.max(self.version_bytes)
    }

    pub(crate) fn for_directory(mut self, directory: super::DirectoryKind) -> Self {
        self.key_bytes = if matches!(
            directory,
            super::DirectoryKind::GcWork
                | super::DirectoryKind::GcSource
                | super::DirectoryKind::GcGraph
                | super::DirectoryKind::GcGraphJob
                | super::DirectoryKind::GcSweep
        ) {
            GC_PACK_KEY_BYTES
        } else {
            PACK_KEY_BYTES
        };
        self
    }

    pub fn version_bytes(self) -> usize {
        self.version_bytes
    }
}

/// Discriminants are part of the IPC wire contract, not Rust enum ordinals.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
#[repr(u8)]
pub enum ObjectKind {
    Data = 1,
    DirectoryPack = 2,
    FileMetadata = 4,
    Selection = 5,
    Results = 6,
    Schema = 7,
    Bloom = 8,
    Sparse = 9,
    Manifest = 10,
    PkDelta = 11,
    PkShard = 12,
    PkIndex = 13,
}

/// Exact immutable object identity. Native pointers and local proposal IDs
/// cannot be substituted for a confirmed remote version.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize)]
pub struct ObjectRef {
    key: String,
    version: String,
    length: u64,
    sha256: [u8; 32],
    kind: ObjectKind,
}
impl<'de> serde::Deserialize<'de> for ObjectRef {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Wire {
            key: String,
            version: String,
            length: u64,
            sha256: [u8; 32],
            kind: ObjectKind,
        }
        let wire = Wire::deserialize(deserializer)?;
        Self::new(wire.key, wire.version, wire.length, wire.sha256, wire.kind)
            .map_err(serde::de::Error::custom)
    }
}
impl ObjectRef {
    pub fn new(
        key: String,
        version: String,
        length: u64,
        sha256: [u8; 32],
        kind: ObjectKind,
    ) -> Result<Self, FormatError> {
        if key.is_empty()
            || version.is_empty()
            || length == 0
            || !key.starts_with(ANALYTICS_PREFIX)
            || key.contains('\\')
            || key.chars().any(char::is_control)
            || key
                .split('/')
                .any(|part| part.is_empty() || part == "." || part == "..")
        {
            return Err(FormatError::Corruption("object identity"));
        }
        if key.len() > OBJECT_STRING_CAP || version.len() > OBJECT_STRING_CAP {
            return Err(FormatError::Unsupported("object key or version capacity"));
        }
        Ok(Self {
            key,
            version,
            length,
            sha256,
            kind,
        })
    }

    pub fn key(&self) -> &str {
        &self.key
    }

    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn length(&self) -> u64 {
        self.length
    }

    pub fn digest(&self) -> &[u8; 32] {
        &self.sha256
    }

    pub fn kind(&self) -> ObjectKind {
        self.kind
    }

    /// The longest of the variable-width strings sized by `PageShape::object_bytes`.
    pub fn object_bytes(&self) -> usize {
        self.key.len().max(self.version.len())
    }
}

/// Half-open byte range. Construction rejects overflow and empty ranges.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub struct ByteRange {
    offset: u64,
    length: u64,
}
impl ByteRange {
    pub fn new(offset: u64, length: u64, object_length: u64) -> Result<Self, FormatError> {
        if length == 0 || checked_sum(offset, length)? > object_length {
            return Err(FormatError::Corruption("object byte range"));
        }
        Ok(Self { offset, length })
    }

    pub fn offset(self) -> u64 {
        self.offset
    }

    pub fn length(self) -> u64 {
        self.length
    }

    pub fn end(self) -> u64 {
        self.offset + self.length
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct PackRef {
    object: Arc<ObjectRef>,
    footer: ByteRange,
    footer_digest: [u8; 32],
}
impl PackRef {
    pub fn new(
        object: Arc<ObjectRef>,
        footer: ByteRange,
        footer_digest: [u8; 32],
    ) -> Result<Self, FormatError> {
        if object.kind != ObjectKind::DirectoryPack || footer.end() > object.length {
            return Err(FormatError::Corruption("pack footer"));
        }
        Ok(Self {
            object,
            footer,
            footer_digest,
        })
    }

    pub fn object(&self) -> &Arc<ObjectRef> {
        &self.object
    }

    pub fn footer(&self) -> ByteRange {
        self.footer
    }

    pub fn footer_digest(&self) -> &[u8; 32] {
        &self.footer_digest
    }
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum SubtreeSummary {
    Files(FileSummary),
    Count(u64),
    Revisions(super::Coverage),
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct PageRef {
    pack: Arc<PackRef>,
    range: ByteRange,
    sha256: [u8; 32],
    schema: [u8; 32],
    decoded_bytes: u64,
    entries: u64,
    summary: SubtreeSummary,
}
impl PageRef {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        pack: Arc<PackRef>,
        range: ByteRange,
        sha256: [u8; 32],
        schema: [u8; 32],
        decoded_bytes: u64,
        entries: u64,
        summary: SubtreeSummary,
    ) -> Result<Self, FormatError> {
        if range.end() > pack.footer.offset || entries == 0 || decoded_bytes == 0 {
            return Err(FormatError::Corruption("page range or allocation"));
        }
        match &summary {
            SubtreeSummary::Count(count) if *count < entries => {
                return Err(FormatError::Corruption("page subtree count"));
            }
            SubtreeSummary::Revisions(coverage) if coverage.fields()[2] < entries => {
                return Err(FormatError::Corruption("page revision coverage"));
            }
            _ => {}
        }
        Ok(Self {
            pack,
            range,
            sha256,
            schema,
            decoded_bytes,
            entries,
            summary,
        })
    }

    pub fn pack(&self) -> &Arc<PackRef> {
        &self.pack
    }

    pub fn range(&self) -> ByteRange {
        self.range
    }

    pub fn digest(&self) -> &[u8; 32] {
        &self.sha256
    }

    pub fn schema(&self) -> &[u8; 32] {
        &self.schema
    }

    pub fn decoded_bytes(&self) -> u64 {
        self.decoded_bytes
    }

    pub fn summary(&self) -> &SubtreeSummary {
        &self.summary
    }

    pub fn entries(&self) -> u64 {
        self.entries
    }
}
/// Hashes a subset of the fields that `Eq` compares, so equal references hash
/// equally. The block digest and offset distinguish pages cheaply.
impl std::hash::Hash for PageRef {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.sha256.hash(state);
        self.range.offset().hash(state);
    }
}

/// Stable data identity. Deletion state belongs to FileState, not this value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFileRef {
    file_id: String,
    data: Arc<ObjectRef>,
    rows: u64,
    schema: [u8; 32],
    layout_version: u64,
    comparator: [u8; 32],
    cluster_min: Vec<u8>,
    cluster_max: Vec<u8>,
    metadata: Arc<ObjectRef>,
}
impl DataFileRef {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        file_id: String,
        data: Arc<ObjectRef>,
        rows: u64,
        schema: [u8; 32],
        layout_version: u64,
        comparator: [u8; 32],
        cluster_min: Vec<u8>,
        cluster_max: Vec<u8>,
        metadata: Arc<ObjectRef>,
        key_cap: usize,
    ) -> Result<Self, FormatError> {
        if file_id.is_empty()
            || file_id.len() > IDENTITY_CAP
            || rows == 0
            || layout_version != 1
            || data.kind != ObjectKind::Data
            || metadata.kind != ObjectKind::FileMetadata
            || cluster_min.is_empty()
            || cluster_min > cluster_max
            || cluster_max.len() > key_cap
            || cluster_min.len() > key_cap
        {
            return Err(FormatError::Corruption("data file descriptor"));
        }
        Ok(Self {
            file_id,
            data,
            rows,
            schema,
            layout_version,
            comparator,
            cluster_min,
            cluster_max,
            metadata,
        })
    }

    pub fn file_id(&self) -> &str {
        &self.file_id
    }

    pub fn row_count(&self) -> u64 {
        self.rows
    }

    pub fn data(&self) -> &Arc<ObjectRef> {
        &self.data
    }

    pub fn schema(&self) -> &[u8; 32] {
        &self.schema
    }

    pub fn layout_version(&self) -> u64 {
        self.layout_version
    }

    pub fn comparator(&self) -> &[u8; 32] {
        &self.comparator
    }

    pub fn metadata(&self) -> &Arc<ObjectRef> {
        &self.metadata
    }

    pub fn cluster_bounds(&self) -> (&[u8], &[u8]) {
        (&self.cluster_min, &self.cluster_max)
    }
}

/// A selection root binds a fixed physical row domain, not a memory RunID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SelectionRoot {
    table: Arc<str>,
    history: Arc<str>,
    file: Arc<str>,
    rows: u64,
    cardinality: u64,
    mode: SelectionMode,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SelectionMode {
    All,
    None,
    Flat(Arc<ObjectRef>),
}
impl SelectionRoot {
    pub fn new(
        table: String,
        history: String,
        file: String,
        rows: u64,
        cardinality: u64,
        mode: SelectionMode,
    ) -> Result<Self, FormatError> {
        if [&table, &history, &file]
            .iter()
            .any(|s| s.is_empty() || s.len() > IDENTITY_CAP)
            || rows == 0
            || cardinality > rows
            || match &mode {
                SelectionMode::All => cardinality != rows,
                SelectionMode::None => cardinality != 0,
                SelectionMode::Flat(object) => {
                    cardinality == 0
                        || cardinality == rows
                        || object.kind() != ObjectKind::Selection
                }
            }
        {
            return Err(FormatError::Corruption("selection domain or cardinality"));
        }
        Ok(Self {
            table: table.into(),
            history: history.into(),
            file: file.into(),
            rows,
            cardinality,
            mode,
        })
    }

    pub(crate) fn table_id(&self) -> &Arc<str> {
        &self.table
    }

    pub(crate) fn history_id(&self) -> &Arc<str> {
        &self.history
    }

    pub(crate) fn file_id(&self) -> &Arc<str> {
        &self.file
    }

    pub fn domain(&self) -> (&str, &str, &str, u64) {
        (&self.table, &self.history, &self.file, self.rows)
    }

    pub fn mode(&self) -> &SelectionMode {
        &self.mode
    }

    pub fn cardinality(&self) -> u64 {
        self.cardinality
    }
}

pub(crate) const PATCH_ROWS: u64 = 8192;
pub(crate) const MAX_PATCH_OBJECTS: usize = 8;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum Selector {
    #[default]
    Fixed,
    Root,
    Member(CanonicalPath),
    Residual,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Stream {
    pub selector: Selector,
    pub codec: u8,
    pub flags: u16,
    pub slot: u16,
    pub total: u32,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct FieldShape {
    pub base: (Shape, u64),
    pub root: (Shape, u64),
    pub residual: Shape,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct PatchProof {
    pub fields: std::collections::BTreeMap<u64, FieldShape>,
    pub members: std::collections::BTreeMap<(u64, CanonicalPath), Shape>,
    pub filter: Option<[u64; 4]>,
}

/// One immutable field projection. Only live slices are listed, in Base block order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct PatchPack {
    stream: Stream,
    object: Arc<ObjectRef>,
    field: u64,
    dense: bool,
    rows: u32,
    blocks: u32,
    // Physical row extent (including padding) and original block count over all fields.
    extent: (u32, u32),
    spans: Arc<[(u32, u32, u16)]>,
}
impl PatchPack {
    pub(crate) fn stream(&self) -> &Stream {
        &self.stream
    }

    pub(crate) fn with_stream(self, stream: Stream) -> Self {
        Self { stream, ..self }
    }

    pub(crate) fn new(
        object: Arc<ObjectRef>,
        field: u64,
        dense: bool,
        rows: u32,
        blocks: u32,
        extent: (u32, u32),
        spans: Vec<(u32, u32, u16)>,
    ) -> Self {
        Self {
            stream: Stream::default(),
            object,
            field,
            dense,
            rows,
            blocks,
            extent,
            spans: spans.into(),
        }
    }

    /// A reader must check the packed row extent before using its slices.
    pub(crate) fn source(&self) -> (&Arc<ObjectRef>, u64) {
        (&self.object, u64::from(self.extent.0))
    }

    pub(crate) fn field(&self) -> u64 {
        self.field
    }

    pub(crate) fn dense(&self) -> bool {
        self.dense
    }

    pub(crate) fn rows(&self) -> u64 {
        u64::from(self.rows)
    }

    pub(crate) fn spans(&self) -> impl Iterator<Item = (u32, u32, u16)> + '_ {
        self.spans.iter().copied()
    }

    pub(crate) fn span(&self, block: u64) -> Option<std::ops::Range<u64>> {
        let i = self
            .spans
            .binary_search_by_key(&block, |s| u64::from(s.0))
            .ok()?;
        let (_, start, len) = self.spans[i];
        Some(u64::from(start)..u64::from(start) + u64::from(len))
    }

    pub(crate) fn retain(&self, keep: impl Fn(u32) -> bool) -> Option<Self> {
        let spans: Vec<_> = self.spans().filter(|s| keep(s.0)).collect();
        (!spans.is_empty()).then(|| Self {
            spans: spans.into(),
            ..self.clone()
        })
    }

    fn index_bytes(&self) -> usize {
        std::mem::size_of_val(self.spans.as_ref())
    }

    pub(crate) fn original_blocks(&self) -> u32 {
        self.blocks
    }

    pub(crate) fn object_blocks(&self) -> u32 {
        self.extent.1
    }

    /// New objects acquire a slot order once. A trimmed object keeps the
    /// original slots and physical extent of the streams it still binds.
    fn bind_slots(packs: &mut [Self]) -> Result<(), FormatError> {
        for group in packs.chunk_by_mut(|a, b| a.object == b.object) {
            let total = group
                .iter()
                .try_fold(0u32, |n, p| n.checked_add(p.rows))
                .ok_or(FormatError::Corruption("patch row count"))?;
            if group.iter().all(|p| p.stream.total == 0) {
                for (i, p) in group.iter_mut().enumerate() {
                    p.stream.slot =
                        u16::try_from(i).map_err(|_| FormatError::Corruption("patch slot"))?;
                    p.stream.total = total;
                }
            }
            if total > group[0].stream.total
                || group
                    .iter()
                    .any(|p| p.stream.total != group[0].stream.total)
            {
                return Err(FormatError::Corruption("patch row count"));
            }
        }
        Ok(())
    }

    fn check_group<'a>(
        group: &'a [Self],
        rows: u64,
        fixed: &[u64],
        seen: &mut std::collections::BTreeSet<(u64, &'a Selector, u32)>,
    ) -> Result<(), FormatError> {
        let first = &group[0];
        let blocks = group.iter().map(|p| u64::from(p.blocks)).sum::<u64>();
        if group.windows(2).any(|p| {
            p[0].stream.slot >= p[1].stream.slot
                || (p[0].field, &p[0].stream.selector, p[0].dense)
                    >= (p[1].field, &p[1].stream.selector, p[1].dense)
        }) || group.iter().any(|p| p.extent != first.extent)
            || blocks > u64::from(first.extent.1)
            || PatchPack::needs_repack(group)
        {
            return Err(FormatError::Corruption("patch object directory"));
        }
        for pack in group {
            pack.validate(rows)?;
            for (block, _, _) in pack.spans() {
                if !seen.insert((pack.field, &pack.stream.selector, block))
                    || (!pack.dense && fixed.contains(&pack.field))
                {
                    return Err(FormatError::Corruption("duplicate patch block"));
                }
            }
        }
        // Only a retired binding can hide the column that set the row extent.
        if blocks == u64::from(first.extent.1)
            && (!group.iter().any(|p| p.rows == first.extent.0)
                || group.iter().map(|p| p.rows()).sum::<u64>() != u64::from(first.stream.total))
        {
            return Err(FormatError::Corruption("patch object directory"));
        }
        Ok(())
    }

    pub(crate) fn member_path(&self) -> Option<&CanonicalPath> {
        match &self.stream.selector {
            Selector::Member(path) => Some(path),
            _ => None,
        }
    }

    pub(crate) fn groups(packs: &[Self]) -> impl Iterator<Item = &[Self]> {
        packs.chunk_by(|a, b| a.object == b.object)
    }

    pub(crate) fn needs_repack(group: &[Self]) -> bool {
        let live = group.iter().map(|p| p.spans.len()).sum::<usize>();
        let rows = group
            .iter()
            .flat_map(|p| p.spans())
            .map(|s| u64::from(s.2))
            .sum::<u64>();
        live * 2 < group[0].extent.1 as usize
            || rows * 2 < u64::from(group[0].stream.total)
            || group.iter().any(Self::fragmented)
    }

    fn fragmented(&self) -> bool {
        self.spans.len() * 2 < self.blocks as usize
            || self.spans().map(|s| u64::from(s.2)).sum::<u64>() * 2 < self.rows()
    }

    pub(crate) fn validate(&self, n: u64) -> Result<(), FormatError> {
        let bad = FormatError::Corruption("patch block binding");
        if self.object.kind() != ObjectKind::Data
            || self.spans.is_empty()
            || (self.blocks as usize) < self.spans.len()
            || u64::from(self.blocks) > n.div_ceil(PATCH_ROWS)
            || self.rows > self.extent.0
            || u64::from(self.extent.0) > n
            || self.fragmented()
        {
            return Err(bad);
        }
        let mut next = 0;
        let mut last = None;
        let mut gaps = 0;
        let mut skipped = 0;
        for (b, start, len) in self.spans() {
            let size = n.saturating_sub(u64::from(b) * PATCH_ROWS).min(PATCH_ROWS);
            if last.is_some_and(|v| v >= b)
                || u64::from(start) < next
                || len == 0
                || u64::from(len) > size
                || (self.dense && (u64::from(len) != size || u64::from(start) % PATCH_ROWS != 0))
            {
                return Err(bad);
            }
            let gap = u64::from(start) - next;
            gaps += gap.div_ceil(PATCH_ROWS);
            skipped += gap;
            next = u64::from(start) + u64::from(len);
            if next > self.rows() {
                return Err(bad);
            }
            last = Some(b);
        }
        let tail = self.rows() - next;
        let retired = u64::from(self.blocks) - self.spans.len() as u64;
        if retired < gaps + tail.div_ceil(PATCH_ROWS) || retired > skipped + tail {
            return Err(bad);
        }
        Ok(())
    }
}

/// Shards through version 3 bind at file granularity.
pub(crate) enum LegacyPatch {
    Fixed,
    Dynamic,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FilePatches {
    proof: Arc<PatchProof>,
    dense: Option<(Arc<ObjectRef>, Arc<[u64]>)>,
    dynamic: Option<Arc<ObjectRef>>,
    packs: Arc<[PatchPack]>,
}

impl FilePatches {
    pub(crate) fn proof(&self) -> &Arc<PatchProof> {
        &self.proof
    }

    pub(crate) fn with_proof(self, proof: Arc<PatchProof>) -> Self {
        Self { proof, ..self }
    }

    pub(crate) fn new(
        fixed: Option<Arc<ObjectRef>>,
        fields: Arc<[u64]>,
        dynamic: Option<Arc<ObjectRef>>,
    ) -> Result<Self, FormatError> {
        if fixed.is_some() == fields.is_empty()
            || fields.windows(2).any(|p| p[0] >= p[1])
            || fixed
                .iter()
                .chain(&dynamic)
                .any(|o| o.kind() != ObjectKind::Data)
        {
            return Err(FormatError::Corruption("column override binding"));
        }
        Ok(Self {
            proof: Arc::default(),
            dense: fixed.map(|object| (object, fields)),
            dynamic,
            packs: Arc::default(),
        })
    }

    pub(crate) fn legacy(&self, column: LegacyPatch) -> Option<&Arc<ObjectRef>> {
        match column {
            LegacyPatch::Fixed => self.dense.as_ref().map(|(o, _)| o),
            LegacyPatch::Dynamic => self.dynamic.as_ref(),
        }
    }

    pub(crate) fn fields(&self) -> &[u64] {
        self.dense
            .as_ref()
            .map_or(&[], |(_, fields)| fields.as_ref())
    }

    pub(crate) fn bind(
        mut self,
        mut packs: Vec<PatchPack>,
        rows: u64,
    ) -> Result<Self, FormatError> {
        let mut seen = std::collections::BTreeSet::new();
        let mut objects = self
            .legacy(LegacyPatch::Fixed)
            .into_iter()
            .chain(&self.dynamic)
            .collect::<Vec<_>>();
        PatchPack::bind_slots(&mut packs)?;
        for group in PatchPack::groups(&packs) {
            let first = &group[0];
            if objects.len() >= MAX_PATCH_OBJECTS {
                return Err(FormatError::Corruption("patch object count"));
            }
            if objects.contains(&&first.object) {
                return Err(FormatError::Corruption("duplicate patch object"));
            }
            objects.push(&first.object);
            PatchPack::check_group(group, rows, self.fields(), &mut seen)?;
        }
        if self.proof.filter.is_some()
            && !packs
                .iter()
                .any(|p| p.stream.selector == Selector::Residual)
        {
            Arc::make_mut(&mut self.proof).filter = None;
        }
        self.packs = packs.into();
        Ok(self)
    }

    pub(crate) fn packs(&self) -> impl Iterator<Item = &PatchPack> {
        self.packs.iter()
    }

    pub(crate) fn groups(&self) -> impl Iterator<Item = &[PatchPack]> {
        PatchPack::groups(&self.packs)
    }

    pub(crate) fn has_blocks(&self, field: u64) -> bool {
        self.packs.iter().any(|p| p.field == field)
    }

    pub(crate) fn block(
        &self,
        field: u64,
        block: u64,
    ) -> Option<(&PatchPack, std::ops::Range<u64>)> {
        self.packs
            .iter()
            .filter(|p| {
                p.field == field && matches!(p.stream.selector, Selector::Fixed | Selector::Root)
            })
            .find_map(|p| p.span(block).map(|r| (p, r)))
    }

    pub(crate) fn directory_bytes(&self) -> usize {
        std::mem::size_of_val(self.fields())
            + self.proof.fields.len() * 256
            + self
                .proof
                .members
                .keys()
                .map(|(_, p)| p.encoded().len() + 160)
                .sum::<usize>()
            + std::mem::size_of_val(self.packs.as_ref())
            + self.packs.iter().map(|p| p.index_bytes()).sum::<usize>()
    }

    pub(crate) fn objects(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.legacy(LegacyPatch::Fixed)
            .into_iter()
            .chain(&self.dynamic)
            .chain(self.groups().map(|group| group[0].source().0))
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileState {
    patches: FilePatches,
    data: Arc<DataFileRef>,
    deleted: Arc<SelectionRoot>,
}
impl FileState {
    pub fn new(
        table: &str,
        history: &str,
        data: Arc<DataFileRef>,
        deleted: Arc<SelectionRoot>,
    ) -> Result<Self, FormatError> {
        if deleted.domain() != (table, history, data.file_id.as_str(), data.rows) {
            return Err(FormatError::Corruption("file deletion domain"));
        }
        Ok(Self {
            data,
            deleted,
            patches: Default::default(),
        })
    }

    /// A descriptor replacement leaves the data identity and deletion domain intact.
    pub(crate) fn replace_metadata(&mut self, metadata: Arc<ObjectRef>) {
        Arc::make_mut(&mut self.data).metadata = metadata;
    }

    pub(crate) fn with_patches(mut self, patches: FilePatches) -> Self {
        self.patches = patches;
        self
    }

    pub(crate) fn patches(&self) -> &FilePatches {
        &self.patches
    }

    pub fn data(&self) -> &Arc<DataFileRef> {
        &self.data
    }

    pub fn deleted(&self) -> &Arc<SelectionRoot> {
        &self.deleted
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn references_domains_and_dependency_identity_are_checked() {
        let object = Arc::new(
            ObjectRef::new(
                "rust-analytics-1/pack".into(),
                "confirmed-child-version".into(),
                4096,
                [1; 32],
                ObjectKind::DirectoryPack,
            )
            .unwrap(),
        );
        let footer = ByteRange::new(3072, 1014, 4096).unwrap();
        let pack = Arc::new(PackRef::new(object.clone(), footer, [2; 32]).unwrap());
        let page = PageRef::new(
            pack.clone(),
            ByteRange::new(64, 1024, 4096).unwrap(),
            [3; 32],
            [4; 32],
            4096,
            4,
            SubtreeSummary::Count(4),
        )
        .unwrap();
        assert_eq!(page.pack().object().version(), "confirmed-child-version");
        assert!(
            ObjectRef::new(
                "rust-analytics-1/pack".into(),
                String::new(),
                4096,
                [0; 32],
                ObjectKind::DirectoryPack
            )
            .is_err()
        );
        assert!(
            ObjectRef::new(
                "rust-v1/pack".into(),
                "v".into(),
                4096,
                [0; 32],
                ObjectKind::DirectoryPack
            )
            .is_err()
        );
        assert!(ByteRange::new(u64::MAX, 1, u64::MAX).is_err());
        assert!(
            PageRef::new(
                pack,
                ByteRange::new(2048, 2048, 4096).unwrap(),
                [0; 32],
                [0; 32],
                1,
                1,
                SubtreeSummary::Count(1)
            )
            .is_err()
        );
        assert!(
            SelectionRoot::new(
                "t".into(),
                "h".into(),
                "f".into(),
                100,
                99,
                SelectionMode::All
            )
            .is_err()
        );
        assert!(
            SelectionRoot::new(
                "t".into(),
                "h".into(),
                "f".into(),
                100,
                0,
                SelectionMode::Flat(object.clone())
            )
            .is_err()
        );
        assert!(
            SelectionRoot::new(
                "t".into(),
                "h".into(),
                "f".into(),
                100,
                0,
                SelectionMode::None
            )
            .is_ok()
        );
    }
}

#[cfg(test)]
mod domain_tests {
    use super::*;
    fn object(kind: ObjectKind) -> Arc<ObjectRef> {
        Arc::new(
            ObjectRef::new(
                "rust-analytics-1/object".into(),
                "v".into(),
                4096,
                [1; 32],
                kind,
            )
            .unwrap(),
        )
    }
    #[test]
    fn file_state_rejects_another_history_with_same_file_and_row_count() {
        let file = Arc::new(
            DataFileRef::new(
                "f".into(),
                object(ObjectKind::Data),
                10,
                [2; 32],
                1,
                [3; 32],
                vec![1],
                vec![2],
                object(ObjectKind::FileMetadata),
                64,
            )
            .unwrap(),
        );
        let selection = Arc::new(
            SelectionRoot::new(
                "t".into(),
                "h".into(),
                "f".into(),
                10,
                0,
                SelectionMode::None,
            )
            .unwrap(),
        );
        assert!(FileState::new("t", "h", file.clone(), selection.clone()).is_ok());
        assert!(FileState::new("t", "new-history", file.clone(), selection.clone()).is_err());
        assert!(FileState::new("other", "h", file, selection).is_err());
    }
    #[test]
    fn nonempty_page_cannot_claim_empty_subtree() {
        let pack = Arc::new(
            PackRef::new(
                object(ObjectKind::DirectoryPack),
                ByteRange::new(3072, 1014, 4096).unwrap(),
                [2; 32],
            )
            .unwrap(),
        );
        for summary in [
            SubtreeSummary::Count(0),
            SubtreeSummary::Revisions(super::super::Coverage::default()),
        ] {
            assert!(
                PageRef::new(
                    pack.clone(),
                    ByteRange::new(64, 1024, 4096).unwrap(),
                    [3; 32],
                    [4; 32],
                    4096,
                    4,
                    summary
                )
                .is_err()
            );
        }
    }
}

/// File trees count physical rows and PK-covered files. Sparse deletion
/// trees count affected domains, removed rows and completely deleted files.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FileSummary {
    pub files: u64,
    pub rows: u64,
    pub covered: u64,
    pub deleted: u64,
    pub empty: u64,
    pub lower: u64,
    pub upper: u64,
}

impl FileSummary {
    /// Truncation and zero padding preserve weak lexicographic order.
    pub fn prefix(key: &[u8]) -> u64 {
        let mut bytes = [0; 8];
        let n = key.len().min(bytes.len());
        bytes[..n].copy_from_slice(&key[..n]);
        u64::from_be_bytes(bytes)
    }

    pub fn overlaps(&self, low: &[u8], high: &[u8]) -> bool {
        Self::prefix(low) <= self.upper && Self::prefix(high) >= self.lower
    }

    pub fn validate(self, deletions: bool) -> Result<(), FormatError> {
        if self.files == 0
            || self.files > self.rows
            || self.covered > self.files
            || self.lower > self.upper
            || self.deleted > self.rows
            || self.empty > self.files
            || if deletions {
                self.covered != 0
                    || self.lower != 0
                    || self.upper != 0
                    || self.deleted < self.files
                    || self.rows - self.deleted < self.files - self.empty
                    || (self.files == self.empty && self.rows != self.deleted)
            } else {
                self.deleted != 0 || self.empty != 0
            }
        {
            return Err(FormatError::Corruption("file subtree counts"));
        }
        Ok(())
    }

    pub fn append(self, other: Self) -> Result<Self, FormatError> {
        use super::checked_sum;
        Ok(Self {
            files: checked_sum(self.files, other.files)?,
            rows: checked_sum(self.rows, other.rows)?,
            covered: checked_sum(self.covered, other.covered)?,
            deleted: checked_sum(self.deleted, other.deleted)?,
            empty: checked_sum(self.empty, other.empty)?,
            lower: self.lower.min(other.lower),
            upper: self.upper.max(other.upper),
        })
    }
}
