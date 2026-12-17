use std::sync::Arc;

use super::{FormatError, checked_sum};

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
/// yet. The pack key length is fixed by its format; the version token length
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
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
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
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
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

    pub(crate) fn history_epoch(&self) -> &Arc<str> {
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

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ColumnOverrides {
    fixed: Option<Arc<ObjectRef>>,
    fields: Arc<[u64]>,
    dynamic: Option<Arc<ObjectRef>>,
}

impl ColumnOverrides {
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
            fixed,
            fields,
            dynamic,
        })
    }

    pub(crate) fn fixed(&self) -> Option<&Arc<ObjectRef>> {
        self.fixed.as_ref()
    }

    pub(crate) fn fields(&self) -> &[u64] {
        &self.fields
    }

    pub(crate) fn dynamic(&self) -> Option<&Arc<ObjectRef>> {
        self.dynamic.as_ref()
    }

    pub(crate) fn objects(&self) -> impl Iterator<Item = &Arc<ObjectRef>> {
        self.fixed.iter().chain(&self.dynamic)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileState {
    overrides: ColumnOverrides,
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
            overrides: Default::default(),
        })
    }

    pub(crate) fn with_overrides(mut self, overrides: ColumnOverrides) -> Self {
        self.overrides = overrides;
        self
    }

    pub(crate) fn overrides(&self) -> &ColumnOverrides {
        &self.overrides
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
