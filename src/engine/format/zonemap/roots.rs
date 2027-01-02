//! One fixed-size record per manifest pointer. The file record binds the
//! deletion record by digest, so an unchanged deletion tree can be reused.
use super::*;
use crate::format::page::arrays::Cell;
use crate::format::page::{FileKey, LeafValue};
use crate::format::{FileSummary, PageRef, SubtreeSummary};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    pub physical_rows: u64,
    pub deleted_rows: u64,
    pub nonempty_files: u64,
    pub files: u64,
    pub covered_files: u64,
}
impl Counts {
    pub(super) fn new(files: FileSummary, removed: FileSummary) -> Result<Self, FormatError> {
        if files != FileSummary::default() {
            files.validate(false)?;
        }
        if removed != FileSummary::default() {
            removed.validate(true)?;
        }
        if files.files < removed.files
            || files.rows < removed.rows
            || files.rows - removed.rows < files.files - removed.files
        {
            return Err(bad());
        }
        Ok(Self {
            physical_rows: files.rows,
            deleted_rows: removed.deleted,
            nonempty_files: files.files.checked_sub(removed.empty).ok_or_else(bad)?,
            files: files.files,
            covered_files: files.covered,
        })
    }
}

#[derive(Clone, Default)]
pub struct Roots {
    pub files: Option<Arc<PageRef>>,
    pub deletions: Option<Arc<PageRef>>,
    pub generation: u64,
    pub schema: [u8; 32],
}
impl Roots {
    /// GC reads one whole pack and retains its outgoing identities. Give
    /// each packed page space for one decoded page of outgoing references.
    pub(crate) fn limit_pack(
        limits: &mut crate::common::config::AnalyticsFormatLimits,
        caps: ArtifactCaps,
    ) {
        limits.pack_bytes = limits.pack_bytes.min(caps.encoded);
        let pages = (caps.decoded / limits.directory_page.decoded).clamp(1, u32::MAX as u64);
        limits.pack_pages = limits.pack_pages.min(pages as u32);
    }

    pub fn counts(&self) -> Result<Counts, FormatError> {
        let stats = |page: &Option<Arc<PageRef>>| match page.as_ref().map(|r| r.summary()) {
            None => Ok(FileSummary::default()),
            Some(SubtreeSummary::Files(s)) => Ok(*s),
            _ => Err(bad()),
        };
        Counts::new(stats(&self.files)?, stats(&self.deletions)?)
    }

    pub fn encode_index(
        &self,
        layout: &Layout,
        deletions: &ObjectRef,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, FormatError> {
        self.counts()?;
        encode(
            layout.marker(true),
            &self.files,
            vec![
                Cell::U(self.generation),
                Cell::Bytes(self.schema.to_vec()),
                Cell::Bytes(deletions.digest().to_vec()),
            ],
            caps,
        )
    }

    pub fn encode_deletions(
        &self,
        layout: &Layout,
        caps: ArtifactCaps,
    ) -> Result<Vec<u8>, FormatError> {
        encode(layout.marker(false), &self.deletions, vec![], caps)
    }

    pub(crate) fn read(
        index: &RecordBatch,
        deletions: &RecordBatch,
        identity: &ObjectRef,
        generation: u64,
        schema: [u8; 32],
    ) -> Result<Self, FormatError> {
        let files = page(index)?;
        let hash = |i| {
            index
                .column(i)
                .as_any()
                .downcast_ref::<arrow_array::FixedSizeBinaryArray>()
                .filter(|a| a.is_valid(0))
                .map(|a| a.value(0))
                .ok_or_else(bad)
        };
        if index
            .column(1)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .filter(|a| a.is_valid(0))
            .ok_or_else(bad)?
            .value(0)
            != generation
            || hash(2)? != schema
            || hash(3)? != identity.digest()
        {
            return Err(FormatError::Corruption(
                "file directory generation, schema or deletion binding",
            ));
        }
        let roots = Self {
            files,
            deletions: page(deletions)?,
            generation,
            schema,
        };
        roots.counts()?;
        Ok(roots)
    }
}

impl Layout {
    pub(crate) fn marker(&self, index: bool) -> SchemaRef {
        let mut metadata = self.shard.metadata().clone();
        let mut fields = vec![Field::new("root", schema::file_page_ref(), true)];
        let name = if index {
            fields.extend([
                Field::new("generation", DataType::UInt64, false),
                Field::new("schema", DataType::FixedSizeBinary(32), false),
                Field::new("deletions", DataType::FixedSizeBinary(32), false),
            ]);
            "analytics-zonemap-index/2"
        } else {
            "analytics-deletions/2"
        };
        metadata.insert("kivodb.format", name);
        Arc::new(Schema::new_with_metadata(fields, metadata))
    }

    pub(crate) fn selection(
        &self,
        file: &str,
        rows: u64,
        deleted: u64,
        mode: SelectionMode,
    ) -> Result<Arc<SelectionRoot>, FormatError> {
        let m = self.shard.metadata();
        SelectionRoot::new(
            m["kivodb.table"].clone(),
            m["kivodb.history"].clone(),
            file.to_owned(),
            rows,
            deleted,
            mode,
        )
        .map(Arc::new)
    }
}
fn encode(
    schema: SchemaRef,
    root: &Option<Arc<PageRef>>,
    extra: Vec<Cell>,
    caps: ArtifactCaps,
) -> Result<Vec<u8>, FormatError> {
    let first = root.as_deref().map_or(Cell::Null, values::page);
    let columns = schema
        .fields()
        .iter()
        .zip(std::iter::once(first).chain(extra))
        .map(|(f, c)| arrays::array(f, &[c]))
        .collect::<Result<_, _>>()?;
    codec::encode(
        &RecordBatch::try_new(schema, columns).map_err(|_| bad())?,
        caps,
    )
}
pub(super) fn page(batch: &RecordBatch) -> Result<Option<Arc<PageRef>>, FormatError> {
    if batch.num_rows() != 1 {
        return Err(bad());
    }
    let a = batch
        .column(0)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(bad)?;
    if a.is_null(0) {
        return Ok(None);
    }
    values::PageRefs::new(a)?.get(0).map(Some)
}

impl Shard {
    pub(crate) fn key(&self, row: usize) -> Result<FileKey, FormatError> {
        FileKey::new(
            self.lower()?.value(row).to_vec(),
            self.ids()?.value(row).to_owned(),
        )
    }

    pub(crate) fn summary(&self) -> Result<FileSummary, FormatError> {
        let (low, high) = self.envelope()?;
        let mut stats = FileSummary {
            files: self.len() as u64,
            lower: FileSummary::prefix(low),
            upper: FileSummary::prefix(high),
            ..Default::default()
        };
        for i in 0..self.len() {
            stats.rows = stats.rows.checked_add(self.row_count(i)?).ok_or_else(bad)?;
            stats.covered += u64::from(self.pk_covered(i)?);
        }
        stats.validate(false)?;
        Ok(stats)
    }
}
impl StoredShard {
    pub(crate) fn leaf(&self) -> Result<LeafValue, FormatError> {
        Ok(LeafValue::FileShard {
            object: self.object.clone(),
            summary: self.shard.summary()?,
        })
    }
}
