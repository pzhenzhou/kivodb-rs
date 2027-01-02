//! Immutable Arrow file metadata. Deletion changes do not change shard rows.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

#[cfg(test)]
use arrow_array::UInt8Array;
use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, StringArray, StructArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;

use super::page::{arrays, values};
use super::{DataFileRef, FormatError, ObjectRef, SelectionMode, SelectionRoot, schema};
use crate::common::config::ArtifactCaps;
use crate::common::schema::FieldPath;
use crate::resources::Retained;

pub(crate) mod bloom;
pub(crate) mod codec;
pub(crate) mod graph;
mod patches;

pub(crate) mod projection;
pub(crate) mod roots;
mod routing;
pub mod selection;
mod snapshot;
pub(crate) use projection::Overrides;
pub use roots::{Counts, Roots};
pub(crate) use snapshot::FileRow;
pub use snapshot::Snapshot;

// Shard columns: the data file descriptor fields, then sparse, pk_covered,
// the Bloom references and the statistics.
const SPARSE: usize = schema::DATA_FILE_FIELDS;
const PK_COVERED: usize = SPARSE + 1;
const BLOOMS: usize = SPARSE + 2;

/// The persisted statistic for one declared scalar leaf.
#[derive(Clone, Copy)]
pub(crate) enum Statistic {
    Min,
    Max,
    Nulls,
}

/// Stable field IDs bind statistics across display-name changes.
pub(crate) fn statistic_name(kind: Statistic, path: &FieldPath) -> String {
    let prefix = match kind {
        Statistic::Min => "min",
        Statistic::Max => "max",
        Statistic::Nulls => "nulls",
    };
    let suffix = field_path_suffix(path);
    format!("{prefix}_{suffix}")
}

/// Stable field IDs joined for persisted statistics and pruning-only columns.
pub(crate) fn field_path_suffix(path: &FieldPath) -> String {
    path.0
        .iter()
        .map(u64::to_string)
        .collect::<Vec<_>>()
        .join("_")
}

pub(crate) fn bad() -> FormatError {
    FormatError::Corruption("zonemap metadata")
}

/// Schema binding comes from the pinned table schema, never from remote bytes.
#[derive(Clone)]
pub struct Layout {
    pub(crate) shard: SchemaRef,
    #[cfg(test)]
    pub(crate) index: SchemaRef,
    #[cfg(test)]
    pub(crate) deletions: SchemaRef,
    bloom_keys: Vec<u64>,
    statistics: SchemaRef,
    definition: Option<Arc<crate::common::schema::TableDef>>,
}
impl Layout {
    pub fn new(
        table: &str,
        history: &str,
        statistics: SchemaRef,
        bloom_keys: Vec<u64>,
    ) -> Result<Self, FormatError> {
        if table.is_empty()
            || history.is_empty()
            || bloom_keys.iter().collect::<HashSet<_>>().len() != bloom_keys.len()
        {
            return Err(bad());
        }
        let DataType::Struct(fields) = schema::data_file() else {
            unreachable!("fixed descriptor schema")
        };
        let mut fields = fields
            .iter()
            .map(|field| field.as_ref().clone())
            .collect::<Vec<_>>();
        fields.push(Field::new("sparse", schema::object(), false));
        fields.push(Field::new("pk_covered", DataType::Boolean, false));
        for key in &bloom_keys {
            fields.push(Field::new(format!("bloom_{key}"), schema::object(), true));
        }
        fields.extend(
            statistics
                .fields()
                .iter()
                .map(|field| field.as_ref().clone()),
        );
        fields.push(Field::new(
            "patch_objects",
            DataType::List(Arc::new(Field::new("item", schema::object(), false))),
            true,
        ));
        fields.push(Field::new("patch_index", DataType::Binary, false));
        let make = |kind: &str, fields: Vec<Field>| {
            let version = if kind == "zonemap-shard" { 5 } else { 1 };
            Arc::new(Schema::new_with_metadata(
                fields,
                HashMap::from([
                    (
                        "kivodb.format".into(),
                        format!("analytics-{kind}/{version}"),
                    ),
                    ("kivodb.table".into(), table.into()),
                    ("kivodb.history".into(), history.into()),
                ]),
            ))
        };
        Ok(Self {
            shard: make("zonemap-shard", fields),
            #[cfg(test)]
            index: make(
                "zonemap-index",
                vec![
                    Field::new("shard_object", schema::object(), false),
                    Field::new("envelope_min", DataType::Binary, false),
                    Field::new("envelope_max", DataType::Binary, false),
                    Field::new("file_count", DataType::UInt64, false),
                ],
            ),
            #[cfg(test)]
            deletions: make(
                "deletions",
                vec![
                    Field::new("file_id", DataType::Utf8, false),
                    Field::new("row_count", DataType::UInt64, false),
                    Field::new("cardinality", DataType::UInt64, false),
                    Field::new("mode", DataType::UInt8, false),
                    Field::new("selection", schema::object(), true),
                ],
            ),
            bloom_keys,
            statistics,
            definition: None,
        })
    }

    pub(crate) fn for_table(mut self, definition: Arc<crate::common::schema::TableDef>) -> Self {
        self.definition = Some(definition);
        self
    }

    fn check_patches(&self, patches: &super::FilePatches) -> Result<(), FormatError> {
        let Some(def) = &self.definition else {
            return Ok(());
        };
        let primary = def.key(def.primary_key()).ok_or_else(bad)?;
        let field = |id| {
            def.fields()
                .iter()
                .find(|f| f.id == id && !primary.fields.iter().any(|p| p.0[0] == id))
                .ok_or_else(bad)
        };
        let dynamic = |f: &crate::common::schema::Field| {
            matches!(f.logical_type, crate::common::schema::LogicalType::Dynamic)
        };
        if !patches.matches_fields(def.fields()) {
            return Err(bad());
        }
        for group in patches.groups() {
            let is_dynamic = dynamic(field(group[0].field())?);
            for pack in group {
                if dynamic(field(pack.field())?) != is_dynamic
                    || (is_dynamic && pack.dense())
                    || is_dynamic != (pack.stream().selector != super::Selector::Fixed)
                {
                    return Err(bad());
                }
            }
        }
        Ok(())
    }
}

/// Construction input only. Published metadata retains arrays instead of rows.
pub struct Entry {
    pub file: Arc<DataFileRef>,
    pub sparse: Arc<ObjectRef>,
    pub blooms: BTreeMap<u64, Arc<ObjectRef>>,
    pub patches: super::FilePatches,
    pub pk_covered: bool,
    pub statistics: RecordBatch,
}

pub struct Shard {
    memory_bytes: usize,
    batch: RecordBatch,
    // The persistent owner installs a charge before sharing this shard. Cloning
    // its Arc retains that one charge across manifest generations.
    retention: Option<Retained>,
}
impl Shard {
    /// Borrow the columnar representation; the shard owns its buffers.
    /// Attach the owner's metadata reservation before sharing the shard.
    pub fn retain(mut self, reservation: Retained) -> Self {
        self.retention = Some(reservation);
        self
    }

    /// Actual Arrow backing allocation retained by this shard.
    pub(crate) fn header_bytes(&self) -> usize {
        self.batch
            .columns()
            .iter()
            .map(|a| {
                a.get_array_memory_size()
                    .saturating_sub(a.get_buffer_memory_size())
            })
            .sum::<usize>()
            + std::mem::size_of::<Self>()
    }

    pub fn memory_bytes(&self) -> usize {
        self.memory_bytes
    }

    pub fn batch(&self) -> &RecordBatch {
        &self.batch
    }

    pub fn build(layout: &Layout, entries: &[Entry]) -> Result<Self, FormatError> {
        if entries.is_empty() {
            return Err(bad());
        }
        let mut columns = Vec::new();
        let cells = entries
            .iter()
            .map(|entry| values::file(&entry.file))
            .collect::<Vec<_>>();
        for index in 0..schema::DATA_FILE_FIELDS {
            let fields = cells
                .iter()
                .map(|cell| cell.fields().map(|fields| fields[index].clone()))
                .collect::<Result<Vec<_>, _>>()?;
            columns.push(arrays::array(layout.shard.field(index), &fields)?);
        }
        columns.push(arrays::array(
            layout.shard.field(SPARSE),
            &entries
                .iter()
                .map(|entry| values::object(&entry.sparse))
                .collect::<Vec<_>>(),
        )?);
        columns.push(Arc::new(BooleanArray::from(
            entries
                .iter()
                .map(|entry| entry.pk_covered)
                .collect::<Vec<_>>(),
        )));
        for (offset, key) in layout.bloom_keys.iter().enumerate() {
            columns.push(arrays::array(
                layout.shard.field(BLOOMS + offset),
                &entries
                    .iter()
                    .map(|entry| {
                        entry
                            .blooms
                            .get(key)
                            .map_or(arrays::Cell::Null, |object| values::object(object))
                    })
                    .collect::<Vec<_>>(),
            )?);
        }
        for entry in entries {
            layout.check_patches(&entry.patches)?;
            if entry.statistics.num_rows() != 1 || entry.statistics.schema() != layout.statistics {
                return Err(bad());
            }
        }
        let stats = arrow_select::concat::concat_batches(
            &layout.statistics,
            entries.iter().map(|entry| &entry.statistics),
        )
        .map_err(|_| bad())?;
        columns.extend(stats.columns().iter().cloned());
        patches::append(&mut columns, layout, entries)?;
        Self::checked(RecordBatch::try_new(layout.shard.clone(), columns).map_err(|_| bad())?)
    }

    fn checked(batch: RecordBatch) -> Result<Self, FormatError> {
        let shard = Self {
            memory_bytes: crate::resources::arrow_memory::retained_bytes(batch.columns()),
            batch,
            retention: None,
        };
        if shard.is_empty() {
            return Err(bad());
        }
        let ids = shard.ids()?;
        let lower = shard.lower()?;
        let upper = shard.upper()?;
        let mut seen = HashSet::new();
        for row in 0..shard.len() {
            if ids.is_null(row)
                || lower.is_null(row)
                || upper.is_null(row)
                || ids.value(row).is_empty()
                || lower.value(row).is_empty()
                || lower.value(row) > upper.value(row)
                || !seen.insert(ids.value(row))
            {
                return Err(bad());
            }
            if row > 0
                && (lower.value(row - 1), ids.value(row - 1)) >= (lower.value(row), ids.value(row))
            {
                return Err(bad());
            }
        }
        Ok(shard)
    }

    pub fn len(&self) -> usize {
        self.batch.num_rows()
    }

    pub fn is_empty(&self) -> bool {
        self.batch.num_rows() == 0
    }

    pub(crate) fn row_count(&self, row: usize) -> Result<u64, FormatError> {
        Ok(self
            .batch()
            .column_by_name("row_count")
            .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
            .ok_or_else(bad)?
            .value(row))
    }

    fn ids(&self) -> Result<&StringArray, FormatError> {
        self.batch.column(0).as_any().downcast_ref().ok_or_else(bad)
    }

    fn lower(&self) -> Result<&BinaryArray, FormatError> {
        self.batch.column(6).as_any().downcast_ref().ok_or_else(bad)
    }

    fn upper(&self) -> Result<&BinaryArray, FormatError> {
        self.batch.column(7).as_any().downcast_ref().ok_or_else(bad)
    }

    pub fn envelope(&self) -> Result<(&[u8], &[u8]), FormatError> {
        let maximum = self.upper()?.iter().flatten().max().ok_or_else(bad)?;
        Ok((self.lower()?.value(0), maximum))
    }

    pub fn range(&self, lower: &[u8], upper: &[u8]) -> Result<Vec<usize>, FormatError> {
        if lower > upper {
            return Err(bad());
        }
        let starts = self.lower()?;
        let ends = self.upper()?;
        Ok((0..self.len())
            .take_while(|row| starts.value(*row) <= upper)
            .filter(|row| ends.value(*row) >= lower)
            .collect())
    }

    pub fn encode(&self, caps: ArtifactCaps) -> Result<Vec<u8>, FormatError> {
        codec::encode(&self.batch, caps)
    }

    pub fn decode(
        bytes: Bytes,
        object: &ObjectRef,
        layout: &Layout,
        caps: ArtifactCaps,
        max_rows: usize,
    ) -> Result<Self, FormatError> {
        if bytes.len() as u64 != object.length() {
            return Err(bad());
        }
        let batch = codec::decode(bytes, object.digest(), layout.shard.clone(), caps, max_rows)?;
        Self::from_batch(batch, layout)
    }

    pub(crate) fn from_batch(batch: RecordBatch, layout: &Layout) -> Result<Self, FormatError> {
        let shard = Self::checked(batch)?;
        for row in 0..shard.len() {
            shard.entry(layout, row, usize::MAX)?;
        }
        Ok(shard)
    }

    fn object(&self, row: usize, column: usize) -> Result<Option<Arc<ObjectRef>>, FormatError> {
        let array = self
            .batch
            .column(column)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(bad)?;
        if array.is_null(row) {
            return Ok(None);
        }
        values::Objects::new(&array.slice(row, 1))?.get(0).map(Some)
    }

    pub(crate) fn bloom(
        &self,
        layout: &Layout,
        row: usize,
        key: u64,
        key_cap: usize,
    ) -> Result<Option<Arc<ObjectRef>>, FormatError> {
        if row >= self.len()
            || self.lower()?.value(row).len() > key_cap
            || self.upper()?.value(row).len() > key_cap
        {
            return Err(bad());
        }
        let Some(i) = layout.bloom_keys.iter().position(|k| *k == key) else {
            return Ok(None);
        };
        let value = self.object(row, BLOOMS + i)?;
        if value
            .as_ref()
            .is_some_and(|v| v.kind() != super::ObjectKind::Bloom)
        {
            return Err(bad());
        }
        Ok(value)
    }

    fn pk_covered(&self, row: usize) -> Result<bool, FormatError> {
        let flags = self
            .batch
            .column(PK_COVERED)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .ok_or_else(bad)?;
        if flags.is_null(row) {
            return Err(bad());
        }
        Ok(flags.value(row))
    }

    pub(crate) fn block_field(&self, row: usize, field: u64) -> bool {
        patches::touches(&self.batch, row, field)
    }

    pub(crate) fn descriptor(
        &self,
        layout: &Layout,
        row: usize,
        key_cap: usize,
    ) -> Result<(Arc<DataFileRef>, super::FilePatches), FormatError> {
        if row >= self.len() || self.batch.schema() != layout.shard {
            return Err(bad());
        }
        let DataType::Struct(fields) = schema::data_file() else {
            unreachable!("fixed descriptor schema")
        };
        let descriptor = StructArray::try_new(
            fields,
            self.batch.columns()[..schema::DATA_FILE_FIELDS].to_vec(),
            None,
        )
        .map_err(|_| bad())?;
        let file = values::DataFiles::new(&descriptor)?.get(row, key_cap)?;
        if layout
            .definition
            .as_ref()
            .is_some_and(|def| file.schema() != def.fingerprint())
        {
            return Err(FormatError::Corruption("file schema identity"));
        }
        let patches = self.patch_bindings(row, file.row_count())?;
        layout.check_patches(&patches)?;
        Ok((file, patches))
    }

    pub fn entry(&self, layout: &Layout, row: usize, key_cap: usize) -> Result<Entry, FormatError> {
        let (file, patches) = self.descriptor(layout, row, key_cap)?;
        let sparse = self.object(row, SPARSE)?.ok_or_else(bad)?;
        if sparse.kind() != super::ObjectKind::Sparse {
            return Err(bad());
        }
        let mut blooms = BTreeMap::new();
        for (offset, key) in layout.bloom_keys.iter().enumerate() {
            if let Some(value) = self.object(row, BLOOMS + offset)? {
                if value.kind() != super::ObjectKind::Bloom {
                    return Err(bad());
                }
                blooms.insert(*key, value);
            }
        }
        let covered = self.pk_covered(row)?;
        let statistics = RecordBatch::try_new(
            layout.statistics.clone(),
            self.batch.columns()[BLOOMS + layout.bloom_keys.len()..self.batch.num_columns() - 2]
                .iter()
                .map(|array| array.slice(row, 1))
                .collect(),
        )
        .map_err(|_| bad())?;
        let scalar_end = layout
            .statistics
            .fields()
            .iter()
            .position(|f| f.name().starts_with("max_bytes_"))
            .unwrap_or(statistics.num_columns());
        for columns in statistics.columns()[..scalar_end].chunks_exact(3) {
            let nulls = columns[2]
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(bad)?;
            if nulls.is_null(0)
                || nulls.value(0) > file.row_count()
                || columns[0].is_null(0) != columns[1].is_null(0)
            {
                return Err(bad());
            }
        }
        Ok(Entry {
            patches,
            file,
            sparse,
            blooms,
            pk_covered: covered,
            statistics,
        })
    }
}

#[derive(Clone)]
pub struct StoredShard {
    pub object: Arc<ObjectRef>,
    pub shard: Arc<Shard>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FilePosition {
    pub shard: usize,
    pub row: usize,
}
#[derive(Default)]
pub struct Shards {
    resident: Vec<StoredShard>,
    projected: Option<projection::Index>,
}
impl Shards {
    pub fn len(&self) -> usize {
        self.projected
            .as_ref()
            .map_or(self.resident.len(), |p| p.len())
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}
#[derive(Default)]
pub struct Directory {
    route_bytes: usize,
    pub trees: Roots,
    pub physical_rows: u64,
    #[cfg(test)]
    materialized: std::sync::atomic::AtomicUsize,
    pub shards: Shards,
    maxima: HashMap<u64, u64>,
    routing: routing::Routing,
    routes: HashMap<String, routing::Route>,
    stats: crate::format::FileSummary,
    pub(crate) overrides: Overrides,
}
impl Directory {
    #[cfg(test)]
    fn record_materialized(&self) {
        self.materialized
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(crate) fn materialized_count(&self) -> usize {
        self.materialized.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(crate) fn maximum(&self, id: u64, file: Option<&str>) -> u64 {
        if self.is_empty() {
            return 0;
        }
        let Some(file) = file else {
            return self.maxima.get(&id).copied().unwrap_or(u64::MAX);
        };
        let Some(pos) = self.position(file) else {
            return u64::MAX;
        };
        let Ok(stored) = self.stored(pos.shard) else {
            return u64::MAX;
        };
        stored
            .shard
            .batch()
            .column_by_name(&format!("max_bytes_{id}"))
            .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
            .map_or(u64::MAX, |a| a.value(pos.row))
    }

    pub fn range(&self, lower: &[u8], upper: &[u8]) -> Result<Vec<FilePosition>, FormatError> {
        let mut positions = Vec::new();
        for index in 0..self.shard_count() {
            let shard = self.stored(index)?;
            let (start, end) = shard.shard.envelope()?;
            if start <= upper && end >= lower {
                positions.extend(
                    shard
                        .shard
                        .range(lower, upper)?
                        .into_iter()
                        .map(|row| FilePosition { shard: index, row }),
                );
            }
        }
        Ok(positions)
    }

    #[cfg(test)]
    pub fn index(&self, layout: &Layout, caps: ArtifactCaps) -> Result<Vec<u8>, FormatError> {
        let objects = self
            .shards
            .resident
            .iter()
            .map(|shard| values::object(&shard.object))
            .collect::<Vec<_>>();
        let envelopes = self
            .shards
            .resident
            .iter()
            .map(|shard| shard.shard.envelope())
            .collect::<Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new(
            layout.index.clone(),
            vec![
                arrays::array(layout.index.field(0), &objects)?,
                Arc::new(BinaryArray::from_iter_values(
                    envelopes.iter().map(|value| value.0),
                )),
                Arc::new(BinaryArray::from_iter_values(
                    envelopes.iter().map(|value| value.1),
                )),
                Arc::new(UInt64Array::from_iter_values(
                    self.shards
                        .resident
                        .iter()
                        .map(|shard| shard.shard.len() as u64),
                )),
            ],
        )
        .map_err(|_| bad())?;
        codec::encode(&batch, caps)
    }
}

#[cfg(test)]
pub fn deletions(
    layout: &Layout,
    roots: &[Arc<SelectionRoot>],
    caps: ArtifactCaps,
) -> Result<Vec<u8>, FormatError> {
    if roots
        .windows(2)
        .any(|roots| roots[0].domain().2 >= roots[1].domain().2)
    {
        return Err(bad());
    }
    let mut modes = Vec::new();
    let mut objects = Vec::new();
    for root in roots {
        if root.domain().0 != layout.deletions.metadata()["kivodb.table"]
            || root.domain().1 != layout.deletions.metadata()["kivodb.history"]
        {
            return Err(bad());
        }
        let (mode, object) = match root.mode() {
            SelectionMode::All => (1, arrays::Cell::Null),
            SelectionMode::None => (2, arrays::Cell::Null),
            SelectionMode::Flat(object) => (4, values::object(object)),
        };
        modes.push(mode);
        objects.push(object);
    }
    let batch = RecordBatch::try_new(
        layout.deletions.clone(),
        vec![
            Arc::new(StringArray::from_iter_values(
                roots.iter().map(|root| root.domain().2),
            )),
            Arc::new(UInt64Array::from_iter_values(
                roots.iter().map(|root| root.domain().3),
            )),
            Arc::new(UInt64Array::from_iter_values(
                roots.iter().map(|root| root.cardinality()),
            )),
            Arc::new(UInt8Array::from(modes)),
            arrays::array(layout.deletions.field(4), &objects)?,
        ],
    )
    .map_err(|_| bad())?;
    codec::encode(&batch, caps)
}

mod update;
pub use update::Change;

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(crate) use tests::scan_fixture;

#[cfg(test)]
pub fn read_deletions(
    bytes: Bytes,
    object: &ObjectRef,
    layout: &Layout,
    caps: ArtifactCaps,
    max_files: usize,
) -> Result<Vec<Arc<SelectionRoot>>, FormatError> {
    if bytes.len() as u64 != object.length() {
        return Err(bad());
    }
    let batch = codec::decode(
        bytes,
        object.digest(),
        layout.deletions.clone(),
        caps,
        max_files,
    )?;
    deletions_from_batch(&batch, layout)
}

#[cfg(test)]
pub(crate) fn deletions_from_batch(
    batch: &RecordBatch,
    layout: &Layout,
) -> Result<Vec<Arc<SelectionRoot>>, FormatError> {
    let ids = batch
        .column(0)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(bad)?;
    let rows = batch
        .column(1)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(bad)?;
    let counts = batch
        .column(2)
        .as_any()
        .downcast_ref::<UInt64Array>()
        .ok_or_else(bad)?;
    let modes = batch
        .column(3)
        .as_any()
        .downcast_ref::<UInt8Array>()
        .ok_or_else(bad)?;
    let objects = batch
        .column(4)
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(bad)?;
    if rows.null_count() != 0 || counts.null_count() != 0 || modes.null_count() != 0 {
        return Err(bad());
    }
    let mut result = Vec::new();
    for row in 0..batch.num_rows() {
        if ids.is_null(row) || (row > 0 && ids.value(row - 1) >= ids.value(row)) {
            return Err(bad());
        }
        let mode = match (modes.value(row), objects.is_null(row)) {
            (1, true) => SelectionMode::All,
            (2, true) => SelectionMode::None,
            (4, false) => {
                SelectionMode::Flat(values::Objects::new(&objects.slice(row, 1))?.get(0)?)
            }
            _ => return Err(bad()),
        };
        result.push(Arc::new(SelectionRoot::new(
            layout.deletions.metadata()["kivodb.table"].clone(),
            layout.deletions.metadata()["kivodb.history"].clone(),
            ids.value(row).into(),
            rows.value(row),
            counts.value(row),
            mode,
        )?));
    }
    Ok(result)
}
