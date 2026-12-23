//! Immutable Arrow file metadata. Deletion changes do not change shard rows.
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use arrow_array::{
    Array, BinaryArray, BooleanArray, RecordBatch, StringArray, StructArray, UInt8Array,
    UInt64Array,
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

pub mod selection;
mod snapshot;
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
    pub(crate) index: SchemaRef,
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
        fields.push(Field::new("fixed_override", schema::object(), true));
        fields.push(Field::new("dynamic_override", schema::object(), true));
        fields.push(Field::new("fixed_ids", DataType::Binary, true));
        fields.push(Field::new(
            "patch_objects",
            DataType::List(Arc::new(Field::new("item", schema::object(), false))),
            true,
        ));
        fields.push(Field::new("patch_index", DataType::Binary, true));
        let make = |kind: &str, fields: Vec<Field>| {
            let version = if kind == "zonemap-shard" { 4 } else { 1 };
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
            index: make(
                "zonemap-index",
                vec![
                    Field::new("shard_object", schema::object(), false),
                    Field::new("envelope_min", DataType::Binary, false),
                    Field::new("envelope_max", DataType::Binary, false),
                    Field::new("file_count", DataType::UInt64, false),
                ],
            ),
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
        let old_dynamic = patches.legacy(super::LegacyPatch::Dynamic).is_some();
        if old_dynamic && !def.fields().iter().any(dynamic) {
            return Err(bad());
        }
        for &id in patches.fields() {
            if dynamic(field(id)?) {
                return Err(bad());
            }
        }
        for group in patches.groups() {
            let is_dynamic = dynamic(field(group[0].field())?);
            for pack in group {
                if dynamic(field(pack.field())?) != is_dynamic
                    || (is_dynamic && (pack.dense() || old_dynamic))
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
    pub fn memory_bytes(&self) -> usize {
        crate::resources::arrow_memory::retained_bytes(self.batch.columns())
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
        for fixed in [true, false] {
            let cells = entries
                .iter()
                .map(|entry| {
                    let object = if fixed {
                        entry.patches.legacy(crate::format::LegacyPatch::Fixed)
                    } else {
                        entry.patches.legacy(crate::format::LegacyPatch::Dynamic)
                    };
                    object.map_or(arrays::Cell::Null, |o| values::object(o))
                })
                .collect::<Vec<_>>();
            columns.push(arrays::array(layout.shard.field(columns.len()), &cells)?);
        }
        columns.push(Arc::new(BinaryArray::from_iter(entries.iter().map(
            |entry| {
                entry
                    .patches
                    .legacy(crate::format::LegacyPatch::Fixed)
                    .map(|_| {
                        entry
                            .patches
                            .fields()
                            .iter()
                            .flat_map(|id| id.to_le_bytes())
                            .collect::<Vec<_>>()
                    })
            },
        ))));
        patches::append(&mut columns, layout, entries)?;
        Self::checked(RecordBatch::try_new(layout.shard.clone(), columns).map_err(|_| bad())?)
    }

    fn checked(batch: RecordBatch) -> Result<Self, FormatError> {
        let shard = Self {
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

    pub fn entry(&self, layout: &Layout, row: usize, key_cap: usize) -> Result<Entry, FormatError> {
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
            self.batch.columns()[BLOOMS + layout.bloom_keys.len()..self.batch.num_columns() - 5]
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
        let patches = self.patch_bindings(row, file.row_count())?;
        layout.check_patches(&patches)?;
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

pub struct StoredShard {
    pub object: Arc<ObjectRef>,
    pub shard: Arc<Shard>,
}
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct FilePosition {
    pub shard: usize,
    pub row: usize,
}
pub struct Directory {
    #[cfg(test)]
    materialized: std::sync::atomic::AtomicUsize,
    pub shards: Vec<StoredShard>,
    maxima: HashMap<u64, u64>,
    positions: HashMap<String, FilePosition>,
    // Derived only from immutable uncovered shard rows. Replace with the directory.
    uncovered: HashMap<String, crate::format::page::FileKey>,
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

    pub fn new(shards: Vec<StoredShard>) -> Result<Self, FormatError> {
        let mut maxima = HashMap::<u64, u64>::new();
        let mut positions = HashMap::new();
        let mut uncovered = HashMap::new();
        let mut previous: Option<(Vec<u8>, String)> = None;
        for (index, shard) in shards.iter().enumerate() {
            let batch = shard.shard.batch();
            for (field, array) in batch.schema_ref().fields().iter().zip(batch.columns()) {
                if let Some(id) = field.name().strip_prefix("max_bytes_") {
                    let values = array
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(bad)?;
                    let max = maxima.entry(id.parse().map_err(|_| bad())?).or_default();
                    *max = (*max).max(values.values().iter().copied().max().unwrap_or_default());
                }
            }
            for row in 0..shard.shard.len() {
                let id = shard.shard.ids()?.value(row);
                let key = (shard.shard.lower()?.value(row).to_vec(), id.to_owned());
                if previous.as_ref().is_some_and(|previous| previous >= &key)
                    || positions
                        .insert(id.to_owned(), FilePosition { shard: index, row })
                        .is_some()
                {
                    return Err(bad());
                }
                if !shard.shard.pk_covered(row)? {
                    uncovered.insert(
                        id.to_owned(),
                        crate::format::page::FileKey::new(key.0.clone(), key.1.clone())?,
                    );
                }
                previous = Some(key);
            }
        }
        Ok(Self {
            shards,
            maxima,
            positions,
            uncovered,
            #[cfg(test)]
            materialized: Default::default(),
        })
    }

    pub(crate) fn maximum(&self, id: u64, file: Option<&str>) -> u64 {
        if self.positions.is_empty() {
            return 0;
        }
        let Some(file) = file else {
            return self.maxima.get(&id).copied().unwrap_or(u64::MAX);
        };
        let Some(pos) = self.position(file) else {
            return u64::MAX;
        };
        self.shards[pos.shard]
            .shard
            .batch()
            .column_by_name(&format!("max_bytes_{id}"))
            .and_then(|a| a.as_any().downcast_ref::<UInt64Array>())
            .map_or(u64::MAX, |a| a.value(pos.row))
    }

    pub fn len(&self) -> usize {
        self.positions.len()
    }

    pub fn is_empty(&self) -> bool {
        self.positions.is_empty()
    }

    /// Resident array and lookup allocations. Shared shards retain their charge
    /// with the owner; callers must not charge the same Arc twice.
    pub fn lookup_bytes(&self) -> usize {
        self.uncovered.capacity() * 40
            + self
                .uncovered
                .values()
                .map(|key| 64 + key.file_id().len() * 2 + key.cluster_min().len())
                .sum::<usize>()
            + self.positions.capacity()
                * (std::mem::size_of::<String>() + std::mem::size_of::<FilePosition>() + 1)
            + self.positions.keys().map(String::capacity).sum::<usize>()
    }

    pub(crate) fn uncovered_key(&self, file: &str) -> Option<&crate::format::page::FileKey> {
        self.uncovered.get(file)
    }

    pub fn position(&self, file: &str) -> Option<&FilePosition> {
        self.positions.get(file)
    }

    pub fn range(&self, lower: &[u8], upper: &[u8]) -> Result<Vec<FilePosition>, FormatError> {
        let mut positions = Vec::new();
        for (index, shard) in self.shards.iter().enumerate() {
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

    pub fn index(&self, layout: &Layout, caps: ArtifactCaps) -> Result<Vec<u8>, FormatError> {
        let objects = self
            .shards
            .iter()
            .map(|shard| values::object(&shard.object))
            .collect::<Vec<_>>();
        let envelopes = self
            .shards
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
                    self.shards.iter().map(|shard| shard.shard.len() as u64),
                )),
            ],
        )
        .map_err(|_| bad())?;
        codec::encode(&batch, caps)
    }
}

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

/// Authenticated shard index; envelopes are rechecked against loaded arrays.
pub struct Index {
    entries: Vec<ShardReference>,
}
pub struct ShardReference {
    pub object: Arc<ObjectRef>,
    pub envelope_min: Vec<u8>,
    pub envelope_max: Vec<u8>,
    pub file_count: u64,
}
impl Index {
    pub fn decode(
        bytes: Bytes,
        object: &ObjectRef,
        layout: &Layout,
        caps: ArtifactCaps,
        max_shards: usize,
    ) -> Result<Self, FormatError> {
        if bytes.len() as u64 != object.length() {
            return Err(bad());
        }
        let batch = codec::decode(
            bytes,
            object.digest(),
            layout.index.clone(),
            caps,
            max_shards,
        )?;
        Self::from_batch(&batch)
    }

    pub(crate) fn from_batch(batch: &RecordBatch) -> Result<Self, FormatError> {
        let objects = batch
            .column(0)
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(bad)?;
        let objects = values::Objects::new(objects)?;
        let lower = batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(bad)?;
        let upper = batch
            .column(2)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .ok_or_else(bad)?;
        let counts = batch
            .column(3)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(bad)?;
        if lower.null_count() != 0 || upper.null_count() != 0 || counts.null_count() != 0 {
            return Err(bad());
        }
        let mut entries = Vec::new();
        for row in 0..batch.num_rows() {
            if counts.value(row) == 0
                || lower.value(row).is_empty()
                || lower.value(row) > upper.value(row)
                || (row > 0 && lower.value(row - 1) > lower.value(row))
            {
                return Err(bad());
            }
            entries.push(ShardReference {
                object: objects.get(row)?,
                envelope_min: lower.value(row).to_vec(),
                envelope_max: upper.value(row).to_vec(),
                file_count: counts.value(row),
            });
        }
        Ok(Self { entries })
    }

    pub fn entries(&self) -> &[ShardReference] {
        &self.entries
    }

    pub fn assemble(self, shards: Vec<Arc<Shard>>) -> Result<Directory, FormatError> {
        if shards.len() != self.entries.len() {
            return Err(bad());
        }
        let mut stored = Vec::new();
        for (entry, shard) in self.entries.into_iter().zip(shards) {
            let (lower, upper) = shard.envelope()?;
            if entry.file_count != shard.len() as u64
                || entry.envelope_min != lower
                || entry.envelope_max != upper
            {
                return Err(bad());
            }
            stored.push(StoredShard {
                object: entry.object,
                shard,
            });
        }
        Directory::new(stored)
    }
}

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
