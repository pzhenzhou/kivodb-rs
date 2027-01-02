//! One committed traversal position and a bounded shard-local pruning window.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::UInt64Array;
use arrow_schema::SchemaRef;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, utils};
use datafusion::physical_optimizer::pruning::{PruningPredicate, PruningPredicateBuilder};

use super::pages::{PageReader, ScanPages};
use super::prune::{self, BloomReader, PruningColumns, ZonemapStatistics};
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::domain::key::KeyCodec;
use crate::format::page::LeafValue;
use crate::format::zonemap::{FilePosition, Shard, Snapshot};
use crate::format::{DirectoryKind, FileState, format_error};
use crate::index::Container;
use crate::query::dynamic::extract::DynamicPlan;
use crate::query::error;
use crate::query::snapshot::QuerySnapshot;
use crate::resources::Retained;
use crate::storage::analytics::zonemap::{DirectoryCursor, Slice};

const WINDOW: usize = 64;

pub(in crate::query) struct Candidates {
    proof: Option<(Arc<PruningPredicate>, PruningColumns)>,
    interval: Option<(Vec<u8>, Vec<u8>)>,
}

#[derive(Default)]
pub(in crate::query) struct Position {
    cursor: Option<Arc<DirectoryCursor>>,
    pages: ScanPages,
    leaf: Option<Arc<Slice>>,
    entry: usize,
    shard: Option<Arc<Input>>,
    next_row: usize,
}

struct Input {
    index: usize,
    shard: Arc<Shard>,
    _charge: MemoryReservation,
}

pub(in crate::query) struct Survivors {
    input: Arc<Input>,
    rows: Vec<usize>,
    _charge: MemoryReservation,
}

impl Survivors {
    #[cfg(test)]
    pub(in crate::query) fn window_bytes(&self) -> usize {
        self._charge.size()
    }

    pub(in crate::query) fn len(&self) -> usize {
        self.rows.len()
    }

    pub(in crate::query) fn file(
        &self,
        snapshot: &QuerySnapshot,
        index: usize,
    ) -> Result<FileState, EngineError> {
        let files = directory(snapshot).expect("candidate directory");
        let position = FilePosition {
            shard: self.input.index,
            row: self.rows[index],
        };
        let row = files
            .scan_row(position, &self.input.shard)
            .map_err(format_error)?;
        files
            .scan_file(row, &self.input.shard)
            .map_err(format_error)
    }
}

fn directory(snapshot: &QuerySnapshot) -> Option<&Snapshot> {
    snapshot.view().directories()?.files.as_deref()
}

impl Candidates {
    pub(in crate::query) fn new(
        snapshot: &QuerySnapshot,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        strict: bool,
        schema: &SchemaRef,
        dynamic: Option<&DynamicPlan>,
    ) -> Result<Self, EngineError> {
        let Some(predicate) = predicate else {
            return Ok(Self {
                proof: None,
                interval: None,
            });
        };
        let interval = if strict {
            None
        } else {
            interval(snapshot, &predicate)
        };
        let (predicate, columns) =
            prune::rewrite(predicate, snapshot.view().schema(), schema, dynamic)?;
        let proof = PruningPredicateBuilder::new()
            .with_file_schema(columns.schema.clone())
            .build(predicate)
            .filter(|p| !p.always_true())
            .map(|p| (p, columns));
        Ok(Self { proof, interval })
    }
}

impl Position {
    pub(in crate::query) fn try_clone(&self) -> Result<Self, EngineError> {
        Ok(Self {
            cursor: self.cursor.clone(),
            pages: self.pages.try_clone()?,
            leaf: self.leaf.clone(),
            entry: self.entry,
            shard: self.shard.clone(),
            next_row: self.next_row,
        })
    }

    /// Work on a private continuation. Publish it only with the survivor rows.
    pub(in crate::query) async fn refill(
        &mut self,
        snapshot: &Arc<QuerySnapshot>,
        blooms: &BloomReader,
        candidates: &Candidates,
    ) -> Result<Option<Survivors>, EngineError> {
        if candidates
            .interval
            .as_ref()
            .is_some_and(|(low, high)| low > high)
        {
            return Ok(None);
        }
        let Some(files) = directory(snapshot) else {
            return Ok(None);
        };
        loop {
            if blooms.reads.registration.is_cancelled() {
                return Err(blooms.reads.registration.stop_reason());
            }
            if self.shard.is_none()
                && !self
                    .advance(snapshot, files, blooms, candidates.interval.as_ref())
                    .await?
            {
                return Ok(None);
            }
            let input = self.shard.as_ref().expect("open pruning shard").clone();
            let shard = &input.shard;
            let charge = MemoryConsumer::new("scan candidate window")
                .register(blooms.reads.registration.memory());
            let start = self.next_row;
            let mut count = (shard.len() - start).min(WINDOW);
            let width = candidates
                .proof
                .as_ref()
                .map_or(0, |(_, c)| c.schema.fields().len());
            loop {
                let bytes = count.saturating_mul(256 + width * 32);
                match charge.try_grow(bytes) {
                    Ok(()) => break,
                    Err(e) if count == 1 => return Err(error::from_datafusion(e)),
                    Err(_) => count /= 2,
                }
            }
            let end = start + count;
            let mut rows = (start..end)
                .map(|row| {
                    files
                        .scan_row(
                            FilePosition {
                                shard: input.index,
                                row,
                            },
                            shard,
                        )
                        .map_err(format_error)
                })
                .collect::<Result<Vec<_>, _>>()?;
            if let Some((pruning, columns)) = &candidates.proof {
                let updates = snapshot.view().roots().updates();
                let mut containers = HashMap::new();
                let mut keys = Vec::new();
                for file in &rows {
                    let key = shard.key(file.position.row).map_err(format_error)?;
                    let container = Container::Base(key);
                    if updates.contains(&container) {
                        keys.push((file.id, container));
                    }
                }
                containers.extend(keys.iter().map(|(id, key)| (*id, key)));
                let dynamic = snapshot
                    .view()
                    .schema()
                    .fields()
                    .iter()
                    .find(|f| f.logical_type == crate::common::schema::LogicalType::Dynamic)
                    .map(|f| f.id);
                let stats = ZonemapStatistics {
                    updates: &updates,
                    containers: &containers,
                    dynamic,
                    snapshot: files,
                    shard,
                    files: &rows,
                    columns,
                    selection: None,
                    blooms: None,
                };
                let mut keep = pruning.prune(&stats).map_err(error::from_datafusion)?;
                stats.preserve_errors(&mut keep);
                rows = rows
                    .into_iter()
                    .zip(keep)
                    .filter_map(|(row, keep)| keep.then_some(row))
                    .collect();
                if let Some(loaded) = blooms
                    .load(snapshot, columns, pruning, shard, &rows)
                    .await?
                {
                    let selection =
                        UInt64Array::from_iter_values(rows.iter().map(|f| f.position.row as u64));
                    let stats = ZonemapStatistics {
                        updates: &updates,
                        containers: &containers,
                        dynamic,
                        snapshot: files,
                        shard,
                        files: &rows,
                        columns,
                        selection: Some(&selection),
                        blooms: Some(&loaded),
                    };
                    let mut keep = pruning.prune(&stats).map_err(error::from_datafusion)?;
                    stats.preserve_errors(&mut keep);
                    rows = rows
                        .into_iter()
                        .zip(keep)
                        .filter_map(|(row, keep)| keep.then_some(row))
                        .collect();
                }
            }
            let mut surviving = Vec::with_capacity(rows.len());
            for row in rows {
                if files.scan_root(row).map_err(format_error)?.cardinality() < row.rows {
                    surviving.push(row.position.row);
                }
            }
            if end == shard.len() {
                self.shard = None;
                self.next_row = 0;
            } else {
                self.next_row = end
            }
            if !surviving.is_empty() {
                return Ok(Some(Survivors {
                    input,
                    rows: surviving,
                    _charge: charge,
                }));
            }
            tokio::task::yield_now().await;
        }
    }
}

impl Position {
    async fn advance(
        &mut self,
        snapshot: &QuerySnapshot,
        files: &Snapshot,
        blooms: &BloomReader,
        interval: Option<&(Vec<u8>, Vec<u8>)>,
    ) -> Result<bool, EngineError> {
        let reads = &blooms.reads;
        let pool = reads.registration.memory();
        let directory = &files.directory;
        let roots = directory.scan_roots().map_err(format_error)?;
        let charge = MemoryConsumer::new("scan shard").register(pool);
        let (index, expected) = if let Some(roots) = roots {
            let format = snapshot
                .view()
                .history_format()
                .ok_or_else(|| corrupt("missing scan format"))?;
            let source = PageReader {
                pages: &self.pages,
                cache: &blooms.cache,
                reads,
                limits: format.limits(),
                key_bytes: snapshot.view().schema().limits().max_key_bytes,
            };
            let reserve = |bytes: u64| {
                let lease = MemoryConsumer::new("scan directory page").register(pool);
                lease
                    .try_grow(usize::try_from(bytes).unwrap_or(usize::MAX))
                    .map_err(error::from_datafusion)?;
                Ok(Retained::new(lease))
            };
            while self
                .leaf
                .as_ref()
                .is_none_or(|leaf| self.entry == leaf.entries.len())
            {
                let mut cursor = match self.cursor.take() {
                    Some(cursor) => Arc::unwrap_or_clone(cursor),
                    None => DirectoryCursor::new(&files.layout, roots, DirectoryKind::Files)?,
                };
                let range = interval.map(|(a, b)| (a.as_slice(), b.as_slice()));
                let Some(slice) = cursor
                    .next(&source, range, &reserve, &|| reads.deadline(), &|| {})
                    .await?
                else {
                    return Ok(false);
                };
                self.cursor = Some(Arc::new(cursor));
                self.entry = 0;
                self.leaf = Some(Arc::new(slice));
                if self.leaf.as_ref().is_some_and(|s| s.entries.len() == 0) {
                    tokio::task::yield_now().await
                }
            }
            let entry = &self
                .leaf
                .as_ref()
                .expect("directory leaf")
                .entries
                .as_slice()[self.entry];
            let LeafValue::FileShard { object, .. } = &entry.value else {
                return Err(corrupt("file shard leaf"));
            };
            let id =
                crate::format::page::FileKey::directory_id(&entry.key).map_err(format_error)?;
            let pos = directory
                .position(id)
                .ok_or_else(|| corrupt("missing projected shard"))?;
            charge
                .try_grow(object.length() as usize)
                .map_err(error::from_datafusion)?;
            (pos.shard, Some((object, &entry.key)))
        } else {
            if self.entry == directory.shard_count() {
                return Ok(false);
            }
            charge
                .try_grow(
                    directory
                        .scan_shard_bytes(self.entry)
                        .map_err(format_error)?,
                )
                .map_err(error::from_datafusion)?;
            (self.entry, None)
        };
        let stored = directory.stored(index).map_err(format_error)?;
        if let Some((object, key)) = expected
            && (stored.object != *object
                || stored.shard.key(0).map_err(format_error)?.directory_key() != *key)
        {
            return Err(corrupt("scan shard binding"));
        }
        charge
            .try_resize(stored.shard.memory_bytes())
            .map_err(error::from_datafusion)?;
        self.shard = Some(Arc::new(Input {
            index,
            shard: stored.shard,
            _charge: charge,
        }));
        self.entry += 1;
        Ok(true)
    }
}

// Only the leading immutable PK component has a simple order-preserving
// scalar encoding. Widen both endpoints to the directory prefix precision.
fn interval(
    snapshot: &QuerySnapshot,
    predicate: &Arc<dyn PhysicalExpr>,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let view = snapshot.view();
    let layout = view.history_format()?.layout();
    let key = layout.cluster_fields().first()?;
    if !layout.primary_fields().contains(key) || key.0.len() != 1 {
        return None;
    }
    let table = view.schema();
    let (field, _) = table.resolve(key).ok()?;
    let expected = crate::storage::relation::arrow_type(&field.logical_type);
    let mut lower: Option<Vec<u8>> = None;
    let mut upper: Option<Vec<u8>> = None;
    for part in utils::split_conjunction(predicate) {
        let Some(expr) = part.downcast_ref::<BinaryExpr>() else {
            continue;
        };
        let Some((column, op, value)) = comparison(expr) else {
            continue;
        };
        if column.name() != field.name
            || value.is_null()
            || !prune::compatible(&value.data_type(), &expected)
        {
            continue;
        }
        let array = value.to_array_of_size(1).ok()?;
        let encoded = KeyCodec::new(table.limits())
            .field_tuple(array.as_ref(), &field.logical_type, 0)
            .ok()?;
        let bytes = encoded.as_bytes();
        if matches!(op, Operator::Eq | Operator::Gt | Operator::GtEq)
            && lower.as_deref().is_none_or(|v| v < bytes)
        {
            lower = Some(bytes.to_vec());
        }
        if matches!(op, Operator::Eq | Operator::Lt | Operator::LtEq)
            && upper.as_deref().is_none_or(|v| v > bytes)
        {
            upper = Some(bytes.to_vec());
        }
    }
    if lower.is_none() && upper.is_none() {
        return None;
    }
    // Check full keys first. Contradictory bounds may have identical prefixes.
    if let (Some(low), Some(high)) = (&lower, &upper)
        && low > high
    {
        return Some((low.clone(), high.clone()));
    }
    let mut low = lower.unwrap_or_default();
    let mut high = upper.unwrap_or_default();
    low.resize(8, 0);
    high.resize(8, 255);
    Some((low, high))
}

fn comparison(expr: &BinaryExpr) -> Option<(&Column, Operator, &datafusion::common::ScalarValue)> {
    if let Some(col) = expr.left().downcast_ref::<Column>() {
        Some((
            col,
            *expr.op(),
            expr.right().downcast_ref::<Literal>()?.value(),
        ))
    } else {
        Some((
            expr.right().downcast_ref::<Column>()?,
            expr.op().swap()?,
            expr.left().downcast_ref::<Literal>()?.value(),
        ))
    }
}
