//! Bind declared field paths to resident file statistics. Virtual columns
//! exist only while DataFusion derives the conservative pruning predicate.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{Array, ArrayRef, BooleanArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::take;
use datafusion::common::Column as LogicalColumn;
use datafusion::common::pruning::PruningStatistics;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::physical_expr::expressions::{Column, Literal};
use datafusion::physical_expr::{PhysicalExpr, ScalarFunctionExpr};
use datafusion::physical_optimizer::pruning::PruningPredicate;
use datafusion::scalar::ScalarValue;
use futures_util::{StreamExt, stream};

use crate::common::schema::{FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::key::KeyCodec;
use crate::format::zonemap::bloom::Bloom;
use crate::format::zonemap::{self, Statistic};
use crate::query::cache::ReadCache;
use crate::query::error;
use crate::query::objects::QueryReads;
use crate::query::snapshot::QuerySnapshot;
use crate::storage::analytics::ObjectRef;
use crate::storage::relation;

/// Column names belong to the pruning schema, including virtual Struct fields.
pub(super) struct PruningColumns {
    pub(super) schema: SchemaRef,
    paths: HashMap<String, (FieldPath, DataType)>,
    dynamic: HashMap<String, crate::query::dynamic::statistics::Path>,
    strict: Vec<Option<String>>,
}

/// One container per file in one authenticated shard. Physical statistics
/// cover visible rows even after deletions, so their bounds remain conservative.
pub(super) struct ZonemapStatistics<'a> {
    pub(super) updates: &'a crate::index::UpdateSegment,
    pub(super) containers: &'a HashMap<&'a str, &'a crate::index::Container>,
    pub(super) dynamic: Option<u64>,
    pub(super) snapshot: &'a zonemap::Snapshot,
    pub(super) shard: &'a zonemap::Shard,
    pub(super) files: &'a [zonemap::FileRow<'a>],
    pub(super) columns: &'a PruningColumns,
    /// Original shard row ordinals for the second pass's surviving files.
    pub(super) selection: Option<&'a UInt64Array>,
    pub(super) blooms: Option<&'a LoadedBlooms>,
}

impl ZonemapStatistics<'_> {
    fn affected(
        &self,
        f: &zonemap::FileRow<'_>,
        member: Option<&crate::domain::path::CanonicalPath>,
    ) -> bool {
        self.dynamic.is_some_and(|id| {
            let shard = self.shard;
            (shard.block_field(f.position.row, id)
                && shard
                    .patch_bindings(f.position.row, f.rows)
                    .map_or(true, |refs| {
                        refs.packs()
                            .any(|p| p.field() == id && refs.depends(p, member))
                    }))
                || self
                    .containers
                    .get(f.id)
                    .is_some_and(|c| self.updates.affects(c, id, member))
        })
    }

    pub(super) fn preserve_errors(&self, keep: &mut [bool]) {
        for name in &self.columns.strict {
            let Some(path) = name.as_ref().and_then(|n| self.columns.dynamic.get(n)) else {
                keep.fill(true);
                return;
            };
            let member = path.member();
            for (keep, file) in keep.iter_mut().zip(self.files) {
                if !*keep {
                    *keep = !path
                        .complete(self.snapshot.directory.dynamic_at(file.position).as_deref())
                        || self.affected(file, member.as_ref());
                }
            }
        }
    }

    fn values(&self, column: &LogicalColumn, kind: Statistic) -> Option<ArrayRef> {
        if let Some(path) = self.columns.dynamic.get(&column.name) {
            let unknown = path.null_scalar(kind)?;
            let member = path.member();
            return ScalarValue::iter_to_array(self.files.iter().map(|f| {
                if self.affected(f, member.as_ref()) {
                    return unknown.clone();
                }
                path.value(
                    self.snapshot.directory.dynamic_at(f.position).as_deref(),
                    kind,
                )
                .unwrap_or_else(|| unknown.clone())
            }))
            .ok();
        }
        let (path, declared) = self.columns.paths.get(&column.name)?;
        let expected = match kind {
            Statistic::Min | Statistic::Max => declared,
            Statistic::Nulls => &DataType::UInt64,
        };
        let name = zonemap::statistic_name(kind, path);
        let values = self.shard.batch().column_by_name(&name)?;
        if values.data_type() != expected {
            return None;
        }
        let values = match self.selection {
            Some(selection) => take::take(values.as_ref(), selection, None).ok()?,
            None => values.slice(self.files.first()?.position.row, self.files.len()),
        };
        let id = path.0[0];
        let masked = |file: &zonemap::FileRow<'_>| {
            (matches!(kind, Statistic::Nulls) || path.0.len() > 1)
                && self.shard.block_field(file.position.row, id)
        };
        if !self.files.iter().any(masked)
            && !self
                .containers
                .values()
                .any(|c| self.updates.touches(c, id))
        {
            return Some(values);
        }
        let unknown = ScalarValue::try_from(expected).ok()?;
        let mut result = Vec::with_capacity(self.files.len());
        for (index, file) in self.files.iter().enumerate() {
            if masked(file) {
                result.push(unknown.clone());
                continue;
            }
            let mut value = ScalarValue::try_from_array(&values, index).ok()?;
            if let Some(c) = self.containers.get(file.id)
                && self.updates.touches(c, id)
            {
                if matches!(kind, Statistic::Nulls) || path.0.len() > 1 {
                    value = unknown.clone();
                } else if !value.is_null() {
                    let minimum = matches!(kind, Statistic::Min);
                    for (array, at) in self.updates.bounds(id, c, minimum) {
                        let candidate = ScalarValue::try_from_array(array, at).ok()?;
                        if (minimum && candidate < value) || (!minimum && candidate > value) {
                            value = candidate
                        }
                    }
                }
            }
            result.push(value);
        }
        ScalarValue::iter_to_array(result).ok()
    }
}

impl PruningStatistics for ZonemapStatistics<'_> {
    fn min_values(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Min)
    }

    fn max_values(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Max)
    }

    fn num_containers(&self) -> usize {
        self.files.len()
    }

    fn null_counts(&self, column: &LogicalColumn) -> Option<ArrayRef> {
        self.values(column, Statistic::Nulls)
    }

    fn row_counts(&self) -> Option<ArrayRef> {
        Some(Arc::new(UInt64Array::from_iter_values(
            self.files.iter().map(|file| file.rows),
        )))
    }

    fn contained(
        &self,
        column: &LogicalColumn,
        values: &HashSet<ScalarValue>,
    ) -> Option<BooleanArray> {
        let loaded = self.blooms?;
        let filters = loaded.by_column.get(&column.name)?;
        let (path, expected) = self.columns.paths.get(&column.name)?;
        let (field, _) = loaded.definition.resolve(path).ok()?;
        let codec = KeyCodec::new(loaded.definition.limits());
        let hashes: Option<Vec<_>> = values
            .iter()
            .map(|value| {
                if !compatible(&value.data_type(), expected) {
                    return None;
                }
                let array = value.to_array_of_size(1).ok()?;
                codec
                    .field_tuple(array.as_ref(), &field.logical_type, 0)
                    .ok()
                    .map(|key| Bloom::hash_key(key.as_bytes()))
            })
            .collect();
        let hashes = hashes?;
        Some(BooleanArray::from(
            filters
                .iter()
                .zip(self.files)
                .map(|(filter, file)| {
                    let filter = filter.as_ref()?;
                    hashes
                        .iter()
                        .all(|&hash| {
                            !filter.may_contain_hash(hash)
                                && !self
                                    .containers
                                    .get(file.id)
                                    .is_some_and(|c| self.updates.may_contain(path.0[0], c, hash))
                        })
                        .then_some(false)
                })
                .collect::<Vec<_>>(),
        ))
    }
}

/// Only this query's remaining candidates receive Bloom reads.
#[derive(Clone)]
pub(in crate::query) struct BloomReader {
    pub(in crate::query) cache: Arc<ReadCache>,
    pub(in crate::query) reads: QueryReads,
    pub(in crate::query) partitions: usize,
}

/// Reservations follow decoded filters until the second pruning pass finishes.
#[must_use]
pub(super) struct LoadedBlooms {
    by_column: HashMap<String, Vec<Option<Arc<crate::query::Metadata<Bloom>>>>>,
    definition: Arc<TableDef>,
    _metadata: MemoryReservation,
    charges: Vec<(
        MemoryReservation,
        Option<crate::query::memory::pins::LogicalPin>,
    )>,
}

struct BloomRequest {
    file: usize,
    column: usize,
    object: Arc<ObjectRef>,
}

struct CompletedBloom {
    request: BloomRequest,
    value: ReadBloom,
}

struct ReadBloom {
    bloom: Arc<crate::query::Metadata<Bloom>>,
    charge: MemoryReservation,
    pin: Option<crate::query::memory::pins::LogicalPin>,
}

impl BloomReader {
    pub(super) async fn load(
        &self,
        snapshot: &Arc<QuerySnapshot>,
        columns: &PruningColumns,
        predicate: &PruningPredicate,
        shard: &zonemap::Shard,
        files: &[zonemap::FileRow<'_>],
    ) -> Result<Option<LoadedBlooms>, EngineError> {
        let view = snapshot.view();
        let Some(format) = view.history_format() else {
            return Ok(None);
        };
        let Some(zonemap) = view
            .directories()
            .and_then(|directory| directory.files.as_ref())
        else {
            return Ok(None);
        };
        let definition = view.schema();
        let mut wanted = Vec::new();
        for guarantee in predicate.literal_guarantees() {
            let name = &guarantee.column.name;
            if wanted.iter().any(|(existing, _)| existing == name) {
                continue;
            }
            let Some((path, _)) = columns.paths.get(name) else {
                continue;
            };
            if let Some(key) = definition.keys().iter().find(|key| {
                key.fields.len() == 1
                    && &key.fields[0] == path
                    && format.layout().bloom_keys().contains(&key.id)
            }) {
                wanted.push((name.clone(), key.id));
            }
        }
        if wanted.is_empty() || files.is_empty() {
            return Ok(None);
        }
        let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
        let metadata = MemoryConsumer::new("Bloom candidates").register(&pool);
        let count =
            files
                .len()
                .checked_mul(wanted.len())
                .ok_or(EngineError::ResourceExhausted {
                    resource: "query memory",
                })?;
        let bytes = count
            .checked_mul(
                size_of::<Option<Arc<crate::query::Metadata<Bloom>>>>()
                    + size_of::<Bloom>()
                    + size_of::<BloomRequest>()
                    + size_of::<MemoryReservation>(),
            )
            .ok_or(EngineError::ResourceExhausted {
                resource: "query memory",
            })?;
        metadata.try_grow(bytes).map_err(error::from_datafusion)?;
        let loaded = LoadedBlooms {
            by_column: wanted
                .iter()
                .map(|(name, _)| {
                    (
                        name.clone(),
                        std::iter::repeat_with(|| None).take(files.len()).collect(),
                    )
                })
                .collect(),
            definition: definition.clone(),
            _metadata: metadata,
            charges: Vec::with_capacity(count),
        };
        let mut requests = Vec::with_capacity(count);
        for (file, state) in files.iter().enumerate() {
            let position = state.position;
            for (column, (_, key)) in wanted.iter().enumerate() {
                if let Some(object) = shard
                    .bloom(
                        &zonemap.layout,
                        position.row,
                        *key,
                        definition.limits().max_key_bytes,
                    )
                    .map_err(failure::corrupt)?
                {
                    requests.push(BloomRequest {
                        file,
                        column,
                        object,
                    });
                }
            }
        }
        if requests.is_empty() {
            return Ok(None);
        }
        // A partition can disappear while its reads are suspended. Give the
        // window one owner independent of the DataFusion stream. A closed
        // receiver stops admission, but never drops an accepted read.
        let reader = self.clone();
        let snapshot = snapshot.clone();
        let guard = self.reads.registration.track_blooms();
        let (send, receive) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let result = reader.read_window(requests, wanted, loaded, &send).await;
            let _ = send.send(result);
            drop((reader, snapshot));
            drop(guard);
        });
        receive
            .await
            .map_err(|error| EngineError::ComponentFailed {
                component: "Bloom pruning",
                reason: error.to_string(),
            })?
            .map(Some)
    }

    async fn read_window(
        &self,
        requests: Vec<BloomRequest>,
        wanted: Vec<(String, crate::common::schema::KeyId)>,
        mut loaded: LoadedBlooms,
        send: &tokio::sync::oneshot::Sender<Result<LoadedBlooms, EngineError>>,
    ) -> Result<LoadedBlooms, EngineError> {
        let stopped = AtomicBool::new(false);
        let mut pending = stream::iter(requests)
            .map(|request| {
                let stopped = &stopped;
                async move {
                    if send.is_closed() || stopped.load(Ordering::Relaxed) {
                        return Ok(None);
                    }
                    match self.read(&request.object).await {
                        Ok(value) => Ok(Some(CompletedBloom { request, value })),
                        Err(error @ (EngineError::Corruption { .. } | EngineError::Object(_)))
                            if !self.reads.registration.is_cancelled()
                                && !matches!(
                                    error.retry_class(),
                                    crate::domain::error::RetryClass::Lifecycle
                                        | crate::domain::error::RetryClass::Capacity
                                ) =>
                        {
                            Ok(None)
                        }
                        Err(error) => {
                            stopped.store(true, Ordering::Relaxed);
                            Err(error)
                        }
                    }
                }
            })
            .buffer_unordered(self.partitions.min(self.reads.concurrency));
        let mut failure = None;
        while let Some(result) = pending.next().await {
            match result {
                Ok(Some(CompletedBloom { request, value })) => {
                    loaded
                        .by_column
                        .get_mut(&wanted[request.column].0)
                        .expect("requested Bloom column")[request.file] = Some(value.bloom);
                    loaded.charges.push((value.charge, value.pin));
                }
                Ok(None) => {}
                Err(error) => {
                    if failure.is_none() {
                        failure = Some(error);
                    }
                }
            }
        }
        if let Some(error) = failure {
            return Err(error);
        }
        Ok(loaded)
    }

    async fn read(&self, object: &Arc<ObjectRef>) -> Result<ReadBloom, EngineError> {
        if self.reads.registration.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let pool: Arc<dyn MemoryPool> = self.reads.registration.memory().clone();
        let charge = MemoryConsumer::new("Bloom object").register(&pool);
        let (bloom, pin) = self.cache.bloom(object, &self.reads, &charge).await?;
        if self.reads.registration.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        Ok(ReadBloom { bloom, charge, pin })
    }
}

pub(super) fn rewrite(
    predicate: Arc<dyn PhysicalExpr>,
    table: &TableDef,
    schema: &SchemaRef,
    dynamic_plan: Option<&crate::query::dynamic::extract::DynamicPlan>,
) -> Result<(Arc<dyn PhysicalExpr>, PruningColumns), EngineError> {
    let mut fields = schema.fields().to_vec();
    let mut paths: HashMap<String, (FieldPath, DataType)> = table
        .fields()
        .iter()
        .map(|field| {
            (
                field.name.clone(),
                (
                    FieldPath(vec![field.id]),
                    relation::arrow_type(&field.logical_type),
                ),
            )
        })
        .collect();
    let mut dynamic = HashMap::new();
    if let Some(plan) = dynamic_plan {
        for column in plan.columns() {
            if let Some(path) = column.declared_field_path(table) {
                paths.insert(column.name.clone(), (path, column.target_type.clone()));
                continue;
            }
            if let Some(path) =
                crate::query::dynamic::extract::stats_path_for_column(plan, &column.name, table)
            {
                dynamic.insert(column.name.clone(), path);
            }
        }
    }
    let mut strict = Vec::new();
    let rewritten = predicate
        .transform_up(|expression| {
            let Some(function) = expression.downcast_ref::<ScalarFunctionExpr>() else {
                return Ok(Transformed::no(expression));
            };
            if matches!(function.name(), "variant_get" | "try_variant_get")
                && function.args().len() == 3
            {
                let path = crate::query::dynamic::statistics::Path::bind(function, table);
                let Some(path) = path else {
                    if function.name() == "variant_get" {
                        strict.push(None);
                    }
                    return Ok(Transformed::no(expression));
                };
                let existing = dynamic.iter().find_map(|(name, existing): (&String, _)| {
                    (existing == &path).then(|| name.clone())
                });
                let name = existing.unwrap_or_else(|| {
                    let mut name = format!("__kivo_dynamic_{}", fields.len());
                    while fields.iter().any(|f| f.name() == &name) {
                        name.push('_');
                    }
                    fields.push(Arc::new(path.virtual_field(&name)));
                    dynamic.insert(name.clone(), path);
                    name
                });
                if function.name() == "variant_get" {
                    strict.push(Some(name.clone()));
                }
                let index = fields
                    .iter()
                    .position(|f| f.name() == &name)
                    .expect("virtual column");
                return Ok(Transformed::yes(
                    Arc::new(Column::new(&name, index)) as Arc<dyn PhysicalExpr>
                ));
            }
            if function.name() != "get_field" || function.args().len() != 2 {
                return Ok(Transformed::no(expression));
            }
            let Some(column) = function.args()[0].downcast_ref::<Column>() else {
                return Ok(Transformed::no(expression));
            };
            let Some(literal) = function.args()[1].downcast_ref::<Literal>() else {
                return Ok(Transformed::no(expression));
            };
            let ScalarValue::Utf8(Some(name)) = literal.value() else {
                return Ok(Transformed::no(expression));
            };
            let Some((parent, _)) = paths.get(column.name()) else {
                return Ok(Transformed::no(expression));
            };
            let Ok((declared, _)) = table.resolve(parent) else {
                return Ok(Transformed::no(expression));
            };
            let LogicalType::Struct { fields: children } = &declared.logical_type else {
                return Ok(Transformed::no(expression));
            };
            let Some(child) = children.iter().find(|child| child.name == *name) else {
                return Ok(Transformed::no(expression));
            };
            let mut path = parent.clone();
            path.0.push(child.id);
            let suffix = zonemap::field_path_suffix(&path);
            let virtual_name = format!("__kivo_field_{suffix}");
            if paths
                .get(&virtual_name)
                .is_some_and(|(existing, _)| existing != &path)
            {
                return Ok(Transformed::no(expression));
            }
            let index = match fields
                .iter()
                .position(|field| field.name() == &virtual_name)
            {
                Some(index) => index,
                None => {
                    let data_type = relation::arrow_type(&child.logical_type);
                    paths.insert(virtual_name.clone(), (path, data_type.clone()));
                    fields.push(Arc::new(Field::new(&virtual_name, data_type, true)));
                    fields.len() - 1
                }
            };
            Ok(Transformed::yes(
                Arc::new(Column::new(&virtual_name, index)) as Arc<dyn PhysicalExpr>,
            ))
        })
        .map_err(error::from_datafusion)?
        .data;
    Ok((
        rewritten,
        PruningColumns {
            schema: Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            paths,
            dynamic,
            strict,
        },
    ))
}

#[cfg(test)]
#[path = "prune_tests.rs"]
mod tests;

/// Arrow views and offsets have the same canonical UTF-8 key encoding.
pub(super) fn compatible(actual: &DataType, expected: &DataType) -> bool {
    actual == expected
        || matches!(
            (actual, expected),
            (DataType::Utf8View, DataType::Utf8) | (DataType::Utf8, DataType::Utf8View)
        )
}
