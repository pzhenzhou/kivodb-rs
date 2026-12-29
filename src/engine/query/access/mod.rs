//! Access-path choice and base-file candidates.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{ArrayRef, StringArray, UInt64Array};
use arrow_schema::{DataType, Schema, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;
use vortex::expr::Expression;

pub(super) use self::prune::BloomReader;
use self::prune::ZonemapStatistics;
use super::dynamic::extract::{DynamicPlan, VirtualDynamicColumn};
use super::snapshot::{FileVisibility, QuerySnapshot};
use crate::common::schema::{FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::storage::analytics::FileState;

mod prune;

/// The complete primary keys that a query's filters fix.
pub(super) struct PkKeys {
    pub keys: Vec<EncodedKey>,
}

impl PkKeys {
    /// Recognize complete typed PK conjunctions. The residual filter remains
    /// above this access path, including conjuncts that this method ignores.
    pub(super) fn recognize(
        filters: &[Expr],
        table: &TableDef,
        relation: &SchemaRef,
    ) -> Option<Self> {
        #[cfg(test)]
        if FORCE_SCAN.lock().unwrap().contains(&(
            table.identity().table_id.clone(),
            table.identity().history_id.clone(),
        )) {
            return None;
        }
        let fields = &table.key(table.primary_key())?.fields;
        let mut budget = 1 << 20; // Bound temporary encoded literal bytes for access selection.
        Self::conjunction(
            filters.iter().collect(),
            table,
            relation,
            fields,
            &mut budget,
            0,
        )
    }

    fn conjunction(
        mut pending: Vec<&Expr>,
        table: &TableDef,
        relation: &SchemaRef,
        fields: &[FieldPath],
        budget: &mut usize,
        depth: usize,
    ) -> Option<Self> {
        if depth > 64 {
            return None;
        }
        let codec = KeyCodec::new(table.limits());
        let mut equal = BTreeMap::new();
        let mut list = None;

        while let Some(expr) = pending.pop() {
            match expr {
                Expr::BinaryExpr(binary) if binary.op == Operator::And => {
                    pending.extend([binary.left.as_ref(), binary.right.as_ref()]);
                }
                Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
                    let mut branches = vec![expr];
                    let mut union = BTreeSet::new();
                    while let Some(term) = branches.pop() {
                        if let Expr::BinaryExpr(b) = term
                            && b.op == Operator::Or
                        {
                            branches.extend([b.left.as_ref(), b.right.as_ref()]);
                        } else if let Some(candidate) = Self::conjunction(
                            vec![term],
                            table,
                            relation,
                            fields,
                            budget,
                            depth + 1,
                        ) {
                            union.extend(candidate.keys);
                        } else {
                            union.clear();
                            break;
                        }
                    }
                    if !union.is_empty() {
                        list = Some(union.into_iter().collect());
                    }
                }
                Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
                    let candidate = typed_literal(&binary.left, &binary.right, table, relation)
                        .or_else(|| typed_literal(&binary.right, &binary.left, table, relation));
                    if let Some((path, value)) = candidate.filter(|(path, _)| fields.contains(path))
                    {
                        if equal.get(&path).is_some_and(|&previous| previous != value) {
                            return None;
                        }
                        equal.insert(path, value);
                    }
                }
                Expr::InList(in_list) if fields.len() == 1 && !in_list.negated => {
                    let mut keys = BTreeSet::new();
                    let mut valid = true;
                    for expr in &in_list.list {
                        let Some((path, value)) =
                            typed_literal(&in_list.expr, expr, table, relation)
                        else {
                            valid = false;
                            break;
                        };
                        if path != fields[0] {
                            valid = false;
                            break;
                        }
                        let value = key_array(value)?;
                        let key = codec.primary_tuple(table, &[value]).ok()?;
                        *budget = budget.checked_sub(key.as_bytes().len() + 64)?;
                        keys.insert(key);
                    }
                    if valid && !in_list.list.is_empty() {
                        list = Some(keys.into_iter().collect());
                    }
                }
                _ => {}
            }
        }
        if fields.iter().all(|path| equal.contains_key(path)) {
            let values = fields
                .iter()
                .map(|path| key_array(equal[path]))
                .collect::<Option<Vec<_>>>()?;
            let key = codec.primary_tuple(table, &values).ok()?;
            *budget = budget.checked_sub(key.as_bytes().len() + 64)?;
            return Some(Self { keys: vec![key] });
        }
        list.map(|keys| Self { keys })
    }
}

// Persistent primary keys keep their canonical encoding even when the
// SQL execution plan uses a private string representation.
fn key_array(value: &ScalarValue) -> Option<ArrayRef> {
    match value {
        ScalarValue::Utf8View(text) => Some(Arc::new(StringArray::from(vec![text.as_deref()]))),
        _ => value.to_array_of_size(1).ok(),
    }
}

/// Resolve a declared scalar leaf and an exactly typed non-null literal.
fn typed_literal<'a>(
    field: &Expr,
    value: &'a Expr,
    table: &TableDef,
    relation: &SchemaRef,
) -> Option<(FieldPath, &'a ScalarValue)> {
    let Expr::Literal(value, _) = value else {
        return None;
    };
    if value.is_null() {
        return None;
    }
    let mut names = Vec::new();
    let mut field = field;
    loop {
        match field {
            Expr::Column(column) => {
                names.push(column.name.as_str());
                break;
            }
            Expr::ScalarFunction(function)
                if function.name() == "get_field" && function.args.len() == 2 =>
            {
                let Expr::Literal(ScalarValue::Utf8(Some(name)), _) = &function.args[1] else {
                    return None;
                };
                names.push(name.as_str());
                field = &function.args[0];
            }
            _ => return None,
        }
    }
    names.reverse();
    let first = names.first()?;
    let mut declared = table.fields().iter().find(|field| field.name == *first)?;
    let mut arrow = relation.field_with_name(first).ok()?;
    let mut path = vec![declared.id];
    for name in &names[1..] {
        let LogicalType::Struct { fields } = &declared.logical_type else {
            return None;
        };
        let DataType::Struct(arrow_fields) = arrow.data_type() else {
            return None;
        };
        declared = fields.iter().find(|field| field.name == *name)?;
        arrow = arrow_fields
            .iter()
            .find(|field| field.name() == *name)?
            .as_ref();
        path.push(declared.id);
    }
    (declared.logical_type.is_key_type() && value.data_type() == *arrow.data_type())
        .then_some((FieldPath(path), value))
}

/// Base files that can contain rows of a query.
pub(super) struct Candidates;

/// The count includes files rejected by statistics before scan tasks are built.
pub(super) struct Selected {
    pub files: Vec<FileState>,
    pub pruned: u64,
}

impl Candidates {
    /// Unknown or unsupported statistics retain the candidate. The query still
    /// evaluates the complete predicate over every selected visible row.
    pub(super) async fn select(
        snapshot: &QuerySnapshot,
        predicate: Option<Arc<dyn PhysicalExpr>>,
        schema: &SchemaRef,
        blooms: &BloomReader,
        dynamic_plan: Option<&DynamicPlan>,
    ) -> Result<Selected, EngineError> {
        let Some(zonemap) = snapshot
            .view()
            .directories()
            .and_then(|directories| directories.files.as_ref())
        else {
            return Ok(Selected {
                files: Vec::new(),
                pruned: 0,
            });
        };
        let files = zonemap.rows().map_err(|error| EngineError::Corruption {
            reason: format!("zonemap files: {error}"),
        })?;
        let selected = |rows: Vec<crate::format::zonemap::FileRow<'_>>, pruned| {
            let files = rows
                .into_iter()
                .map(|row| zonemap.materialize(row))
                .collect::<Result<_, _>>()
                .map_err(crate::domain::failure::corrupt)?;
            Ok(Selected { files, pruned })
        };
        let Some(predicate) = predicate.filter(|_| !files.is_empty()) else {
            return selected(files, 0);
        };
        let (predicate, columns) =
            prune::rewrite(predicate, snapshot.view().schema(), schema, dynamic_plan)?;
        let Some(pruning) = PruningPredicateBuilder::new()
            .with_file_schema(columns.schema.clone())
            .build(predicate)
            .filter(|pruning| !pruning.always_true())
        else {
            return selected(files, 0);
        };
        let updates = snapshot.view().roots().updates();
        let containers = updates
            .base_files()
            .collect::<std::collections::HashMap<_, _>>();
        let dynamic = snapshot
            .view()
            .schema()
            .fields()
            .iter()
            .find(|f| f.logical_type == crate::common::schema::LogicalType::Dynamic)
            .map(|f| f.id);
        let mut keep = pruning
            .prune(&ZonemapStatistics {
                updates: &updates,
                containers: &containers,
                dynamic,
                snapshot: zonemap,
                files: &files,
                columns: &columns,
                selection: None,
                blooms: None,
            })
            .map_err(super::error::from_datafusion)?;
        columns.preserve_errors(&mut keep, zonemap, &files);
        let mut pruned = keep.iter().filter(|keep| !**keep).count() as u64;
        let files: Vec<_> = files
            .into_iter()
            .zip(&keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect();
        let Some(loaded) = blooms.load(snapshot, &columns, &pruning, &files).await? else {
            return selected(files, pruned);
        };
        let selection = UInt64Array::from_iter_values(
            keep.iter()
                .enumerate()
                .filter_map(|(index, keep)| keep.then_some(index as u64)),
        );
        let mut keep = pruning
            .prune(&ZonemapStatistics {
                updates: &updates,
                containers: &containers,
                dynamic,
                snapshot: zonemap,
                files: &files,
                columns: &columns,
                selection: (pruned != 0).then_some(&selection),
                blooms: Some(&loaded),
            })
            .map_err(super::error::from_datafusion)?;
        columns.preserve_errors(&mut keep, zonemap, &files);
        pruned += keep.iter().filter(|keep| !**keep).count() as u64;
        let files = files
            .into_iter()
            .zip(keep)
            .filter_map(|(file, keep)| keep.then_some(file))
            .collect();
        selected(files, pruned)
    }
}

/// One output column requested from a base file or live Tail scan.
#[derive(Clone, Debug, PartialEq)]
pub(super) enum ProjectionSlot {
    Real(usize),
    Virtual(VirtualDynamicColumn),
}

impl ProjectionSlot {
    pub(super) fn member_path(&self) -> Option<crate::domain::path::CanonicalPath> {
        match self {
            Self::Virtual(spec) => spec.member_path(),
            Self::Real(_) => None,
        }
    }

    pub(super) fn matches_member(&self, path: &crate::domain::path::CanonicalPath) -> bool {
        matches!(self, Self::Virtual(spec)
            if !spec.declared_path && !spec.json_root()
                && path.segments().eq(spec.field_names.iter().map(String::as_str)))
    }
}

/// The columns that a base or Tail task reads.
#[derive(Clone, Debug)]
pub(super) struct FileProjection {
    slots: Option<Vec<ProjectionSlot>>,
    paths: Option<Arc<super::dynamic::projection::Paths>>,
}

impl FileProjection {
    /// Build a projection over real base columns and optional virtual Dynamic columns.
    pub(super) fn from_indices(
        columns: Option<&Vec<usize>>,
        dynamic_plan: Option<&DynamicPlan>,
    ) -> Self {
        let slots = match (columns, dynamic_plan) {
            (Some(indices), Some(plan)) => Some(
                indices
                    .iter()
                    .map(|&index| match plan.column_at(index) {
                        Some(virtual_col) => ProjectionSlot::Virtual(virtual_col.clone()),
                        None => ProjectionSlot::Real(index),
                    })
                    .collect(),
            ),
            (Some(indices), None) => {
                Some(indices.iter().copied().map(ProjectionSlot::Real).collect())
            }
            (None, Some(plan)) if !plan.is_empty() => Some(
                (0..plan.base_column_count())
                    .map(ProjectionSlot::Real)
                    .chain(plan.columns().iter().cloned().map(ProjectionSlot::Virtual))
                    .collect(),
            ),
            (None, _) => None,
        };
        Self { slots, paths: None }
    }

    pub(super) fn with_paths(
        mut self,
        paths: Option<&Arc<super::dynamic::projection::Paths>>,
    ) -> Self {
        self.paths = paths.cloned();
        self
    }

    pub(super) fn path_projection(
        &self,
        stored: &SchemaRef,
        inferred: &Schema,
        visibility: &FileVisibility,
    ) -> Option<Expression> {
        self.paths
            .as_ref()
            .and_then(|paths| paths.projection(stored, inferred, visibility))
    }

    pub(super) fn has_virtuals(&self) -> bool {
        self.slots.as_ref().is_some_and(|slots| {
            slots
                .iter()
                .any(|slot| matches!(slot, ProjectionSlot::Virtual(_)))
        })
    }

    /// Output slots in projected schema order, expanding `None` to all real base columns.
    pub(super) fn slots_or_all(&self, base_columns: usize) -> Vec<ProjectionSlot> {
        match &self.slots {
            Some(slots) => slots.clone(),
            None => (0..base_columns).map(ProjectionSlot::Real).collect(),
        }
    }

    /// Add predicate inputs without changing the positions of requested output slots.
    pub(super) fn with_inputs(&self, inputs: &[ProjectionSlot], base_columns: usize) -> Self {
        let mut slots = self.slots_or_all(base_columns);
        for input in inputs {
            if !slots.contains(input) {
                slots.push(input.clone());
            }
        }
        Self {
            slots: Some(slots),
            paths: self.paths.clone(),
        }
    }

    /// Top-level real columns in the projected file schema when no virtual columns are active.
    pub(super) fn for_file(&self, _file: &FileState) -> Option<Vec<usize>> {
        self.slots.as_ref().map(|slots| {
            slots
                .iter()
                .filter_map(|slot| match slot {
                    ProjectionSlot::Real(index) => Some(*index),
                    ProjectionSlot::Virtual(_) => None,
                })
                .collect()
        })
    }
}

#[cfg(test)]
pub(super) static FORCE_SCAN: std::sync::Mutex<BTreeSet<(String, String)>> =
    std::sync::Mutex::new(BTreeSet::new());
