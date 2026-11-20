//! Access-path choice and base-file candidates (HLD L1, P1–P4, 4.1.4).
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::UInt64Array;
use arrow_schema::{DataType, SchemaRef};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::pruning::PruningPredicateBuilder;

pub(super) use self::prune::BloomReader;
use self::prune::ZonemapStatistics;
use super::snapshot::QuerySnapshot;
use crate::common::schema::{FieldPath, LogicalType, TableDef};
use crate::domain::error::EngineError;
use crate::index::{EncodedKey, KeyCodec};
use crate::storage::analytics::FileState;

#[path = "prune.rs"]
mod prune;

/// The complete primary keys that a query's filters fix (L1).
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
            table.identity().history_epoch.clone(),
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
                        let value = value.to_array_of_size(1).ok()?;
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
                .map(|path| equal[path].to_array_of_size(1))
                .collect::<Result<Vec<_>, _>>()
                .ok()?;
            let key = codec.primary_tuple(table, &values).ok()?;
            *budget = budget.checked_sub(key.as_bytes().len() + 64)?;
            return Some(Self { keys: vec![key] });
        }
        list.map(|keys| Self { keys })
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

/// Base files that can contain rows of a query (P2).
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
        let (predicate, columns) = prune::rewrite(predicate, snapshot.view().schema(), schema)?;
        let Some(pruning) = PruningPredicateBuilder::new()
            .with_file_schema(columns.schema.clone())
            .build(predicate)
            .filter(|pruning| !pruning.always_true())
        else {
            return selected(files, 0);
        };
        let mut keep = pruning
            .prune(&ZonemapStatistics {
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

/// The columns that a base task reads from one file (4.1.4).
#[derive(Clone)]
pub(super) struct FileProjection {
    columns: Option<Vec<usize>>,
    pub(super) paths: Option<Arc<super::path_projection::Paths>>,
}

impl FileProjection {
    /// `columns` are table column indices; `None` reads every column.
    pub(super) fn new(columns: Option<Vec<usize>>) -> Self {
        Self {
            columns,
            paths: None,
        }
    }

    pub(super) fn with_paths(mut self, paths: Option<&Arc<super::path_projection::Paths>>) -> Self {
        self.paths = paths.cloned();
        self
    }

    /// Tail payloads have declaration-order columns, with no internal columns.
    pub(super) fn for_tail(&self, columns: usize) -> impl Iterator<Item = usize> + '_ {
        let count = self.columns.as_ref().map_or(columns, Vec::len);
        (0..count).map(|index| {
            self.columns
                .as_ref()
                .map_or(index, |columns| columns[index])
        })
    }

    /// Top-level columns in the projected file schema.
    pub(super) fn for_file(&self, _file: &FileState) -> Option<Vec<usize>> {
        self.columns.clone()
    }
}

#[cfg(test)]
pub(super) static FORCE_SCAN: std::sync::Mutex<BTreeSet<(String, String)>> =
    std::sync::Mutex::new(BTreeSet::new());
