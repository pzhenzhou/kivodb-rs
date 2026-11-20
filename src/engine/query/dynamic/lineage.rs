//! The Dynamic values carried by a bound SQL result, including struct children.
//! DataFusion can discard extension metadata when building structs or choosing
//! between result expressions. Track those values once per output column.
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use arrow_schema::{DataType, FieldRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{Column, DFSchema};
use datafusion::error::Result;
use datafusion::logical_expr::{Distinct, Expr, ExprSchemable, LogicalPlan};

use super::{check_node, is_variant, unaliased};
use crate::query::error::to_datafusion;

#[derive(Clone, Default)]
pub(super) enum Value {
    #[default]
    Plain,
    Dynamic,
    // Store only children that carry a Dynamic value.
    Struct(Arc<BTreeMap<String, Value>>),
}

impl Value {
    fn from_field(field: &FieldRef) -> Self {
        if is_variant(field) {
            return Self::Dynamic;
        }
        if let DataType::Struct(fields) = field.data_type() {
            return Self::structure(
                fields
                    .iter()
                    .map(|f| (f.name().clone(), Self::from_field(f))),
            );
        }
        Self::Plain
    }

    fn structure(fields: impl Iterator<Item = (String, Value)>) -> Self {
        let nested: BTreeMap<_, _> = fields.filter(|(_, v)| v.contains_dynamic()).collect();
        if nested.is_empty() {
            Self::Plain
        } else {
            Self::Struct(Arc::new(nested))
        }
    }

    pub(super) fn contains_dynamic(&self) -> bool {
        !matches!(self, Self::Plain)
    }

    fn child(&self, name: &str) -> Self {
        match self {
            Self::Struct(fields) => fields.get(name).cloned().unwrap_or_default(),
            _ => Self::Plain,
        }
    }

    fn merge(self, other: Self) -> Self {
        match (self, other) {
            (Self::Dynamic, _) | (_, Self::Dynamic) => Self::Dynamic,
            (v, Self::Plain) | (Self::Plain, v) => v,
            (Self::Struct(mut left), Self::Struct(right)) => {
                if !Arc::ptr_eq(&left, &right) {
                    let fields = Arc::make_mut(&mut left);
                    for (name, value) in right.iter() {
                        let entry = fields.entry(name.clone()).or_default();
                        *entry = std::mem::take(entry).merge(value.clone());
                    }
                }
                Self::Struct(left)
            }
        }
    }
}

pub(super) struct Scope<'a> {
    inputs: Vec<(&'a DFSchema, Vec<Value>)>,
    outer: Option<&'a Scope<'a>>,
    // The expression and its Subquery wrapper share the same immutable plan.
    subqueries: HashMap<*const LogicalPlan, Value>,
}

pub(super) fn analyze(plan: &LogicalPlan, outer: Option<&Scope<'_>>) -> Result<Vec<Value>> {
    let mut inputs = Vec::new();
    for input in plan.inputs() {
        inputs.push((input.schema().as_ref(), analyze(input, outer)?));
    }
    let mut scope = Scope {
        inputs,
        outer,
        subqueries: HashMap::new(),
    };
    plan.apply_subqueries(|wrapper| {
        if let LogicalPlan::Subquery(s) = wrapper {
            let columns = analyze(&s.subquery, Some(&scope))?;
            scope.subqueries.insert(
                Arc::as_ptr(&s.subquery),
                columns.into_iter().next().unwrap_or_default(),
            );
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    check_node(plan, &scope).map_err(to_datafusion)?;
    Ok(plan
        .schema()
        .iter()
        .enumerate()
        .map(|(index, (qualifier, field))| {
            if !matches!(field.data_type(), DataType::Struct(_)) {
                return Value::Plain;
            }
            match plan {
                LogicalPlan::Projection(p) => scope.value(&p.expr[index]),
                LogicalPlan::SubqueryAlias(_) => scope.input(index).clone(),
                LogicalPlan::Union(_) => scope
                    .inputs
                    .iter()
                    .map(|(_, v)| v[index].clone())
                    .fold(Value::Plain, Value::merge),
                LogicalPlan::Distinct(Distinct::On(d)) => scope.value(&d.select_expr[index]),
                LogicalPlan::Unnest(u) => {
                    let source = u.dependency_indices[index];
                    if u.struct_type_columns.contains(&source)
                        && let DataType::Struct(fields) = u.input.schema().field(source).data_type()
                    {
                        let first = u.dependency_indices.partition_point(|&i| i < source);
                        return scope.input(source).child(fields[index - first].name());
                    }
                    scope.input(source).clone()
                }
                _ => scope
                    .column(&Column::new(qualifier.cloned(), field.name()))
                    .unwrap_or_else(|| Value::from_field(field)),
            }
        })
        .collect())
}

impl Scope<'_> {
    pub(super) fn input(&self, index: usize) -> &Value {
        &self.inputs[0].1[index]
    }

    pub(super) fn subquery(&self, plan: &Arc<LogicalPlan>) -> Value {
        self.subqueries
            .get(&Arc::as_ptr(plan))
            .expect("the subquery was analyzed before checking its parent")
            .clone()
    }

    fn column(&self, name: &Column) -> Option<Value> {
        self.inputs.iter().find_map(|(schema, values)| {
            schema.index_of_column(name).ok().map(|i| values[i].clone())
        })
    }

    fn outer_column(&self, name: &Column) -> Option<Value> {
        self.column(name)
            .or_else(|| self.outer.and_then(|outer| outer.outer_column(name)))
    }

    pub(super) fn value(&self, expr: &Expr) -> Value {
        let expr = unaliased(expr);
        match expr {
            Expr::Column(name) => self.column(name).unwrap_or_default(),
            Expr::OuterReferenceColumn(field, name) => self
                .outer
                .and_then(|outer| outer.outer_column(name))
                .unwrap_or_else(|| Value::from_field(field)),
            Expr::ScalarSubquery(s) => self.subquery(&s.subquery),
            Expr::Case(case) => case
                .when_then_expr
                .iter()
                .map(|(_, then)| self.value(then))
                .chain(case.else_expr.iter().map(|otherwise| self.value(otherwise)))
                .fold(Value::Plain, Value::merge),
            Expr::ScalarFunction(f) if f.name() == "coalesce" => f
                .args
                .iter()
                .map(|arg| self.value(arg))
                .fold(Value::Plain, Value::merge),
            Expr::ScalarFunction(f) if f.name() == "named_struct" => {
                Value::structure(f.args.chunks_exact(2).filter_map(|pair| {
                    Some((field_name(&pair[0])?.to_owned(), self.value(&pair[1])))
                }))
            }
            Expr::ScalarFunction(f) if f.name() == "struct" => Value::structure(
                f.args
                    .iter()
                    .enumerate()
                    .map(|(i, arg)| (format!("c{i}"), self.value(arg))),
            ),
            Expr::ScalarFunction(f) if f.name() == "get_field" && f.args.len() == 2 => {
                field_name(&f.args[1])
                    .map(|name| self.value(&f.args[0]).child(name))
                    .unwrap_or_default()
            }
            _ => self
                .inputs
                .iter()
                .find_map(|(schema, _)| {
                    expr.to_field(*schema)
                        .ok()
                        .map(|(_, f)| Value::from_field(&f))
                })
                .unwrap_or_default(),
        }
    }
}

fn field_name(expr: &Expr) -> Option<&str> {
    match expr {
        Expr::Literal(value, _) => value.try_as_str().flatten(),
        _ => None,
    }
}
