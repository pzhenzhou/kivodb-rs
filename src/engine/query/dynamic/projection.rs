//! Narrow a file-local Dynamic object to the union of paths used by a query.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::logical_expr::{Expr, LogicalPlan};
use parquet_variant::{VariantPathElement, WritableMetadataBuilder};
use vortex::array::scalar::Scalar;
use vortex::dtype::{DType, Nullability};
use vortex::expr::{Expression, col, get_item, lit, pack};

use crate::query::snapshot::FileVisibility;
use crate::storage::shredding::statistics;

// Variant kernels consume offset-backed wire bytes. Internal shredded fields
// do not use DataFusion view kernels; standalone string slots still do.
pub(in crate::query) fn variant_physical_type(data_type: &DataType) -> DataType {
    match data_type {
        DataType::BinaryView => DataType::Binary,
        DataType::Utf8View => DataType::Utf8,
        DataType::Struct(fields) => DataType::Struct(
            fields
                .iter()
                .map(|field| {
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_data_type(variant_physical_type(field.data_type())),
                    )
                })
                .collect(),
        ),
        _ => data_type.clone(),
    }
}

#[derive(Debug, Default)]
pub(in crate::query) struct Paths {
    children: BTreeMap<String, Paths>,
    whole: bool,
    targets: Vec<Option<DataType>>,
}

impl Paths {
    /// Project an object union from this file's layout. A missing child
    /// lives in the residual of its nearest shredded ancestor.
    pub(in crate::query) fn residual<'a>(
        field: &Field,
        specs: impl IntoIterator<Item = &'a super::extract::VirtualDynamicColumn>,
    ) -> Option<Expression> {
        let mut paths = Self::default();
        for spec in specs {
            if spec.json_root() {
                return None;
            }
            if spec.field_names.is_empty() {
                continue;
            }
            let mut at = &mut paths;
            for name in &spec.field_names {
                at = at.children.entry(name.clone()).or_default();
            }
            at.whole = true;
        }
        let root = col(field.name().as_str());
        let mut fields = paths.node(
            field,
            root.clone(),
            false,
            &mut WritableMetadataBuilder::default(),
        )?;
        fields.insert(0, ("metadata".into(), get_item("metadata", root)));
        Some(pack(fields, Nullability::NonNullable))
    }

    pub(in crate::query) fn collect(
        plan: &LogicalPlan,
        name: &str,
    ) -> datafusion::common::Result<Self> {
        let mut paths = Self::default();
        plan.apply_with_subqueries(|node| {
            for expression in node.expressions() {
                expression.apply(|expr| {
                    if let Expr::ScalarFunction(function) = expr
                        && matches!(function.name(), "variant_get" | "try_variant_get")
                        && matches!(function.args.first(),Some(Expr::Column(c)) if c.name==name)
                        && let Some(Expr::Literal(literal, _)) = function.args.get(1)
                        && let Some(Some(text)) = literal.try_as_str()
                    {
                        let path = super::parse_path(text)?;
                        let mut at = &mut paths;
                        for element in path.iter() {
                            match element {
                                VariantPathElement::Field { name } => {
                                    at = at.children.entry(name.to_string()).or_default()
                                }
                                VariantPathElement::Index { .. }
                                | VariantPathElement::ListElement => {
                                    at.whole = true;
                                    break;
                                }
                            }
                        }
                        let target = match function.args.get(2) {
                            Some(Expr::Literal(value, _)) => value
                                .try_as_str()
                                .flatten()
                                .and_then(|name| super::target_type(name).ok()),
                            _ => None,
                        };
                        if !at.targets.contains(&target) {
                            at.targets.push(target);
                        }
                        return Ok(TreeNodeRecursion::Jump);
                    }
                    if matches!(expr, Expr::Column(c) if c.name==name)
                        || matches!(expr, Expr::OuterReferenceColumn(..))
                    {
                        paths.whole = true;
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(if paths.whole {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(paths)
    }

    fn complete(
        &self,
        field: &Field,
        visibility: &FileVisibility,
        names: &mut Vec<String>,
    ) -> bool {
        if self.whole {
            return false;
        }
        let DataType::Struct(parts) = field.data_type() else {
            return false;
        };
        let Some((_, typed)) = parts.find("typed_value") else {
            return false;
        };
        if !self.targets.is_empty() {
            // Untyped extraction returns a Variant, so it must preserve JSON null vs SQL NULL.
            if self.targets.iter().any(Option::is_none) {
                return false;
            }
            if matches!(typed.data_type(), DataType::Struct(_)) {
                return false;
            }
            let Some(directory) = visibility
                .directories
                .as_ref()
                .and_then(|dirs| dirs.files.as_ref())
            else {
                return false;
            };
            let physical = match typed.data_type() {
                DataType::Utf8View => &DataType::Utf8,
                DataType::BinaryView => &DataType::Binary,
                other => other,
            };
            let Some(tag) = statistics::physical_tag(physical) else {
                return false;
            };
            let Some(key) = statistics::key(names.iter().map(String::as_str)) else {
                return false;
            };
            if super::statistics::bounds(directory, visibility.file().data().file_id(), &key, tag)
                .is_none()
            {
                return false;
            }
        }
        if self.children.is_empty() {
            return true;
        }
        let DataType::Struct(children) = typed.data_type() else {
            return false;
        };
        self.children.iter().all(|(name, child)| {
            let Some((_, child_field)) = children.find(name) else {
                return false;
            };
            names.push(name.clone());
            let complete = child.complete(child_field, visibility, names);
            names.pop();
            complete
        })
    }

    pub(in crate::query) fn projection(
        &self,
        stored: &Schema,
        physical: &Schema,
        visibility: &FileVisibility,
    ) -> Option<Expression> {
        if self.whole || !self.targets.is_empty() || self.children.is_empty() {
            return None;
        }
        let field = stored
            .fields()
            .iter()
            .find(|f| f.metadata().contains_key("kivodb.variant_encoding"))?;
        let actual = physical.field_with_name(field.name()).ok()?;
        if !matches!(actual.data_type(),DataType::Struct(fields) if fields.find("typed_value").is_some())
        {
            return None;
        }
        let mut metadata = WritableMetadataBuilder::default();
        let pure = self.complete(actual, visibility, &mut Vec::new());
        let mut dynamic = self.node(actual, col(field.name().as_str()), pure, &mut metadata)?;
        let dictionary = if pure {
            metadata.finish();
            lit(Scalar::binary(
                metadata.into_inner(),
                Nullability::NonNullable,
            ))
        } else {
            get_item("metadata", col(field.name().as_str()))
        };
        dynamic.insert(0, ("metadata".into(), dictionary));
        let dynamic = pack(dynamic, Nullability::NonNullable);
        Some(pack(
            physical.fields().iter().map(|f| {
                (
                    f.name().as_str(),
                    if f.name() == field.name() {
                        dynamic.clone()
                    } else {
                        col(f.name().as_str())
                    },
                )
            }),
            Nullability::NonNullable,
        ))
    }

    fn node(
        &self,
        field: &Field,
        expr: Expression,
        pure: bool,
        dictionary: &mut WritableMetadataBuilder,
    ) -> Option<Vec<(String, Expression)>> {
        let DataType::Struct(parts) = field.data_type() else {
            return None;
        };
        let (_, typed) = parts.find("typed_value")?;
        let typed_expr = get_item("typed_value", expr.clone());
        // If every requested child has its own node, the children's
        // value/typed_value validity already records missing parents.
        let children_only = pure
            || (self.targets.is_empty()
                && !self.whole
                && matches!(typed.data_type(),DataType::Struct(children) if self.children.keys().all(|name|children.find(name).is_some())));
        let residual = if children_only {
            lit(Scalar::null(DType::Binary(Nullability::Nullable)))
        } else {
            get_item("value", expr.clone())
        };
        let mut fields = vec![("value".into(), residual)];
        let typed = if let DataType::Struct(children) = typed.data_type() {
            fields.push((
                "object_present".into(),
                if children_only {
                    lit(true)
                } else {
                    get_item("object_present", expr)
                },
            ));
            let mut selected = Vec::new();
            for child in children {
                let Some(wanted) = self.children.get(child.name()) else {
                    continue;
                };
                dictionary.upsert_field_name(child.name());
                let node = get_item(child.name().as_str(), typed_expr.clone());
                let projected = if wanted.whole || (!wanted.targets.is_empty() && !pure) {
                    node
                } else {
                    pack(
                        wanted.node(child, node, pure, dictionary)?,
                        Nullability::NonNullable,
                    )
                };
                selected.push((child.name().as_str(), projected));
            }
            pack(selected, Nullability::NonNullable)
        } else {
            typed_expr
        };
        fields.push(("typed_value".into(), typed));
        Some(fields)
    }
}
