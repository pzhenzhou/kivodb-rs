//! Apply ordered object edits to logical Variant values without a JSON round trip.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::builder::BinaryBuilder;
use arrow_array::{Array, ArrayRef, BinaryArray, StructArray};
use arrow_buffer::NullBufferBuilder;
use parquet_variant::{ObjectFieldBuilder, Variant, VariantBuilder, VariantBuilderExt};

use crate::common::config::StorageLimits;
use crate::domain::error::EngineError;
use crate::domain::failure::corrupt;
use crate::domain::path::{Action, CanonicalPath, Cell, Shape, Stamp, actions};

pub(crate) fn parts(array: &ArrayRef, row: usize) -> Result<(&[u8], &[u8]), EngineError> {
    let a = array
        .as_any()
        .downcast_ref::<StructArray>()
        .ok_or_else(|| corrupt("Variant struct"))?;
    let read = |i| {
        a.column(i)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .filter(|v| row < v.len() && v.is_valid(row))
            .map(|v| v.value(row))
            .ok_or_else(|| corrupt("Variant binary child"))
    };
    Ok((read(0)?, read(1)?))
}

pub(crate) fn measure(
    array: &ArrayRef,
    row: usize,
    limits: &StorageLimits,
) -> Result<(Shape, u64), EngineError> {
    if array.is_null(row) {
        return Ok((Shape([1, 0, 0, 0, 0, 0]), 0));
    }
    let (m, v) = parts(array, row)?;
    let inspected = crate::storage::variant::inspect_value(m, v, limits).map_err(corrupt)?;
    Ok((inspected.shape, (m.len() + v.len()) as u64))
}

enum Node<'a> {
    Value(Variant<'a, 'a>),
    Object(BTreeMap<&'a str, Self>),
}

impl<'a> Node<'a> {
    fn object(
        &mut self,
        create: bool,
    ) -> Result<Option<&mut BTreeMap<&'a str, Self>>, EngineError> {
        if let Self::Value(v) = self {
            let mut fields = BTreeMap::new();
            if let Variant::Object(o) = v {
                for item in o.iter_try() {
                    let (k, value) = item.map_err(corrupt)?;
                    fields.insert(k, Self::Value(value));
                }
            } else if !create {
                return Ok(None);
            }
            *self = Self::Object(fields);
        }
        match self {
            Self::Object(fields) => Ok(Some(fields)),
            _ => Err(corrupt("Variant object expansion")),
        }
    }

    fn edit(&mut self, keys: &[&'a str], action: Action<&'a Value>) -> Result<(), EngineError> {
        let Some((key, tail)) = keys.split_first() else {
            self.object(true)?;
            return Ok(());
        };
        let Some(fields) = self.object(!matches!(action, Action::Unset))? else {
            return Ok(());
        };
        if tail.is_empty() {
            match action {
                Action::Set((array, row)) => {
                    let (m, v) = parts(array, *row as usize)?;
                    fields.insert(key, Self::Value(Variant::try_new(m, v).map_err(corrupt)?));
                }
                Action::Unset => {
                    fields.remove(key);
                }
                Action::Ensure => {
                    fields
                        .entry(key)
                        .or_insert_with(|| Self::Object(BTreeMap::new()))
                        .object(true)?;
                }
            }
        } else if let Some(child) = fields.get_mut(key) {
            child.edit(tail, action)?;
        }
        Ok(())
    }

    fn emit(self, builder: &mut impl VariantBuilderExt) -> Result<(), EngineError> {
        match self {
            Self::Value(v) => {
                builder.append_value(v);
            }
            Self::Object(fields) => {
                let mut out = builder.try_new_object().map_err(corrupt)?;
                for (key, v) in fields {
                    v.emit(&mut ObjectFieldBuilder::new(key, &mut out))?;
                }
                out.finish();
            }
        }
        Ok(())
    }
}

pub(crate) type Value = (ArrayRef, u32);
pub(crate) type Edits = BTreeMap<CanonicalPath, Cell<Value>>;

pub(crate) fn apply(
    base: ArrayRef,
    rows: &BTreeMap<usize, (Stamp, Edits)>,
) -> Result<ArrayRef, EngineError> {
    if rows.is_empty() {
        return Ok(base);
    }
    let mut metadata = BinaryBuilder::new();
    let mut values = BinaryBuilder::new();
    let mut valid = NullBufferBuilder::new(base.len());
    for i in 0..base.len() {
        let input = base.is_valid(i).then(|| parts(&base, i)).transpose()?;
        let Some((reset, cells)) = rows.get(&i) else {
            let (m, v) = input.unwrap_or_default();
            metadata.append_value(m);
            values.append_value(v);
            valid.append(input.is_some());
            continue;
        };
        let mut root = input
            .map(|(m, v)| Variant::try_new(m, v).map(Node::Value).map_err(corrupt))
            .transpose()?;
        for (_, keys, action) in actions(cells, *reset) {
            if keys.is_empty() && root.is_none() {
                root = Some(Node::Object(BTreeMap::new()));
            }
            if let Some(node) = root.as_mut() {
                node.edit(&keys, action)?;
            }
        }
        valid.append(root.is_some());
        let (m, v) = if let Some(node) = root {
            let mut builder = VariantBuilder::new();
            node.emit(&mut builder)?;
            builder.try_finish().map_err(corrupt)?
        } else {
            Default::default()
        };
        if metadata.values_slice().len() + m.len() > i32::MAX as usize
            || values.values_slice().len() + v.len() > i32::MAX as usize
        {
            return Err(EngineError::ResourceExhausted {
                resource: "Dynamic path output",
            });
        }
        metadata.append_value(m);
        values.append_value(v);
    }
    let arrow_schema::DataType::Struct(fields) = base.data_type() else {
        return Err(corrupt("Variant root"));
    };
    Ok(Arc::new(
        StructArray::try_new(
            fields.clone(),
            vec![Arc::new(metadata.finish()), Arc::new(values.finish())],
            valid.finish(),
        )
        .map_err(corrupt)?,
    ))
}

/// The immutable input has already passed its configured ingestion bounds.
/// Re-measure logical values after physical regrouping without applying defaults.
pub(crate) fn stored_shape(array: &ArrayRef, row: usize) -> Result<(Shape, u64), EngineError> {
    measure(
        array,
        row,
        &StorageLimits {
            max_fields: u32::MAX as usize,
            max_variant_nodes: u32::MAX as usize,
            max_variant_name_bytes: u32::MAX as usize,
            max_variant_scalar_bytes: u32::MAX as usize,
            ..StorageLimits::default()
        },
    )
}
