//! Bind a typed SQL extraction to its file-local path statistics.
use arrow_array::{Array, BinaryArray};
use arrow_schema::{DataType, Field};
use datafusion::common::ScalarValue;
use datafusion::physical_expr::ScalarFunctionExpr;
use datafusion::physical_expr::expressions::{Column, Literal};
use parquet_variant::VariantPathElement;

use crate::common::schema::{LogicalType, TableDef};
use crate::format::zonemap::{Snapshot, Statistic};
use crate::storage::shredding::statistics::{self, Bounds};

#[derive(PartialEq)]
pub(in crate::query) struct Path {
    key: Vec<u8>,
    kind: u8,
    target: DataType,
}

impl Path {
    pub(super) fn from_parts(key: Vec<u8>, kind: u8, target: DataType) -> Self {
        Self { key, kind, target }
    }

    pub(in crate::query) fn bind(function: &ScalarFunctionExpr, table: &TableDef) -> Option<Self> {
        let [root, path, target] = function.args() else {
            return None;
        };
        let root = root.downcast_ref::<Column>()?;
        if !table
            .fields()
            .iter()
            .any(|f| f.name == root.name() && matches!(f.logical_type, LogicalType::Dynamic))
        {
            return None;
        }
        let path =
            super::parse_path(path.downcast_ref::<Literal>()?.value().try_as_str()??).ok()?;
        let target =
            super::target_type(target.downcast_ref::<Literal>()?.value().try_as_str()??).ok()?;
        let names = path
            .iter()
            .map(|p| match p {
                VariantPathElement::Field { name } => Some(name.as_ref()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        Some(Self {
            key: statistics::key(names)?,
            kind: statistics::tag(&target)?,
            target,
        })
    }

    pub(in crate::query) fn member(&self) -> Option<crate::domain::path::CanonicalPath> {
        let mut keys = Vec::new();
        let mut input = self.key.as_slice();
        while !input.is_empty() {
            let n = u16::from_le_bytes(input.split_off(..2)?.try_into().ok()?) as usize;
            keys.push(std::str::from_utf8(input.split_off(..n)?).ok()?.to_owned());
        }
        crate::domain::path::CanonicalPath::new(keys, 64).ok()
    }

    pub(in crate::query) fn complete(&self, snapshot: &Snapshot, file: &str) -> bool {
        bounds(snapshot, file, &self.key, self.kind).is_some()
    }

    /// A wider SQL integer can read a complete, narrower signed leaf.
    pub(super) fn narrower_integer(&self, snapshot: &Snapshot, file: &str) -> Option<DataType> {
        let candidates: &[DataType] = match self.target {
            DataType::Int64 => &[DataType::Int32, DataType::Int16, DataType::Int8],
            DataType::Int32 => &[DataType::Int16, DataType::Int8],
            _ => return None,
        };
        candidates.iter().find_map(|ty| {
            let tag = statistics::physical_tag(ty)?;
            bounds(snapshot, file, &self.key, tag).map(|_| ty.clone())
        })
    }

    pub(in crate::query) fn null_scalar(&self, statistic: Statistic) -> Option<ScalarValue> {
        let dtype = if matches!(statistic, Statistic::Nulls) {
            &DataType::UInt64
        } else {
            &self.target
        };
        ScalarValue::try_new_null(dtype).ok()
    }

    pub(in crate::query) fn virtual_field(&self, name: &str) -> Field {
        Field::new(name, self.target.clone(), true)
    }

    /// Vortex's native DOUBLE comparison distinguishes signed zeros.
    pub(in crate::query) fn supports_vortex_pushdown(&self) -> bool {
        self.target != DataType::Float64
    }

    pub(in crate::query) fn value(
        &self,
        snapshot: &Snapshot,
        file: &str,
        statistic: Statistic,
    ) -> Option<ScalarValue> {
        let bounds = bounds(snapshot, file, &self.key, self.kind)?;
        let bytes = match statistic {
            Statistic::Nulls => return Some(ScalarValue::UInt64(Some(bounds.nulls))),
            Statistic::Min => bounds.values?.0,
            Statistic::Max => bounds.values?.1,
        };
        let number = || Some(u64::from_be_bytes(bytes.try_into().ok()?));
        let signed = || Some((number()? ^ (1 << 63)) as i64);
        Some(match &self.target {
            DataType::Boolean => ScalarValue::Boolean(Some(number()? != 0)),
            DataType::Int32 => ScalarValue::Int32(Some(signed()?.try_into().ok()?)),
            DataType::Int64 => ScalarValue::Int64(Some(signed()?)),
            DataType::Float64 => {
                let bits = number()?;
                ScalarValue::Float64(Some(f64::from_bits(if bits >> 63 == 0 {
                    !bits
                } else {
                    bits ^ (1 << 63)
                })))
            }
            DataType::Utf8 => ScalarValue::Utf8(Some(std::str::from_utf8(bytes).ok()?.into())),
            DataType::Binary => ScalarValue::Binary(Some(bytes.to_vec())),
            DataType::Timestamp(_, zone) => {
                ScalarValue::TimestampMicrosecond(Some(signed()?), zone.clone())
            }
            _ => return None,
        })
    }
}

pub(super) fn bounds<'a>(
    snapshot: &'a Snapshot,
    file: &str,
    key: &[u8],
    tag: u8,
) -> Option<Bounds<'a>> {
    let position = snapshot.directory.position(file)?;
    let batch = snapshot.directory.shards.get(position.shard)?.shard.batch();
    let array = batch
        .column_by_name(statistics::COLUMN)?
        .as_any()
        .downcast_ref::<BinaryArray>()?;
    if array.is_null(position.row) {
        return None;
    }
    statistics::lookup(array.value(position.row), key, tag)
}
