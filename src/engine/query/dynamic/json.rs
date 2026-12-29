//! Render normalized Variant nodes after selection, outside the physical cache.
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryArray, StringArray, StructArray};
use arrow_buffer::{Buffer, OffsetBuffer};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use parquet_variant::Variant;
use parquet_variant_compute::{self as compute, VariantArray, VariantArrayBuilder};

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::error::from_datafusion;
use crate::storage::shredding;

struct Child {
    name: String,
    key: Vec<u8>,
    node: Node,
}
struct Node {
    values: VariantArray,
    children: Vec<Child>,
}
impl Node {
    fn bind(input: &ArrayRef, metadata: &ArrayRef) -> Result<Self, EngineError> {
        let array = input
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| failure::corrupt("JSON node type"))?;
        let values = if array.column_by_name("metadata").is_some() {
            VariantArray::try_new(input.as_ref())
        } else {
            let leaf = shredding::variant_leaf_view(metadata, input).map_err(failure::corrupt)?;
            VariantArray::try_new(leaf.as_ref())
        }
        .map_err(failure::corrupt)?;
        let mut children = Vec::new();
        if let Some(object) = values
            .typed_value_column()
            .and_then(|a| a.as_any().downcast_ref::<StructArray>())
        {
            for (f, child) in object.fields().iter().zip(object.columns()) {
                let mut key = serde_json::to_vec(f.name()).map_err(failure::corrupt)?;
                key.push(b':');
                children.push(Child {
                    name: f.name().clone(),
                    key,
                    node: Node::bind(child, metadata)?,
                });
            }
            children.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            if children.windows(2).any(|w| w[0].name == w[1].name) {
                return Err(failure::corrupt("duplicate JSON child"));
            }
        }
        Ok(Self { values, children })
    }

    fn present(&self, row: usize) -> bool {
        self.values.value_column().is_valid(row)
            || self
                .values
                .typed_value_column()
                .is_some_and(|a| a.is_valid(row))
    }

    fn emit(&self, row: usize, out: &mut Output) -> Result<(), EngineError> {
        let typed = self.values.typed_value_column().filter(|a| a.is_valid(row));
        let residual = self.values.value_column();
        if typed.is_some_and(|a| a.as_any().is::<StructArray>()) {
            let other = if residual.is_valid(row) {
                let meta = binary(self.values.metadata_column(), row)?;
                match Variant::try_new(meta, binary(residual, row)?).map_err(failure::corrupt)? {
                    Variant::Object(obj) => Some(obj),
                    _ => return Err(failure::corrupt("non-object JSON remainder")),
                }
            } else {
                None
            };
            let mut iter = other.iter().flat_map(|o| o.iter_try());
            let mut next = iter.next().transpose().map_err(failure::corrupt)?;
            out.delimiter(b'{')?;
            let mut first = true;
            for child in &self.children {
                if !child.node.present(row) {
                    continue;
                }
                while let Some((name, value)) = next.take() {
                    if name >= child.name.as_str() {
                        if name == child.name {
                            return Err(failure::corrupt("duplicate JSON member"));
                        }
                        next = Some((name, value));
                        break;
                    }
                    out.member(name, value, &mut first)?;
                    next = iter.next().transpose().map_err(failure::corrupt)?;
                }
                out.typed_key(&child.key, &mut first)?;
                child.node.emit(row, out)?;
            }
            while let Some((name, value)) = next {
                out.member(name, value, &mut first)?;
                next = iter.next().transpose().map_err(failure::corrupt)?;
            }
            out.delimiter(b'}')
        } else if typed.is_none() && residual.is_valid(row) {
            let value = Variant::try_new(
                binary(self.values.metadata_column(), row)?,
                binary(residual, row)?,
            )
            .map_err(failure::corrupt)?;
            out.value(value)
        } else {
            out.value(self.values.try_value(row).map_err(failure::corrupt)?)
        }
    }
}
fn binary(a: &ArrayRef, row: usize) -> Result<&[u8], EngineError> {
    if let Some(bytes) = a.as_any().downcast_ref::<BinaryArray>() {
        return Ok(bytes.value(row));
    }
    if let Some(bytes) = a.as_any().downcast_ref::<arrow_array::BinaryViewArray>() {
        return Ok(bytes.value(row));
    }
    Err(failure::corrupt("JSON binary type"))
}
fn capacity() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "Dynamic JSON output",
    }
}

// Write ordinary values directly. Leave zero-width gaps for scalar types whose
// spelling belongs to Parquet. Fill the gaps backwards in the original buffer.
struct Output {
    owner: MemoryReservation,
    bytes: Vec<u8>,
    offsets: Vec<i32>,
    gaps: Vec<usize>,
    row_ends: Vec<usize>,
    scalars: VariantArrayBuilder,
}
impl Output {
    fn new(input: &ArrayRef, pool: &Arc<dyn MemoryPool>) -> Result<Self, EngineError> {
        let rows = input.len();
        let owner = MemoryConsumer::new("Dynamic JSON").register(pool);
        owner
            .try_grow(
                rows.saturating_mul(16)
                    .saturating_add(4096)
                    .saturating_add(schema_space(input.data_type())),
            )
            .map_err(from_datafusion)?;
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0);
        Ok(Self {
            owner,
            bytes: Vec::new(),
            offsets,
            gaps: Vec::new(),
            row_ends: Vec::with_capacity(rows),
            scalars: VariantArrayBuilder::new(0),
        })
    }

    // Charge before each allocation. Keep the old allocation covered until
    // reserve succeeds, including reallocations that cannot grow in place.
    fn space(&mut self, extra: usize) -> Result<(), EngineError> {
        let needed = self.bytes.len().checked_add(extra).ok_or_else(capacity)?;
        let old = self.bytes.capacity();
        if needed <= old {
            return Ok(());
        }
        if needed > i32::MAX as usize {
            return Err(capacity());
        }
        let next = needed
            .max(old.saturating_mul(2))
            .clamp(1024, i32::MAX as usize);
        self.owner.try_grow(next).map_err(from_datafusion)?;
        self.bytes
            .try_reserve_exact(next - self.bytes.len())
            .map_err(|_| capacity())?;
        self.owner.shrink(old);
        Ok(())
    }

    fn delimiter(&mut self, byte: u8) -> Result<(), EngineError> {
        self.space(1)?;
        self.bytes.push(byte);
        Ok(())
    }

    fn typed_key(&mut self, key: &[u8], first: &mut bool) -> Result<(), EngineError> {
        self.space(key.len().saturating_add(1))?;
        self.separator(first);
        self.bytes.extend_from_slice(key);
        Ok(())
    }

    fn separator(&mut self, first: &mut bool) {
        if !*first {
            self.bytes.push(b',');
        }
        *first = false;
    }

    fn member(
        &mut self,
        name: &str,
        value: Variant<'_, '_>,
        first: &mut bool,
    ) -> Result<(), EngineError> {
        self.space(name.len().saturating_mul(6).saturating_add(4))?;
        self.separator(first);
        serde_json::to_writer(&mut self.bytes, name).map_err(failure::corrupt)?;
        self.bytes.push(b':');
        self.value(value)
    }

    fn value(&mut self, value: Variant<'_, '_>) -> Result<(), EngineError> {
        self.space(match &value {
            Variant::String(s) => s.len().saturating_mul(6).saturating_add(2),
            Variant::ShortString(s) => s.as_str().len().saturating_mul(6).saturating_add(2),
            _ => 24,
        })?;
        match value {
            Variant::Null => self.bytes.extend_from_slice(b"null"),
            Variant::BooleanTrue => self.bytes.extend_from_slice(b"true"),
            Variant::BooleanFalse => self.bytes.extend_from_slice(b"false"),
            Variant::String(s) => {
                serde_json::to_writer(&mut self.bytes, s).map_err(failure::corrupt)?
            }
            Variant::ShortString(s) => {
                serde_json::to_writer(&mut self.bytes, s.as_str()).map_err(failure::corrupt)?
            }
            Variant::Int8(i) => {
                serde_json::to_writer(&mut self.bytes, &i).map_err(failure::corrupt)?
            }
            Variant::Int16(i) => {
                serde_json::to_writer(&mut self.bytes, &i).map_err(failure::corrupt)?
            }
            Variant::Int32(i) => {
                serde_json::to_writer(&mut self.bytes, &i).map_err(failure::corrupt)?
            }
            Variant::Int64(i) => {
                serde_json::to_writer(&mut self.bytes, &i).map_err(failure::corrupt)?
            }
            Variant::Object(obj) => {
                self.bytes.push(b'{');
                let mut first = true;
                for member in obj.iter_try() {
                    let (name, item) = member.map_err(failure::corrupt)?;
                    self.member(name, item, &mut first)?;
                }
                self.space(1)?;
                self.bytes.push(b'}');
            }
            Variant::List(list) => {
                self.bytes.push(b'[');
                let mut first = true;
                for element in list.iter_try() {
                    self.space(1)?;
                    self.separator(&mut first);
                    self.value(element.map_err(failure::corrupt)?)?;
                }
                self.space(1)?;
                self.bytes.push(b']');
            }
            scalar => {
                // Includes offsets, both Variant buffers and the upstream scalar strings.
                let scratch = match &scalar {
                    Variant::Binary(b) => b.len().saturating_mul(12),
                    _ => 0,
                };
                self.owner
                    .try_grow(scratch.saturating_add(512))
                    .map_err(from_datafusion)?;
                self.gaps.push(self.bytes.len());
                self.scalars.append_variant(scalar);
            }
        }
        Ok(())
    }

    fn end_row(&mut self) -> Result<(), EngineError> {
        self.offsets
            .push(i32::try_from(self.bytes.len()).map_err(|_| capacity())?);
        self.row_ends.push(self.gaps.len());
        Ok(())
    }

    fn finish(mut self, input: &ArrayRef) -> Result<ArrayRef, EngineError> {
        if !self.gaps.is_empty() {
            let encoded = compute::variant_to_json(
                &std::mem::replace(&mut self.scalars, VariantArrayBuilder::new(0))
                    .build()
                    .into(),
            )
            .map_err(failure::corrupt)?;
            let lengths = encoded.value_offsets();
            let size = encoded.value_data().len();
            self.space(size)?;
            for (offset, idx) in self.offsets[1..].iter_mut().zip(self.row_ends) {
                *offset = offset.checked_add(lengths[idx]).ok_or_else(capacity)?;
            }
            let mut end = self.bytes.len();

            self.bytes.resize(end + size, 0);
            for (index, start) in self.gaps.into_iter().enumerate().rev() {
                let before = lengths[index] as usize;
                let after = lengths[index + 1] as usize;
                self.bytes.copy_within(start..end, start + after);
                self.bytes[start + before..start + after]
                    .copy_from_slice(encoded.value(index).as_bytes());
                end = start;
            }
        }
        let array = StringArray::try_new(
            OffsetBuffer::new(self.offsets.into()),
            Buffer::from_vec(self.bytes),
            input.nulls().cloned(),
        )
        .map_err(failure::corrupt)?;
        self.owner
            .try_resize(array.get_array_memory_size())
            .map_err(from_datafusion)?;
        let owner = Arc::new(std::panic::AssertUnwindSafe(self.owner));
        let data = crate::storage::pin_array_buffers(array.into_data(), &owner, |_| true)
            .map_err(failure::corrupt)?;
        Ok(arrow_array::make_array(data))
    }
}

fn schema_space(ty: &arrow_schema::DataType) -> usize {
    let arrow_schema::DataType::Struct(fields) = ty else {
        return 0;
    };
    fields.iter().fold(0usize, |total, field| {
        total
            .saturating_add(1024)
            .saturating_add(field.name().len().saturating_mul(16))
            .saturating_add(schema_space(field.data_type()))
    })
}

pub(super) fn render(
    input: &ArrayRef,
    pool: &Arc<dyn MemoryPool>,
) -> Result<ArrayRef, EngineError> {
    let meta = input
        .as_any()
        .downcast_ref::<StructArray>()
        .and_then(|a| a.column_by_name("metadata"))
        .ok_or_else(|| failure::corrupt("missing JSON metadata"))?;
    let mut output = Output::new(input, pool)?;
    let root = Node::bind(input, meta)?;
    for row in 0..input.len() {
        if input.is_valid(row) {
            root.emit(row, &mut output)?;
        }
        output.end_row()?;
    }
    drop(root);
    output.finish(input)
}

#[cfg(test)]
mod tests {
    use arrow_array::RecordBatch;
    use arrow_schema::{DataType, Schema};
    use parquet_variant::{VariantBuilderExt, VariantDecimal4};

    use super::*;
    use crate::common::config::FileWriteConfig;
    use crate::storage;

    fn pool(bytes: usize) -> Arc<dyn MemoryPool> {
        Arc::new(datafusion::execution::memory_pool::GreedyMemoryPool::new(
            bytes,
        ))
    }

    #[test]
    fn json_render_reserves_repeated_keys_and_pins_output() {
        let mut builder = VariantArrayBuilder::new(8);
        let key = "\n".repeat(1024);
        for _ in 0..8 {
            let mut obj = builder.new_object();
            obj.insert(key.as_str(), 1);
            obj.finish();
        }
        let input: ArrayRef = builder.build().into();
        let limited = pool(16 * 1024);
        assert!(render(&input, &limited).is_err());
        assert_eq!(limited.reserved(), 0);
        let ample = pool(256 * 1024);
        let data = render(&input, &ample).unwrap().slice(1, 1);
        assert!(ample.reserved() >= 16 * 1024);
        drop(data);
        assert_eq!(ample.reserved(), 0);
    }

    #[test]
    fn m9_json_root_bytes() {
        let mut builder = VariantArrayBuilder::new(15);
        builder.append_null();
        builder.append_variant(Variant::Null);
        for i in 0..12 {
            let mut obj = builder.new_object();
            obj.insert("z", i);
            obj.insert("e\n\"", "é\\\t");
            obj.insert("num", if i == 0 { -0.0 } else { 1e25 });
            obj.insert(
                "dec",
                Variant::Decimal4(VariantDecimal4::try_new(123, 2).unwrap()),
            );
            if i == 0 {
                obj.insert("a", Variant::Binary(&[255, 8]));
            }
            if i == 1 {
                obj.insert(
                    "m",
                    Variant::TimestampMicros("2024-01-01T00:00:00Z".parse().unwrap()),
                );
            }
            if i == 2 {
                obj.insert("nil", Variant::Null);
            }
            let mut child = obj.new_object("nested");
            if i % 2 == 0 {
                child.insert("x", true);
            }
            child.finish();
            obj.finish();
        }
        let array = builder.build();
        let field = storage::variant_field("value", true);
        let DataType::Struct(fields) = field.data_type() else {
            panic!()
        };
        let values: Vec<_> = [array.metadata_column(), array.value_column()]
            .into_iter()
            .map(|a| arrow_cast::cast(a, &DataType::Binary).unwrap())
            .collect();
        let plain: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            values,
            array.nulls().cloned(),
        ));
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![plain.clone()]).unwrap();
        let config = FileWriteConfig {
            shred_max_fields: 32,
            shred_min_percent: 25,
            ..Default::default()
        };
        let (packed, outcome) = shredding::encode(&batch, &config, config.scratch_bytes).unwrap();
        assert_eq!(outcome, shredding::ShredOutcome::Shredded);
        let normalized = shredding::variant_view(packed.column(0)).unwrap();
        for input in [plain.clone(), normalized] {
            for (start, n) in [(0, 14), (1, 9), (4, 2)] {
                let actual = render(&input.slice(start, n), &pool(1 << 20)).unwrap();
                let expected = compute::variant_to_json(&plain.slice(start, n)).unwrap();
                assert_eq!(
                    actual.as_any().downcast_ref::<StringArray>().unwrap(),
                    &expected
                );
            }
        }
        check_scalar_gaps();
    }

    fn check_scalar_gaps() {
        let mut builder = VariantArrayBuilder::new(5);
        for n in [f64::NEG_INFINITY, -0.0, 1e19, f64::INFINITY, f64::NAN] {
            builder.append_variant(Variant::Double(n));
        }
        let input: ArrayRef = builder.build().into();
        let mut output = Output::new(&input, &pool(1 << 20)).unwrap();
        let root = Node::bind(
            &input,
            input
                .as_any()
                .downcast_ref::<StructArray>()
                .unwrap()
                .column(0),
        )
        .unwrap();
        for i in 0..5 {
            root.emit(i, &mut output).unwrap();
            output.end_row().unwrap();
        }
        assert_eq!(output.gaps.len(), 5);
        assert!(output.bytes.is_empty());
        assert_eq!(
            output
                .finish(&input)
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .unwrap(),
            &compute::variant_to_json(&input).unwrap()
        );
    }
}
