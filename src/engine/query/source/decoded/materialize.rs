//! Selected output owns its buffers. Upstream Arrow and Variant kernels own
//! selection and conversion; this module owns the query allocation ledger.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BinaryViewArray, StringViewArray, StructArray, UInt32Array};
use arrow_data::ArrayData;
use arrow_schema::DataType;
use datafusion::execution::memory_pool::MemoryReservation;
use parquet_variant::VariantPath;

use super::{FieldRead, Materialization, sizing};
use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::query::cache::ReadCache;
use crate::query::cache::observation::ColumnPhase;
use crate::query::dynamic::extract;
use crate::query::error::from_datafusion;
use crate::storage;

pub(super) fn predicate(
    array: ArrayRef,
    read: &FieldRead,
    charge: &MemoryReservation,
    work: &ReadCache,
) -> Result<ArrayRef, EngineError> {
    match &read.materialization {
        Materialization::Declared(field)
            if !storage::shredding::is_shredded(field, array.data_type()) =>
        {
            Ok(array)
        }
        Materialization::Typed(target)
            if array.data_type() == target
                || (target == &DataType::Utf8 && array.data_type() == &DataType::Utf8View) =>
        {
            Ok(array)
        }
        _ => {
            let scratch = charge.new_empty();
            scratch
                .try_grow(array.len().saturating_mul(8))
                .map_err(from_datafusion)?;
            let indices = UInt32Array::from_iter_values(0..array.len() as u32);
            let target = match &read.materialization {
                Materialization::Declared(field) => field.data_type(),
                Materialization::Typed(target) => target,
                Materialization::Path(_, spec) | Materialization::Partial(spec) => {
                    &spec.target_type
                }
            };
            let target = if target == &DataType::Utf8 {
                &DataType::Utf8View
            } else {
                target
            };
            selected(
                array,
                &indices,
                read,
                target,
                charge,
                work,
                ColumnPhase::Predicate,
            )
        }
    }
}

pub(super) fn selected(
    input: ArrayRef,
    indices: &UInt32Array,
    read: &FieldRead,
    target: &DataType,
    charge: &MemoryReservation,
    work: &ReadCache,
    phase: ColumnPhase,
) -> Result<ArrayRef, EngineError> {
    if indices.is_empty() {
        return Ok(arrow_array::new_empty_array(input.data_type()));
    }
    let gather = charge.new_empty();
    // Reserve take plus upstream view gc from selected lengths. The input
    // backing remains protected by its existing cache/query lease.
    let bound = sizing::gather_bytes(&input, indices);
    gather.try_grow(bound).map_err(from_datafusion)?;
    let taken =
        arrow_select::take::take(input.as_ref(), indices, None).map_err(failure::corrupt)?;
    let unchanged = match &read.materialization {
        Materialization::Declared(field) => {
            !storage::shredding::is_shredded(field, taken.data_type())
        }
        Materialization::Typed(target) => {
            taken.data_type() == target
                || matches!(
                    (target, taken.data_type()),
                    (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8)
                )
        }
        _ => false,
    };
    if unchanged {
        let compact = if matches!(
            (target, taken.data_type()),
            (DataType::Utf8, DataType::Utf8View) | (DataType::Utf8View, DataType::Utf8)
        ) {
            arrow_cast::cast(&taken, target).map_err(failure::corrupt)?
        } else {
            arrow_array::make_array(compact_views(taken.to_data())?)
        };
        drop(taken);
        drop(input);
        return own(compact, gather);
    }
    let materialization = charge.new_empty();
    materialization
        .try_grow(conversion_bound(&taken)?)
        .map_err(from_datafusion)?;
    let whole_rows = match &read.materialization {
        Materialization::Declared(field)
            if storage::shredding::is_shredded(field, taken.data_type()) =>
        {
            taken.len()
        }
        _ => 0,
    };
    let timer = work.column_conversion(phase, whole_rows);
    let result = match &read.materialization {
        Materialization::Declared(field) => {
            storage::shredding::decode(taken.clone(), field).map_err(failure::corrupt)?
        }
        Materialization::Typed(target) => extract::widen_typed_array(&taken, target)?,
        Materialization::Path(root, spec) => {
            if storage::shredding::is_shredded(root, taken.data_type()) {
                let variant = storage::shredding::variant_view(&taken).map_err(failure::corrupt)?;
                extract::extract_variant_path(
                    &variant,
                    spec.variant_path(),
                    &spec.target_type,
                    &spec.name,
                )?
            } else {
                extract::extract_from_unshredded(&taken, spec)?
            }
        }
        Materialization::Partial(spec) => {
            let parts = taken
                .as_any()
                .downcast_ref::<StructArray>()
                .ok_or_else(|| failure::corrupt("partial path struct"))?;
            {
                let variant =
                    storage::shredding::variant_leaf_view(parts.column(0), parts.column(1))
                        .map_err(failure::corrupt)?;
                extract::extract_variant_path(
                    &variant,
                    VariantPath::default(),
                    &spec.target_type,
                    &spec.name,
                )?
            }
        }
    };
    let result = if target == &DataType::Utf8View && result.data_type() == &DataType::Utf8 {
        arrow_cast::cast(&result, target).map_err(failure::corrupt)?
    } else {
        result
    };
    drop(timer);
    // The converter can reuse selected metadata or validity. Keep both charges
    // until it finishes, then transfer all surviving capacity to one owner.
    drop(taken);
    drop(input);
    let result = arrow_array::make_array(compact_views(result.to_data())?);
    let result = own(result, materialization)?;
    drop(gather);
    Ok(result)
}

fn own(array: ArrayRef, owner: MemoryReservation) -> Result<ArrayRef, EngineError> {
    let actual = array.get_array_memory_size();
    if actual > owner.size() {
        return Err(failure::corrupt(
            "selected conversion exceeded reserved bound",
        ));
    }
    owner.shrink(owner.size() - actual);
    let owner = Arc::new(AssertUnwindSafe(owner));
    let data =
        storage::pin_data(array.to_data(), &mut |_| Ok(owner.clone())).map_err(failure::corrupt)?;
    Ok(arrow_array::make_array(data))
}

/// Arrow take already rebases offsets and validity. Only byte-view payloads
/// need upstream gc, including views nested inside a struct or list.
fn compact_views(data: ArrayData) -> Result<ArrayData, EngineError> {
    fn contains_view(data: &ArrayData) -> bool {
        matches!(data.data_type(), DataType::Utf8View | DataType::BinaryView)
            || data.child_data().iter().any(contains_view)
    }
    if !contains_view(&data) {
        return Ok(data);
    }

    match data.data_type() {
        DataType::Utf8View => {
            let array = StringViewArray::from(data);
            return Ok(array.gc().to_data());
        }
        DataType::BinaryView => {
            let array = BinaryViewArray::from(data);
            return Ok(array.gc().to_data());
        }
        _ if data.child_data().is_empty() => return Ok(data),
        _ => {}
    }
    let children = data
        .child_data()
        .iter()
        .cloned()
        .map(compact_views)
        .collect::<Result<Vec<_>, _>>()?;
    data.into_builder()
        .child_data(children)
        .build()
        .map_err(failure::corrupt)
}

/// Reserve the selected physical payload plus Variant framing and builder
/// capacity growth. Each physical node contributes at most 32 framing bytes
/// per row (scalar tags, object/list headers and 32-bit entry offsets). A cast
/// to text uses the same eightfold scalar envelope (256 bytes per slot).
/// Eight copies cover normalization, builder growth and the returned buffers.
fn conversion_bound(array: &ArrayRef) -> Result<usize, EngineError> {
    fn slots(data: &ArrayData) -> usize {
        data.child_data()
            .iter()
            .fold(data.len().saturating_add(1), |n, child| {
                n.saturating_add(slots(child))
            })
    }
    let data = array.to_data();
    // Arrow counts only selected offset ranges and view descriptors. Add the
    // referenced view payload, not the capacity of borrowed cache buffers.
    let selected = data.get_slice_memory_size().map_err(failure::corrupt)?;
    Ok(selected
        .saturating_add(sizing::view_payload_bytes(&data))
        .saturating_add(slots(&data).saturating_mul(32))
        .saturating_add(1024)
        .saturating_mul(8))
}

#[cfg(test)]
mod tests {
    use arrow_array::{BinaryArray, Int32Array};
    use arrow_schema::Field;
    use datafusion::execution::memory_pool::MemoryConsumer;
    use vortex::array::expr::col;

    use super::*;
    use crate::query::cache::columns::ColumnKey;

    #[test]
    fn conversion_reserves_selected_view_lengths_not_backing_capacity() {
        let source = StringViewArray::from(vec!["x".repeat(1 << 20), "selected payload".into()]);
        let selected =
            arrow_select::take::take(&source, &UInt32Array::from(vec![1]), None).unwrap();
        assert!(selected.get_array_memory_size() >= 1 << 20);
        let bound = conversion_bound(&selected).unwrap();
        assert!(bound < 16 << 10, "selected reservation={bound}");
        assert!(bound >= 15);
    }

    #[tokio::test]
    async fn path_conversion_does_not_compact_unrelated_view_payload() {
        use arrow_array::{Int64Array, RecordBatch};
        use arrow_schema::Schema;
        use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};
        use parquet_variant::VariantBuilderExt;
        use parquet_variant_compute::VariantArrayBuilder;
        use vortex::VortexSessionDefault;
        use vortex::array::VortexSessionExecute;
        use vortex::arrow::ArrowSessionExt;
        use vortex::session::VortexSession;

        let text = "x".repeat(256 << 10);
        let mut builder = VariantArrayBuilder::new(1);
        let mut object = builder.new_object();
        object.insert("number", 42i64);
        object.insert("unrelated", text.as_str());
        object.finish();
        let variant = builder.build();
        let field = storage::variant_field("value", true);
        let DataType::Struct(fields) = field.data_type() else {
            panic!("Variant")
        };
        let plain: ArrayRef = Arc::new(StructArray::new(
            fields.clone(),
            vec![
                arrow_cast::cast(variant.metadata_column(), &DataType::Binary).unwrap(),
                arrow_cast::cast(variant.value_column(), &DataType::Binary).unwrap(),
            ],
            None,
        ));
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![plain]).unwrap();
        let config = crate::common::config::FileWriteConfig {
            shred_max_fields: 16,
            shred_min_percent: 5,
            ..Default::default()
        };
        let (batch, outcome) =
            storage::shredding::encode(&batch, &config, config.scratch_bytes).unwrap();
        assert_eq!(outcome, storage::shredding::ShredOutcome::Shredded);
        let session = VortexSession::default();
        let encoded = session
            .arrow()
            .from_arrow_array(batch.column(0).clone(), true)
            .unwrap();
        let requested = session
            .arrow()
            .to_arrow_field("v", encoded.dtype())
            .unwrap();
        let input = session
            .arrow()
            .execute_arrow(
                encoded,
                Some(&requested),
                &mut session.create_execution_ctx(),
            )
            .unwrap();
        assert!(
            sizing::view_payload_bytes(&input.to_data()) >= text.len(),
            "physical={:?}",
            input.data_type()
        );
        let mut read = read(&input);
        read.materialization = Materialization::Path(
            Arc::new(field),
            extract::VirtualDynamicColumn {
                name: "number".into(),
                source_column: "value".into(),
                source_index: 0,
                field_names: vec!["number".into()],
                target_type: DataType::Int64,
                path_text: "$.number".into(),
                declared_path: false,
                stats_key: None,
                stats_tag: None,
            },
        );
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(16 << 20));
        let charge = MemoryConsumer::new("selected path").register(&pool);
        let work = ReadCache::new(
            &crate::common::config::KivoConfig::default(),
            tokio::runtime::Handle::current(),
        );
        let indices = UInt32Array::from(vec![0]);
        // Negative control: the old pre-conversion gc copies this unrelated
        // payload even though variant_get returns only the numeric leaf.
        crate::write::allocation_probe::start();
        let compact = compact_views(input.to_data()).unwrap();
        let redundant = crate::write::allocation_probe::stop();
        drop(compact);
        assert!(redundant.bytes >= text.len() as u64);
        crate::write::allocation_probe::start();
        let result = selected(
            input,
            &indices,
            &read,
            &DataType::Int64,
            &charge,
            &work,
            ColumnPhase::Output,
        )
        .unwrap();
        let allocated = crate::write::allocation_probe::stop();
        assert_eq!(
            result
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .value(0),
            42
        );
        assert!(
            allocated.bytes < text.len() as u64 / 2,
            "allocated={allocated:?}"
        );
        assert_eq!(work.sample().work.conversion_rows, [0; 3]);
        drop(result);
        assert_eq!(pool.reserved(), 0);
    }

    fn read(array: &ArrayRef) -> FieldRead {
        let field = Field::new("v", array.data_type().clone(), true);
        FieldRead {
            expr: col("v"),
            field: field.clone(),
            materialization: Materialization::Declared(Arc::new(field)),
            key: ColumnKey {
                digest: [0; 32],
                length: 1,
                schema: [0; 32],
                block: 0,
                field: 0,
                path: vec![],
                nested: vec![],
                target: array.data_type().clone(),
            },
        }
    }

    fn pointers(data: &ArrayData) -> Vec<usize> {
        let mut result: Vec<_> = data
            .buffers()
            .iter()
            .filter(|b| !b.is_empty())
            .map(|b| b.as_ptr() as usize)
            .collect();
        if let Some(nulls) = data.nulls() {
            result.push(nulls.inner().values().as_ptr() as usize);
        }
        for child in data.child_data() {
            result.extend(pointers(child));
        }
        result
    }

    #[tokio::test]
    async fn selected_views_validity_and_nested_children_detach_under_charge() {
        let strings: ArrayRef = Arc::new(StringViewArray::from_iter(
            (0..8192).map(|i| (i != 17).then(|| format!("long-string-{i:032}"))),
        ));
        let binary: ArrayRef = Arc::new(BinaryViewArray::from_iter(
            (0..8192).map(|i| (i != 17).then(|| vec![42u8; 80])),
        ));
        let nested: ArrayRef = Arc::new(StructArray::from(vec![(
            Arc::new(Field::new("view", DataType::Utf8View, true)),
            strings.clone(),
        )]));
        let plain: ArrayRef = Arc::new(BinaryArray::from_iter(
            (0..8192).map(|i| (i != 17).then(|| vec![13u8; 90])),
        ));
        let mut list =
            arrow_array::builder::ListBuilder::new(arrow_array::builder::Int32Builder::new());
        for i in 0..8192 {
            list.values().append_value(i);
            list.append(i != 17);
        }
        let list: ArrayRef = Arc::new(list.finish());
        for source in [strings, binary, nested, plain, list] {
            for selected_rows in [vec![17], vec![128], vec![17, 128, 4096]] {
                let input = source.slice(1, 8191);
                let expected = arrow_select::take::take(
                    input.as_ref(),
                    &UInt32Array::from(selected_rows.clone()),
                    None,
                )
                .unwrap();
                let registration = crate::query::tests::registration();
                let pool = registration.memory();
                let before = pool.reserved();
                let charge = MemoryConsumer::new("detachment test").register(pool);
                let result = selected(
                    input.clone(),
                    &UInt32Array::from(selected_rows),
                    &read(&input),
                    input.data_type(),
                    &charge,
                    &ReadCache::new(
                        &crate::common::config::KivoConfig::default(),
                        tokio::runtime::Handle::current(),
                    ),
                    ColumnPhase::Output,
                )
                .unwrap();
                assert_eq!(result.as_ref(), expected.as_ref());
                let old = pointers(&source.to_data());
                if matches!(
                    source.data_type(),
                    DataType::Utf8View | DataType::BinaryView
                ) {
                    // Negative control: take alone retains the source payload.
                    assert!(
                        pointers(&expected.to_data())
                            .iter()
                            .any(|p| old.contains(p))
                    );
                }
                assert!(pointers(&result.to_data()).iter().all(|p| !old.contains(p)));
                assert!(result.get_array_memory_size() < 8192);
                assert!(pool.reserved() - before >= result.get_array_memory_size());
                drop(result);
                assert_eq!(pool.reserved(), before);
            }
        }
    }

    #[tokio::test]
    async fn nested_view_aliases_reserve_expanded_payload() {
        let one = StringViewArray::from(vec!["x".repeat(4096)]);
        let children =
            arrow_select::take::take(&one, &UInt32Array::from(vec![0; 32]), None).unwrap();
        let input: ArrayRef = Arc::new(arrow_array::ListArray::new(
            Arc::new(Field::new("item", DataType::Utf8View, true)),
            arrow_buffer::OffsetBuffer::from_lengths([32]),
            children,
            None,
        ));
        let indices = UInt32Array::from(vec![0]);
        let registration = crate::query::tests::registration();
        let pool = registration.memory();
        let charge = MemoryConsumer::new("aliased list payload").register(pool);
        let before = pool.reserved();
        let result = selected(
            input.clone(),
            &indices,
            &read(&input),
            input.data_type(),
            &charge,
            &ReadCache::new(
                &crate::common::config::KivoConfig::default(),
                tokio::runtime::Handle::current(),
            ),
            ColumnPhase::Output,
        )
        .unwrap();
        assert_eq!(input.as_ref(), result.as_ref());
        // Negative control for the old capacity-only bound.
        assert!(result.get_array_memory_size() > input.get_array_memory_size() * 4 + 1024);
        assert!(pool.reserved() - before >= result.get_array_memory_size());
        let old = pointers(&input.to_data());
        assert!(pointers(&result.to_data()).iter().all(|p| !old.contains(p)));
        drop(result);
        assert_eq!(pool.reserved(), before);
    }

    #[tokio::test]
    async fn rejected_gather_does_not_allocate_selected_payload() {
        use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};

        let input: ArrayRef = Arc::new(StringViewArray::from(vec!["x".repeat(64 << 10)]));
        let indices = UInt32Array::from(vec![0]);
        let read = read(&input);
        let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(64));
        let charge = MemoryConsumer::new("rejected gather").register(&pool);
        let work = ReadCache::new(
            &crate::common::config::KivoConfig::default(),
            tokio::runtime::Handle::current(),
        );
        crate::write::allocation_probe::start();
        let result = selected(
            input,
            &indices,
            &read,
            &DataType::Utf8View,
            &charge,
            &work,
            ColumnPhase::Output,
        );
        let allocated = crate::write::allocation_probe::stop();
        assert!(matches!(result, Err(EngineError::ResourceExhausted { .. })));
        assert!(allocated.bytes < 16 << 10, "allocated={allocated:?}");
        assert_eq!(pool.reserved(), 0);
    }

    #[tokio::test]
    async fn empty_selection_allocates_no_payload_and_all_rows_are_still_detached() {
        let input: ArrayRef = Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]));
        let input = arrow_select::filter::filter(
            input.as_ref(),
            &arrow_array::BooleanArray::from(vec![true; 3]),
        )
        .unwrap();
        let registration = crate::query::tests::registration();
        let pool = registration.memory();
        let charge = MemoryConsumer::new("empty selection").register(pool);
        let work = ReadCache::new(
            &crate::common::config::KivoConfig::default(),
            tokio::runtime::Handle::current(),
        );
        let before = pool.reserved();
        let empty = selected(
            input.clone(),
            &UInt32Array::from(Vec::<u32>::new()),
            &read(&input),
            input.data_type(),
            &charge,
            &work,
            ColumnPhase::Output,
        )
        .unwrap();
        assert!(empty.is_empty());
        assert_eq!(before, pool.reserved());
        assert_eq!(work.sample().work.conversion_us, [0; 3]);
        let result = selected(
            input.clone(),
            &UInt32Array::from(vec![0, 1, 2]),
            &read(&input),
            input.data_type(),
            &charge,
            &work,
            ColumnPhase::Output,
        )
        .unwrap();
        assert_eq!(input.as_ref(), result.as_ref());
        let old = pointers(&input.to_data());
        assert!(pointers(&result.to_data()).iter().all(|p| !old.contains(p)));
    }
    #[test]
    fn variant_bound_covers_upstream_allocation_volume_before_conversion() {
        use arrow_array::RecordBatch;
        use arrow_schema::Schema;
        use parquet_variant::{Variant, VariantBuilderExt};
        use parquet_variant_compute::VariantArrayBuilder;
        let mut builder = VariantArrayBuilder::new(8192);
        for row in 0..8192i64 {
            let mut object = builder.new_object();
            object.insert("number", row);
            object.insert("text", "selected metadata and residual payload");
            object.insert(
                "mixed",
                if row % 7 == 0 {
                    Variant::Null
                } else {
                    Variant::Int64(row)
                },
            );
            object.finish();
        }
        let variant = builder.build();
        let field = storage::variant_field("value", true);
        let DataType::Struct(fields) = field.data_type() else {
            panic!("Variant type")
        };
        let columns = [variant.metadata_column(), variant.value_column()]
            .into_iter()
            .map(|a| arrow_cast::cast(a, &DataType::Binary).unwrap())
            .collect();
        let plain: ArrayRef = Arc::new(StructArray::new(fields.clone(), columns, None));
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(vec![field.clone()])), vec![plain]).unwrap();
        let config = crate::common::config::FileWriteConfig {
            shred_max_fields: 16,
            shred_min_percent: 5,
            ..Default::default()
        };
        let (batch, outcome) =
            storage::shredding::encode(&batch, &config, config.scratch_bytes).unwrap();
        assert_eq!(outcome, storage::shredding::ShredOutcome::Shredded);
        for rows in [1, 17, 8192] {
            let indices = UInt32Array::from_iter_values(0..rows);
            let input = arrow_select::take::take(batch.column(0).as_ref(), &indices, None).unwrap();
            let reserved = conversion_bound(&input).unwrap();
            crate::write::allocation_probe::start();
            let output = storage::shredding::decode(input, &field).unwrap();
            let actual = crate::write::allocation_probe::stop();
            // Cumulative allocation is an upper bound on simultaneous live
            // conversion allocations. This check is stronger than final size.
            assert!(
                actual.bytes as usize <= reserved,
                "rows={rows} allocated={} reserved={reserved}",
                actual.bytes
            );
            assert!(output.get_array_memory_size() <= reserved);
        }
    }
}
