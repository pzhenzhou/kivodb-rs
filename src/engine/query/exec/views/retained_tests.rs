//! Final output slices must release both hidden leases and invisible children.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Int64Array, ListArray, RecordBatch, StringViewArray};
use arrow_schema::{Field, Schema};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

use super::retained;
use crate::storage::{LeaseKey, Provenance};

fn batch(array: ArrayRef) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "value",
        array.data_type().clone(),
        true,
    )]));
    RecordBatch::try_new(schema, vec![array]).unwrap()
}

#[test]
fn output_retention_detaches_whole_lease_and_visible_list_children() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let charge = MemoryConsumer::new("result").register(&pool);
    let lease = MemoryConsumer::new("multipart").register(&pool);
    lease.try_grow(66040).unwrap();
    let owner = Arc::new(AssertUnwindSafe(lease));
    let source = Int64Array::from_iter_values(0..4096);
    let pinned = tracker
        .pin(
            source.to_data(),
            owner.clone(),
            LeaseKey::of(&owner),
            66040,
            |_| true,
        )
        .unwrap();
    let slice = arrow_array::make_array(pinned).slice(0, 2048);
    drop(owner);
    assert!(slice.get_buffer_memory_size() <= 2048 * 16 + 4096);
    let result = retained::output(batch(slice), &tracker, &charge).unwrap();
    assert!(
        tracker.is_empty(),
        "output must release the whole multipart lease"
    );
    assert!(pool.reserved() <= 2048 * 16 + 4096);
    drop(result);
    assert_eq!(pool.reserved(), 0);

    let source =
        ListArray::from_iter_primitive::<Int64Type, _, _>((0..8192).map(|i| Some(vec![Some(i)])));
    let result =
        retained::output(batch(Arc::new(source.slice(4096, 1))), &tracker, &charge).unwrap();
    assert!(result.column(0).get_buffer_memory_size() <= 2 * 16 + 4096);
    assert!(pool.reserved() <= 2 * 16 + 4096);
    let list = result
        .column(0)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    assert_eq!(
        list.value(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        4096
    );
    drop(result);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn output_retention_detaches_unused_view_arena_but_keeps_inline_identity() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let charge = MemoryConsumer::new("result").register(&pool);
    let source = StringViewArray::from(vec!["x".repeat(65536), "short".into()]);
    let result = retained::output(batch(Arc::new(source.slice(1, 1))), &tracker, &charge).unwrap();
    let view = result
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert!(view.data_buffers().is_empty());
    assert_eq!(view.value(0), "short");
    drop(result);
    assert_eq!(pool.reserved(), 0);
    let array: ArrayRef = Arc::new(StringViewArray::from(vec!["short"]));
    let result = retained::output(batch(array.clone()), &tracker, &charge).unwrap();
    assert!(Arc::ptr_eq(result.column(0), &array));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn output_retention_releases_a_real_multipart_column_pin() {
    use crate::query::cache::columns::{ColumnCache, ColumnKey, ColumnRead, PhysicalColumn};
    let registration = crate::query::tests::registration();
    let pool = registration.memory();
    let tracker = crate::query::memory::provenance(pool).unwrap();
    let charge = MemoryConsumer::new("multipart result").register(pool);
    let cache = ColumnCache::new(32 << 20).await;
    let part: ArrayRef = Arc::new(Int64Array::from_iter_values(0..4096));
    let mut column = PhysicalColumn::new(pool, &charge);
    assert!(column.append(&part, usize::MAX).unwrap());
    assert!(column.append(&part, usize::MAX).unwrap());
    let key = ColumnKey {
        digest: [0; 32],
        length: 1,
        schema: [0; 32],
        block: 0,
        field: 0,
        path: vec![],
        nested: vec![],
        target: part.data_type().clone(),
    };
    cache.observe(std::slice::from_ref(&key), None).unwrap();
    let mut elected = cache.elect(&[key], pool).unwrap().unwrap();
    let ColumnRead::Fill(fill) = elected.remove(0) else {
        panic!("new column")
    };
    let borrowed = fill.publish(column).unwrap();
    let weight = borrowed.weight();
    let slice = borrowed.pin_part(0).unwrap().slice(0, 2048);
    assert!(weight > 2048 * 16 + 4096);
    drop(borrowed);
    let result = retained::output(batch(slice), &tracker, &charge).unwrap();
    assert!(tracker.is_empty());
    assert!(pool.reserved() <= 2048 * 16 + 4096);
    drop(result);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn output_retention_follows_nested_visible_ranges() {
    use arrow_array::builder::{Int64Builder, MapBuilder, StringBuilder};
    use arrow_array::{FixedSizeListArray, LargeListArray, StructArray};
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let charge = MemoryConsumer::new("nested result").register(&pool);
    let large = LargeListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..8192).map(|i| Some(vec![Some(i)])),
    );
    let fixed = FixedSizeListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..8192).map(|i| Some(vec![Some(i)])),
        1,
    );
    let structure = StructArray::from(vec![(
        Arc::new(Field::new("child", arrow_schema::DataType::Int64, false)),
        Arc::new(Int64Array::from_iter_values(0..8192)) as ArrayRef,
    )]);
    let mut map = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
    for row in 0..8192 {
        map.keys().append_value("key");
        map.values().append_value(row);
        map.append(true).unwrap();
    }
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(large),
        Arc::new(fixed),
        Arc::new(structure),
        Arc::new(map.finish()),
    ];
    for source in arrays {
        let sliced = source.slice(4096, 1);
        let expected = datafusion::common::ScalarValue::try_from_array(&sliced, 0).unwrap();
        let result = retained::output(batch(sliced), &tracker, &charge).unwrap();
        assert_eq!(
            datafusion::common::ScalarValue::try_from_array(result.column(0), 0).unwrap(),
            expected
        );
        assert!(
            pool.reserved() < 4096,
            "type={:?} reserved={}",
            source.data_type(),
            pool.reserved()
        );
        drop(result);
        assert_eq!(pool.reserved(), 0);
    }
}

#[test]
fn output_retention_compacts_dictionary_values_and_spare_builder_capacity() {
    use arrow_array::cast::AsArray;
    use arrow_schema::DataType;
    for repeated in [false, true] {
        let strings = arrow_array::StringArray::from_iter((0..8192).map(|row| {
            (row % 11 != 0).then(|| format!("payload-{:032}", if repeated { 1 } else { row }))
        }));
        for value_type in [
            DataType::Utf8,
            DataType::Utf8View,
            DataType::Binary,
            DataType::Int64,
        ] {
            let values: ArrayRef = if value_type == DataType::Int64 {
                Arc::new(Int64Array::from_iter((0..8192).map(|row| {
                    (row % 11 != 0).then_some(if repeated { 1 } else { row })
                })))
            } else {
                arrow_cast::cast(&strings, &value_type).unwrap()
            };
            let target =
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(value_type.clone()));
            let dictionary = arrow_cast::cast(values.as_ref(), &target).unwrap();
            for count in [1, 16, 2048] {
                let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
                let tracker = Provenance::new(Arc::downgrade(&pool));
                let charge = MemoryConsumer::new("dictionary result").register(&pool);
                let selected = dictionary.slice(4096, count);
                let expected = arrow_cast::cast(selected.as_ref(), &value_type).unwrap();
                let input = batch(selected);
                crate::write::allocation_probe::start();
                let output = retained::output(input, &tracker, &charge).unwrap();
                let allocated = crate::write::allocation_probe::stop();
                let valid = (4096..4096 + count).filter(|row| row % 11 != 0).count();
                let value_bytes = match value_type {
                    DataType::Int64 => 8,
                    DataType::Utf8View => 56,
                    _ => 48,
                };
                let reserve = 16 * (count * 4 + valid * value_bytes + count.div_ceil(8)) + 8192;
                assert!(
                    allocated.bytes <= reserve as u64,
                    "type={value_type:?} rows={count} allocated={allocated:?} reserve={reserve}"
                );
                assert_eq!(output.column(0).data_type(), &target);
                let actual = arrow_cast::cast(output.column(0).as_ref(), &value_type).unwrap();
                assert_eq!(actual.as_ref(), expected.as_ref());
                // Count the compact dictionary's actual referenced values, not
                // the source table or repeated logical values per output row.
                let output_dictionary = output
                    .column(0)
                    .as_dictionary::<arrow_array::types::Int32Type>();
                let values_payload = if value_type == DataType::Utf8View {
                    output_dictionary.values().len() * 16
                        + output_dictionary
                            .values()
                            .as_string_view()
                            .total_buffer_bytes_used()
                } else {
                    output_dictionary
                        .values()
                        .to_data()
                        .get_slice_memory_size()
                        .unwrap()
                };
                let payload = count * 4 + values_payload;
                assert!(
                    output.column(0).get_buffer_memory_size() <= 2 * payload + 4096,
                    "type={value_type:?} count={count} repeated={repeated}"
                );
                assert!(pool.reserved() <= 2 * payload + 4096);
                drop(actual);
                drop(expected);
                drop(output);
                assert_eq!(pool.reserved(), 0);
            }
        }
    }
}
