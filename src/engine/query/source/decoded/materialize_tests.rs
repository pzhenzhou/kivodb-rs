//! Selected conversion and detachment contracts.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BinaryArray, BinaryViewArray, Int32Array, StringViewArray, StructArray,
    UInt32Array,
};
use arrow_data::ArrayData;
use arrow_schema::{DataType, Field};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryReservation};
use vortex::expr::col;

use super::super::selection::Selection;
use super::super::{FieldRead, Materialization, sizing};
use super::conversion_bound;
use crate::domain::error::EngineError;
use crate::query::cache::ReadCache;
use crate::query::cache::columns::ColumnKey;
use crate::query::cache::observation::ColumnPhase;
use crate::query::cache::strings::compact_views;
use crate::query::dynamic::extract;
use crate::storage;

#[test]
fn conversion_reserves_selected_view_lengths_not_backing_capacity() {
    let source = StringViewArray::from(vec!["x".repeat(1 << 20), "selected payload".into()]);
    let selected = arrow_select::take::take(&source, &UInt32Array::from(vec![1]), None).unwrap();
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
    use vortex::arrow::{ArrowSessionExt, ExecuteArrowExt};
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
    let input = encoded
        .execute_arrow(Some(&requested), &mut session.create_execution_ctx())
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
            operation: extract::Operation::Path,
            json_pool: None,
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
            sparse: None,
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

#[test]
fn m9_resolved_typed_partial_and_root_sources_keep_their_original_plans() {
    let original: ArrayRef = Arc::new(Int32Array::from(vec![7]));
    let value: ArrayRef = Arc::new(StringViewArray::from(vec!["7"]));
    let spec = extract::VirtualDynamicColumn {
        operation: extract::Operation::Path,
        json_pool: None,
        name: "leaf".into(),
        source_column: "value".into(),
        source_index: 0,
        field_names: vec!["n".into()],
        target_type: DataType::Utf8,
        path_text: "$.n".into(),
        declared_path: false,
        stats_key: None,
        stats_tag: None,
    };
    let mut narrow = read(&original);
    narrow.materialization = Materialization::Typed(DataType::Int64);
    narrow.resolve_path(&extract::VirtualDynamicColumn {
        operation: extract::Operation::Path,
        json_pool: None,
        target_type: DataType::Int64,
        ..spec.clone()
    });
    assert_eq!(narrow.key.target, DataType::Int64);
    assert!(!super::unchanged(&original, &narrow));
    let widened: ArrayRef = Arc::new(arrow_array::Int64Array::from(vec![7]));
    assert!(super::unchanged(&widened, &narrow));
    for plan in [
        Materialization::Partial(spec.clone()),
        Materialization::Path(
            Arc::new(storage::variant_field("value", true)),
            spec.clone(),
        ),
    ] {
        let mut source = read(&original);
        source.materialization = plan;
        let mut resolved = source.clone();
        resolved.resolve_path(&spec);
        assert!(super::unchanged(&value, &resolved));
        assert!(!super::unchanged(&value, &source));
        assert_eq!(resolved.key.target, DataType::Utf8View);
        assert_eq!(resolved.key.path, ["n"]);
        assert_eq!(source.key.target, DataType::Int32);
        assert!(source.key.path.is_empty());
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
    let children = arrow_select::take::take(&one, &UInt32Array::from(vec![0; 32]), None).unwrap();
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

#[test]
fn selected_reservation_resizes_or_reports_query_memory() {
    use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool};

    let input: ArrayRef = Arc::new(UInt32Array::from(vec![1, 2, 3]));
    let bytes = input.get_array_memory_size();
    let pool: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(bytes));
    let charge = MemoryConsumer::new("selected output").register(&pool);
    let owner = charge.new_empty();
    owner.try_grow(bytes - 1).unwrap();
    let output = super::super::selection::own(input.clone(), owner, None).unwrap();
    assert_eq!(pool.reserved(), bytes);
    assert!(matches!(
        super::super::selection::own(input, charge.new_empty(), None),
        Err(EngineError::ResourceExhausted {
            resource: "query memory"
        })
    ));
    drop(output);
    assert_eq!(pool.reserved(), 0);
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
// The test oracle retains Arrow take indices. Production consumes a bitmap only.
fn selected(
    input: ArrayRef,
    indices: &UInt32Array,
    read: &FieldRead,
    target: &DataType,
    charge: &MemoryReservation,
    work: &ReadCache,
    phase: ColumnPhase,
) -> Result<ArrayRef, EngineError> {
    let mut mask = arrow_buffer::BooleanBufferBuilder::new(input.len());
    mask.append_n(input.len(), false);
    for i in indices.values() {
        mask.set_bit(*i as usize, true);
    }
    let selection = Selection::new(mask.finish(), usize::MAX, charge)?;
    super::selected(input, &selection, read, target, charge, work, phase, None)
}

#[tokio::test]
async fn m9_cached_full_holey_sparse_and_multipart_owners() {
    use arrow_buffer::{BooleanBuffer, BooleanBufferBuilder};

    use crate::query::cache::columns::{ColumnCache, ColumnRead, PhysicalColumn};
    for (rows, fetch, holey, multipart, skew) in [
        (8192, usize::MAX, false, false, false),
        (8192, usize::MAX, true, false, false),
        (8192, 16, false, false, false),
        (32, 16, false, true, false),
        (8192, usize::MAX, false, false, true),
    ] {
        let registration = crate::query::tests::registration();
        let pool = registration.memory();
        let charge = MemoryConsumer::new("M9 selected owners").register(pool);
        let cache = ColumnCache::new(32 << 20).await;
        let source: ArrayRef = if skew {
            let values = std::iter::once("x".repeat(256 << 10))
                .chain((0..8192).map(|_| "inline".to_owned()));
            Arc::new(StringViewArray::from_iter_values(values).slice(1, 8192))
        } else {
            Arc::new(StringViewArray::from_iter(
                (0..8192).map(|i| (i != 17).then(|| format!("payload-{i:032}"))),
            ))
        };
        let read = read(&source);
        let mut physical = PhysicalColumn::new(pool, &charge);
        if multipart {
            assert!(physical.append(&source.slice(0, 32), usize::MAX).unwrap());
            assert!(
                physical
                    .append(&source.slice(32, 8160), usize::MAX)
                    .unwrap()
            );
        } else {
            assert!(physical.append(&source, usize::MAX).unwrap());
        }
        let elected = cache.acquire(&read.key, pool).unwrap().unwrap();
        let ColumnRead::Fill(fill) = elected else {
            panic!("new column")
        };
        let column = fill.publish(physical).unwrap();
        let weight = column.weight();
        let mut mask = BooleanBufferBuilder::new(rows);
        for row in 0..rows {
            mask.append(!holey || row % 20 != 1);
        }
        let selection = Selection::new(mask.finish(), fetch, &charge).unwrap();
        let shared = fetch == usize::MAX && !skew;
        assert_eq!(
            column.can_retain(0, 0, selection.mask(), selection.count()),
            shared
        );
        let arena = column
            .part(0)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap()
            .data_buffers()[0]
            .data_ptr();
        let work = ReadCache::new(
            &crate::common::config::KivoConfig::default(),
            tokio::runtime::Handle::current(),
        );
        crate::write::allocation_probe::start();
        let result = super::cached(
            &column,
            0,
            0,
            &selection,
            &read,
            &DataType::Utf8View,
            &charge,
            &work,
            crate::query::memory::provenance(pool).as_ref(),
        )
        .unwrap();
        let allocated = crate::write::allocation_probe::stop();
        if shared {
            crate::write::allocation_probe::start();
            let indices =
                UInt32Array::from_iter_values(selection.mask().set_indices().map(|row| row as u32));
            let taken = arrow_select::take::take(column.part(0).as_ref(), &indices, None).unwrap();
            let old = compact_views(taken.to_data()).unwrap();
            let previous = crate::write::allocation_probe::stop();
            eprintln!(
                "M9 materialization rows={} holey={holey} old_alloc={} new_alloc={} payload_shared=true",
                selection.count(),
                previous.bytes,
                allocated.bytes
            );
            if !holey {
                assert!(
                    allocated.bytes * 100 < previous.bytes,
                    "full-hit allocations must fall >99%: old={previous:?} new={allocated:?}"
                );
            }
            drop(old);
        }
        let view = result.as_any().downcast_ref::<StringViewArray>().unwrap();
        assert_eq!(view.len(), selection.count());
        if shared {
            assert_eq!(
                view.data_buffers()[0].data_ptr(),
                arena,
                "no string payload copy"
            );
        } else {
            assert!(view.data_buffers().iter().all(|b| b.data_ptr() != arena));
        }
        drop(selection);
        drop(column);
        drop(cache);
        let metadata = crate::query::memory::provenance(pool)
            .unwrap()
            .metadata_bytes();
        let payload_charge = pool.reserved() - metadata;
        if shared {
            assert!(payload_charge >= weight);
            assert!(
                payload_charge < weight + result.len() * 17 + 4096,
                "no second arena charge"
            );
        } else {
            assert!(
                payload_charge < result.len() * 17 + 8192,
                "no escaping whole-column lease"
            );
        }
        drop(result);
        assert_eq!(pool.reserved(), 0);
        // A fetch cap is part of selection, including interior holes.
        let mask = BooleanBuffer::from_iter([false, true, false, true, true]);
        let cap = Selection::new(mask, 2, &charge).unwrap();
        assert_eq!((cap.len(), cap.count()), (4, 2));
    }
}

#[tokio::test]
async fn output_retention_holey_view_keeps_the_arena_lease_visible() {
    use arrow_array::BooleanArray;
    use arrow_select::filter::FilterBuilder;

    use super::super::selection::own_shared_view;
    use crate::query::cache::columns::{ColumnCache, ColumnRead, PhysicalColumn};

    let registration = crate::query::tests::registration();
    let pool = registration.memory();
    let charge = MemoryConsumer::new("holey view ownership").register(pool);
    let cache = ColumnCache::new(32 << 20).await;
    let source: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..8192).map(|i| format!("payload-{i:032}")),
    ));
    let mut column = PhysicalColumn::new(pool, &charge);
    assert!(column.append(&source, usize::MAX).unwrap());
    let key = read(&source).key;
    let elected = cache.acquire(&key, pool).unwrap().unwrap();
    let ColumnRead::Fill(fill) = elected else {
        panic!("new column")
    };
    let borrowed = fill.publish(column).unwrap();
    let weight = borrowed.weight();
    let pinned = borrowed.pin_part(0).unwrap();
    let mask = BooleanArray::from((0..8192).map(|i| i % 10 != 0).collect::<Vec<_>>());
    let filtered = FilterBuilder::new(&mask)
        .build()
        .filter(pinned.as_ref())
        .unwrap();
    let owner = charge.new_empty();
    owner.try_grow(8192 * 17 + 1024).unwrap();
    let output = own_shared_view(
        filtered,
        owner,
        crate::query::memory::provenance(pool).as_ref(),
    )
    .unwrap()
    .slice(0, 1);
    drop(pinned);
    drop(borrowed);
    let data = output.to_data();
    let addresses = data
        .buffers()
        .iter()
        .map(|b| b.data_ptr().as_ptr() as usize)
        .collect::<Vec<_>>();
    assert!(
        crate::query::memory::provenance(pool)
            .unwrap()
            .retained(&addresses)
            .unwrap()
            >= weight
    );
    drop(data);
    drop(output);
    assert!(crate::query::memory::provenance(pool).unwrap().is_empty());
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn m9_provenance_cleanup_composite_owner() {
    use arrow_array::RecordBatch;
    use arrow_schema::Schema;

    use super::super::selection::own;
    use crate::common::config::QueryConfig;
    use crate::query::memory::QueryMemory;
    use crate::query::{exec, memory};
    let query_memory = QueryMemory::new(&QueryConfig::default()).unwrap();
    let pool = query_memory.view("output retention".into(), 16 << 20);
    let pool = &pool;
    let tracker = memory::provenance(pool).unwrap();
    let charge = MemoryConsumer::new("composite output").register(pool);
    let bytes = vec![7u8; 1 << 20];
    let input: ArrayRef = Arc::new(StructArray::from(vec![
        (
            Arc::new(Field::new("small", DataType::Int32, false)),
            Arc::new(Int32Array::from(vec![1])) as ArrayRef,
        ),
        (
            Arc::new(Field::new("large", DataType::Binary, false)),
            Arc::new(BinaryArray::from(vec![bytes.as_slice()])) as ArrayRef,
        ),
    ]));
    let owner = charge.new_empty();
    owner.try_grow(input.get_array_memory_size()).unwrap();
    let owned = own(input, owner, Some(&tracker)).unwrap();
    let child = owned
        .as_any()
        .downcast_ref::<StructArray>()
        .unwrap()
        .column(0)
        .clone();
    drop(owned);
    let raw = child.get_buffer_memory_size();
    let bound = child.to_data().get_slice_memory_size().unwrap() * 2 + 4096;
    assert!(raw + 512 <= bound, "proposed raw guard accepts this child");
    assert!(
        pool.reserved() > bound,
        "child retains the shared Struct charge"
    );
    let schema = Arc::new(Schema::new(vec![Field::new(
        "small",
        DataType::Int32,
        false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![child]).unwrap();
    let result = exec::output(batch, &schema, &charge, &tracker).unwrap();
    assert_eq!(
        result
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        1
    );
    assert!(tracker.is_empty());
    assert!(pool.reserved() <= bound);
    drop(result);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn m9_provenance_cleanup_flat_holey_view() {
    use arrow_array::{BooleanArray, RecordBatch};
    use arrow_schema::Schema;
    use arrow_select::filter::FilterBuilder;

    use super::super::selection::own_shared_view;
    use crate::common::config::QueryConfig;
    use crate::query::cache::columns::{ColumnCache, ColumnRead, PhysicalColumn};
    use crate::query::memory::QueryMemory;
    use crate::query::{exec, memory};
    let query_memory = QueryMemory::new(&QueryConfig::default()).unwrap();
    let pool = query_memory.view("output retention".into(), 16 << 20);
    let pool = &pool;
    let tracker = memory::provenance(pool).unwrap();
    let charge = MemoryConsumer::new("holey view output").register(pool);
    let cache = ColumnCache::new(32 << 20).await;
    let source: ArrayRef = Arc::new(StringViewArray::from_iter_values(
        (0..8192).map(|i| format!("{i:032}")),
    ));
    let mut column = PhysicalColumn::new(pool, &charge);
    assert!(column.append(&source, usize::MAX).unwrap());
    let key = read(&source).key;
    let elected = cache.acquire(&key, pool).unwrap().unwrap();
    let ColumnRead::Fill(fill) = elected else {
        panic!("new column")
    };
    let borrowed = fill.publish(column).unwrap();
    let weight = borrowed.weight();
    let data = borrowed.part(0).to_data();
    let guaranteed = data.buffers().iter().map(|b| b.capacity()).sum::<usize>();
    assert!(data.child_data().is_empty() && weight <= guaranteed + 512);
    drop(data);
    let pinned = borrowed.pin_part(0).unwrap();
    let mask = BooleanArray::from((0..8192).map(|i| i % 10 != 0).collect::<Vec<_>>());
    let filtered = FilterBuilder::new(&mask)
        .build()
        .filter(pinned.as_ref())
        .unwrap();
    let owner = charge.new_empty();
    owner.try_grow(8192 * 17 + 1024).unwrap();
    let output = own_shared_view(filtered, owner, Some(&tracker))
        .unwrap()
        .slice(0, 4096);
    drop(pinned);
    drop(borrowed);
    drop(cache);
    let view = output.as_any().downcast_ref::<StringViewArray>().unwrap();
    let arena = view
        .data_buffers()
        .iter()
        .map(|b| b.capacity())
        .sum::<usize>();
    let payload = 4096 * 32;
    let bound = 2 * (4096 * 16 + payload) + 4096;
    let raw = output.get_buffer_memory_size();
    assert!(
        raw + 512 <= bound && arena <= 2 * payload,
        "both proposed guards accept"
    );
    assert!(
        pool.reserved() > bound,
        "arena keeps original descriptors plus the new descriptor charge"
    );
    let expected = view
        .iter()
        .map(|v| v.map(str::to_owned))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "view",
        DataType::Utf8View,
        false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![output]).unwrap();
    let result = exec::output(batch, &schema, &charge, &tracker).unwrap();
    let actual = result
        .column(0)
        .as_any()
        .downcast_ref::<StringViewArray>()
        .unwrap();
    assert_eq!(
        actual
            .iter()
            .map(|v| v.map(str::to_owned))
            .collect::<Vec<_>>(),
        expected
    );
    assert!(tracker.is_empty());
    assert!(pool.reserved() <= bound);
    drop(result);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn exact_export_transfers_fresh_buffers_and_releases_external_owners() {
    use arrow_array::UInt8Array;
    use arrow_buffer::{Buffer, ScalarBuffer};

    let source: ArrayRef = Arc::new(Int32Array::from(vec![17, 23]));
    let ptr = source.to_data().buffers()[0].as_ptr();
    let pool = crate::query::tests::registration().memory().clone();
    let charge = MemoryConsumer::new("exact ownership").register(&pool);
    let work = ReadCache::new(&Default::default(), tokio::runtime::Handle::current());
    let read_source = read(&source);
    let transferred =
        super::exported(source, &read_source, &DataType::Int32, &charge, &work, None).unwrap();
    assert_eq!(transferred.to_data().buffers()[0].as_ptr(), ptr);
    drop(transferred);
    // An externally owned slice can report just one visible byte of capacity
    // while its bytes::Bytes owner retains an entire arena.
    struct Arena {
        bytes: Vec<u8>,
        _lifetime: Arc<()>,
    }
    impl AsRef<[u8]> for Arena {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    let lifetime = Arc::new(());
    let parent = Arc::downgrade(&lifetime);
    let external = bytes::Bytes::from_owner(Arena {
        bytes: vec![42; 1 << 20],
        _lifetime: lifetime,
    })
    .slice(4096..4097);
    let ptr = external.as_ptr();
    let array: ArrayRef = Arc::new(UInt8Array::new(
        ScalarBuffer::from(Buffer::from(external)),
        None,
    ));
    let read_source = read(&array);
    let detached =
        super::exported(array, &read_source, &DataType::UInt8, &charge, &work, None).unwrap();
    assert_ne!(detached.to_data().buffers()[0].as_ptr(), ptr);
    assert!(parent.upgrade().is_none());
    assert_eq!(
        detached
            .as_any()
            .downcast_ref::<UInt8Array>()
            .unwrap()
            .value(0),
        42
    );
    drop(detached);
    assert_eq!(pool.reserved(), 0);
}
