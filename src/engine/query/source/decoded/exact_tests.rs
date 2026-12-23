//! A flat writer preserves the specified dictionary regardless of compressor heuristics.
use std::sync::Arc;

use arrow_array::{ArrayRef, StringArray, UInt64Array};
use arrow_schema::{DataType, Field, Schema};
use datafusion::execution::memory_pool::MemoryConsumer;
use tokio::runtime::Handle;
use vortex::array::arrays::{DictArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex::array::expr::col;
use vortex::array::{IntoArray, VortexSessionExecute};
use vortex::buffer::Buffer;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::scan::strict_sorted_buffer::StrictSortedBuffer;

use super::{BaseScan, FieldRead, Materialization, WINDOW, sizing};
use crate::common::config::KivoConfig;
use crate::query::cache::ReadCache;
use crate::query::cache::columns::{ColumnCache, ColumnKey, ColumnRead, PhysicalColumn};
use crate::query::objects::{QueryReads, ReadRetry};
use crate::query::source::QueryExecutor;
use crate::query::{snapshot, tests};
use crate::storage::analytics::read::ObjectRangeSource;
use crate::storage::segment_checksum;
use crate::write::publication_tests::Memory;

#[tokio::test]
async fn sparse_exact_rows_with_large_string_dictionary() {
    let config = KivoConfig::default();
    let registration = tests::registration();
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let pool = registration.memory().clone();
    let base = BaseScan {
        executor: QueryExecutor::new(
            Handle::current(),
            registration.clone(),
            Arc::new(snapshot::empty_snapshot()),
            Arc::default(),
        ),
        schemas: Arc::default(),
        reads: QueryReads {
            registration,
            retry: Arc::new(ReadRetry::new(
                config.query.read_retry.clone(),
                Arc::default(),
            )),
            source: Arc::new(ObjectRangeSource::new(Arc::new(Memory::default()))),
            concurrency: 1,
        },
        cache: Arc::new(ReadCache::new(&config, Handle::current())),
    };
    let count = WINDOW + 1;
    let rows = 2 * WINDOW;
    let values =
        VarBinViewArray::from_iter_str((0..count).map(|i| format!("name-{i}"))).into_array();
    let selected = [WINDOW as u64, WINDOW as u64 + 2, rows as u64 - 1];
    let codes = |ids: &[u64]| {
        PrimitiveArray::from_iter(ids.iter().map(|i| (i % count as u64) as u32)).into_array()
    };
    let sparse = DictArray::new(codes(&selected), values.clone()).into_array();
    let ctx = &mut session.create_execution_ctx();
    assert!(
        sizing::payload(&sparse, &DataType::Utf8, &session, ctx)
            .unwrap()
            .is_none()
    );
    assert!(
        sizing::exact_payload(&sparse, &DataType::Utf8, &session, ctx)
            .unwrap()
            .is_some()
    );
    let dict = DictArray::new(codes(&(0..rows as u64).collect::<Vec<_>>()), values).into_array();
    let id = PrimitiveArray::from_iter(0..rows as u64).into_array();
    let root = StructArray::from_fields(&[("id", id), ("name", dict)])
        .unwrap()
        .into_array();
    let mut bytes = Vec::new();
    session
        .write_options()
        .with_file_statistics(Vec::new())
        .with_strategy(Arc::new(FlatLayoutStrategy::default()))
        .write(&mut bytes, root.to_array_stream())
        .await
        .unwrap();
    let opened = session.open_options().open_buffer(bytes).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("name", DataType::Utf8, false),
    ]));
    let reads: Vec<_> = schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, field)| FieldRead {
            expr: col(field.name().as_str()),
            field: field.as_ref().clone(),
            materialization: Materialization::Declared(field.clone()),
            key: ColumnKey {
                sparse: None,
                digest: [0; 32],
                schema: [0; 32],
                length: 1,
                block: 1,
                field: i as u64,
                path: vec![],
                nested: vec![],
                target: field.data_type().clone(),
            },
        })
        .collect();
    let charge = MemoryConsumer::new("exact dictionary test").register(&pool);
    let mut column = PhysicalColumn::new(&pool, &charge);
    let ids: ArrayRef = Arc::new(UInt64Array::from_iter_values(WINDOW as u64..rows as u64));
    assert!(column.append(&ids, usize::MAX).unwrap());
    let cache = ColumnCache::new(8 << 20).await;
    let key = reads[0].key.clone();

    let ColumnRead::Fill(fill) = cache.acquire(&key, &pool).unwrap().unwrap() else {
        panic!("first fill")
    };
    drop(fill.publish(column).unwrap());
    let ColumnRead::Ready(pin) = cache.acquire(&key, &pool).unwrap().unwrap() else {
        panic!()
    };
    let mask = arrow_buffer::BooleanBuffer::collect_bool(rows - WINDOW, |i| {
        selected.contains(&((i + WINDOW) as u64))
    });
    let selection = super::selection::Selection::new(mask, usize::MAX, &charge).unwrap();
    let id = super::materialize::cached(
        &pin,
        0,
        0,
        &selection,
        &reads[0],
        &DataType::UInt64,
        &charge,
        &base.cache,
        None,
    )
    .unwrap();
    let names = base
        .stream_field(
            &opened,
            &reads[1],
            selected.to_vec(),
            &DataType::Utf8,
            &charge,
        )
        .await
        .unwrap();
    let output = [arrow_array::RecordBatch::try_new(schema, vec![id, names]).unwrap()];
    let mut actual = Vec::new();
    for batch in output {
        let ids = batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap();
        let names = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        actual.extend(
            ids.values()
                .iter()
                .zip(names.iter())
                .map(|(&id, name)| (id, name.unwrap().to_owned())),
        );
    }
    assert_eq!(
        actual,
        selected.map(|id| (id, format!("name-{}", id % count as u64)))
    );
    drop((pin, selection, charge));
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn exact_fixed_endpoints_project_only_two_rows() {
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    let values = PrimitiveArray::from_iter(0..65536u64).into_array();
    let root = StructArray::from_fields(&[("f_3", values)])
        .unwrap()
        .into_array();
    let mut bytes = Vec::new();
    session
        .write_options()
        .write(&mut bytes, root.to_array_stream())
        .await
        .unwrap();
    let file = session.open_options().open_buffer(bytes).unwrap();
    let ids = StrictSortedBuffer::try_new(Buffer::from(vec![0u64, 65535])).unwrap();
    let schema = Schema::new(vec![Field::new("f_3", DataType::UInt64, false)]);
    let batch = crate::storage::analytics::columns::project(
        &file,
        &session,
        schema,
        0..65536,
        Some(&ids),
        4096,
    )
    .await
    .unwrap();
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<UInt64Array>()
            .unwrap()
            .values()
            .as_ref(),
        [0, 65535]
    );
}
