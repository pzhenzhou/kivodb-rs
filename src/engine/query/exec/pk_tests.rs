//! Typed PK recognition and controlled query snapshots.
use std::num::NonZeroUsize;
use std::ops::Range;
use std::slice;
use std::sync::{Arc, Weak};
use std::time::Duration;

use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Decimal128Array, Int32Array, Int64Array, RecordBatch,
    StringArray, StructArray, TimestampMicrosecondArray, UInt64Array,
};
use datafusion::common::ScalarValue;
use datafusion::execution::memory_pool::MemoryPool;
use datafusion::functions::core::expr_fn::get_field;
use datafusion::prelude::{col, lit};

use super::scan::ScanContext;
use crate::common::config::{ReadRetryConfig, SchemaLimits};
use crate::common::identity::TableHistory;
use crate::common::schema::{
    Definition, Field, FieldPath, KeyDef, LogicalType, TableDef, ValueMode,
};
use crate::index::KeyCodec;
use crate::object_store::ObjectKey;
use crate::query::access::PkKeys;
use crate::query::registry::Registration;
use crate::query::request::QueryLimits;
use crate::query::{QueryService, QuerySnapshot};
use crate::storage::analytics::{FileState, SelectionMode, zonemap};
use crate::storage::{relation, segment_checksum};
use crate::write::publication_tests::Memory;

fn definition(fields: Vec<Field>, paths: Vec<FieldPath>) -> TableDef {
    let mut fields = fields;
    fields.push(Field {
        id: 100,
        name: "value".into(),
        nullable: true,
        logical_type: LogicalType::Dynamic,
    });
    TableDef::new(
        Definition {
            format_version: 1,
            identity: TableHistory {
                table_id: "recognition".into(),
                history_id: "h".into(),
            },
            name: "recognition".into(),
            definition_version: 1,
            schema_version: 1,
            fields,
            keys: vec![KeyDef {
                id: 1,
                name: "pk".into(),
                fields: paths,
            }],
            primary_key: 1,
            partition_key: None,
            sort_key: 1,
            value_mode: ValueMode::Dynamic,
            fingerprint: [1; 32],
            history_format: None,
        },
        &SchemaLimits::default(),
    )
    .unwrap()
}

fn field(id: u64, name: &str, logical_type: LogicalType) -> Field {
    Field {
        id,
        name: name.into(),
        logical_type,
        nullable: false,
    }
}

fn input_batch(table: &TableDef, mut columns: Vec<ArrayRef>) -> RecordBatch {
    let schema = relation::table_schema(table);
    columns.push(arrow_array::new_null_array(
        schema.fields().last().unwrap().data_type(),
        columns[0].len(),
    ));
    RecordBatch::try_new(schema, columns).unwrap()
}

#[test]
fn literals_match_write_bytes_for_every_key_type() {
    let cases: Vec<(LogicalType, ArrayRef)> = vec![
        (
            LogicalType::Bool,
            Arc::new(BooleanArray::from(vec![false, true])),
        ),
        (
            LogicalType::Int32,
            Arc::new(Int32Array::from(vec![i32::MIN, 0, i32::MAX])),
        ),
        (
            LogicalType::Int64,
            Arc::new(Int64Array::from(vec![i64::MIN, 0, i64::MAX])),
        ),
        (
            LogicalType::Uint64,
            Arc::new(UInt64Array::from(vec![0, u64::MAX])),
        ),
        (
            LogicalType::Utf8,
            Arc::new(StringArray::from(vec!["", "\0", "a\0z", "你好"])),
        ),
        (
            LogicalType::Binary,
            Arc::new(BinaryArray::from(vec![b"".as_slice(), b"\0", b"a\0z"])),
        ),
        (
            LogicalType::Timestamp,
            Arc::new(
                TimestampMicrosecondArray::from(vec![i64::MIN, 0, i64::MAX]).with_timezone("UTC"),
            ),
        ),
        (
            LogicalType::Decimal {
                precision: 38,
                scale: 2,
            },
            Arc::new(
                Decimal128Array::from(vec![-(10i128.pow(38) - 1), 0, 10i128.pow(38) - 1])
                    .with_precision_and_scale(38, 2)
                    .unwrap(),
            ),
        ),
    ];
    for (logical, array) in cases {
        let table = definition(vec![field(1, "id", logical)], vec![FieldPath(vec![1])]);
        let batch = input_batch(&table, vec![array.clone()]);
        let codec = KeyCodec::new(table.limits());
        let bound = codec.bind(&table, &batch).unwrap();
        for row in 0..array.len() {
            let value = ScalarValue::try_from_array(&array, row).unwrap();
            let expr = col("id").eq(lit(value.clone()));
            let keys = PkKeys::recognize(&[expr], &table, batch.schema_ref()).unwrap();
            let expected = bound.encode_row(row as u64).unwrap().primary;
            assert_eq!(keys.keys, vec![expected.clone()]);
            assert_eq!(
                codec
                    .primary_tuple(&table, &[value.to_array_of_size(1).unwrap()])
                    .unwrap(),
                expected
            );
        }
    }
}

#[test]
fn conjunctions_nested_fields_and_in_lists_use_complete_keys() {
    let table = definition(
        vec![
            field(1, "a", LogicalType::Int64),
            field(2, "b", LogicalType::Utf8),
        ],
        vec![FieldPath(vec![1]), FieldPath(vec![2])],
    );
    let batch = input_batch(
        &table,
        vec![
            Arc::new(Int64Array::from(vec![9])),
            Arc::new(StringArray::from(vec!["b\0"])),
        ],
    );
    let expected = KeyCodec::new(table.limits())
        .bind(&table, &batch)
        .unwrap()
        .encode_row(0)
        .unwrap()
        .primary;
    let expr = col("a")
        .eq(lit(9i64))
        .and(col("b").eq(lit("b\0")).and(col("a").gt(lit(0i64))));
    assert_eq!(
        PkKeys::recognize(&[expr], &table, batch.schema_ref())
            .unwrap()
            .keys,
        vec![expected]
    );
    assert!(PkKeys::recognize(&[col("a").eq(lit(9i64))], &table, batch.schema_ref()).is_none());

    let alternatives = col("a")
        .eq(lit(9i64))
        .and(col("b").eq(lit("first")))
        .or(col("b").eq(lit("second")).and(col("a").eq(lit(10i64))));
    assert_eq!(
        PkKeys::recognize(&[alternatives], &table, batch.schema_ref())
            .unwrap()
            .keys
            .len(),
        2
    );
    let incomplete = col("a").eq(lit(9i64)).or(col("b").eq(lit("first")));
    assert!(PkKeys::recognize(&[incomplete], &table, batch.schema_ref()).is_none());
    let nested = field(
        1,
        "nested",
        LogicalType::Struct {
            fields: vec![field(2, "leaf", LogicalType::Utf8)],
        },
    );
    let table = definition(vec![nested], vec![FieldPath(vec![1, 2])]);
    let schema = relation::table_schema(&table);
    let arrow_schema::DataType::Struct(fields) = schema.field(0).data_type() else {
        panic!()
    };
    let batch = input_batch(
        &table,
        vec![Arc::new(StructArray::new(
            fields.clone(),
            vec![Arc::new(StringArray::from(vec!["x"]))],
            None,
        ))],
    );
    let expected = KeyCodec::new(table.limits())
        .bind(&table, &batch)
        .unwrap()
        .encode_row(0)
        .unwrap()
        .primary;
    assert_eq!(
        PkKeys::recognize(
            &[get_field(col("nested"), "leaf").eq(lit("x"))],
            &table,
            &schema
        )
        .unwrap()
        .keys,
        vec![expected]
    );

    let table = definition(
        vec![field(1, "id", LogicalType::Int64)],
        vec![FieldPath(vec![1])],
    );
    let schema = relation::table_schema(&table);
    let expr = col("id").in_list(vec![lit(3i64), lit(1i64), lit(3i64)], false);
    let keys = PkKeys::recognize(&[expr], &table, &schema).unwrap();
    let batch = input_batch(&table, vec![Arc::new(Int64Array::from(vec![1, 3]))]);
    let bound = KeyCodec::new(table.limits()).bind(&table, &batch).unwrap();
    assert_eq!(
        keys.keys,
        (0..2)
            .map(|row| bound.encode_row(row).unwrap().primary)
            .collect::<Vec<_>>()
    );
}

#[test]
fn incomplete_or_ambiguous_predicates_scan() {
    let table = definition(
        vec![field(1, "id", LogicalType::Int64)],
        vec![FieldPath(vec![1])],
    );
    let schema = relation::table_schema(&table);
    for expr in [
        col("id").eq(lit(1i32)),
        col("id").eq(lit(ScalarValue::Int64(None))),
        col("id").in_list(vec![lit(1i64)], true),
        col("id").in_list(vec![lit(1i64), lit(ScalarValue::Int64(None))], false),
        col("id").eq(lit(1i64)).or(col("id").gt(lit(2i64))),
        col("id").eq(lit(1i64)).and(col("id").eq(lit(2i64))),
    ] {
        assert!(
            PkKeys::recognize(slice::from_ref(&expr), &table, &schema).is_none(),
            "{expr:?}"
        );
    }
    let table = definition(
        vec![field(1, "id", LogicalType::Utf8)],
        vec![FieldPath(vec![1])],
    );
    let schema = relation::table_schema(&table);
    assert!(
        PkKeys::recognize(
            &[col("id").eq(lit("x".repeat(table.limits().max_key_bytes)))],
            &table,
            &schema
        )
        .is_none()
    );
}

/// The footer oracle opens the identical bytes directly through Vortex.
pub(crate) async fn footer_ranges(objects: &Memory, file: &FileState) -> Vec<Range<u64>> {
    use std::sync::Mutex;

    use futures_util::future::BoxFuture;
    use vortex::array::buffer::BufferHandle;
    use vortex::buffer::{Alignment, ByteBuffer};
    use vortex::error::VortexResult;
    use vortex::file::OpenOptionsSessionExt;
    use vortex::io::VortexReadAt;
    use vortex::io::runtime::tokio::TokioRuntime;
    #[derive(Clone)]
    struct Counted {
        bytes: ByteBuffer,
        ranges: Arc<Mutex<Vec<Range<u64>>>>,
    }
    impl VortexReadAt for Counted {
        fn concurrency(&self) -> usize {
            1
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            self.bytes.size()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            self.ranges
                .lock()
                .unwrap()
                .push(offset..offset + length as u64);
            self.bytes.read_at(offset, length, alignment)
        }
    }
    let object = file.data().data();
    let key = ObjectKey::new(object.key()).unwrap();
    let bytes = ByteBuffer::from(
        objects.objects.lock().unwrap()[&key]
            .bytes
            .as_slice()
            .to_vec(),
    );
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    session
        .open_options()
        .with_file_size(bytes.len() as u64)
        .open_read(Counted {
            bytes,
            ranges: ranges.clone(),
        })
        .await
        .unwrap();
    ranges.lock().unwrap().clone()
}

/// Query memory and registration must be gone after stream/fault completion.
async fn released(
    service: &QueryService,
    registration: Weak<Registration>,
    memory: &Arc<dyn MemoryPool>,
) {
    tokio::time::timeout(Duration::from_secs(10), async {
        // A Weak reference stops upgrading before Registration::drop removes the
        // registry entry. Wait for that removal through the registry protocol.
        service.registry.drained().await;
        while registration.upgrade().is_some() || memory.reserved() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(service.registry.list().unwrap().is_empty());
    assert_eq!(memory.reserved(), 0);
}

fn context(service: &QueryService, snapshot: QuerySnapshot) -> Arc<ScanContext> {
    use crate::query::registry::Registering;
    let registration = service
        .registry
        .register(
            service.registry.next_id(),
            Registering {
                table: snapshot.view().identity().clone(),
                visibility: crate::query::Visibility::Indexed,
                memory: service.memory.view("PK fault".into(), 64 << 20),
                metrics: Arc::default(),
            },
        )
        .unwrap();
    service.context(
        &registration,
        &Arc::new(snapshot),
        QueryLimits {
            memory_bytes: 64 << 20,
            threads: NonZeroUsize::new(2).unwrap(),
        },
    )
}

/// The fixture has one blocking thread. Keep the exact lookup queued until
/// another query can run, even though the PK stream is still alive.
pub(crate) async fn blocked_lookup(service: &QueryService, snapshot: QuerySnapshot) {
    use futures_util::StreamExt;
    use tokio::sync::oneshot;

    assert!(snapshot.view().directories().unwrap().exact.is_some());
    let mut context = context(service, snapshot);
    let slots = super::cpu_slots::QueryCpuSlots::new(1);
    Arc::get_mut(&mut context).unwrap().cpu_slots = slots.clone();
    let mut stream = super::session::plan(context, "SELECT id FROM pk_blocked WHERE id=2")
        .await
        .unwrap();
    let (release, wait) = oneshot::channel::<()>();
    let (ready, entered) = oneshot::channel();
    let blocker = tokio::task::spawn_blocking(move || {
        ready.send(()).unwrap();
        wait.blocking_recv()
    });
    entered.await.unwrap();
    let mut row = Box::pin(stream.next());
    assert!(futures_util::poll!(&mut row).is_pending());
    let other = crate::query::tests::registration();
    let mut turn = Box::pin(slots.acquire(&other));
    let result = futures_util::poll!(&mut turn);
    release.send(()).unwrap();
    blocker.await.unwrap().unwrap();
    assert!(matches!(result, std::task::Poll::Ready(Ok(_))));
    drop(result);
    assert_eq!(row.await.unwrap().unwrap().num_rows(), 1);
}

/// Force only this history's queries through the scan path while the guard lives.
#[cfg(test)]
#[must_use]
pub(crate) struct ScanOnly {
    identity: (String, String),
}

#[cfg(test)]
impl ScanOnly {
    pub(crate) fn new(identity: &TableHistory) -> Self {
        let identity = (identity.table_id.clone(), identity.history_id.clone());
        assert!(
            crate::query::access::FORCE_SCAN
                .lock()
                .unwrap()
                .insert(identity.clone())
        );
        Self { identity }
    }
}

#[cfg(test)]
impl Drop for ScanOnly {
    fn drop(&mut self) {
        assert!(
            crate::query::access::FORCE_SCAN
                .lock()
                .unwrap()
                .remove(&self.identity)
        );
    }
}

#[test]
fn scan_only_is_scoped_to_history_and_released() {
    let table = definition(
        vec![field(1, "id", LogicalType::Int64)],
        vec![FieldPath(vec![1])],
    );
    let mut unique = table.definition();
    unique.identity.table_id = "scan-only-test".into();
    let table = TableDef::new(unique, table.limits()).unwrap();
    let mut other = table.definition();
    other.identity.history_id = "another-history".into();
    let other = TableDef::new(other, table.limits()).unwrap();
    let filters = [col("id").eq(lit(1i64))];
    let schema = relation::table_schema(&table);
    {
        let _scan = ScanOnly::new(table.identity());
        assert!(PkKeys::recognize(&filters, &table, &schema).is_none());
        assert!(PkKeys::recognize(&filters, &other, &schema).is_some());
    }
    assert!(PkKeys::recognize(&filters, &table, &schema).is_some());
}

/// Suspend the footer until deletion has been issued. The bounded timeout is
/// only a deadlock guard; the assertion compares events, not elapsed time.
pub(crate) async fn concurrent_visibility(
    service: &QueryService,
    snapshot: QuerySnapshot,
    sql: &str,
    objects: Arc<Memory>,
    file: FileState,
) {
    use std::sync::atomic::{AtomicBool, Ordering};

    use futures_util::TryStreamExt;
    use futures_util::future::BoxFuture;
    use tokio::sync::Semaphore;

    use crate::storage::analytics::read::{
        ObjectRangeSource, RangeSource, ReadBytes, ReadError, ReadRequest,
    };
    struct Held {
        inner: ObjectRangeSource<Memory>,
        footer: String,
        deletion: String,
        entered: Semaphore,
        footer_entered: Semaphore,
        release: Semaphore,
        deletion_release: Semaphore,
        seen: AtomicBool,
        footer_done: AtomicBool,
        ordered: AtomicBool,
    }
    impl RangeSource for Held {
        fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
            Box::pin(async move {
                if request.object.key() == self.deletion {
                    self.seen.store(true, Ordering::Release);
                    self.ordered
                        .store(!self.footer_done.load(Ordering::Acquire), Ordering::Release);
                    self.entered.add_permits(1);
                    self.deletion_release.acquire().await.unwrap().forget();
                }
                if request.object.key() == self.footer
                    && request.range.end() == request.object.length()
                {
                    self.footer_entered.add_permits(1);
                    self.release.acquire().await.unwrap().forget();
                    self.footer_done.store(true, Ordering::Release);
                }
                self.inner.read(request).await
            })
        }
    }
    let SelectionMode::Flat(deletion) = file.deleted().mode() else {
        panic!("Flat fixture required")
    };
    crate::query::cache_tests::clear(service).await;
    let source = Arc::new(Held {
        inner: ObjectRangeSource::new(objects),
        footer: file.data().data().key().into(),
        deletion: deletion.key().into(),
        entered: Semaphore::new(0),
        footer_entered: Semaphore::new(0),
        release: Semaphore::new(0),
        deletion_release: Semaphore::new(0),
        seen: AtomicBool::new(false),
        footer_done: AtomicBool::new(false),
        ordered: AtomicBool::new(false),
    });
    let mut context = context(service, snapshot);
    let registration = Arc::downgrade(&context.base.reads.registration);
    let memory = context.base.reads.registration.memory().clone();
    Arc::get_mut(&mut context).unwrap().base.reads.source = source.clone();
    let stream = super::session::plan(context, sql).await.unwrap();
    let task = tokio::spawn(async move { stream.try_collect::<Vec<_>>().await });
    let reached = tokio::time::timeout(Duration::from_secs(10), async {
        source.entered.acquire().await.unwrap().forget();
        source.footer_entered.acquire().await.unwrap().forget();
    })
    .await;
    let ordered = reached.is_ok()
        && source.seen.load(Ordering::Acquire)
        && source.ordered.load(Ordering::Acquire);
    source.release.add_permits(1);
    source.deletion_release.add_permits(1);
    let batches = task.await.unwrap().unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    service.registry.drained().await;
    assert!(registration.upgrade().is_none());
    // Escaping output owns its detached buffers after the query registration ends.
    let payload = batches
        .iter()
        .map(RecordBatch::get_array_memory_size)
        .sum::<usize>();
    assert!(memory.reserved() <= 2 * payload + 4096);
    drop(batches);
    released(service, registration, &memory).await;
    assert!(
        ordered,
        "deletion must be issued before the suspended footer completes"
    );
}

pub(crate) async fn fetch_fault(
    service: &QueryService,
    snapshot: QuerySnapshot,
    objects: Arc<Memory>,
    fault: &str,
) {
    use futures_util::StreamExt;
    use futures_util::future::BoxFuture;
    use tokio::sync::Semaphore;

    use crate::domain::error::EngineError;
    use crate::object_store::ObjectError;
    use crate::storage::analytics::read::{
        ObjectRangeSource, RangeSource, ReadBytes, ReadError, ReadRequest,
    };
    use crate::storage::analytics::{SelectionMode, SelectionRoot};
    struct Fault {
        inner: ObjectRangeSource<Memory>,
        objects: Arc<Memory>,
        kind: String,
        entered: Semaphore,
        release: Semaphore,
    }
    impl RangeSource for Fault {
        fn read(&self, request: ReadRequest) -> BoxFuture<'_, Result<ReadBytes, ReadError>> {
            Box::pin(async move {
                match self.kind.as_str() {
                    "unavailable" => {
                        return Err(ReadError::Object(ObjectError::Transient(
                            "PK injected unavailable".into(),
                        )));
                    }
                    "corruption" if request.range.end() != request.object.length() => {
                        self.objects.ranges.lock().unwrap().flip_next = 1
                    }
                    "cancel" => {
                        self.entered.add_permits(1);
                        self.release.acquire().await.unwrap().forget();
                        return Err(ReadError::Cancelled);
                    }
                    _ => {}
                }
                self.inner.read(request).await
            })
        }
    }
    let snapshot = if fault == "invisible" {
        let mut view = (**snapshot.view()).clone();
        let mut directories = (**view.directories().unwrap()).clone();
        let files = directories.files.as_ref().unwrap();
        let mut roots = files.roots.clone();
        for (file, root) in &mut roots {
            let (table, history, _, rows) = root.domain();
            *root = Arc::new(
                SelectionRoot::new(
                    table.into(),
                    history.into(),
                    file.clone(),
                    rows,
                    rows,
                    SelectionMode::All,
                )
                .unwrap(),
            );
        }
        directories.files = Some(Arc::new(zonemap::Snapshot {
            index: files.index.clone(),
            deletions: files.deletions.clone(),
            directory: zonemap::Directory::new(
                files
                    .directory
                    .shards
                    .iter()
                    .map(|stored| zonemap::StoredShard {
                        object: stored.object.clone(),
                        shard: stored.shard.clone(),
                    })
                    .collect(),
            )
            .unwrap(),
            layout: files.layout.clone(),
            roots,
            retention: files.retention.clone(),
        }));
        view.directories = Some(Arc::new(directories));
        QuerySnapshot::new(Arc::new(view), None)
    } else {
        snapshot
    };
    crate::query::cache_tests::clear(service).await;
    let source = Arc::new(Fault {
        inner: ObjectRangeSource::new(objects.clone()),
        objects,
        kind: fault.into(),
        entered: Semaphore::new(0),
        release: Semaphore::new(0),
    });
    let mut context = context(service, snapshot);
    let registration = Arc::downgrade(&context.base.reads.registration);
    let memory = context.base.reads.registration.memory().clone();
    let retry = ReadRetryConfig {
        attempts: 1,
        ..Default::default()
    };
    let reads = &mut Arc::get_mut(&mut context).unwrap().base.reads;
    reads.retry = Arc::new(crate::query::objects::ReadRetry::new(retry, Arc::default()));
    reads.source = source.clone();
    let mut stream = super::session::plan(context, "SELECT id FROM pk_fault WHERE id=2")
        .await
        .unwrap();
    let task = tokio::spawn(async move { stream.next().await });
    if fault == "cancel" {
        tokio::time::timeout(Duration::from_secs(10), source.entered.acquire())
            .await
            .unwrap()
            .unwrap()
            .forget();
        registration.upgrade().unwrap().cancel();
        assert!(
            !service.registry.list().unwrap().is_empty(),
            "accepted read retains registration"
        );
        source.release.add_permits(1);
    }
    let result = task.await.unwrap();
    match fault {
        "invisible" | "corruption" => assert!(
            matches!(result, Some(Err(EngineError::Corruption { .. }))),
            "{fault}: {result:?}"
        ),
        "unavailable" => assert!(
            matches!(
                result,
                Some(Err(EngineError::Object(ObjectError::Transient(_))))
            ),
            "{result:?}"
        ),
        "cancel" => assert!(
            matches!(result, Some(Err(EngineError::Cancelled))),
            "{result:?}"
        ),
        _ => panic!("unknown fault"),
    }
    released(service, registration, &memory).await;
}
