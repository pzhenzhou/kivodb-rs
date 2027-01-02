//! Safe pushdown must match DataFusion over the same visible rows.
use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, RecordBatch, StringArray, StructArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::common::ScalarValue;
use datafusion::common::config::ConfigOptions;
use datafusion::datasource::source::DataSource as DataFusionSource;
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_plan::filter_pushdown::PushedDown;
use datafusion::prelude::SessionContext;
use futures_util::TryStreamExt;
use tokio::runtime::Handle;
use vortex::VortexSessionDefault;
use vortex::arrow::ArrowSessionExt;
use vortex::file::{OpenOptionsSessionExt, WriteOptionsSessionExt};
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex::scan::selection::Selection;
use vortex::session::VortexSession;
use vortex_datafusion::v2::VortexDataSource;

use super::Pushdown;
use crate::api::{IndexTracker, Put, Writer};
use crate::catalog::{CreateOptions, TableSpec};
use crate::common::config::KivoConfig;
use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
use crate::database::Database;
use crate::query::Visibility;
use crate::query::cache::ReadCache;
use crate::query::exec::scan::ScanContext;
use crate::query::memory::QueryMemory;
use crate::query::objects::{QueryReads, ReadRetry};
use crate::query::registry::{Registering, Registry};
use crate::query::snapshot::QuerySnapshot;
use crate::query::source::{BaseScan, QueryExecutor, VisibleFileSource, conform};
use crate::storage::analytics::read::ObjectRangeSource;
use crate::storage::relation;
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

async fn adapter(batch: RecordBatch, visible: &[u64]) -> VortexDataSource {
    let schema = batch.schema();
    let rows = batch.num_rows() as u64;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let array = session
        .arrow()
        .from_arrow_record_batch(batch, &schema)
        .unwrap();
    let mut bytes = Vec::new();
    session
        .write_options()
        .with_file_statistics(Vec::new())
        .with_strategy(Arc::new(FlatLayoutStrategy::default()))
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    let file = session.open_options().open_buffer(bytes).unwrap();
    assert_eq!(
        file.footer().layout().encoding_id().to_string(),
        "vortex.flat"
    );
    assert_eq!(file.footer().layout().nchildren(), 0);
    let excluded = (0..rows).filter(|row| !visible.contains(row)).collect();
    let source = Arc::new(VisibleFileSource {
        ordered: false,
        history: None,
        path_filter: None,
        dtype: None,
        projection: None,
        inner: file.data_source().unwrap(),
        selection: Selection::ExcludeRoaring(excluded),
        row_range: 0..rows,
    });
    VortexDataSource::builder(source, session)
        .with_arrow_schema(schema)
        .build()
        .await
        .unwrap()
}

fn model(batch: &RecordBatch, predicate: &Arc<dyn PhysicalExpr>, visible: &[u64]) -> Vec<u64> {
    let values = predicate
        .evaluate(batch)
        .unwrap()
        .into_array(batch.num_rows())
        .unwrap();
    let values = values.as_any().downcast_ref::<BooleanArray>().unwrap();
    visible
        .iter()
        .copied()
        .filter(|row| values.is_valid(*row as usize) && values.value(*row as usize))
        .collect()
}

async fn scan(source: &dyn DataFusionSource) -> Vec<u64> {
    let ctx = SessionContext::new();
    let batches: Vec<RecordBatch> =
        crate::query::source::open_adapter(source, ctx.task_ctx(), false)
            .unwrap()
            .try_collect()
            .await
            .unwrap();
    batches
        .iter()
        .flat_map(|batch| {
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap()
                .values()
                .iter()
                .copied()
        })
        .collect()
}

#[tokio::test]
async fn t6_deleted_matching_rows_never_reach_output() {
    let rows = 20_u64;
    let batch = RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::UInt64, false),
            Field::new("v", DataType::Int64, false),
        ])),
        vec![
            Arc::new(UInt64Array::from_iter_values(0..rows)),
            Arc::new(Int64Array::from_iter_values(
                (0..rows).map(|row| row as i64 - 5),
            )),
        ],
    )
    .unwrap();
    let predicate: Arc<dyn PhysicalExpr> = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("v", 1)),
        Operator::GtEq,
        Arc::new(Literal::new(ScalarValue::Int64(Some(0)))),
    ));
    for visible in [vec![0, 10], (0..rows).filter(|row| row % 3 != 1).collect()] {
        let expected = model(&batch, &predicate, &visible);
        let all_rows: Vec<_> = (0..rows).collect();
        let matching_deleted: Vec<_> = model(&batch, &predicate, &all_rows)
            .into_iter()
            .filter(|row| !visible.contains(row))
            .collect();
        assert!(
            !matching_deleted.is_empty(),
            "deleted rows must match the pushed predicate"
        );
        let table = definition("Int64");
        let filters = Pushdown::new(Some(&predicate), &table, &batch.schema(), None);
        assert!(!filters.filters.is_empty());
        let stored = RecordBatch::try_new(
            conform::file_schema(&table, &batch.schema()),
            batch.columns().to_vec(),
        )
        .unwrap();
        let source = adapter(stored, &visible).await;
        let updated = filters
            .apply(Arc::new(source), &ConfigOptions::new())
            .unwrap();
        let actual = scan(updated.source.as_ref()).await;
        eprintln!(
            "Q3(a2) selected={}/{} density={} deleted_matches={matching_deleted:?} actual={actual:?} model={expected:?}",
            visible.len(),
            rows,
            visible.len() as f64 / rows as f64
        );
        assert_eq!(
            actual, expected,
            "Q3(a2) deleted matching rows must never reach output"
        );
    }
}

fn literal(value: ScalarValue) -> Arc<dyn PhysicalExpr> {
    Arc::new(Literal::new(value))
}

fn binary(
    left: Arc<dyn PhysicalExpr>,
    op: Operator,
    right: Arc<dyn PhysicalExpr>,
) -> Arc<dyn PhysicalExpr> {
    Arc::new(BinaryExpr::new(left, op, right))
}

fn scalar_cases() -> Vec<(&'static str, Vec<ScalarValue>)> {
    use crate::common::schema::LogicalType;
    let decimal_bound = 10_i128.pow(38) - 1;
    vec![
        (
            "Boolean",
            vec![
                ScalarValue::Boolean(None),
                ScalarValue::Boolean(Some(false)),
                ScalarValue::Boolean(Some(true)),
            ],
        ),
        (
            "Int32",
            [
                None,
                Some(i32::MIN),
                Some(-1),
                Some(0),
                Some(1),
                Some(i32::MAX),
            ]
            .into_iter()
            .map(ScalarValue::Int32)
            .collect(),
        ),
        (
            "Int64",
            [
                None,
                Some(i64::MIN),
                Some(-1),
                Some(0),
                Some(1),
                Some(i64::MAX),
            ]
            .into_iter()
            .map(ScalarValue::Int64)
            .collect(),
        ),
        (
            "UInt64",
            [
                None,
                Some(0),
                Some(1),
                Some(i64::MAX as u64),
                Some(u64::MAX),
            ]
            .into_iter()
            .map(ScalarValue::UInt64)
            .collect(),
        ),
        (
            "Float64",
            [
                None,
                Some(f64::NEG_INFINITY),
                Some(-f64::MAX),
                Some(-0.0),
                Some(0.0),
                Some(f64::MIN_POSITIVE),
                Some(f64::MAX),
                Some(f64::INFINITY),
                Some(f64::NAN),
            ]
            .into_iter()
            .map(ScalarValue::Float64)
            .collect(),
        ),
        (
            "Utf8",
            [
                None,
                Some(""),
                Some("\0"),
                Some("a"),
                Some("a\0b"),
                Some("é"),
                Some("中"),
            ]
            .into_iter()
            .map(|value| ScalarValue::Utf8(value.map(str::to_owned)))
            .collect(),
        ),
        (
            "Binary",
            vec![
                None,
                Some(vec![]),
                Some(vec![0]),
                Some(vec![1, 0, 255]),
                Some(vec![255]),
            ]
            .into_iter()
            .map(ScalarValue::Binary)
            .collect(),
        ),
        (
            "TimestampMicrosecondUTC",
            [
                None,
                Some(*LogicalType::TIMESTAMP_MICROS.start()),
                Some(-1),
                Some(0),
                Some(1),
                Some(*LogicalType::TIMESTAMP_MICROS.end()),
            ]
            .into_iter()
            .map(|value| ScalarValue::TimestampMicrosecond(value, Some("UTC".into())))
            .collect(),
        ),
        (
            "Decimal128",
            [
                None,
                Some(-decimal_bound),
                Some(-1),
                Some(0),
                Some(1),
                Some(decimal_bound),
            ]
            .into_iter()
            .map(|value| ScalarValue::Decimal128(value, 38, 2))
            .collect(),
        ),
    ]
}

fn predicates(samples: &[ScalarValue], schema: &Schema) -> Vec<(String, Arc<dyn PhysicalExpr>)> {
    use datafusion::physical_expr::expressions::{InListExpr, IsNotNullExpr, IsNullExpr, NotExpr};
    let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("v", 1));
    let mut predicates = Vec::new();
    for (index, value) in samples.iter().enumerate() {
        for op in [
            Operator::Eq,
            Operator::NotEq,
            Operator::Lt,
            Operator::LtEq,
            Operator::Gt,
            Operator::GtEq,
        ] {
            predicates.push((
                format!("{op:?} literal[{index}]"),
                binary(column.clone(), op, literal(value.clone())),
            ));
        }
    }
    let first = binary(column.clone(), Operator::Eq, literal(samples[1].clone()));
    let last = binary(
        column.clone(),
        Operator::Eq,
        literal(samples.last().unwrap().clone()),
    );
    predicates.push((
        "AND".into(),
        binary(first.clone(), Operator::And, last.clone()),
    ));
    predicates.push(("OR".into(), binary(first.clone(), Operator::Or, last)));
    predicates.push(("NOT".into(), Arc::new(NotExpr::new(first))));
    predicates.push(("IS NULL".into(), Arc::new(IsNullExpr::new(column.clone()))));
    predicates.push((
        "IS NOT NULL".into(),
        Arc::new(IsNotNullExpr::new(column.clone())),
    ));
    for start in [0, 1] {
        for negated in [false, true] {
            let list = samples[start..].iter().cloned().map(literal).collect();
            predicates.push((
                format!("IN negated={negated} null={}", start == 0),
                Arc::new(InListExpr::try_new(column.clone(), list, negated, schema).unwrap()),
            ));
        }
    }
    if samples[0].data_type() == DataType::Boolean {
        predicates.push(("Boolean column".into(), column.clone()));
        predicates.push(("NOT Boolean column".into(), Arc::new(NotExpr::new(column))));
    }
    predicates
}

#[tokio::test]
async fn t6_safe_scalar_operator_matrix_matches_datafusion() {
    let mut total_cases = 0;
    for (name, samples) in scalar_cases()
        .into_iter()
        .filter(|(name, _)| *name != "Float64")
    {
        let mut seed = 0x1234_5678_u64;
        let mut values = samples.clone();
        for _ in 0..128 {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            values.push(samples[(seed >> 32) as usize % samples.len()].clone());
        }
        let array = ScalarValue::iter_to_array(values).unwrap();
        let rows = array.len();
        let batch = RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::UInt64, false),
                Field::new("v", array.data_type().clone(), true),
            ])),
            vec![
                Arc::new(UInt64Array::from_iter_values(0..rows as u64)),
                array,
            ],
        )
        .unwrap();
        let visible: Vec<_> = (0..rows as u64).filter(|row| row % 3 != 1).collect();
        let table = definition(name);
        let stored = RecordBatch::try_new(
            conform::file_schema(&table, &batch.schema()),
            batch.columns().to_vec(),
        )
        .unwrap();
        let source = Arc::new(adapter(stored, &visible).await);
        assert_eq!(
            scan(source.as_ref()).await,
            visible,
            "unpushed scan preserves visibility"
        );
        let expressions = predicates(&samples, batch.schema().as_ref());
        let total = expressions.len();
        for (label, predicate) in expressions {
            let expected = model(&batch, &predicate, &visible);
            assert!(super::predicate::exact(&predicate, &batch.schema(), 2));
            let filters = Pushdown::new(Some(&predicate), &table, &batch.schema(), None)
                .with_exact(vec![predicate.clone()], batch.schema());
            assert!(
                !filters.filters.is_empty(),
                "{name} {label}: safe predicate rejected"
            );
            let propagated = source
                .try_pushdown_filters(filters.filters.clone(), &ConfigOptions::new())
                .unwrap();
            assert!(
                propagated
                    .filters
                    .iter()
                    .all(|filter| matches!(filter, PushedDown::Yes)),
                "{name} {label}: adapter did not push predicate"
            );
            let updated = filters
                .apply(source.clone(), &ConfigOptions::new())
                .unwrap();
            assert!(updated.residual_for(&batch.schema()).unwrap().is_none());
            let actual = scan(updated.source.as_ref()).await;
            assert_eq!(actual, expected, "{name} {label}: visible result model");
            let mask = crate::query::source::filter::ScanFilter::new(
                Some(&predicate),
                &batch.schema(),
                2,
                None,
            )
            .base_mask(
                arrow_buffer::BooleanBuffer::from_iter(
                    (0..rows).map(|row| visible.contains(&(row as u64))),
                ),
                |index| Some(batch.column(index).clone()),
                |_| None,
            )
            .unwrap();
            assert_eq!(
                mask.set_indices().map(|i| i as u64).collect::<Vec<_>>(),
                expected
            );
        }
        total_cases += total;
        eprintln!(
            "T6 {name}: passed={total} boundary_values={} rows={rows} selected={}",
            samples.len(),
            visible.len()
        );
    }
    eprintln!("T6 total safe predicate cases={total_cases}");
}

// Catalog keys are nonnullable. Direct adapter fixtures also include NULL to
// check that each accepted type keeps SQL null semantics over the wider domain.
fn definition(name: &str) -> TableDef {
    let kind = match name {
        "Boolean" => "bool",
        "Int32" => "int32",
        "Int64" => "int64",
        "UInt64" => "uint64",
        "Utf8" => "utf8",
        "Binary" => "binary",
        "TimestampMicrosecondUTC" => "timestamp_us_utc",
        "Decimal128" => "decimal",
        _ => panic!("unrecognized test type"),
    };
    let column = if name == "Decimal128" {
        serde_json::json!({"type":kind,"precision":38,"scale":2})
    } else {
        serde_json::json!({"type":kind})
    };
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"pushdown", "columns":{"id":{"type":"uint64"}, "v":column},
        "keys":{"pk":["id"],"scalar":["v"]}, "primary_key":"pk", "value":{"nullable":true}
    }))
    .unwrap();
    spec.compile(
        TableHistory {
            table_id: "t".into(),
            history_id: "h".into(),
        },
        &Default::default(),
    )
    .unwrap()
}

#[test]
fn t6_whitelist_rejects_partial_and_unverified_expressions() {
    use datafusion::physical_expr::expressions::{CastExpr, IsNullExpr, NotExpr};

    use crate::storage::relation;

    let table = definition("Int64");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("v", DataType::Int64, true),
    ]));
    let id: Arc<dyn PhysicalExpr> = Arc::new(Column::new("id", 0));
    let column: Arc<dyn PhysicalExpr> = Arc::new(Column::new("v", 1));
    let safe = binary(
        id.clone(),
        Operator::Eq,
        literal(ScalarValue::UInt64(Some(1))),
    );
    let arithmetic = binary(
        binary(
            column.clone(),
            Operator::Divide,
            literal(ScalarValue::Int64(Some(0))),
        ),
        Operator::Gt,
        literal(ScalarValue::Int64(Some(0))),
    );
    let cast = binary(
        Arc::new(CastExpr::new(id.clone(), DataType::Int64, None)),
        Operator::Eq,
        literal(ScalarValue::Int64(Some(1))),
    );
    for expression in [
        arithmetic.clone(),
        cast,
        Arc::new(NotExpr::new(column)) as Arc<dyn PhysicalExpr>,
    ] {
        assert!(
            Pushdown::new(Some(&expression), &table, &schema, None)
                .filters
                .is_empty(),
            "unsafe expression: {expression}"
        );
    }
    let conjunction = binary(safe.clone(), Operator::And, arithmetic.clone());
    assert_eq!(
        Pushdown::new(Some(&conjunction), &table, &schema, None)
            .filters
            .len(),
        1,
        "safe conjunct survives"
    );
    let disjunction = binary(safe, Operator::Or, arithmetic);
    assert!(
        Pushdown::new(Some(&disjunction), &table, &schema, None)
            .filters
            .is_empty(),
        "partial OR cannot be pushed"
    );
    let float_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::UInt64, false),
        Field::new("v", DataType::Float64, true),
    ]));
    let (_, floats) = scalar_cases()
        .into_iter()
        .find(|(name, _)| *name == "Float64")
        .unwrap();
    for (label, predicate) in predicates(&floats, &float_schema) {
        assert!(
            Pushdown::new(Some(&predicate), &table, &float_schema, None)
                .filters
                .is_empty(),
            "unverified Float64 {label}"
        );
    }
    let full = relation::table_schema(&table);
    let dynamic: Arc<dyn PhysicalExpr> =
        Arc::new(IsNullExpr::new(Arc::new(Column::new("value", 2))));
    assert!(
        Pushdown::new(Some(&dynamic), &table, &full, None)
            .filters
            .is_empty(),
        "Dynamic stays residual"
    );
    let stored = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Binary, false),
        Field::new("v", DataType::Int64, true),
    ]));
    assert!(
        !super::predicate::eligible(&id, &schema, &stored, super::Backend::Vortex),
        "different storage type stays residual"
    );
}

struct Fixture {
    _dir: tempfile::TempDir,
    db: Database<Memory>,
    table: WriteTable,
    objects: Arc<Memory>,
    config: KivoConfig,
    rows: u64,
}

impl Fixture {
    async fn new(file_rows: usize) -> Self {
        Self::with_shards(
            file_rows,
            KivoConfig::default().checkpoint.zonemap_shard_rows,
        )
        .await
    }

    async fn with_shards(file_rows: usize, shard_rows: usize) -> Self {
        Self::with_value(
            file_rows,
            shard_rows,
            serde_json::json!({
                "mode":"nested","fields":{"payload":{"type":"utf8"}}
            }),
        )
        .await
    }

    async fn with_value(file_rows: usize, shard_rows: usize, value: serde_json::Value) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut config = KivoConfig::default();
        config.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
        config.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
        config.s3.bucket = "checkpoint-test".into();
        config.compaction.enabled = false;
        config.checkpoint.rows_per_file = file_rows;
        config.checkpoint.zonemap_shard_rows = shard_rows;
        config.checkpoint.max_rows = file_rows * 8;
        config.checkpoint.max_files = 8;
        config.checkpoint.memory_bytes = 128 << 20;
        config.compaction.target_rows = file_rows * 2;
        config.query.cache.disk_bytes = 0;
        // The index ledger retains conservative path-copy charges until checkpoint.
        config.write.index_retained_bytes = 64 << 30;
        config.write.index_retained_global_bytes = 128 << 30;
        config.write.index_handoff_bytes = (64 << 30) + (64 << 10);
        config.write.index_handoff_pool_bytes = 256 << 30;
        let objects = Arc::new(Memory::default());
        let db =
            Database::initialize_metadata_only(objects.clone(), config.clone(), "pushdown".into())
                .await
                .unwrap();
        let spec = serde_json::from_value(serde_json::json!({
            "name":"scan_model", "columns":{"id":{"type":"uint64"},"v":{"type":"int64"}},
            "keys":{"pk":["id"],"scalar":["v"]}, "primary_key":"pk",
            "value":value
        }))
        .unwrap();
        let created = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "create".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let readers = Arc::new(NoPriorCheckpoint);
        table
            .bind_analytics_checkpoint(
                db.object_clients(),
                Arc::new(crate::storage::analytics::tree::scheduler::UnavailablePageSource),
                readers.clone(),
                readers.clone(),
                readers.clone(),
                readers,
            )
            .unwrap();
        Self {
            _dir: dir,
            db,
            table,
            objects,
            config,
            rows: 0,
        }
    }

    async fn append(&mut self, count: u64, checkpoint: bool) {
        let end = self.rows + count;
        while self.rows < end {
            let ids = self.rows..(self.rows + 512).min(end);
            let next = ids.end;
            let schema = relation::table_schema(self.table.read_view().unwrap().schema());
            let value: ArrayRef = if schema
                .field(2)
                .metadata()
                .contains_key("kivodb.variant_encoding")
            {
                let input: ArrayRef = Arc::new(Int64Array::from_iter_values(
                    ids.clone().map(|id| id as i64),
                ));
                crate::storage::convert_dynamic(
                    &Field::new("value", DataType::Int64, true),
                    &input,
                    &Default::default(),
                )
                .unwrap()
                .1
            } else {
                let payload: ArrayRef =
                    Arc::new(StringArray::from_iter_values(ids.clone().map(|id| {
                        // Distinct strings make skipped payload blocks visible in byte counters.
                        format!("{:016x}", id.wrapping_mul(0x9e3779b97f4a7c15)).repeat(16)
                    })));
                Arc::new(StructArray::new(
                    vec![Field::new("payload", DataType::Utf8, false)].into(),
                    vec![payload],
                    None,
                ))
            };
            let records = RecordBatch::try_new(
                schema,
                vec![
                    Arc::new(UInt64Array::from_iter_values(ids.clone())),
                    Arc::new(Int64Array::from_iter_values(ids.map(|id| (id % 2) as i64))),
                    value,
                ],
            )
            .unwrap();
            let outcome = self
                .table
                .put(Put {
                    records,
                    timeout: None,
                })
                .await
                .unwrap();
            self.table
                .await_indexed(outcome.commit_point())
                .await
                .unwrap();
            self.rows = next;
        }
        if checkpoint {
            self.table
                .request_checkpoint()
                .unwrap()
                .wait()
                .await
                .unwrap();
            self.table
                .publish_checkpoint()
                .unwrap()
                .wait()
                .await
                .unwrap();
            self.table.discard_local_checkpoint().await.unwrap();
        }
    }

    async fn context(&self, partitions: usize) -> Arc<ScanContext> {
        let registry = Arc::new(Registry::default());
        let memory = QueryMemory::new(&self.config.query).unwrap();
        let view = self.table.read_view().unwrap();
        let schema = relation::table_schema(view.schema());
        let registration = registry
            .register(
                registry.next_id(),
                Registering {
                    table: TableHistory {
                        table_id: "probe".into(),
                        history_id: "probe".into(),
                    },
                    visibility: Visibility::Indexed,
                    memory: memory.view("pushdown".into(), 128 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        let snapshot = Arc::new(QuerySnapshot::new(view, None));
        let executor = QueryExecutor::new(
            Handle::current(),
            registration.clone(),
            snapshot.clone(),
            Arc::default(),
        );
        let cache = Arc::new(ReadCache::new(&self.config, Handle::current()));
        cache.open().await.unwrap();
        cache.ready().await;
        self.objects.ranges.lock().unwrap().requests.clear();
        Arc::new(ScanContext {
            snapshot,
            schema,
            base: BaseScan {
                reads: QueryReads {
                    source: Arc::new(ObjectRangeSource::new(self.objects.clone())),
                    retry: Arc::new(ReadRetry::new(
                        self.config.query.read_retry.clone(),
                        Arc::default(),
                    )),
                    registration,
                    concurrency: self.config.objects.concurrent_requests,
                },
                cache,
                executor: executor.clone(),
                schemas: Arc::default(),
            },
            tail_cache: Arc::new(crate::query::exec::tail_cache::TailCache::new(0).await),
            _executor: executor,
            partitions,
            probe: Arc::default(),
        })
    }

    fn reads(&self, context: &ScanContext) -> (u64, u64, usize, u64) {
        let sample = context.base.reads.registration.metrics_sample();
        let reads = self.objects.ranges.lock().unwrap();
        (
            sample.scan_files,
            sample.scan_bytes,
            reads.requests.len(),
            reads
                .requests
                .iter()
                .map(|read| read.range.end - read.range.start)
                .sum(),
        )
    }
}

// Each fixture publishes one checkpoint and inserts only new PKs. The exact
// directory verifies absence; remote metadata reads are not part of setup.
struct NoPriorCheckpoint;
impl crate::index::base::PkSnapshot for NoPriorCheckpoint {
    fn lookup_batch(
        &self,
        request: crate::index::base::PkRequest,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<crate::index::base::PkResults, crate::domain::error::EngineError>,
    > {
        Box::pin(async move {
            if let Some(exact) = &request.snapshot.exact {
                let values = exact.lookup_batch(&request.keys, request.output_bytes)?;
                assert!(
                    values.iter().all(Option::is_none),
                    "fixture inserts only new PKs"
                );
            } else {
                assert_eq!(request.snapshot.checkpoint, 0);
            }
            Ok(request.keys.into_iter().map(|key| (key, None)).collect())
        })
    }
}
impl crate::index::base::DeletionSource for NoPriorCheckpoint {
    fn page(
        &self,
        _: crate::index::base::DeletionRequest,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<crate::format::row_selection::RowSelection, crate::domain::error::EngineError>,
    > {
        panic!("fixture must not read persisted deletions")
    }
}
impl crate::index::base::OperationSource for NoPriorCheckpoint {
    fn lookup(
        &self,
        _: crate::index::base::OperationRequest,
    ) -> futures_util::future::BoxFuture<
        '_,
        Result<
            Option<crate::storage::analytics::RevisionRecord>,
            crate::domain::error::EngineError,
        >,
    > {
        panic!("fixture must not read prior operations")
    }
}

#[path = "scan_limit_tests.rs"]
mod scan_limit_tests;

#[tokio::test]
async fn detached_file_work_holds_snapshot_until_completion() {
    use vortex::io::session::RuntimeSessionExt;
    let fixture = Fixture::new(256).await;
    let first = fixture.context(1).await;
    let second = fixture.context(1).await;
    let first_pin = Arc::downgrade(&first.snapshot);
    let second_pin = Arc::downgrade(&second.snapshot);
    let first_session = first.base.executor.session();
    let second_session = second.base.executor.session();
    // Read the first handle after creating the second session. Rebinding a
    // shared runtime would make both tasks retain the same snapshot.
    let (release_first, gate_first) = tokio::sync::oneshot::channel::<()>();
    let (release_second, gate_second) = tokio::sync::oneshot::channel::<()>();
    first_session
        .handle()
        .spawn(async move {
            let _ = gate_first.await;
        })
        .detach();
    second_session
        .handle()
        .spawn(async move {
            let _ = gate_second.await;
        })
        .detach();
    drop(first);
    drop(second);
    assert!(
        first_pin.upgrade().is_some(),
        "first task lost its snapshot"
    );
    assert!(
        second_pin.upgrade().is_some(),
        "second task lost its snapshot"
    );
    release_first.send(()).unwrap();
    while first_pin.upgrade().is_some() {
        tokio::task::yield_now().await;
    }
    assert!(
        second_pin.upgrade().is_some(),
        "first task released the second pin"
    );
    release_second.send(()).unwrap();
    while second_pin.upgrade().is_some() {
        tokio::task::yield_now().await;
    }
    fixture.db.close().await.unwrap();
}

#[path = "pushdown_residual_tests.rs"]
mod residual;

#[tokio::test]
async fn projected_row_index_survives_selection_ranges_splits_and_filters() {
    use vortex::expr::{col, gt, lit, pack};
    use vortex::layout::layouts::row_idx::row_idx;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let batch = RecordBatch::try_from_iter([(
        "value",
        Arc::new(UInt64Array::from_iter_values(0..25000)) as ArrayRef,
    )])
    .unwrap();
    let schema = batch.schema();
    let array = session
        .arrow()
        .from_arrow_record_batch(batch, &schema)
        .unwrap();
    let mut bytes = Vec::new();
    session
        .write_options()
        .write(&mut bytes, array.to_array_stream())
        .await
        .unwrap();
    let file = session.open_options().open_buffer(bytes).unwrap();
    let projection = pack([("idx", row_idx()), ("value", col("value"))], false.into());
    let dtype = projection.return_dtype(file.dtype()).unwrap();
    let schema = session.arrow().to_arrow_schema(&dtype).unwrap();
    let source = Arc::new(VisibleFileSource {
        ordered: false,
        history: None,
        path_filter: Some(gt(col("value"), lit(8000u64))),
        dtype: Some(dtype),
        projection: Some(projection),
        inner: file.data_source().unwrap(),
        selection: Selection::ExcludeRoaring([8001, 8192, 16386, 22000].into_iter().collect()),
        row_range: 567..23000,
    });
    let adapter = VortexDataSource::builder(source, session)
        .with_arrow_schema(Arc::new(schema))
        .build()
        .await
        .unwrap();
    let mut actual = scan(&adapter).await;
    actual.sort_unstable();
    let expected = (8001..23000)
        .filter(|i| ![8001, 8192, 16386, 22000].contains(i))
        .collect::<Vec<u64>>();
    assert_eq!(actual.len(), expected.len());
    assert_eq!(actual, expected);
}

#[path = "decoded/zoned_tests.rs"]
mod zoned_tests;
