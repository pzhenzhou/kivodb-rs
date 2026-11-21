use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, StringArray};
use arrow_schema::{Field, SchemaRef};
use serde_json::{Value, json};

use super::model::{self, Kind, Model, Op};
use super::report::Report;
use super::{Result, Table, checkpoint, config, create, oracle, queries};
use crate::api::{CommitResult, OperationTracker, QueryableTracker, Visibility};
use crate::catalog::MetadataObjects;
use crate::database::Database;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::{self};
use crate::write::WriteTable;
use crate::write::publication_tests::Memory;

pub(super) fn column(name: &str, array: ArrayRef) -> (Arc<Field>, ArrayRef) {
    (
        Arc::new(Field::new(name, array.data_type().clone(), true)),
        array,
    )
}
pub(super) fn telemetry(rows: &[(&str, &str, i64, &str, Option<Value>)]) -> Op {
    let strings = |values: Vec<&str>| Arc::new(StringArray::from(values)) as ArrayRef;
    let batch = model::records(vec![
        column("tenant", strings(rows.iter().map(|r| r.0).collect())),
        column("device", strings(rows.iter().map(|r| r.1).collect())),
        column(
            "ts",
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2))),
        ),
        column("site", strings(rows.iter().map(|r| r.3).collect())),
        (
            Arc::new(storage::variant_field("value", true)),
            oracle::encoded_json(&rows.iter().map(|r| r.4.clone()).collect::<Vec<_>>()),
        ),
    ]);
    Op {
        kind: Kind::Put,
        price_literal: None,
        batch,
    }
}

pub(super) async fn write(
    t: &WriteTable,
    name: Table,
    stage: &str,
    op: &Op,
    model: &mut Model,
    report: &mut Report,
) -> Result<CommitResult> {
    let before = t.progress()?.ingested();
    let result = async { op.submit(t)?.wait().await }.await;
    if result.is_err() {
        let after = t.progress()?.ingested();
        report.item(
            "operation",
            stage,
            "I after rejected write",
            &after.revision.to_string(),
            &before.revision.to_string(),
            after == before,
        );
    }
    let expected = result
        .as_ref()
        .ok()
        .map(|r| model.apply(name, r.original.revision, op));
    report.item(
        "write",
        &format!(
            "stage={stage} table={} op={:?}{}",
            name.name(),
            op.kind,
            op.write_tag()
        ),
        &op.input(),
        &format!("{result:?}"),
        &expected.map_or_else(
            || "successful commit".to_owned(),
            |n| format!("affected={n}"),
        ),
        result
            .as_ref()
            .is_ok_and(|r| Some(r.original.affected_rows) == expected),
    );
    Ok(result?)
}
pub(super) async fn compare(
    t: &WriteTable,
    name: Table,
    schema: SchemaRef,
    model: &Model,
    stage: &str,
    report: &mut Report,
    anchor: bool,
) -> Result<()> {
    let progress = t.progress()?;
    let (i, q, c) = (
        progress.ingested().revision,
        progress.queryable().revision,
        progress.checkpoint().revision,
    );
    for visibility in [Visibility::RealTime, Visibility::Indexed] {
        let rev = match visibility {
            Visibility::RealTime => i,
            Visibility::Indexed => q,
        };
        let ctx = oracle::context(name, schema.clone(), &model.at(rev))?;
        if name == Table::Readings && stage == "A" && visibility == Visibility::RealTime {
            let state = ctx.state();
            let mut names = state.scalar_functions().keys().collect::<Vec<_>>();
            names.sort_unstable();
            report.line(&format!("functions default scalar registry {names:?}"));
        }
        for mut case in if stage == "spill" {
            queries::spill()
        } else {
            queries::cases(name)
        } {
            if anchor && !matches!(case.id, "Q15" | "Q08" | "Q10") {
                continue;
            }
            if case.id == "E01" && matches!(stage, "A" | "B" | "C" | "D" | "E") {
                continue;
            }
            let funcs = ctx.state();
            let missing = [
                "regexp_like",
                "regexp_replace",
                "starts_with",
                "split_part",
                "octet_length",
                "char_length",
                "substr",
                "length",
                "lower",
                "upper",
                "replace",
                "concat",
                "trim",
                "abs",
                "floor",
                "ceil",
                "round",
                "sign",
                "power",
                "greatest",
                "least",
                "date_trunc",
                "date_part",
                "to_timestamp_micros",
                "to_char",
                "encode",
                "sha256",
                "cardinality",
                "array_element",
                "array_has",
                "make_array",
                "isnan",
            ]
            .into_iter()
            .find(|f| {
                case.req
                    .sql
                    .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
                    .any(|word| word == *f)
                    && !funcs.scalar_functions().contains_key(*f)
            });
            if let Some(f) = missing {
                report.item(
                    "function-skip",
                    f,
                    &case.req.sql,
                    "absent from default scalar registry",
                    "absent",
                    true,
                );
                continue;
            }
            case.req.visibility = visibility;
            let label = format!(
                "id={} stage={stage} table={} visibility={visibility:?} watermark I={i} Q={q} C={c}",
                case.id,
                name.name()
            );
            let expected = oracle::expected(&ctx, &case.req).await;
            let scan = t.read_sample().scan_files;
            if case.id == "Q21" {
                t.reset_golden_spill_files();
            }
            let (actual, error) = oracle::actual(t, case.req.clone()).await;
            if stage == "E" && matches!(case.id, "Q17" | "R03") {
                let opened = t.read_sample().scan_files - scan;
                let files = t.maintenance_sample().base_files;
                report.coverage(
                    stage,
                    "range scan opens fewer files than base_files",
                    (opened, files),
                    error.is_none() && opened < files,
                );
            }
            if case.id == "Q21" {
                let files = t.golden_spill_files();
                report.coverage(stage, "Q21 spill files > 0", files, files > 0);
            }
            let input = format!(
                "sql={} params={:?} memory_bytes={:?} threads={:?}",
                case.req.sql, case.req.params, case.req.memory_bytes, case.req.threads
            );
            let output = error.as_ref().map_or_else(
                || actual.preview(),
                |e| format!("Err {e:?} {}", actual.preview()),
            );
            if case.id.starts_with('E') {
                let passed = expected.is_err()
                    && actual.rows.is_empty()
                    && error.as_ref().is_some_and(|e| {
                        matches!(
                            e,
                            crate::api::EngineError::InvalidInput { .. }
                                | crate::api::EngineError::Unsupported { .. }
                        )
                    });
                report.item(
                    "error-query",
                    &label,
                    &input,
                    &output,
                    &format!("model@{rev} {:?}", expected.err()),
                    passed,
                );
                continue;
            }
            let pass = expected.as_ref().is_ok_and(|e| *e == actual) && error.is_none();
            let price_difference = case.id == "T01"
                && error.is_none()
                && expected.as_ref().is_ok_and(|e| actual.price_differs(e));
            let label = if price_difference {
                format!("{label} known-gap=K3")
            } else {
                label
            };
            let summary = expected.as_ref().map(|e| e.summary()).unwrap_or_else(|e| {
                format!("successful ordered result required; reference execution failed: {e}")
            });
            report.item(
                "query",
                &label,
                &input,
                &output,
                &format!("{summary} (model@{rev})"),
                pass,
            );
            if let Ok(e) = expected {
                if !pass {
                    report.line(&format!("  diff {}", actual.diff(&e)));
                }
                if anchor {
                    let literal = anchor_rows(case.id);
                    report.item(
                        "query",
                        &format!("{label} anchor"),
                        &input,
                        &format!("model={:?} engine={:?}", e.rows, actual.rows),
                        &format!("{literal:?}"),
                        e.rows == literal && actual.rows == literal && error.is_none(),
                    );
                }
            }
        }
    }
    Ok(())
}
fn anchor_rows(id: &str) -> Vec<Vec<Option<String>>> {
    let rows: Vec<Vec<Option<&str>>> = match id {
        "Q15" => vec![
            vec![Some("t0"), Some("d0"), Some("1"), Some("s2"), None],
            vec![
                Some("t0"),
                Some("d0"),
                Some("2"),
                Some("s6"),
                Some(r#"{"status":"ok","temp":40}"#),
            ],
            vec![Some("t1"), Some("d1"), Some("1"), Some("s1"), Some("null")],
        ],
        "Q08" => vec![
            vec![Some("t0"), Some("2"), Some("1"), Some("1"), Some("2")],
            vec![Some("t1"), Some("1"), Some("1"), Some("1"), Some("1")],
        ],
        "Q10" => vec![
            vec![Some("t0"), None, Some("1")],
            vec![Some("t0"), Some("ok"), Some("1")],
            vec![Some("t1"), None, Some("1")],
        ],
        _ => unreachable!(),
    };
    rows.into_iter()
        .map(|r| r.into_iter().map(|v| v.map(str::to_owned)).collect())
        .collect()
}
pub(super) async fn anchor<O: MetadataObjects + DataObjects>(
    objects: impl Fn() -> Result<Arc<O>>,
    profile: &str,
    report: &mut Report,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let c = config(&dir, profile);
    let db = Database::initialize(objects()?, c.clone(), "db".into()).await?;
    let t = create(&db, Table::Telemetry).await?;
    let a = |s, temp| Some(json!({"status":s,"temp":temp}));
    let keys = Table::Telemetry.keys();
    let mut model = Model::default();
    for (op, affected) in [
        (
            telemetry(&[
                ("t0", "d0", 1, "s1", a("ok", 20)),
                ("t0", "d0", 2, "s1", a("warn", 30)),
                ("t0", "d0", 1, "s2", a("alarm", 25)),
            ]),
            3,
        ),
        (
            telemetry(&[
                ("t0", "d0", 2, "s3", None),
                ("t0", "d9", 9, "s4", None),
                ("t0", "d0", 2, "s5", None),
            ])
            .project(Kind::Update, &["tenant", "device", "ts", "site"]),
            2,
        ),
        (
            telemetry(&[("t0", "d0", 1, "", None)])
                .project(Kind::Update, &["tenant", "device", "ts", "value"]),
            1,
        ),
        (
            telemetry(&[
                ("t0", "d0", 2, "", None),
                ("t0", "d0", 2, "", None),
                ("t1", "d1", 1, "", None),
            ])
            .project(Kind::Delete, keys),
            1,
        ),
        (telemetry(&[("t0", "d0", 2, "s6", a("ok", 40))]), 1),
        (telemetry(&[("t1", "d1", 1, "s1", Some(Value::Null))]), 1),
    ] {
        let r = write(&t, Table::Telemetry, "anchor", &op, &mut model, report).await?;
        report.item(
            "write",
            "anchor literal",
            &format!("{:?}", op.kind),
            &r.original.affected_rows.to_string(),
            &affected.to_string(),
            r.original.affected_rows == affected,
        );
    }
    t.await_queryable(t.progress()?.ingested()).await?;
    let schema = oracle::schema(&t, Table::Telemetry).await?;
    compare(
        &t,
        Table::Telemetry,
        schema.clone(),
        &model,
        "tail",
        report,
        true,
    )
    .await?;
    checkpoint(&t).await?;
    let id = t.identity().clone();
    db.close().await?;
    let db = Database::open(objects()?, c, "db".into()).await?;
    compare(
        &db.writer(&id)?,
        Table::Telemetry,
        schema,
        &model,
        "restart",
        report,
        true,
    )
    .await?;
    db.close().await?;
    Ok(())
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn anchor_literals() {
    let mut ok = true;
    for profile in ["base", "shredded"] {
        let mut report = Report::new("anchor", profile, 17);
        let objects = Arc::new(Memory::default());
        let result = anchor(|| Ok(objects.clone()), profile, &mut report).await;
        ok &= report.finish(result);
    }
    assert!(
        ok,
        "see anchor reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results"
    );
}

async fn invalid(
    t: &WriteTable,
    name: Table,
    op: &Op,
    model: &Model,
    stage: &str,
    report: &mut Report,
) -> Result<()> {
    let before = t.progress()?.ingested();
    let result = async { op.submit(t)?.wait().await }.await;
    let after = t.progress()?.ingested();
    let unsupported = name == Table::DynTypes
        && op
            .batch
            .column_by_name("value")
            .is_some_and(|a| *a.data_type() == arrow_schema::DataType::Date32);
    let expected_error = if unsupported {
        "Unsupported"
    } else {
        "InvalidInput"
    };
    let error_matches = match &result {
        Err(crate::api::EngineError::Unsupported { .. }) => unsupported,
        Err(crate::api::EngineError::InvalidInput { .. }) => !unsupported,
        _ => false,
    };
    report.item(
        "invalid",
        &format!("stage={stage} table={} {:?}", name.name(), op.kind),
        &op.input(),
        &format!("{result:?} I={}", after.revision),
        &format!("{expected_error} I={}", before.revision),
        before == after && error_matches,
    );
    let schema = oracle::schema(t, name).await?;
    let ctx = oracle::context(name, schema, &model.at(before.revision))?;
    let case = queries::cases(name)
        .into_iter()
        .find(|c| matches!(c.id, "Q15" | "R06" | "F01" | "T01" | "S01"))
        .unwrap();
    let expected = oracle::expected(&ctx, &case.req).await?;
    let (actual, error) = oracle::actual(t, case.req.clone()).await;
    let gap = if case.id == "T01" && error.is_none() && actual.price_differs(&expected) {
        " known-gap=K3"
    } else {
        ""
    };
    report.item(
        "query",
        &format!("id={} stage={stage} after-invalid{gap}", case.id),
        &case.req.sql,
        &format!("{} {error:?}", actual.preview()),
        &format!("{} model@{}", expected.summary(), before.revision),
        error.is_none() && actual == expected,
    );
    if actual != expected {
        report.line(&actual.diff(&expected));
    }
    Ok(())
}

pub(super) async fn compact(t: &WriteTable, stage: &str, report: &mut Report) -> Result<()> {
    t.set_compaction_enabled(true)?;
    let ready = t.request_compaction()?.wait().await?;
    report.coverage(
        stage,
        "compaction is Some",
        ready.compaction.is_some(),
        ready.compaction.is_some(),
    );
    if ready.publication.is_some() {
        t.publish_checkpoint()?.wait().await?;
    }
    t.set_compaction_enabled(false)?;
    t.discard_local_checkpoint().await?;
    Ok(())
}

pub(super) async fn staged<O: MetadataObjects + DataObjects>(
    objects: impl Fn() -> Result<Arc<O>>,
    name: Table,
    profile: &str,
    seed: u64,
    report: &mut Report,
) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut c = config(&dir, profile);
    if name == Table::Telemetry {
        c.query.operator_min_bytes = 1 << 20;
    }
    report.line(&format!(
        "config checkpoint={:?} compaction={:?} analytics_write={:?}",
        c.checkpoint, c.compaction, c.analytics_write
    ));
    let mut db = Database::initialize(objects()?, c.clone(), "db".into()).await?;
    let mut t = match create(&db, name).await {
        Ok(t) => {
            if name == Table::StaticCols {
                report.item(
                    "operation",
                    "stage=create table=static_cols",
                    "create static_cols",
                    "created",
                    "created",
                    true,
                );
            }
            t
        }
        Err(error)
            if name == Table::StaticCols
                && error
                    .to_string()
                    .contains("declared column is not referenced by a key") =>
        {
            report.item(
                "operation",
                "stage=create table=static_cols known-gap=K5",
                super::spec(name),
                &error.to_string(),
                "table created",
                false,
            );
            for stage in ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"] {
                for check in [
                    "Put",
                    "Update",
                    "Delete",
                    "invalid writes",
                    "stage entry and maintenance",
                ] {
                    report.blocked(stage, check);
                }
                for case in queries::cases(name) {
                    for visibility in ["RealTime", "Indexed"] {
                        report
                            .blocked(stage, &format!("{} {visibility} {}", case.id, case.req.sql));
                    }
                }
                if matches!(stage, "H" | "I") {
                    report.blocked(stage, "resolve_operation after reopen");
                }
            }
            db.close().await?;
            return Ok(());
        }
        Err(error) => return Err(error),
    };
    let id = t.identity().clone();
    let mut model = Model::default();
    let mut rng = model::Random(seed);
    let mut receipts = Vec::new();
    for (phase, stage) in ["A", "B", "C", "D", "E", "F", "G", "H", "I", "J"]
        .into_iter()
        .enumerate()
    {
        let start = t.progress()?;
        if stage == "B" {
            t.hold_index_builds();
        }
        if stage == "A" {
            for n in 0..if name == Table::DynTypes {
                model::TYPE_CASES
            } else {
                10
            } {
                let op = if name == Table::DynTypes {
                    model::typed(n)
                } else {
                    model::fixture(name, 100_100 + n, 0, n)
                };
                if name == Table::Readings && (2..=4).contains(&n) {
                    invalid(&t, name, &op, &model, stage, report).await?;
                } else if let Ok(receipt) = write(&t, name, stage, &op, &mut model, report).await {
                    receipts.push(receipt);
                }
            }
        }
        if stage == "A" {
            for n in 0..18 {
                let op = model::cold(name, n);
                if let Ok(receipt) = write(&t, name, stage, &op, &mut model, report).await {
                    receipts.push(receipt);
                }
            }
            for op in invalid_inputs(name) {
                invalid(&t, name, &op, &model, stage, report).await?;
            }
        }
        if stage == "E" {
            checkpoint(&t).await?;
        }
        for index in 0..34 {
            for op in model::generated(name, phase, index, &mut rng) {
                if op.kind == Kind::Update && op.batch.num_columns() == name.keys().len() {
                    invalid(&t, name, &op, &model, stage, report).await?;
                } else if let Ok(receipt) = write(&t, name, stage, &op, &mut model, report).await {
                    receipts.push(receipt);
                }
            }
        }
        if stage == "E" {
            // A later, disjoint window gives the range predicate one complete
            // file to prune, even if every mixed mutation file contains hot keys.
            checkpoint(&t).await?;
            for n in 0..12 {
                let key = if name == Table::Readings {
                    600 + n
                } else {
                    2304 + n
                };
                let op = model::fixture(name, key, phase, 9);
                if let Ok(receipt) = write(&t, name, stage, &op, &mut model, report).await {
                    receipts.push(receipt);
                }
            }
        }
        if stage != "B" {
            t.await_queryable(t.progress()?.ingested()).await?;
        }
        if matches!(stage, "C" | "E" | "F" | "I" | "J") {
            checkpoint(&t).await?;
        }
        if matches!(stage, "F" | "J") {
            compact(&t, stage, report).await?;
        }
        if matches!(stage, "H" | "I") {
            db.close().await?;
            db = Database::open(objects()?, c.clone(), "db".into()).await?;
            t = db.writer(&id)?;
            t.await_queryable(t.progress()?.ingested()).await?;
            for r in receipts.iter().step_by(23) {
                let state = t.resolve_operation(r.operation.clone()).await?.state;
                report.item("resolve",&format!("stage={stage} journal=confirmed"),&format!("{:?}",r.operation),&format!("{state:?}"),&format!("{r:?}"),matches!(state,crate::api::OperationState::Committed(found) if found.result==*r));
            }
        }
        let p = t.progress()?;
        let (i, q, c) = (
            p.ingested().revision,
            p.queryable().revision,
            p.checkpoint().revision,
        );
        let files = t.maintenance_sample().base_files;
        let (condition, met) = match stage {
            "A" => ("C=0 Q=I", c == 0 && q == i),
            "B" => ("Q<I", q < i),
            "C" | "I" => ("C=I", c == i),
            "D" | "G" | "H" => ("C<I", c < i),
            "E" => ("base_files>=2", files >= 2),
            "F" => ("C=I", c == i),
            "J" => (
                "C and I advanced",
                c > start.checkpoint().revision && i > start.ingested().revision,
            ),
            _ => unreachable!(),
        };
        report.coverage(stage, condition, (i, q, c, files), met && c <= q && q <= i);
        let schema = oracle::schema(&t, name).await?;
        let result = compare(&t, name, schema, &model, stage, report, false).await;
        if stage == "B" {
            t.release_index_builds();
        }
        result?;
    }
    if name == Table::Telemetry {
        report.line("config Q21 operator_min_bytes=1048576 threads=1 sort_memory_bytes=16777216 aggregate_memory_bytes=50331648");
        let pad = "x".repeat(270);
        for batch in 0..500 {
            let rows = (0..100)
                .map(|n| {
                    let id = batch * 100 + n;
                    (
                        "spill",
                        "device",
                        id,
                        format!("site-{id:05}"),
                        Some(json!({"status":format!("{id:05}-{pad}")})),
                    )
                })
                .collect::<Vec<_>>();
            let input = rows
                .iter()
                .map(|(a, b, c, d, e)| (*a, *b, *c, d.as_str(), e.clone()))
                .collect::<Vec<_>>();
            let op = telemetry(&input);
            let _receipt = write(&t, name, "spill-load", &op, &mut model, report).await;
            if (batch + 1) % 6 == 0 || batch == 499 {
                checkpoint(&t).await?;
            }
        }
        t.await_queryable(t.progress()?.ingested()).await?;
        compare(
            &t,
            name,
            oracle::schema(&t, name).await?,
            &model,
            "spill",
            report,
            false,
        )
        .await?;
    }
    db.close().await?;
    Ok(())
}

async fn staged_table(name: Table) {
    let mut ok = true;
    for seed in super::seeds() {
        for profile in ["base", "shredded"] {
            let mut report = Report::new(&format!("L1-{}", name.name()), profile, seed);
            let objects = Arc::new(Memory::default());
            let result = staged(|| Ok(objects.clone()), name, profile, seed, &mut report).await;
            ok &= report.finish(result);
        }
    }
    assert!(
        ok,
        "see L1-{} reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results",
        name.name()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_telemetry() {
    staged_table(Table::Telemetry).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_ledger() {
    staged_table(Table::Ledger).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_readings() {
    staged_table(Table::Readings).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_dyn_types() {
    staged_table(Table::DynTypes).await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_static_cols() {
    staged_table(Table::StaticCols).await;
}
fn invalid_inputs(name: Table) -> Vec<Op> {
    use arrow_array::{Array, StructArray, TimestampMicrosecondArray};
    use arrow_schema::DataType;
    use datafusion::common::ScalarValue;
    let put = model::fixture(name, 1, 0, 9);
    let replace = |col: &str, a: ArrayRef| {
        let mut cols = put
            .batch
            .schema()
            .fields()
            .iter()
            .cloned()
            .zip(put.batch.columns().iter().cloned())
            .collect::<Vec<_>>();
        cols[put.batch.schema().index_of(col).unwrap()] = column(col, a);
        Op {
            kind: Kind::Put,
            price_literal: None,
            batch: model::records(cols),
        }
    };
    let pk = name.keys()[0];
    let ty = put.batch.column_by_name(pk).unwrap().data_type();
    let mut ops = vec![
        put.project(Kind::Update, name.keys()),
        Op {
            kind: Kind::Delete,
            price_literal: None,
            batch: put.batch.clone(),
        },
        replace(pk, arrow_array::new_null_array(ty, 1)),
    ];
    if name == Table::DynTypes {
        ops.push(replace(
            "value",
            Arc::new(arrow_array::Date32Array::from(vec![0])),
        ));
    }
    if name == Table::Telemetry {
        ops.push(
            replace("site", arrow_array::new_null_array(&DataType::Utf8, 1))
                .project(Kind::Update, &["tenant", "device", "ts", "site"]),
        );
    }
    if name == Table::Readings {
        ops.push(replace(
            "at",
            Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]).with_timezone("UTC")),
        ));
        let value = put
            .batch
            .column_by_name("value")
            .unwrap()
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        let reordered = value
            .fields()
            .iter()
            .cloned()
            .zip(value.columns().iter().cloned())
            .rev()
            .collect::<Vec<_>>();
        ops.push(replace("value", Arc::new(StructArray::from(reordered))));
        let bad_loc = StructArray::from(vec![
            column("lat", arrow_array::new_null_array(&DataType::Float64, 1)),
            column("zone", Arc::new(StringArray::from(vec!["z1"]))),
        ]);
        for (key, array) in [
            column("loc", Arc::new(bad_loc)),
            column(
                "nums",
                ScalarValue::new_list(&[ScalarValue::Int64(None)], &DataType::Int64, true),
            ),
        ] {
            let mut fields = value
                .fields()
                .iter()
                .cloned()
                .zip(value.columns().iter().cloned())
                .collect::<Vec<_>>();
            let pos = fields
                .iter()
                .position(|(f, _)| f.name() == key.name())
                .unwrap();
            fields[pos] = (key, array);
            ops.push(replace("value", Arc::new(StructArray::from(fields))));
        }
    }
    ops
}
