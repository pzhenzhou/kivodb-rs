//! Compare repeated SQL on pinned persisted blocks with the streaming reference.
use super::*;
use crate::api::Update;
use crate::query::path_probe::Trace;

struct Fixture {
    _dir: tempfile::TempDir,
    db: Database<Memory>,
    table: WriteTable,
    trace: Trace,
}

impl Fixture {
    async fn new(rows: i64, cache: u64) -> Self {
        Self::with_file_rows(rows, cache, 16384).await
    }

    async fn with_file_rows(rows: i64, cache: u64, file_rows: usize) -> Self {
        Self::with_docs(rows, cache, file_rows, |i| json!({"a":i,"b":"old"})).await
    }

    async fn with_docs(rows: i64, cache: u64, file_rows: usize, doc: fn(i64) -> Value) -> Self {
        Self::with_shred_limit(rows, cache, file_rows, doc, 8).await
    }

    async fn with_shred_limit(
        rows: i64,
        cache: u64,
        file_rows: usize,
        doc: fn(i64) -> Value,
        limit: usize,
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = crate::write::publication_tests::configured(&dir);
        cfg.compaction.enabled = false;
        cfg.checkpoint.interval = std::time::Duration::ZERO;
        cfg.checkpoint.trigger_bytes = u64::MAX;
        cfg.checkpoint.rows_per_file = file_rows;
        cfg.checkpoint.max_rows = file_rows * 2;
        if file_rows > 16384 {
            cfg.write.index_retained_bytes = 64 << 30;
            cfg.write.index_retained_global_bytes = 128 << 30;
            cfg.write.index_handoff_bytes = (64 << 30) + (64 << 10);
            cfg.write.index_handoff_pool_bytes = 256 << 30;
        }
        cfg.checkpoint.memory_bytes = 128 << 20;
        cfg.checkpoint.temp_bytes = 256 << 20;
        cfg.write.maintenance_bytes = 1 << 30;
        cfg.analytics_write.shred_max_fields = limit;
        cfg.query.cache.disk_bytes = 0;
        cfg.query.cache.memory_bytes = cache.max(32 << 20);
        cfg.query.cache.plan_memory_bytes = Some(0);
        let db = Database::initialize(Arc::new(Memory::default()), cfg, "resolved".into())
            .await
            .unwrap();
        let spec: TableSpec = serde_json::from_value(json!({
            "name":"samples","columns":{"id":{"type":"int64"},"score":{"type":"int64"}},
            "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}
        }))
        .unwrap();
        let id = db
            .catalog()
            .create_table(
                spec,
                CreateOptions {
                    operation_id: "samples".into(),
                    if_not_exists: false,
                },
            )
            .await
            .unwrap()
            .identity;
        let table = db.writer(&id).unwrap();
        for start in (0..rows).step_by(512) {
            let ids = start..(start + 512).min(rows);
            let docs = ids.clone().map(|i| Some(doc(i))).collect::<Vec<_>>();
            table.put(Put::new(records(ids, 0, &docs))).await.unwrap();
        }
        table
            .await_indexed(table.watermarks().unwrap().committed())
            .await
            .unwrap();
        checkpoint(&table).await;
        crate::query::cache_tests::ready(&table.inner.service.queries).await;
        let trace = Trace::new(&id);
        trace.reference(cache == 0);
        Self {
            _dir: dir,
            db,
            table,
            trace,
        }
    }

    async fn patch(&self, key: i64, score: i64) {
        let batch = records(
            key..key + 1,
            score,
            &[Some(json!({"a":score,"rare":"patched"}))],
        );
        let rev = self
            .table
            .update(Update::new(batch))
            .await
            .unwrap()
            .commit_point();
        self.table.await_indexed(rev).await.unwrap();
        checkpoint(&self.table).await;
        let view = self.table.read_view().unwrap();
        let files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].patches().packs().filter(|p| !p.dense()).count(), 2);
    }

    fn attribution(&self) -> [u64; 4] {
        let read = self.table.read_sample();
        let work = self.db.cache_sample().work;
        assert_eq!(
            read.scan_base_opens + read.scan_patch_opens,
            read.scan_opens
        );
        assert_eq!(
            work.physical_column_fills + work.resolved_column_fills,
            work.column_fills
        );
        [
            read.scan_base_opens,
            read.scan_patch_opens,
            work.physical_column_fills,
            work.resolved_column_fills,
        ]
    }

    async fn repeat(&self, sql: &str) {
        let expected = run(&self.table, sql).await.unwrap();
        assert!(!expected.is_empty());
        self.trace.column_work();
        self.trace.physical_projections();
        self.trace.sparse_work();
        let before = self.table.read_sample();
        let fills = self.db.cache_sample().work.fill_rows;
        let counts = self.attribution();
        let actual = run(&self.table, sql).await.unwrap();
        assert_eq!(actual, expected);
        let after = self.table.read_sample();
        let work = [
            after.scan_files - before.scan_files,
            after.scan_opens - before.scan_opens,
            after.scan_segment_requests - before.scan_segment_requests,
            after.scan_bytes - before.scan_bytes,
            self.trace.column_work().0.len() as u64,
            self.trace.physical_projections().len() as u64,
        ];
        eprintln!("M9 repeat files/opens/segments/bytes/patch/base={work:?} sql={sql}");
        assert_eq!(work, [0; 6]);
        assert!(self.trace.sparse_work().is_empty());
        assert_eq!(self.db.cache_sample().work.fill_rows, fills);
        assert_eq!(self.attribution(), counts);
    }
}

fn records(ids: std::ops::Range<i64>, score: i64, docs: &[Option<Value>]) -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("score", DataType::Int64, false),
            storage::variant_field("value", true),
        ])),
        vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(Int64Array::from(vec![score; docs.len()])),
            encoded_json(docs),
        ],
    )
    .unwrap()
}

#[tokio::test]
async fn m9_cached_footer_cold_columns() {
    let f = Fixture::new(8209, 128 << 20).await;
    let sql = "SELECT score FROM samples";
    let cold = f.table.read_sample();
    let expected = run(&f.table, sql).await.unwrap();
    let first = f.table.read_sample();
    assert_eq!(first.scan_files - cold.scan_files, 1);
    eprintln!(
        "M9 first open {} footer initializations {}",
        first.scan_files - cold.scan_files,
        first.scan_footer_inits - cold.scan_footer_inits
    );
    crate::query::cache_tests::clear_columns(&f.table.inner.service.queries).await;
    let before = f.table.read_sample();
    assert_eq!(run(&f.table, sql).await.unwrap(), expected);
    let after = f.table.read_sample();
    assert!(after.scan_opens > before.scan_opens);
    assert_eq!(after.scan_files - before.scan_files, 1);
    assert_eq!(after.scan_footer_inits, before.scan_footer_inits);
    assert_eq!(after.scan_selected_files - before.scan_selected_files, 1);
    assert_eq!(after.scan_executed_files - before.scan_executed_files, 1);
    assert_eq!(after.scan_tasks - before.scan_tasks, 1);
    f.repeat(sql).await;
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_patch_fill_attribution_and_deletion_reuse() {
    use crate::api::Delete;

    let f = Fixture::new(128, 128 << 20).await;
    let sql = "SELECT score FROM samples";
    f.patch(7, 42).await;
    let [base, patch, physical, resolved] = f.attribution();
    f.repeat(sql).await;
    assert_eq!(
        f.attribution(),
        [base + 1, patch + 1, physical + 1, resolved + 1]
    );

    let batch = records(0..128, 55, &vec![None; 128])
        .project(&[0, 1])
        .unwrap();
    let rev = f.table.update(Update::new(batch.clone())).await.unwrap();
    f.table.await_indexed(rev.commit_point()).await.unwrap();
    checkpoint(&f.table).await;
    let [base, patch, physical, resolved] = f.attribution();
    f.repeat(sql).await;
    assert_eq!(f.attribution(), [base, patch + 1, physical + 1, resolved]);

    let key = batch.slice(0, 1).project(&[0]).unwrap();
    let rev = f.table.delete(Delete::new(key)).await.unwrap();
    f.table.await_indexed(rev.commit_point()).await.unwrap();
    checkpoint(&f.table).await;
    let before = f.attribution();
    let result = run(&f.table, sql).await.unwrap();
    assert_eq!(cells(&result, 0), vec![ScalarValue::Int64(Some(55)); 127]);
    assert_eq!(f.attribution(), before);
    eprintln!("M9 Base/patch opens and physical/resolved fills {before:?}");
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_resolved_warm_predicate() {
    let f = Fixture::new(256, 128 << 20).await;
    f.patch(7, 42).await;
    f.repeat("SELECT id FROM samples WHERE score=42").await;
    released(&f.db, &f.table).await;
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_resolved_clean_reuse_and_clipped_sibling() {
    let f = Fixture::new(8209, 128 << 20).await;
    let sql = "SELECT score FROM samples";
    run(&f.table, sql).await.unwrap();
    f.patch(8200, 42).await;
    f.trace.physical_projections();
    f.trace.column_work();
    let rows = || f.db.cache_sample().work.fill_rows.iter().sum::<u64>();
    let before = rows();
    let result = run(&f.table, sql).await.unwrap();
    assert_eq!(
        cells(&result, 0)
            .iter()
            .filter(|v| **v == ScalarValue::Int64(Some(42)))
            .count(),
        1
    );
    let projections = f.trace.physical_projections();
    let patch = f.trace.column_work().0;
    eprintln!(
        "M9 clean projections={projections:?} patch={patch:?} filled={}",
        rows() - before
    );
    assert!(projections.is_empty());
    assert_eq!(patch, [1]);
    assert_eq!(rows() - before, 17);
    f.repeat(sql).await;
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_sparse_three_path_single_row_export() {
    let f =
        Fixture::with_shred_limit(8448, 128 << 20, 16384, |i| json!({"a":i,"b":"old"}), 12).await;
    // A one-row projection from a larger shredded pack can retain backing buffers.
    let docs = (7680..=8192).map(|id| {
        let text = if id % 2 == 0 {json!(format!("x{id}"))} else {json!(id)};
        Some(json!({"a":{"a":{"a":{"dense":text}}},"b":{"b":{"b":{"mixed_val":id}}},"c":{"c":{"c":{"attr_000":text}}}}))
    }).collect::<Vec<_>>();
    let before = f.table.checkpoint_sample();
    let batch = records(7680..8193, 0, &docs).project(&[0, 2]).unwrap();
    let rev = f.table.update(Update::new(batch)).await.unwrap();
    f.table.await_indexed(rev.commit_point()).await.unwrap();
    checkpoint(&f.table).await;

    let after = f.table.checkpoint_sample();
    assert_eq!(
        after.prepare_columns_files - before.prepare_columns_files,
        1
    );
    assert_eq!(
        after.prepare_columns_blocks - before.prepare_columns_blocks,
        2
    );
    assert_eq!(
        after.prepare_columns_new_rows - before.prepare_columns_new_rows,
        docs.len() as u64
    );
    assert_eq!(
        after.prepare_columns_carried_rows,
        before.prepare_columns_carried_rows
    );
    assert_eq!(
        after.prepare_columns_rejected_files,
        before.prepare_columns_rejected_files
    );

    let sql = "SELECT try_variant_get(value,'$.a.a.a.dense','VARCHAR'),
                try_variant_get(value,'$.b.b.b.mixed_val','BIGINT'),
                try_variant_get(value,'$.c.c.c.attr_000','VARCHAR') FROM samples WHERE id=8192";
    let result = run(&f.table, sql).await.unwrap();
    assert_eq!(f.trace.column_work().0, [1]);
    for (column, expected) in ["x8192", "8192", "x8192"].iter().enumerate() {
        assert_eq!(cells(&result, column)[0].to_string(), *expected);
    }
    f.trace.reference(true);
    assert_eq!(run(&f.table, sql).await.unwrap(), result);
    f.trace.reference(false);
    f.repeat(sql).await;
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_resolved_dynamic_paths_and_root() {
    let f = Fixture::new(256, 128 << 20).await;
    f.patch(7, 42).await;
    let sql = "SELECT try_variant_get(value,'$.a','BIGINT'),try_variant_get(value,'$.a','VARCHAR'),try_variant_get(value,'$.b','VARCHAR'),try_variant_get(value,'$.rare','VARCHAR') FROM samples WHERE id=7";
    let result = run(&f.table, sql).await.unwrap();
    let sources = f.trace.sparse_work();
    eprintln!("M9 resolved sources {sources:?}");
    assert!(sources.contains(&"partial") && sources.contains(&"path"));
    assert_eq!(cells(&result, 0), [ScalarValue::Int64(Some(42))]);
    // The Variant kernel returns SQL NULL for an integer requested as VARCHAR.
    f.trace.reference(true);
    let reference = run(&f.table, sql).await.unwrap();
    f.trace.reference(false);
    assert_eq!(result, reference);
    assert!(cells(&result, 1)[0].is_null());
    assert!(cells(&result, 2)[0].is_null());
    assert_eq!(cells(&result, 3)[0].to_string(), "patched");
    f.repeat(sql).await;
    crate::query::cache_tests::clear_columns(&f.table.inner.service.queries).await;
    let before = f.table.read_sample();
    f.trace.refuse_resolution_once();
    let streamed = run(&f.table, sql).await.unwrap();
    assert_eq!(streamed, result);
    let events = f.trace.sparse_work();
    eprintln!("M9 mixed admission {events:?}");
    for event in ["stream", "overlay"] {
        assert_eq!(events.iter().filter(|&&e| e == event).count(), 1);
    }
    // Forced streaming reopens the Base and patch inputs with seeded footers.
    let after = f.table.read_sample();
    assert_eq!(after.scan_footer_inits, before.scan_footer_inits);
    assert_eq!(after.scan_files - before.scan_files, 2);
    assert!(after.scan_opens - before.scan_opens >= 2);
    f.repeat(sql).await;
    f.repeat("SELECT value FROM samples WHERE id=7").await;
    f.db.close().await.unwrap();
}

// Concurrent registrations must join one fill and borrow its result independently.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_resolved_concurrent_aliases_and_pinned_generation() {
    let f = Fixture::new(256, 128 << 20).await;
    f.patch(7, 42).await;
    let sql = "SELECT score AS a, score AS b FROM samples WHERE id=7";
    f.trace.column_work();
    let (a, b) = tokio::join!(run(&f.table, sql), run(&f.table, sql));
    let old = a.unwrap();
    assert_eq!(old, b.unwrap());
    let first = f.trace.column_work().0;
    let gate = f.trace.hold_output();
    let table = f.table.clone();
    let pinned = tokio::spawn(async move { run(&table, sql).await.unwrap() });
    tokio::time::timeout(std::time::Duration::from_secs(10), gate.entered.acquire())
        .await
        .unwrap()
        .unwrap()
        .forget();
    f.patch(7, 55).await;
    let new = run(&f.table, sql).await.unwrap();
    gate.release.add_permits(1);
    assert_eq!(pinned.await.unwrap(), old);
    assert_eq!(cells(&old, 0), [ScalarValue::Int64(Some(42))]);
    assert_eq!(cells(&new, 1), [ScalarValue::Int64(Some(55))]);
    assert_eq!(f.trace.column_work().0, [1]);
    assert_eq!(first, [1]);
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_resolved_streaming_visibility() {
    for cache in [0, 128 << 20] {
        let f = Fixture::new(8209, cache).await;
        f.patch(8200, 42).await;
        let sql = "SELECT id,score FROM samples ORDER BY id";
        f.trace.refuse_resolution_once();
        let result = run(&f.table, sql).await.unwrap();
        assert_eq!(
            cells(&result, 0),
            (0..8209)
                .map(|i| ScalarValue::Int64(Some(i)))
                .collect::<Vec<_>>()
        );
        assert_eq!(cells(&result, 1)[8200], ScalarValue::Int64(Some(42)));
        if cache != 0 {
            assert_eq!(f.trace.sparse_work(), ["declared", "stream", "overlay"]);
        }
        drop(result);
        released(&f.db, &f.table).await;
        f.db.close().await.unwrap();
    }
}

#[tokio::test]
async fn m9_resolved_warm_output() {
    let f = Fixture::new(256, 128 << 20).await;
    f.patch(7, 42).await;
    f.repeat("SELECT score FROM samples WHERE id<10").await;
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_resolved_warm_exact() {
    let f = Fixture::new(256, 128 << 20).await;
    f.patch(7, 42).await;
    f.repeat("SELECT score FROM samples WHERE id=7").await;
    f.db.close().await.unwrap();
}

#[path = "ordinal_block_tests.rs"]
mod ordinal;

#[tokio::test]
async fn m9_zoned_interior() {
    for n in [65536, 131072] {
        let f = Fixture::with_file_rows(n, 128 << 20, n as usize).await;
        crate::query::cache_tests::clear(&f.table.inner.service.queries).await;
        for cold in [true, false] {
            let before = f.db.cache_sample().work;
            let reads = f.table.read_sample();
            let sessions = &f.table.inner.service.queries.hooks.vortex_sessions;
            let opened = sessions.load(std::sync::atomic::Ordering::Relaxed);
            let rows = run(
                &f.table,
                "SELECT id FROM samples WHERE id > 9000 AND id < 9101",
            )
            .await
            .unwrap();
            assert_eq!(
                cells(&rows, 0),
                (9001..9101)
                    .map(|i| ScalarValue::Int64(Some(i)))
                    .collect::<Vec<_>>()
            );
            let after = f.db.cache_sample().work;
            assert_eq!(
                after.predicate_acquisitions - before.predicate_acquisitions,
                1
            );
            assert_eq!(
                after.skipped_blocks - before.skipped_blocks,
                n as u64 / 8192 - 1
            );
            assert_eq!(
                after.fill_rows[1] - before.fill_rows[1],
                if cold { 8192 } else { 0 }
            );
            let end = f.table.read_sample();
            assert_eq!(
                end.scan_segment_requests - reads.scan_segment_requests,
                u64::from(cold)
            );
            assert_eq!(end.scan_opens - reads.scan_opens, u64::from(cold));
            assert_eq!(
                sessions.load(std::sync::atomic::Ordering::Relaxed) - opened,
                usize::from(cold)
            );
        }
        let full = run(&f.table, "SELECT id FROM samples").await.unwrap();
        assert_eq!(
            cells(&full, 0),
            (0..n)
                .map(|i| ScalarValue::Int64(Some(i)))
                .collect::<Vec<_>>()
        );
        // Simulate loss of the pruning hint with all predicate columns still hot.
        crate::query::cache_tests::clear_verified(&f.table.inner.service.queries).await;
        let reads = f.table.read_sample();
        let before = f.db.cache_sample().work;
        let fallback = run(
            &f.table,
            "SELECT id FROM samples WHERE id > 9000 AND id < 9101",
        )
        .await
        .unwrap();
        assert_eq!(cells(&fallback, 0), cells(&full, 0)[9001..9101]);
        let after = f.db.cache_sample().work;
        assert_eq!(
            after.predicate_acquisitions - before.predicate_acquisitions,
            n as u64 / 8192
        );
        assert_eq!(after.skipped_blocks, before.skipped_blocks);
        assert_eq!(reads.scan_opens, f.table.read_sample().scan_opens);
        assert_eq!(
            reads.scan_segment_requests,
            f.table.read_sample().scan_segment_requests
        );
        f.db.close().await.unwrap();
    }
}

#[tokio::test]
async fn m9_zoned_differential() {
    // Force a complete Int64 leaf. JSON stores small integers in narrower types.
    let f = Fixture::with_docs(
        16384,
        128 << 20,
        16384,
        |i| json!({"a":i,"big":i+4_000_000_000i64}),
    )
    .await;
    for predicate in [
        "id >= 8192",
        "id <= 8192",
        "id > 5 AND id < 6",
        "id >= 5 AND score = 0 AND id < 7",
        "NOT (id > 11 OR id < 9)",
        "id IN (10, 8192, 16383)",
        "try_variant_get(value, '$.a','INT') > 9000",
        "try_variant_get(value, '$.big','BIGINT') > 4000009000",
    ] {
        let sql = format!("SELECT id FROM samples WHERE {predicate} ORDER BY id");
        f.trace.reference(true);
        let expected = run(&f.table, &sql).await.unwrap();
        f.trace.reference(false);
        let before = f.db.cache_sample().work;
        let actual = run(&f.table, &sql).await.unwrap();
        assert_eq!(cells(&actual, 0), cells(&expected, 0), "{predicate}");
        if predicate.contains("'INT'") {
            assert_eq!(
                f.db.cache_sample().work.skipped_blocks,
                before.skipped_blocks
            );
        }
        if predicate == "id >= 8192" || predicate.contains("BIGINT") {
            assert_eq!(
                f.db.cache_sample().work.skipped_blocks - before.skipped_blocks,
                1
            );
        }
    }
    f.patch(7, 42).await;
    assert_eq!(
        cells(
            &run(&f.table, "SELECT id FROM samples WHERE score=42")
                .await
                .unwrap(),
            0
        ),
        vec![ScalarValue::Int64(Some(7))]
    );
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_clean_phase_reuse() {
    let f = Fixture::new(16384, 128 << 20).await;
    let sql = "SELECT id,score FROM samples";
    let expected = run(&f.table, sql).await.unwrap();
    let before = f.db.cache_sample().work;
    assert_eq!(run(&f.table, sql).await.unwrap(), expected);
    let after = f.db.cache_sample().work;
    assert_eq!(after.fill_rows, before.fill_rows);
    assert_eq!(after.block_regroups, before.block_regroups);
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_packed_repeat() {
    let f = Fixture::new(16384, 128 << 20).await;
    for sql in [
        "SELECT id,score FROM samples WHERE id=9001",
        "SELECT id,score FROM samples LIMIT 100",
        "SELECT id,score FROM samples LIMIT 512",
    ] {
        crate::query::cache_tests::clear(&f.table.inner.service.queries).await;
        let before = f.db.cache_sample().work;
        let reads = f.table.read_sample();
        f.repeat(sql).await;
        let after = f.db.cache_sample().work;
        assert_eq!(after.fill_rows[2] - before.fill_rows[2], 2 * 8192);
        assert_eq!(after.column_fills - before.column_fills, 2);
        assert_eq!(after.packed_scans, before.packed_scans);
        assert_eq!(f.table.read_sample().scan_opens - reads.scan_opens, 1);
    }
    f.db.close().await.unwrap();
}

#[tokio::test]
async fn m9_packed_refusal() {
    let f = Fixture::new(16384, 128 << 20).await;
    let sql = "SELECT id,score FROM samples LIMIT 8192";
    let reads = f.table.read_sample();
    let before = f.db.cache_sample().work;
    f.trace.refuse_column_sizes(2);
    let streamed = run(&f.table, sql).await.unwrap();
    let after = f.db.cache_sample().work;
    assert_eq!(after.fill_rows, before.fill_rows);
    assert_eq!(after.packed_scans - before.packed_scans, 1);
    assert_eq!(after.packed_rows - before.packed_rows, 8192);
    assert_eq!(f.table.read_sample().scan_opens - reads.scan_opens, 1);
    assert_eq!(streamed, run(&f.table, sql).await.unwrap());
    drop(streamed);
    released(&f.db, &f.table).await;
    f.db.close().await.unwrap();
}
