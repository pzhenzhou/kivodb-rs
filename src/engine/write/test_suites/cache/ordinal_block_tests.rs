//! Exercise real maintenance tickets with a fixed checkpoint and SQL readers.
use super::*;
use crate::write::lanes::MaintenanceHost;
use crate::write::tests::until;

struct Case {
    f: Fixture,
    store: Arc<Memory>,
    cfg: crate::common::config::KivoConfig,
}

impl Case {
    // Arrow schema inference drops the Variant extension from a StructArray.
    fn batch(columns: Vec<(String, ArrayRef)>) -> RecordBatch {
        let (fields, arrays): (Vec<_>, Vec<_>) = columns
            .into_iter()
            .map(|(name, array)| {
                let field = if name == "value" {
                    storage::variant_field(&name, true)
                } else {
                    Field::new(name, array.data_type().clone(), array.null_count() > 0)
                };
                (field, array)
            })
            .unzip();
        RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).unwrap()
    }

    async fn new(n: i64) -> Self {
        Self::with_config(n, |_| {}).await
    }

    async fn with_config(
        n: i64,
        configure: impl FnOnce(&mut crate::common::config::KivoConfig),
    ) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = crate::write::publication_tests::configured(&dir);
        cfg.compaction.enabled = false;
        cfg.checkpoint.interval = std::time::Duration::ZERO;
        cfg.checkpoint.trigger_bytes = u64::MAX;
        cfg.checkpoint.rows_per_file = 16384;
        cfg.checkpoint.max_rows = 32768;
        cfg.checkpoint.memory_bytes = 128 << 20;
        cfg.checkpoint.temp_bytes = 256 << 20;
        cfg.write.maintenance_bytes = 1 << 30;
        cfg.query.cache.disk_bytes = 0;
        cfg.query.cache.memory_bytes = 128 << 20;
        cfg.query.cache.plan_memory_bytes = Some(0);
        configure(&mut cfg);
        let store = Arc::new(Memory::default());
        let db = Database::initialize(store.clone(), cfg.clone(), "ordinal".into())
            .await
            .unwrap();
        let mut columns =
            json!({"id":{"type":"int64"},"score":{"type":"int64"},"label":{"type":"utf8"}});
        for i in 0..8 {
            columns[format!("b{i}")] = json!({"type":"bool"});
        }
        let spec: TableSpec = serde_json::from_value(json!({"name":"samples","columns":columns,
            "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}}))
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
        for start in (0..n).step_by(512) {
            let end = n.min(start + 512);
            let size = (end - start) as usize;
            let mut arrays = vec![
                (
                    "id".to_owned(),
                    Arc::new(Int64Array::from_iter_values(start..end)) as ArrayRef,
                ),
                (
                    "score".to_owned(),
                    Arc::new(Int64Array::from(vec![0; size])) as ArrayRef,
                ),
                (
                    "label".to_owned(),
                    Arc::new(StringArray::from(vec!["old"; size])) as ArrayRef,
                ),
                (
                    "value".to_owned(),
                    encoded_json(&vec![Some(json!({"a":1})); size]),
                ),
            ];
            for i in 0..8 {
                arrays.push((
                    format!("b{i}"),
                    Arc::new(BooleanArray::from(vec![false; size])),
                ));
            }
            table.put(Put::new(Self::batch(arrays))).await.unwrap();
        }
        table
            .await_indexed(table.watermarks().unwrap().committed())
            .await
            .unwrap();
        checkpoint(&table).await;
        crate::query::cache_tests::ready(&table.inner.service.queries).await;
        let f = Fixture {
            _dir: dir,
            db,
            table,
            trace: Trace::new(&id),
        };
        Self::hold(&f.table, &store).await;
        Self { f, store, cfg }
    }

    async fn hold(t: &WriteTable, store: &Arc<Memory>) {
        until(|| t.inner.try_claim_maintenance()).await;
        t.inner.begin_maintenance_turn();
        let reader = Arc::new(crate::write::readers::Reader {
            objects: store.clone(),
            schema: t.inner.definition.clone(),
            format: t.inner.history_format.clone().unwrap(),
            selection_cache: Some(t.inner.service.queries.read_cache()),
        });
        t.bind_analytics_compaction(crate::checkpoint::compaction::Readers {
            files: reader.clone(),
            rows: reader,
        })
        .await
        .unwrap();
        t.set_compaction_enabled(true).unwrap();
    }

    fn file(&self) -> crate::storage::analytics::FileState {
        let view = self.f.table.read_view().unwrap();
        let mut files = view
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap();
        assert_eq!(files.len(), 1);
        files.pop().unwrap()
    }

    async fn edit(&self, name: &str, start: i64, n: usize) {
        let values: ArrayRef = match name {
            "score" => Arc::new(Int64Array::from(vec![42; n])),
            "label" => Arc::new(StringArray::from(vec!["x"; n])),
            "value" => encoded_json(&vec![Some(json!({"a":99})); n]),
            _ => Arc::new(BooleanArray::from(vec![true; n])),
        };
        let ids = Arc::new(Int64Array::from_iter_values(start..start + n as i64)) as ArrayRef;
        let batch = Self::batch(vec![("id".into(), ids), (name.into(), values)]);
        let t = &self.f.table;
        let rev = t.update(Update::new(batch)).await.unwrap();
        t.await_indexed(rev.commit_point()).await.unwrap();
        self.store.ranges.lock().unwrap().requests.clear();
        checkpoint(t).await;
        assert!(self.file().patches().objects().count() <= crate::format::MAX_PATCH_OBJECTS);
    }

    fn base_reads(&self) -> usize {
        let file = self.file();
        self.store
            .ranges
            .lock()
            .unwrap()
            .requests
            .iter()
            .filter(|r| r.key.as_str() == file.data().data().key())
            .count()
    }

    async fn maintain(&self) {
        let t = &self.f.table;
        let old = self.file();
        let before = t.read_view().unwrap();
        let c = before.checkpoint_csn();
        let generation = before.directories().unwrap().generation;
        let ready = t.request_compaction().unwrap().wait().await.unwrap();
        assert!(
            ready.publication.is_some(),
            "expected an ordinal publication"
        );
        assert!(ready.compaction.is_none());
        assert_eq!(ready.utilization.winners, 0);
        t.publish_checkpoint().unwrap().wait().await.unwrap();
        t.discard_local_checkpoint().await.unwrap();
        let after = t.read_view().unwrap();
        assert_eq!(after.checkpoint_csn(), c);
        assert_eq!(after.directories().unwrap().generation, generation + 1);
        assert_eq!(self.file().data(), old.data());
        assert_ne!(self.file().patches(), old.patches());
    }

    async fn empty(&self) {
        let ready = self
            .f
            .table
            .request_compaction()
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(ready.compaction.is_none() && ready.publication.is_none());
    }

    async fn close(self) {
        self.f.table.inner.release_maintenance();
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            released(&self.f.db, &self.f.table),
        )
        .await
        .expect("query reservations still held");
        self.f.db.close().await.unwrap();
    }
}

#[tokio::test]
async fn m9_ordinal_warm_predicate_output_pk() {
    let c = Case::new(128).await;
    c.edit("score", 0, 112).await;
    c.maintain().await;
    for sql in [
        "SELECT id FROM samples WHERE score=42",
        "SELECT score FROM samples WHERE id<10",
        "SELECT score FROM samples WHERE id=7",
    ] {
        c.f.repeat(sql).await;
    }
    c.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_sibling_reuse_and_old_pin() {
    let c = Case::new(128).await;
    c.edit("score", 0, 112).await;
    let sql = "SELECT score,label FROM samples WHERE id=7";
    let old = run(&c.f.table, sql).await.unwrap();
    let gate = c.f.trace.hold_output();
    let table = c.f.table.clone();
    let pinned = tokio::spawn(async move { run(&table, sql).await.unwrap() });
    gate.entered.acquire().await.unwrap().forget();
    c.maintain().await;
    gate.release.add_permits(1);
    assert_eq!(pinned.await.unwrap(), old);
    c.f.trace.physical_projections();
    c.f.trace.column_work();
    c.store.ranges.lock().unwrap().requests.clear();
    assert_eq!(run(&c.f.table, sql).await.unwrap(), old);
    drop(old);
    // A dense pack uses fill_span too. It accounts for the single
    // physical projection and all 128 projected rows.
    assert_eq!(c.f.trace.column_work().0, [128]);
    assert_eq!(c.f.trace.physical_projections().len(), 1);
    assert_eq!(c.base_reads(), 0);
    c.close().await;
}

#[tokio::test]
async fn m9_ordinal_warm_sibling_identity() {
    let c = Case::new(8209).await;
    let sql = "SELECT score FROM samples";
    run(&c.f.table, sql).await.unwrap();
    c.edit("score", 8192, 16).await;
    c.maintain().await;
    c.f.trace.physical_projections();
    c.f.trace.column_work();
    c.store.ranges.lock().unwrap().requests.clear();
    let fills = || c.f.db.cache_sample().work.fill_rows.iter().sum::<u64>();
    let old = fills();
    let rows = run(&c.f.table, sql).await.unwrap();
    assert_eq!(
        cells(&rows, 0)
            .iter()
            .filter(|v| **v == ScalarValue::Int64(Some(42)))
            .count(),
        16
    );
    drop(rows);
    assert_eq!(fills() - old, 17);
    assert_eq!(c.f.trace.column_work().0, [17]);
    assert_eq!(c.f.trace.physical_projections().len(), 1);
    assert_eq!(c.base_reads(), 0);
    c.f.repeat(sql).await;
    c.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_single_flight_and_repack_identity() {
    let c = Case::new(128).await;
    for i in 0..7 {
        c.edit(&format!("b{i}"), i, 1).await;
    }
    let sql = "SELECT b0,b1,b2,b3,b4,b5,b6 FROM samples";
    let old = run(&c.f.table, sql).await.unwrap();
    let before = c.file();
    c.maintain().await;
    let after = c.file();
    assert!(after.patches().objects().count() < before.patches().objects().count());
    c.f.trace.column_work();
    c.f.trace.physical_projections();
    let (a, b) = tokio::join!(run(&c.f.table, sql), run(&c.f.table, sql));
    assert_eq!(a.unwrap(), old);
    assert_eq!(b.unwrap(), old);
    drop(old);
    assert!(c.f.trace.physical_projections().is_empty());
    let touched = before
        .patches()
        .packs()
        .filter(|pack| !after.patches().objects().any(|o| o == pack.source().0))
        .count();
    assert_eq!(c.f.trace.column_work().0.iter().sum::<usize>(), touched);
    c.f.repeat(sql).await;
    c.close().await;
}

#[tokio::test]
async fn m9_dense_clipped_eof_and_dynamic_isolation() {
    let c = Case::new(8209).await;
    c.edit("value", 8208, 1).await;
    let dynamic = c.file().patches().objects().next().unwrap().clone();
    c.edit("score", 8192, 16).await;
    let sql = "SELECT score,try_variant_get(value,'$.a','BIGINT') FROM samples WHERE id=8208";
    c.f.trace.reference(true);
    let prior = run(&c.f.table, sql).await.unwrap();
    c.f.trace.reference(false);
    assert_eq!(cells(&prior, 1), [ScalarValue::Int64(Some(99))]);
    c.maintain().await;
    let file = c.file();
    assert!(
        file.patches()
            .packs()
            .any(|p| p.dense() && p.span(1) == Some(0..17))
    );
    assert!(
        file.patches()
            .packs()
            .any(|p| !p.dense() && p.source().0 == &dynamic)
    );
    let rows = run(&c.f.table, sql).await.unwrap();
    assert_eq!(rows, prior);
    drop(prior);
    assert_eq!(cells(&rows, 0), [ScalarValue::Int64(Some(0))]);
    assert_eq!(cells(&rows, 1), [ScalarValue::Int64(Some(99))]);
    drop(rows);
    c.f.repeat(sql).await;
    c.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_ordinal_fallback_cancel_release() {
    let c = Case::new(128).await;
    for i in 0..7 {
        c.edit(&format!("b{i}"), i, 1).await;
    }
    c.maintain().await;
    let sql = "SELECT b0,b1,b2,b3,b4,b5,b6 FROM samples";
    c.f.trace.reference(true);
    let expected = run(&c.f.table, sql).await.unwrap();
    c.f.trace.reference(false);
    crate::query::cache_tests::clear_columns(&c.f.table.inner.service.queries).await;
    c.f.trace.refuse_resolution_once();
    assert_eq!(run(&c.f.table, sql).await.unwrap(), expected);
    assert!(c.f.trace.sparse_work().contains(&"stream"));
    let gate = c.f.trace.hold_output();
    let table = c.f.table.clone();
    let task = tokio::spawn(async move { run(&table, sql).await });
    gate.entered.acquire().await.unwrap().forget();
    task.abort();
    gate.release.add_permits(1);
    let _ = task.await;
    c.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn m9_partial_dense_cold_single_flight() {
    let c = Case::new(128).await;
    c.edit("score", 0, 112).await;
    c.maintain().await;
    crate::query::cache_tests::clear_columns(&c.f.table.inner.service.queries).await;
    c.f.trace.column_work();
    let sql = "SELECT score AS a,score AS b FROM samples";
    let (a, b) = tokio::join!(run(&c.f.table, sql), run(&c.f.table, sql));
    let rows = a.unwrap();
    assert_eq!(rows, b.unwrap());
    assert_eq!(cells(&rows, 0), cells(&rows, 1));
    drop(rows);
    assert_eq!(c.f.trace.column_work().0, [128]);
    c.f.repeat(sql).await;
    c.close().await;
}

#[tokio::test]
async fn m9_ordinal_variable_width_recovery_classification() {
    let mut c = Case::new(8209).await;
    c.edit("label", 0, 1).await;
    c.edit("label", 8192, 16).await;
    let id = c.f.table.identity().clone();
    c.f.table.inner.release_maintenance();
    c.f.db.close().await.unwrap();
    c.f.db = Database::open(c.store.clone(), c.cfg.clone(), "ordinal".into())
        .await
        .unwrap();
    c.f.table = c.f.db.writer(&id).unwrap();
    Case::hold(&c.f.table, &c.store).await;
    c.maintain().await;
    let file = c.file();
    assert!(
        file.patches()
            .packs()
            .any(|p| p.dense() && p.span(1).is_some())
    );
    assert!(
        file.patches()
            .packs()
            .any(|p| !p.dense() && p.span(0).is_some())
    );
    c.store.ranges.lock().unwrap().requests.clear();
    c.empty().await;
    assert!(c.store.ranges.lock().unwrap().requests.is_empty());
    c.close().await;
}

#[tokio::test]
async fn m9_patch_pressure_and_deferred_crossover() {
    let c = Case::new(128).await;
    // Supersede one of three co-packed bindings. Losing another span
    // would breach the object bound even though slot pressure is low.
    let mut columns = vec![("id", Arc::new(Int64Array::from(vec![0])) as ArrayRef)];
    for name in ["b0", "b1", "b2"] {
        columns.push((name, Arc::new(BooleanArray::from(vec![true]))));
    }
    let t = &c.f.table;
    let put = t
        .update(Update::new(RecordBatch::try_from_iter(columns).unwrap()))
        .await
        .unwrap();
    t.await_indexed(put.commit_point()).await.unwrap();
    checkpoint(t).await;
    c.edit("b0", 1, 1).await;
    assert_eq!(c.file().patches().objects().count(), 2);
    c.maintain().await;
    assert!(c.file().patches().groups().all(
        |g| g[0].object_blocks() as usize == g.iter().map(|p| p.spans().count()).sum::<usize>()
    ));
    for i in 3..7 {
        c.edit(&format!("b{i}"), i, 1).await;
    }
    c.empty().await;
    c.edit("score", 0, 112).await;
    assert_eq!(c.file().patches().objects().count(), 7);
    c.maintain().await;
    assert!(c.file().patches().objects().count() <= 6);
    assert_eq!(c.file().patches().packs().filter(|p| p.dense()).count(), 1);
    c.empty().await;
    c.close().await;
}

#[tokio::test]
async fn m9_partial_fixed_deferred_and_disabled_inline() {
    let c = Case::new(128).await;
    c.f.table.set_compaction_enabled(false).unwrap();
    c.edit("b0", 0, 32).await;
    assert!(c.file().patches().packs().next().unwrap().dense());
    c.f.table.set_compaction_enabled(true).unwrap();
    c.edit("score", 0, 112).await;
    assert_eq!(c.base_reads(), 0);
    assert_eq!(c.file().patches().packs().filter(|p| p.dense()).count(), 1);
    c.maintain().await;
    c.edit("score", 1, 1).await;
    assert!(c.file().patches().packs().all(|p| p.dense()));
    assert_eq!(c.base_reads(), 0);
    c.empty().await;
    c.close().await;
}

#[tokio::test]
async fn m9_complete_dense_zero_base_projection() {
    let c = Case::new(128).await;
    crate::query::cache_tests::clear(&c.f.table.inner.service.queries).await;
    c.edit("score", 0, 128).await;
    assert!(c.file().patches().packs().next().unwrap().dense());
    assert_eq!(c.base_reads(), 0);
    c.empty().await;
    c.close().await;
}

#[tokio::test]
async fn m9_explicit_ordinal_and_empty_completion() {
    let c = Case::new(128).await;
    c.edit("score", 0, 1).await;
    c.empty().await;
    let epoch = || {
        crate::write::compaction::lock(&c.f.table.inner)
            .unwrap()
            .active_catalog()
            .unwrap()
            .layout
    };
    let initial = epoch();
    c.edit("score", 1, 111).await;
    c.maintain().await;
    c.empty().await;
    let life = c.f.table.maintenance_sample().compaction.lifecycle;
    assert_eq!(
        (
            life.selected,
            life.builds,
            life.publications,
            life.index_pause_count,
            life.moved_rows
        ),
        (0, 0, 0, 0, 0)
    );
    assert_eq!(epoch(), initial);
    assert_eq!(
        (life.ordinal_builds_completed, life.ordinal_publications),
        (1, 1)
    );
    assert!(!crate::write::compaction::needs_check(&c.f.table.inner));
    // A simultaneous purge wins. The ordinal job must not publish first.
    c.edit("b0", 0, 32).await;
    let keys = RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from_iter_values(64..128)) as ArrayRef,
    )])
    .unwrap();
    let t = &c.f.table;
    let cut = t
        .delete(crate::api::Delete {
            keys,
            timeout: None,
        })
        .await
        .unwrap();
    t.await_indexed(cut.commit_point()).await.unwrap();
    checkpoint(t).await;
    let ready = t.request_compaction().unwrap().wait().await.unwrap();
    assert!(ready.compaction.is_some());
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    let next = t.maintenance_sample().compaction.lifecycle;
    assert_eq!((next.ordinal_publications, next.publications), (1, 1));
    c.empty().await;
    c.close().await;
}
#[tokio::test(start_paused = true)]
async fn m9_stage2_quiet_mixed_history_converges() {
    let c = Case::with_config(128, |cfg| {
        cfg.compaction.quiet_after = std::time::Duration::from_nanos(1);
        cfg.gc.enabled = true;
        cfg.analytics_write.jobs = 3;
    })
    .await;
    for i in 0..7 {
        c.edit(&format!("b{i}"), i, 1).await;
    }
    assert_eq!(c.file().patches().objects().count(), 7);
    let t = &c.f.table;
    for ids in [
        [200, 202],
        [201, 203],
        [300, 301],
        [400, 401],
        [500, 501],
        [500, 501],
    ] {
        let mut columns = vec![
            (
                "id".into(),
                Arc::new(Int64Array::from(ids.to_vec())) as ArrayRef,
            ),
            (
                "score".into(),
                Arc::new(Int64Array::from(vec![0; 2])) as ArrayRef,
            ),
            (
                "label".into(),
                Arc::new(StringArray::from(vec!["old"; 2])) as ArrayRef,
            ),
            (
                "value".into(),
                encoded_json(&[Some(json!({"a":1})), Some(json!({"a":1}))]),
            ),
        ];
        for i in 0..8 {
            columns.push((
                format!("b{i}"),
                Arc::new(BooleanArray::from(vec![false; 2])),
            ));
        }
        let result = t.put(Put::new(Case::batch(columns))).await.unwrap();
        t.await_indexed(result.commit_point()).await.unwrap();
        checkpoint(t).await;
    }
    let files = || {
        t.read_view()
            .unwrap()
            .directories()
            .unwrap()
            .files
            .as_ref()
            .unwrap()
            .files()
            .unwrap()
    };
    let old = t.read_view().unwrap();
    let before = files();
    let dead = before
        .iter()
        .find(|f| f.deleted().cardinality() == f.data().row_count())
        .unwrap();
    let retired = [dead.data().data(), dead.data().metadata()]
        .map(|object| crate::object_store::ObjectKey::new(object.key()).unwrap());
    let collect = || {
        t.collect_garbage(
            c.store.clone(),
            Arc::new(crate::write::analytics_checkpoint_tests::gc_tests::CachedGraph),
        )
    };
    let mut prior = before;
    for expected in ["DeadRows", "OrdinalMaintenance", "Overlap", "SmallFiles"] {
        let ready = t.request_compaction().unwrap().wait().await.unwrap();
        assert!(ready.publication.is_some(), "{expected}");
        let sample = t.maintenance_sample().compaction;
        assert_eq!(
            sample.lifecycle.jobs().next_back().unwrap().reason,
            expected
        );
        t.publish_checkpoint().unwrap().wait().await.unwrap();
        t.discard_local_checkpoint().await.unwrap();
        let next = files();
        let endpoints = prior.iter().chain(&next).flat_map(|f| {
            let (a, b) = f.data().cluster_bounds();
            [a, b]
        });
        for point in endpoints {
            let excess = |files: &[crate::format::FileState]| {
                files
                    .iter()
                    .filter(|f| {
                        let (a, b) = f.data().cluster_bounds();
                        f.deleted().cardinality() < f.data().row_count() && a <= point && point <= b
                    })
                    .count()
                    .saturating_sub(1)
            };
            assert!(excess(&next) <= excess(&prior));
        }
        if expected == "OrdinalMaintenance" {
            assert!(next.iter().all(|f| f.patches().objects().count() <= 6));
        }
        prior = next;
    }
    c.empty().await;
    assert_eq!(prior.len(), 1);
    assert_eq!(prior[0].data().row_count(), 138);
    assert!(
        crate::write::compaction::lock(&t.inner)
            .unwrap()
            .exhausted()
    );
    assert!(!crate::write::compaction::needs_check(&t.inner));
    collect().await.unwrap();
    assert!(
        retired
            .iter()
            .all(|key| c.store.objects.lock().unwrap().contains_key(key))
    );
    drop(old);
    for _ in 0..8 {
        collect().await.unwrap();
        if retired
            .iter()
            .all(|key| !c.store.objects.lock().unwrap().contains_key(key))
        {
            break;
        }
    }
    assert!(
        retired
            .iter()
            .all(|key| !c.store.objects.lock().unwrap().contains_key(key))
    );
    c.close().await;
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_quiet_purges_one_retained_row() {
    let c = Case::with_config(128, |cfg| {
        cfg.compaction.quiet_after = std::time::Duration::from_nanos(1);
        cfg.compaction.deleted_percent = 50;
    })
    .await;
    let t = &c.f.table;
    let keys =
        RecordBatch::try_from_iter([("id", Arc::new(Int64Array::from(vec![64])) as ArrayRef)])
            .unwrap();
    let deleted = t.delete(crate::api::Delete::new(keys)).await.unwrap();
    t.await_indexed(deleted.commit_point()).await.unwrap();
    checkpoint(t).await;
    assert_eq!(c.file().deleted().cardinality(), 1);
    // The maintenance executor has its own clock. Hold foreground demand
    // across the first check and release it before the quiet check.
    let advancing = t.inner.service.pressure.checkpoint();
    c.empty().await;
    drop(advancing);
    let ready = t.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(ready.compaction.unwrap().removed_dead_rows, 1);
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    assert_eq!(c.file().data().row_count(), 127);
    assert_eq!(c.file().deleted().cardinality(), 0);
    c.close().await;
}

#[tokio::test(start_paused = true)]
async fn m9_stage2_last_file_attachment_retirement() {
    let c = Case::with_config(128, |cfg| {
        cfg.gc.enabled = true;
        cfg.analytics_write.jobs = 3;
    })
    .await;
    c.edit("b0", 0, 1).await;
    let t = &c.f.table;
    let pin = t.read_view().unwrap();
    let snapshot = pin.directories().unwrap().files.as_ref().unwrap();
    let file = c.file();
    let pos = snapshot.directory.position(file.data().file_id()).unwrap();
    let entry = snapshot.directory.shards[pos.shard]
        .shard
        .entry(&snapshot.layout, pos.row, usize::MAX)
        .unwrap();
    assert_eq!(file.patches().objects().count(), 1);
    let keys: Vec<_> = [file.data().data(), file.data().metadata(), &entry.sparse]
        .into_iter()
        .chain(entry.blooms.values())
        .chain(file.patches().objects())
        .map(|object| crate::object_store::ObjectKey::new(object.key()).unwrap())
        .collect();
    let deleted = t
        .delete(crate::api::Delete::new(
            RecordBatch::try_from_iter([(
                "id",
                Arc::new(Int64Array::from_iter_values(0..128)) as ArrayRef,
            )])
            .unwrap(),
        ))
        .await
        .unwrap();
    t.await_indexed(deleted.commit_point()).await.unwrap();
    checkpoint(t).await;
    assert_eq!(c.file().deleted().cardinality(), 128);
    let ready = t.request_compaction().unwrap().wait().await.unwrap();
    assert_eq!(ready.compaction.unwrap().output_files, 0);
    t.publish_checkpoint().unwrap().wait().await.unwrap();
    t.discard_local_checkpoint().await.unwrap();
    let current = t.read_view().unwrap();
    assert!(
        current
            .directories()
            .unwrap()
            .files
            .as_ref()
            .is_none_or(|files| files.files().unwrap().is_empty())
    );
    drop(current);
    let retained = || {
        let objects = c.store.objects.lock().unwrap();
        keys.iter().filter(|key| objects.contains_key(*key)).count()
    };
    let collect = || {
        t.collect_garbage(
            c.store.clone(),
            Arc::new(crate::write::analytics_checkpoint_tests::gc_tests::CachedGraph),
        )
    };
    collect().await.unwrap();
    assert_eq!(retained(), keys.len());
    drop(pin);
    for _ in 0..8 {
        collect().await.unwrap();
        if retained() == 0 {
            break;
        }
    }
    assert_eq!(retained(), 0);
    c.close().await;
}
