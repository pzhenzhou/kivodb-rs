//! The miss token spans SQL binding. Eviction and invalidation may intervene.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use datafusion::catalog::TableProvider;
use datafusion::prelude::SessionContext;

use super::{ENTRIES, Lookup, Miss, PlanCache, PlanningWork, SQL_BYTES, Template};
use crate::catalog::TableSpec;
use crate::common::config::SchemaLimits;
use crate::common::identity::TableHistory;
use crate::common::schema::TableDef;
use crate::domain::error::EngineError;
use crate::query::exec::KivoTable;
use crate::storage::relation;

const CAPACITY: usize = 2 << 20;

fn definition(kind: &str) -> TableDef {
    history(kind, "1")
}

fn history(kind: &str, epoch: &str) -> TableDef {
    let spec: TableSpec = serde_json::from_value(serde_json::json!({
        "name":"events","columns":{"id":{"type":kind}},"keys":{"pk":["id"]},"primary_key":"pk"
    }))
    .unwrap();
    spec.compile(
        TableHistory {
            table_id: "events".into(),
            history_id: epoch.into(),
        },
        &SchemaLimits::default(),
    )
    .unwrap()
}

fn miss(cache: &PlanCache, table: &TableDef, sql: &str) -> Miss {
    let Lookup::Miss(miss) = cache.lookup(table, sql).unwrap() else {
        panic!("expected miss for {sql}")
    };
    miss
}

async fn template(sql: &str, table: &TableDef) -> Option<Template> {
    let ctx = SessionContext::new();
    let provider: Arc<dyn TableProvider> =
        Arc::new(KivoTable::unbound(relation::table_schema(table)));
    ctx.register_table("events", provider.clone()).unwrap();
    let plan = ctx.sql(sql).await.unwrap().into_unoptimized_plan();
    Template::new(
        &plan,
        provider,
        &plan.get_parameter_names().unwrap(),
        sql.len(),
        CAPACITY,
    )
    .unwrap()
}

const SQL: &str = "SELECT id FROM events WHERE id = $1";

#[tokio::test]
async fn m9_plan_cache_lru_caps_generation_and_schema() {
    let table = definition("int64");
    let cache = PlanCache::new(CAPACITY);
    let store = cache.store.as_ref().unwrap();
    for i in 0..ENTRIES {
        let sql = format!("{SQL} /* {i} */");
        cache
            .insert(
                miss(&cache, &table, &sql),
                template(&sql, &table).await.unwrap(),
                &|| Ok(()),
            )
            .unwrap();
    }
    assert_eq!(store.cache.entries(), ENTRIES);
    assert!(matches!(
        cache.lookup(&table, &format!("{SQL} /* 0 */")).unwrap(),
        Lookup::Hit(_)
    ));
    cache
        .insert(
            miss(&cache, &table, SQL),
            template(SQL, &table).await.unwrap(),
            &|| Ok(()),
        )
        .unwrap();
    assert_eq!(store.cache.entries(), ENTRIES);
    let _ = miss(&cache, &table, &format!("{SQL} /* 1 */"));
    let _ = miss(&cache, &definition("int32"), SQL);
    assert!(matches!(
        cache.lookup(&table, &format!("{SQL} /* 0 */")).unwrap(),
        Lookup::Hit(_)
    ));
    let late = miss(&cache, &table, &format!("{SQL} /* late */"));
    let old = template(SQL, &table).await.unwrap();
    std::thread::scope(|scope| {
        scope
            .spawn(|| cache.stop_table(table.identity()))
            .join()
            .unwrap()
    });
    cache.insert(late, old, &|| Ok(())).unwrap();
    assert_eq!(store.cache.entries(), 0);
    let err = cache
        .insert(
            miss(&cache, &table, SQL),
            template(SQL, &table).await.unwrap(),
            &|| Err(EngineError::Cancelled),
        )
        .unwrap_err();
    assert!(matches!(err, EngineError::Cancelled));
    assert_eq!(store.cache.entries(), 0);
    assert_eq!(store.used.load(Ordering::Acquire), 0);
    assert!(matches!(
        cache
            .lookup(&table, &format!("{SQL}{}", " ".repeat(SQL_BYTES)))
            .unwrap(),
        Lookup::Bypass
    ));
}

#[tokio::test]
async fn m9_plan_cache_weight_includes_evicted_borrower() {
    let table = definition("int64");
    let cache = PlanCache::new(CAPACITY);
    let store = cache.store.as_ref().unwrap();
    let large = || async {
        let mut value = template(SQL, &table).await.unwrap();
        value.weight = CAPACITY / 2;
        value
    };
    cache
        .insert(miss(&cache, &table, SQL), large().await, &|| Ok(()))
        .unwrap();
    let Lookup::Hit(borrow) = cache.lookup(&table, SQL).unwrap() else {
        panic!("missing borrower")
    };
    let charged = store.used.load(Ordering::Acquire);
    let Lookup::Hit(another_borrow) = cache.lookup(&table, SQL).unwrap() else {
        panic!("missing second borrower")
    };
    assert_eq!(store.used.load(Ordering::Acquire), charged);
    let second = format!("{SQL} ");
    cache
        .insert(miss(&cache, &table, &second), large().await, &|| Ok(()))
        .unwrap();
    assert_eq!(store.cache.entries(), 0);
    assert!((CAPACITY / 2..=CAPACITY).contains(&store.used.load(Ordering::Acquire)));
    drop(borrow);
    assert_eq!(store.used.load(Ordering::Acquire), charged);
    drop(another_borrow);
    assert_eq!(store.used.load(Ordering::Acquire), 0);
    cache
        .insert(miss(&cache, &table, &second), large().await, &|| Ok(()))
        .unwrap();
    assert_eq!(store.cache.entries(), 1);
}

#[tokio::test]
async fn m9_plan_cache_complexity_and_eligibility() {
    let table = definition("int64");
    let sql = format!(
        "SELECT id FROM events WHERE id IN ($1,{})",
        (0..256)
            .map(|n| n.to_string())
            .collect::<Vec<_>>()
            .join(",")
    );
    assert!(template(&sql, &table).await.is_none());
    for sql in [
        "SELECT random(), id FROM events WHERE id=$1",
        "SELECT now() FROM events WHERE id=$1",
        "SELECT id FROM events WHERE id IN (SELECT id FROM events WHERE id=$1)",
        "SELECT a.id FROM events a JOIN events b ON a.id=b.id WHERE a.id=$1",
        "EXPLAIN SELECT id FROM events WHERE id=$1",
    ] {
        assert!(template(sql, &table).await.is_none(), "{sql}");
    }
}

#[test]
fn disabled_plan_cache_bypasses_lookup() {
    let cache = PlanCache::new(0);
    assert!(cache.store.is_none());
    assert!(matches!(
        cache.lookup(&definition("int64"), SQL).unwrap(),
        Lookup::Bypass
    ));
}

#[test]
fn m9_poisoned_plan_cache_rejects_access() {
    let cache = PlanCache::new(CAPACITY);
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _lock = cache.store.as_ref().unwrap().registry.lock().unwrap();
                    panic!("poison fixture");
                })
                .join()
                .is_err()
        );
    });
    assert!(matches!(
        cache.lookup(&definition("int64"), SQL),
        Err(EngineError::ComponentFailed { .. })
    ));
}

#[tokio::test]
async fn m9_template_survives_session_partition_and_spill_changes() {
    use arrow_array::{ArrayRef, Int64Array};
    use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
    use datafusion::execution::memory_pool::UnboundedMemoryPool;

    use crate::query::exec::session::{self, CacheAccess, PlanningDefaults};

    let table = Arc::new(definition("int64"));
    let cache = PlanCache::new(CAPACITY);
    let store = cache.store.as_ref().unwrap();
    let work = Arc::new(PlanningWork::default());
    let defaults = PlanningDefaults::new(4, 1 << 20, &work).unwrap();
    let sql = "SELECT id,count(*) FROM events WHERE id >= $1 GROUP BY id ORDER BY id";
    let params = [Arc::new(Int64Array::from(vec![1])) as ArrayRef];
    for partitions in [1, 2, 4] {
        for minimum in [1 << 20, 8 << 20] {
            let mut grants = Vec::new();
            for reference in [true, false] {
                work.legacy.store(reference, Ordering::Relaxed);
                let before = work.counts();
                let provider =
                    KivoTable::unbound(relation::table_schema(&table)).with_work(work.clone());
                let mut frame = session::bind(
                    &defaults,
                    Arc::new(provider),
                    &table,
                    sql,
                    &params,
                    Arc::new(UnboundedMemoryPool::default()),
                    session::config(partitions, minimum),
                    Arc::new(
                        DiskManagerBuilder::default()
                            .with_mode(DiskManagerMode::Disabled)
                            .build()
                            .unwrap(),
                    ),
                    Some(CacheAccess {
                        cache: &cache,
                        live: &|| Ok(()),
                    }),
                )
                .await
                .unwrap();
                assert_eq!(frame.state.config().target_partitions(), partitions);
                assert!(
                    frame
                        .state
                        .config_options()
                        .execution
                        .sort_spill_reservation_bytes
                        <= minimum
                );
                grants.push(
                    session::operator_instances(&mut frame, &table)
                        .await
                        .unwrap(),
                );
                let parses = work.counts()[0] - before[0];
                assert_eq!(
                    parses,
                    usize::from(reference || (partitions == 1 && minimum == 1 << 20))
                );
                if !reference && partitions == 4 && minimum == 8 << 20 {
                    cache.stop_table(table.identity());
                    assert_eq!(store.cache.entries(), 0);
                    assert!(store.used.load(Ordering::Acquire) > 0);
                    drop(frame);
                    assert_eq!(store.used.load(Ordering::Acquire), 0);
                }
            }
            assert_eq!(grants[0], grants[1]);
        }
    }
}

#[tokio::test]
async fn m9_same_name_misses_isolate_catalog_grant_and_spill() {
    use std::io::Write;

    use arrow_array::{ArrayRef, Int64Array};
    use datafusion::common::TableReference;
    use datafusion::execution::memory_pool::MemoryConsumer;

    use crate::api::Visibility;
    use crate::common::config::KivoConfig;
    use crate::query::exec::session::{self, CacheAccess, PlanningDefaults};
    use crate::query::memory::GrantedQueryPool;
    use crate::query::memory::spill::Spill;
    use crate::query::tests::{QueryMemory, Registering, Registry};

    let dir = tempfile::tempdir().unwrap();
    let mut config = KivoConfig::default();
    config.wal.dir = dir.path().display().to_string();
    let spill = Spill::open(&config, None).unwrap();
    let registry = Arc::new(Registry::default());
    let memory = QueryMemory::new(&config.query).unwrap();
    let work = Arc::new(PlanningWork::default());
    let defaults = PlanningDefaults::new(2, 1024, &work).unwrap();
    let cache = PlanCache::new(CAPACITY);
    let bind_history = async |epoch: &str| {
        let table = history("int64", epoch);
        let owner = registry
            .register(
                registry.next_id(),
                Registering {
                    table: table.identity().clone(),
                    visibility: Visibility::Indexed,
                    memory: memory.view(epoch.into(), 1 << 20),
                    metrics: Arc::default(),
                },
            )
            .unwrap();
        let pool = Arc::new(GrantedQueryPool::new(owner.clone(), 1024));
        let grant = MemoryConsumer::new("grant").register(owner.memory());
        grant.try_grow(1024).unwrap();
        pool.install(grant);
        session::bind(
            &defaults,
            Arc::new(KivoTable::unbound(relation::table_schema(&table)).with_work(work.clone())),
            &table,
            SQL,
            &[Arc::new(Int64Array::from(vec![1])) as ArrayRef],
            pool,
            session::config(2, 1024),
            spill.for_query(owner).unwrap(),
            Some(CacheAccess {
                cache: &cache,
                live: &|| Ok(()),
            }),
        )
        .await
        .unwrap()
    };
    let (first, second) = tokio::join!(bind_history("one"), bind_history("two"));
    assert_eq!(work.counts()[0], 2);
    assert_eq!(work.table_registrations.load(Ordering::Relaxed), 2);
    assert!(!Arc::ptr_eq(
        first.state.catalog_list(),
        second.state.catalog_list()
    ));
    for frame in [&first, &second] {
        let schema = frame
            .state
            .schema_for_ref(TableReference::bare("events"))
            .unwrap();
        let table = schema.table("events").await.unwrap().unwrap();
        let expected: Arc<dyn TableProvider> = frame.provider.clone();
        assert!(Arc::ptr_eq(&table, &expected));
    }
    let first_task = first.task_context();
    let second_task = second.task_context();
    assert_eq!(first_task.task_id(), None);
    assert_eq!(second_task.task_id(), None);
    assert!(!Arc::ptr_eq(
        first_task.memory_pool(),
        second_task.memory_pool()
    ));
    assert!(!Arc::ptr_eq(
        &first_task.runtime_env().disk_manager,
        &second_task.runtime_env().disk_manager,
    ));
    assert_eq!(registry.list().unwrap().len(), 2);
    let reservation = MemoryConsumer::new("operator").register(first_task.memory_pool());
    reservation.try_grow(1536).unwrap();
    let file = second_task
        .runtime_env()
        .disk_manager
        .create_tmp_file("test")
        .unwrap();
    let mut writer = file.open_writer().unwrap();
    writer.write_all(b"spill").unwrap();
    writer.finish().unwrap();
    drop(writer);
    for entry in registry.list().unwrap() {
        if entry.table.history_id == "one" {
            assert_eq!(entry.memory_bytes, 1536);
            assert_eq!(entry.spill_bytes, 0);
        } else {
            assert_eq!(entry.memory_bytes, 1024);
            assert_eq!(entry.spill_bytes, 5);
        }
    }
    drop(file);
    drop(reservation);
    for entry in registry.list().unwrap() {
        assert_eq!(entry.memory_bytes, 1024);
        assert_eq!(entry.spill_bytes, 0);
    }
}
