use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Condvar, Mutex};

use tokio::{task, time};

use super::*;
use crate::api::{Put, ServiceLifecycle};
use crate::common::config::{KivoConfig, SchemaLimits};
use crate::wal::{TableHistory, WalStore};

pub(in crate::write) fn handoff_lease(
    table: &WriteTable,
    bytes: u64,
    phase: &'static str,
) -> crate::resources::Lease {
    let svc = &table.inner.service;
    svc.resources
        .reserve(
            &mut svc.resources.lock(),
            vec![crate::resources::Claim::global(
                "index handoff",
                bytes,
                svc.config.write.index_handoff_pool_bytes,
            )],
            phase,
        )
        .unwrap()
}

#[derive(Default)]
pub(in crate::write) struct Hooks {
    pub(in crate::write) group: crate::write::group_commit_hooks::GroupHook,
    pub(in crate::write) accepted_at_drain: AtomicU64,
    pub(in crate::write) prepare: Mutex<(bool, bool, bool)>,
    pub(super) changed: Condvar,
    pub prepared: AtomicUsize,
    pub(in crate::write) next_ingest: crate::runtime::probe::Pause,
    pub(in crate::write) pause_ingest: AtomicBool,
    pub(in crate::write) ingest_entered: AtomicBool,
    pub(super) resume: Notify,
    pub(in crate::write) mutation_credit: Mutex<Option<[u64; 4]>>,
    /// Counts for the most recent synchronous head materialization.
    pub(in crate::write) mutation_work: Mutex<Option<MutationWork>>,
    pub(in crate::write) pause_mutation_lookup: AtomicBool,
    pub(in crate::write) mutation_lookup_entered: AtomicBool,
    pub(in crate::write) mutation_lookup_resume: Notify,
}
#[derive(Debug, Default, PartialEq)]
pub(in crate::write) struct MutationWork {
    pub(in crate::write) validations: usize,
    pub(in crate::write) conversions: usize,
    pub(in crate::write) tuples: usize,
}

impl Hooks {
    pub(in crate::write) fn measure_mutation<T>(&self, run: impl FnOnce() -> T) -> T {
        use crate::storage::batch_validation_probe as probe;
        let before = probe::conversions();
        let ((result, keys), validations) =
            probe::measure(|| crate::domain::key::work::measure(run));
        *self.mutation_work.lock().unwrap() = Some(MutationWork {
            validations,
            conversions: probe::conversions() - before,
            tuples: keys.tuple,
        });
        result
    }

    pub fn before_prepare(&self, b: &RecordBatch) {
        if b.column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .is_none_or(|a| a.value(0) != -1)
        {
            return;
        }
        let mut s = self.prepare.lock().unwrap();
        if !s.0 {
            return;
        }
        s.0 = false;
        s.1 = true;
        self.changed.notify_all();
        let (s, t) = self
            .changed
            .wait_timeout_while(s, Duration::from_secs(10), |s| !s.2)
            .unwrap();
        assert!(!t.timed_out() && s.2);
    }

    pub async fn before_ingest(&self) {
        self.next_ingest.wait().await;
        if self.pause_ingest.load(Ordering::Acquire) {
            self.ingest_entered.store(true, Ordering::Release);
            while self.pause_ingest.load(Ordering::Acquire) {
                self.resume.notified().await;
            }
        }
    }

    pub async fn after_mutation_lookup(&self) {
        if self.pause_mutation_lookup.swap(false, Ordering::AcqRel) {
            let notified = self.mutation_lookup_resume.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            self.mutation_lookup_entered.store(true, Ordering::Release);
            notified.await;
        }
    }

    pub(in crate::write) fn release(&self) {
        self.prepare.lock().unwrap().2 = true;
        self.changed.notify_all();
        self.pause_ingest.store(false, Ordering::Release);
        self.resume.notify_one();
        self.pause_mutation_lookup.store(false, Ordering::Release);
        self.mutation_lookup_resume.notify_waiters();
    }
}
pub(in crate::write) fn config(dir: &tempfile::TempDir) -> KivoConfig {
    let mut c = KivoConfig::default();
    c.wal.dir = dir.path().join("wal").to_string_lossy().into_owned();
    c.checkpoint.directory = dir.path().join("checkpoint").to_string_lossy().into_owned();
    c.dynamic.max_input_bytes = 1 << 20;
    c.dynamic.max_output_bytes = 1 << 20;
    c.write.accepted_bytes = 512 << 20;
    c.wal.max_buffer_bytes = 512 << 20;
    c
}
pub(in crate::write) fn definition(name: &str) -> Arc<TableDef> {
    let spec:crate::catalog::TableSpec=serde_json::from_value(serde_json::json!({"name":name,"columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"nullable":true}})).unwrap();
    Arc::new(
        spec.compile(
            TableHistory {
                table_id: name.into(),
                history_id: format!("{name}-history"),
            },
            &SchemaLimits::default(),
        )
        .unwrap(),
    )
}
pub(in crate::write) fn batch(ids: Vec<i64>) -> Put {
    let strings = ids.iter().map(|i| format!("value-{i}")).collect::<Vec<_>>();
    Put {
        records: RecordBatch::try_new(
            Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("value", DataType::Utf8, true),
            ])),
            vec![
                Arc::new(Int64Array::from(ids)),
                Arc::new(StringArray::from(strings)),
            ],
        )
        .unwrap(),
        timeout: None,
    }
}
pub(in crate::write) async fn fixture(
    c: &KivoConfig,
    names: &[&str],
) -> (Arc<WalStore>, Arc<WriteService>, Vec<WriteTable>) {
    fixture_with_ids(
        c,
        names,
        Arc::new(operation_id::TimeOrderedIds::new().unwrap()),
    )
    .await
}
pub(super) async fn fixture_with_ids(
    c: &KivoConfig,
    names: &[&str],
    ids: Arc<dyn operation_id::OperationIds>,
) -> (Arc<WalStore>, Arc<WriteService>, Vec<WriteTable>) {
    let config = c.wal.clone();
    let store = Arc::new(
        task::spawn_blocking(move || WalStore::initialize(config, "test".into()).unwrap())
            .await
            .unwrap(),
    );
    let service = WriteService::new_with_ids(store.clone(), c, ids).unwrap();
    let mut tables = Vec::new();
    for name in names {
        let def = definition(name);
        let initial = SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(def.as_ref()).unwrap(),
        };
        service
            .wal
            .create_history(def.identity().clone(), initial)
            .await
            .unwrap();
        let table = WriteTable::prepared(def, service.clone());
        table.activate().unwrap();
        tables.push(table);
    }
    (store, service, tables)
}
pub(in crate::write) async fn until(mut predicate: impl FnMut() -> bool) {
    time::timeout(Duration::from_secs(10), async {
        while !predicate() {
            time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}
pub(in crate::write) async fn close(service: &WriteService, tables: &[WriteTable]) {
    for table in tables {
        table.close().await.unwrap();
    }
    service.wal.close().await.unwrap();
}
