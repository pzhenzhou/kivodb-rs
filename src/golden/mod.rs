//! Public write, read and recovery contracts checked against revision-indexed model states.
mod admission_tests;
mod continuous;
mod crash;
mod fixture_tests;
mod model;
mod oracle;
mod queries;
mod report;
mod stages;

use tempfile::TempDir;

use crate::api::QueryableTracker;
use crate::catalog::{CreateOptions, MetadataObjects, TableSpec};
use crate::common::config::KivoConfig;
use crate::database::Database;
use crate::write::{WriteTable, publication_tests};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Table {
    Telemetry,
    Ledger,
    Readings,
    DynTypes,
    StaticCols,
}
impl Table {
    fn name(self) -> &'static str {
        match self {
            Self::Telemetry => "telemetry",
            Self::Ledger => "ledger",
            Self::Readings => "readings",
            Self::DynTypes => "dyn_types",
            Self::StaticCols => "static_cols",
        }
    }

    fn keys(self) -> &'static [&'static str] {
        match self {
            Self::Telemetry => &["tenant", "device", "ts"],
            Self::Ledger => &["account", "at", "seq"],
            Self::Readings | Self::DynTypes | Self::StaticCols => &["id"],
        }
    }
}
fn config(dir: &TempDir, profile: &str) -> KivoConfig {
    let mut c = publication_tests::configured(dir);
    c.compaction.deleted_percent = 1;
    c.write.maintenance_bytes += c.compaction.memory_bytes;
    c.checkpoint.interval = std::time::Duration::ZERO;
    if profile == "shredded" {
        c.analytics_write.shred_max_fields = 6;
        c.analytics_write.shred_min_percent = 1;
        c.analytics_write.shred_max_depth = 3;
    }
    c
}
async fn checkpoint(t: &WriteTable) -> Result<()> {
    t.await_queryable(t.progress()?.ingested()).await?;
    t.request_checkpoint()?.wait().await?;
    t.publish_checkpoint()?.wait().await?;
    t.discard_local_checkpoint().await?;
    Ok(())
}
async fn create<O: MetadataObjects>(db: &Database<O>, name: Table) -> Result<WriteTable> {
    let spec: TableSpec = serde_json::from_str(spec(name))?;
    let receipt = db
        .catalog()
        .create_table(
            spec,
            CreateOptions {
                operation_id: format!("create-{}", name.name()),
                if_not_exists: false,
            },
        )
        .await?;
    Ok(db.writer(&receipt.identity)?)
}
fn seeds() -> Vec<u64> {
    std::env::var("KIVODB_GOLDEN_SEED")
        .map(|v| vec![v.parse().expect("decimal seed")])
        .unwrap_or_else(|_| vec![17, 101, 65537])
}
fn spec(name: Table) -> &'static str {
    match name {
        Table::Telemetry => {
            r#"{"name":"telemetry",
 "columns":{"tenant":{"type":"utf8"},"device":{"type":"utf8"},"ts":{"type":"int64"},"site":{"type":"utf8"}},
 "keys":{"pk":["tenant","device","ts"],"part":["tenant"],"by_site":["site"]},
 "primary_key":"pk","partition_key":"part","value":{"mode":"dynamic","nullable":true}}"#
        }
        Table::Ledger => {
            r#"{"name":"ledger",
 "columns":{"account":{"type":"binary"},"at":{"type":"timestamp_us_utc"},"seq":{"type":"int32"},
            "amount":{"type":"decimal","precision":12,"scale":2},"flag":{"type":"bool"}},
 "keys":{"pk":["account","at","seq"],"by_time":["at","seq"],"by_amount":["amount"],"by_flag":["flag"]},
 "primary_key":"pk","sort_key":"by_time","value":{"mode":"dynamic","nullable":true}}"#
        }
        Table::StaticCols => {
            r#"{"name":"static_cols",
 "columns":{"id":{"type":"int64"},"price":{"type":"decimal","precision":12,"scale":2,"nullable":true},
            "score":{"type":"float64","nullable":true},"note":{"type":"utf8","nullable":true},
            "loc":{"type":"struct","nullable":true,"fields":{"lat":{"type":"float64"},"zone":{"type":"utf8","nullable":true}}},
            "tags":{"type":"list","nullable":true,"element":{"type":"utf8","nullable":true}},
            "doc":{"type":"json","nullable":true}},
 "keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}}"#
        }
        Table::DynTypes => {
            r#"{"name":"dyn_types","columns":{"id":{"type":"int64"}},"keys":{"pk":["id"]},"primary_key":"pk","value":{"mode":"dynamic","nullable":true}}"#
        }
        Table::Readings => {
            r#"{"name":"readings",
 "columns":{"id":{"type":"int64"},"b":{"type":"bool"},"i32":{"type":"int32"},
            "u64":{"type":"uint64"},"dec":{"type":"decimal","precision":18,"scale":4},
            "at":{"type":"timestamp_us_utc"},"raw":{"type":"binary"},
            "name":{"type":"utf8"}},
 "keys":{"pk":["id"],"k_b":["b"],"k_i32":["i32"],"k_u64":["u64"],"k_dec":["dec"],"k_at":["at"],"k_raw":["raw"],"k_name":["name"]},
 "primary_key":"pk",
 "value":{"mode":"nested","nullable":true,"fields":{
   "f64":{"type":"float64","nullable":true},"i64":{"type":"int64","nullable":true},
   "doc":{"type":"json","nullable":true},
   "tags":{"type":"list","nullable":true,"element":{"type":"utf8","nullable":true}},
   "nums":{"type":"list","nullable":true,"element":{"type":"int64"}},
   "loc":{"type":"struct","nullable":true,"fields":{"lat":{"type":"float64"},"zone":{"type":"utf8","nullable":true}}}}}}"#
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires the isolated S3 fixture"]
async fn s3() -> Result<()> {
    use std::sync::Arc;

    use crate::common::config::S3Config;
    use crate::object_store::{S3Credentials, S3Store};
    let addr = std::env::var("KIVODB_E2E_S3_ADDR")?;
    let mut ok = true;
    for seed in seeds() {
        for test in ["L1-telemetry", "anchor"] {
            let c = KivoConfig::default();
            let cfg = S3Config {
                bucket: "kivodb-rs-tests".into(),
                prefix: format!("golden/{}/", uuid::Uuid::new_v4()),
                region: "us-east-1".into(),
                endpoint: format!("http://{addr}"),
                force_path_style: true,
            };
            let store = || -> Result<Arc<S3Store>> {
                Ok(Arc::new(S3Store::new(
                    &cfg,
                    c.objects.clone(),
                    Some(S3Credentials {
                        access_key: "kivodb-rs-dev".into(),
                        secret_key: "local-test-only".into(),
                        token: None,
                    }),
                )?))
            };
            let mut report = report::Report::new(test, "s3", seed);
            report.checkpoint(&format!(
                "fixture bucket={} prefix={}",
                cfg.bucket, cfg.prefix
            ));
            let run = if test == "anchor" {
                stages::anchor(store, "s3", &mut report).await
            } else {
                stages::staged(store, Table::Telemetry, "s3", seed, &mut report).await
            };
            ok &= report.finish(run);
        }
    }
    assert!(
        ok,
        "see s3 reports in KIVODB_GOLDEN_RESULT_DIR or tmp/golden-results"
    );
    Ok(())
}

mod static_column_tests;
mod workload;
mod write_budget_tests;
