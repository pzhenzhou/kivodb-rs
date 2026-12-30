//! Engine setup shared by the benchmark and its loopback calibration.
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use kivodb::common::config::{KivoConfig, S3Config};
use kivodb::object_store::{S3Credentials, S3Store};
use kivodb::write::WriteTable;

use crate::Result;
use crate::settings::{RunKind, Settings};

pub fn build(
    settings: &Settings,
    local: &Path,
    run_id: &str,
) -> Result<(KivoConfig, Arc<S3Store>)> {
    let mut config = if let Some(path) = &settings.engine_config {
        KivoConfig::load(Some(path))?
    } else {
        KivoConfig::default()
    };
    if settings.run_kind == RunKind::Smoke && settings.engine_config.is_none() {
        let addr = std::env::var("KIVODB_E2E_S3_ADDR").unwrap_or_else(|_| "127.0.0.1:18334".into());
        if !addr.parse::<SocketAddr>()?.ip().is_loopback() {
            return Err("fixture requires a loopback S3 endpoint".into());
        }
        config.s3 = S3Config {
            bucket: "kivodb-rs-tests".into(),
            region: "us-east-1".into(),
            prefix: "bench".into(),
            endpoint: format!("http://{addr}"),
            force_path_style: true,
        };
        config.threads.total = 5;
        config.compaction.enabled = true;
        config.backlog.enabled = true;
        config.write.index_workspace_bytes = 256 << 20;
        config.checkpoint.memory_bytes = 128 << 20;
        config.write.maintenance_bytes = 768 << 20;
        config.analytics_write.shred_max_fields = 16;
        config.analytics_write.shred_min_percent = 5;
    }
    if settings.run_kind == RunKind::Performance
        && (!config.s3.endpoint.is_empty()
            || !config.compaction.enabled
            || !config.backlog.enabled
            || !config.checkpoint.publish)
    {
        return Err(
            "performance needs AWS S3 and enabled publication, backlog and compaction".into(),
        );
    }
    config.s3.prefix = format!(
        "{}{run_id}/",
        if config.s3.prefix.trim_matches('/').is_empty() {
            String::new()
        } else {
            format!("{}/", config.s3.prefix.trim_matches('/'))
        }
    );
    config.wal.dir = local.join("wal").display().to_string();
    config.checkpoint.directory = local.join("checkpoints").display().to_string();
    config.validate()?;
    let store = store(settings, &config)?;
    Ok((config, store))
}

pub fn store(settings: &Settings, config: &KivoConfig) -> Result<Arc<S3Store>> {
    let credentials = (settings.run_kind == RunKind::Smoke && settings.engine_config.is_none())
        .then(|| S3Credentials {
            access_key: "kivodb-rs-dev".into(),
            secret_key: "local-test-only".into(),
            token: None,
        });
    Ok(Arc::new(S3Store::new(
        &config.s3,
        config.objects.clone(),
        credentials,
    )?))
}

pub fn base_vortex_bytes(table: &WriteTable) -> Result<u64> {
    let view = table.read_view()?;
    let files = view
        .directories()
        .and_then(|d| d.files.as_ref())
        .ok_or("missing installed file directory")?
        .files()?;
    Ok(files.iter().map(|f| f.data().data().length()).sum())
}
