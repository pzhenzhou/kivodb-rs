//! Immutable analytics discriminators. WAL and Catalog control codecs stay
//! independent; neither marker authorizes replacing an existing authority.
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::Arc;

use crate::catalog::{CatalogError, MetadataObjects, persistence as io};
use crate::object_store::{ObjectBytes, ObjectError, ReadTarget};
use crate::storage::analytics::{FormatError, StoreRole, check_marker, encode_marker};

const LOCAL: &str = "ANALYTICS.json";
const CATALOG: &str = "rust-analytics-1/catalog/FORMAT.json";

fn format_error(error: FormatError) -> CatalogError {
    match error {
        FormatError::Unsupported(reason) => CatalogError::Unsupported(reason.into()),
        FormatError::ResourceExhausted(_) => CatalogError::ResourceExhausted,
        error => CatalogError::Corruption(error.to_string()),
    }
}
fn local_error(error: std::io::Error) -> CatalogError {
    CatalogError::LocalStorage(Arc::new(error))
}

/// Runs before WAL history recovery or any data/index decoder.
pub(crate) async fn check<O: MetadataObjects>(
    objects: &O,
    directory: String,
    database: String,
    required: bool,
    limits: &io::Limits,
) -> Result<bool, CatalogError> {
    let expected = database.clone();
    let found = tokio::task::spawn_blocking(move || {
        let file = match std::fs::File::open(PathBuf::from(directory).join(LOCAL)) {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(error) => return Err(local_error(error)),
        };
        let mut bytes = Vec::new();
        file.take(4097)
            .read_to_end(&mut bytes)
            .map_err(local_error)?;
        check_marker(&bytes, StoreRole::Local, &expected).map_err(format_error)?;
        Ok(true)
    })
    .await
    .map_err(|e| CatalogError::Lifecycle(e.to_string()))??;
    if !found {
        if required {
            return Err(CatalogError::Unsupported(
                "missing analytics local discriminator".into(),
            ));
        }
        return Ok(false);
    }
    let marker = io::read(
        objects,
        ReadTarget::Latest(io::key(CATALOG)?),
        4096,
        limits,
        limits.deadline(),
    )
    .await
    .map_err(|error| match error {
        CatalogError::Object(ObjectError::NotFound) => {
            CatalogError::Unsupported("missing analytics Catalog discriminator".into())
        }
        error => error,
    })?;
    check_marker(marker.bytes.as_slice(), StoreRole::Catalog, &database).map_err(format_error)?;
    Ok(true)
}

/// The caller already owns a newly initialized WAL directory. Check remote
/// absence before creating either marker. A partial failure requires recovery.
pub(crate) async fn initialize<O: MetadataObjects>(
    objects: &O,
    directory: String,
    database: String,
    limits: &io::Limits,
) -> Result<(), CatalogError> {
    let deadline = limits.deadline();
    for key in [io::CURRENT, CATALOG] {
        match io::read(
            objects,
            ReadTarget::Latest(io::key(key)?),
            64 << 10,
            limits,
            deadline,
        )
        .await
        {
            Err(CatalogError::Object(ObjectError::NotFound)) => {}
            Ok(_) => {
                return Err(CatalogError::Conflict(
                    "analytics initialization would replace authority".into(),
                ));
            }
            Err(error) => return Err(error),
        }
    }
    let local = encode_marker(StoreRole::Local, &database).map_err(format_error)?;
    tokio::task::spawn_blocking(move || {
        let directory = PathBuf::from(directory);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(directory.join(LOCAL))
            .map_err(local_error)?;
        file.write_all(&local).map_err(local_error)?;
        file.sync_all().map_err(local_error)?;
        std::fs::File::open(directory)
            .and_then(|f| f.sync_all())
            .map_err(local_error)
    })
    .await
    .map_err(|e| CatalogError::Lifecycle(e.to_string()))??;
    let marker = encode_marker(StoreRole::Catalog, &database).map_err(format_error)?;
    io::immutable(
        objects,
        io::key(CATALOG)?,
        ObjectBytes::new(marker, 4096)?,
        limits,
        deadline,
    )
    .await?;
    Ok(())
}
