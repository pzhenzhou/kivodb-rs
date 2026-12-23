//! Read PK leaves through the query cache before selecting visible base rows.
#[cfg(test)]
use std::collections::HashMap;
#[cfg(test)]
use std::sync::{Mutex, OnceLock};

use arrow_array::{Array, StructArray};
use datafusion::execution::memory_pool::MemoryReservation;
use futures_util::StreamExt;
use tokio::task;
use vortex::array::VortexSessionExecute;
use vortex::arrow::ArrowSessionExt;
use vortex::file::VortexFile;
use vortex::session::VortexSession;

use crate::domain::error::EngineError;
use crate::domain::failure;
use crate::domain::key::{KeyCodec, KeyError};
use crate::query::error;
use crate::query::registry::Registration;
use crate::query::snapshot::{FileVisibility, Hidden};
use crate::storage::pk_columns;

#[cfg(test)]
fn calls_map() -> &'static Mutex<HashMap<crate::common::identity::TableHistory, u64>> {
    static CALLS: OnceLock<Mutex<HashMap<crate::common::identity::TableHistory, u64>>> =
        OnceLock::new();
    CALLS.get_or_init(|| Mutex::new(HashMap::new()))
}

#[cfg(test)]
pub(crate) fn reset_test_calls(identity: &crate::common::identity::TableHistory) {
    calls_map().lock().unwrap().remove(identity);
}

#[cfg(test)]
pub(crate) fn test_calls(identity: &crate::common::identity::TableHistory) -> u64 {
    calls_map()
        .lock()
        .unwrap()
        .get(identity)
        .copied()
        .unwrap_or(0)
}

/// Covered ordinals are ascending and charged until selection is complete.
pub(super) async fn ordinals(
    opened: &VortexFile,
    session: &VortexSession,
    visibility: &FileVisibility,
    hidden: &Hidden,
    registration: &Registration,
    charge: &MemoryReservation,
) -> Result<Vec<u64>, EngineError> {
    #[cfg(test)]
    {
        *calls_map()
            .lock()
            .unwrap()
            .entry(visibility.schema.identity().clone())
            .or_insert(0) += 1;
    }
    if registration.is_cancelled() {
        return Err(EngineError::Cancelled);
    }
    let directories = visibility
        .directories
        .as_ref()
        .ok_or_else(|| failure::corrupt("a base file without a directory capture"))?;
    let definition = &visibility.schema;
    let layout = directories.format.layout();
    let rows = visibility.file().data().row_count();
    let (projection, target) =
        pk_columns::projection(opened.dtype(), definition, layout, /* stamps= */ false)?;
    let mut batches = opened
        .scan()
        .map_err(error::from_vortex)?
        .with_projection(projection)
        .into_array_stream()
        .map_err(error::from_vortex)?;
    let codec = KeyCodec::new(definition.limits());
    let mut covered = Vec::new();
    let mut offset = 0_u64;
    while let Some(batch) = batches.next().await {
        if registration.is_cancelled() {
            return Err(EngineError::Cancelled);
        }
        let arrow = session
            .arrow()
            .execute_arrow(
                batch.map_err(error::from_vortex)?,
                Some(&target),
                &mut session.create_execution_ctx(),
            )
            .map_err(error::from_vortex)?;
        let root = arrow
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or_else(|| failure::corrupt("PK projection root"))?;
        let end = offset
            .checked_add(root.len() as u64)
            .filter(|end| *end <= rows)
            .ok_or_else(|| failure::corrupt("PK pre-read row domain"))?;
        if root.null_count() != 0 {
            return Err(failure::corrupt("PK projection validity"));
        }
        let batch_charge = charge.new_empty();
        batch_charge
            .try_grow(root.get_array_memory_size())
            .map_err(|_| memory_error())?;
        for column in root.columns() {
            column.to_data().validate_full().map_err(failure::corrupt)?;
        }
        let keys = codec
            .bind_projected_primary(definition, layout, root.columns(), root.len())
            .map_err(key_error)?;
        for row in 0..root.len() {
            if row % 256 == 0 {
                if registration.is_cancelled() {
                    return Err(EngineError::Cancelled);
                }
                task::yield_now().await;
            }
            if hidden.covers(&keys.logical_primary_at(row).map_err(key_error)?) {
                if covered.len() == covered.capacity() {
                    let capacity = covered.capacity().saturating_mul(2).max(32);
                    let capacity = capacity.min(usize::try_from(rows).map_err(|_| memory_error())?);
                    let growth = capacity - covered.capacity();
                    charge
                        .try_grow(
                            growth
                                .checked_mul(size_of::<u64>())
                                .ok_or_else(memory_error)?,
                        )
                        .map_err(|_| memory_error())?;
                    covered.reserve_exact(growth);
                }
                covered.push(offset + row as u64);
            }
        }
        offset = end;
    }
    if offset != rows {
        return Err(failure::corrupt("PK pre-read row domain"));
    }
    Ok(covered)
}

fn memory_error() -> EngineError {
    EngineError::ResourceExhausted {
        resource: "query memory",
    }
}

fn key_error(error: KeyError) -> EngineError {
    match error {
        KeyError::ResourceExhausted { .. } => memory_error(),
        KeyError::Unsupported(_) => EngineError::Unsupported {
            operation: "PK column type",
        },
        other => failure::corrupt(other),
    }
}
