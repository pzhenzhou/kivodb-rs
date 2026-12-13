//! Pending mutations reserve one slot each. Q keeps only distinct keys.
//! A public reader keeps bytes alive but never owns live admission slots.
use std::sync::Arc;

use super::lanes::IndexState;
use super::table_core::Table;
use crate::domain::error::EngineError;
use crate::resources::{Claim, Lease};
use crate::write::failed;

pub(super) const KEYS: &str = "suffix keys";

/// Reserve room for a copied map path and tile. A no-match decision
/// needs no file or page storage.
pub(super) fn masks(rows: u64) -> u64 {
    if rows == 0 {
        return 0;
    }
    16384u64.saturating_add(rows.saturating_mul(4096))
}

pub(super) fn claims(table: &Table, rows: u64, recovery: bool) -> Result<[Claim; 2], EngineError> {
    let limits = table.service.config.suffix_limits();
    let id = table.definition.identity();
    if !recovery && rows > limits.global.min(limits.history) {
        return Err(EngineError::ResourceExhausted { resource: KEYS });
    }
    Ok([
        Claim::global(KEYS, rows, if recovery { u64::MAX } else { limits.global }),
        Claim::history(
            KEYS,
            id,
            rows,
            if recovery { u64::MAX } else { limits.history },
        ),
    ])
}

pub(super) fn take(lease: &mut Lease) -> Arc<Lease> {
    Arc::new(lease.take_many(&["Q retained", KEYS]))
}

/// Move credits only after the input check. The caller drops any surplus
/// after releasing TablePublication, since returning credit locks the ledger.
pub(super) fn indexed(
    index: &mut IndexState,
    shrinks: &[(Arc<Lease>, u64)],
    added: u64,
) -> Option<Lease> {
    let keys = shrinks
        .iter()
        .filter(|(lease, _)| lease.amount(KEYS) > 0)
        .map(|(lease, _)| lease.take_many(&[KEYS]))
        .reduce(|mut held, next| {
            held.merge(next);
            held
        })?;
    if added == 0 {
        return Some(keys);
    }
    let excess = keys.amount(KEYS) - added;
    let released = (excess > 0).then(|| keys.split_amount(KEYS, excess));
    match &mut index.indexed_keys {
        Some(held) => held.merge(keys),
        None => index.indexed_keys = Some(keys),
    }
    released
}

/// Split the old view's credits in the same transaction as the view switch.
pub(super) fn installed(index: &mut IndexState, removed: u64) -> Option<Lease> {
    if removed == 0 {
        return None;
    }
    if index.view.roots.primary().is_empty() {
        return index.indexed_keys.take();
    }
    Some(index.indexed_keys.as_mut()?.split_amount(KEYS, removed))
}

pub(super) fn excess(table: &Table) -> bool {
    let limits = table.service.config.suffix_limits();
    let ledger = table.service.resources.lock();
    let local = Claim::history(KEYS, table.definition.identity(), 0, limits.history);
    let global = Claim::global(KEYS, 0, limits.global);
    ledger.get(&global.key).copied().unwrap_or(0) > global.limit
        || ledger.get(&local.key).copied().unwrap_or(0) > local.limit
}

/// A legacy suffix can exceed live limits. Only one history can keep
/// intermediate generations during a stationary recovery drain.
pub(super) fn can_drain(table: &Table) -> Result<bool, EngineError> {
    if !excess(table) {
        return Ok(true);
    }
    let id = table.definition.identity();
    let mut slot = table.service.recovery_drain.lock().map_err(|_| failed())?;
    Ok(slot.get_or_insert_with(|| id.clone()) == id)
}
pub(super) fn release_drain(table: &Table) {
    if let Ok(mut slot) = table.service.recovery_drain.lock()
        && slot.as_ref() == Some(table.definition.identity())
    {
        *slot = None;
    }
}
