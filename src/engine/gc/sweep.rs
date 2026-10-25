//! Lexical discovery progress. Persistence and deletion remain owner operations.
use crate::api::EngineError;
use crate::checkpoint;
use crate::object_store::ObjectPage;
use crate::storage::analytics::page::gc_sweep::{SweepRecord, SweepState};

/// Propose a cursor after admitting a contiguous prefix of one LIST response.
/// The response must come from a request using this record's prefix and key.
/// The caller must commit this value and the admitted work in the same snapshot.
/// `admitted` includes objects already represented by durable work or safely
/// classified under the collector's protection rules. It never authorizes DELETE.
pub fn advance(
    record: &SweepRecord,
    page: &ObjectPage,
    admitted: usize,
) -> Result<SweepRecord, EngineError> {
    if record.state != SweepState::Scanning || admitted > page.objects.len() {
        return Err(EngineError::InvalidInput {
            reason: "GC sweep state or admitted count".into(),
        });
    }
    let mut previous = record.after_key.as_ref();
    if previous.is_some_and(|key| !record.prefix.contains(key)) {
        return Err(checkpoint::corrupt("GC sweep cursor scope"));
    }
    for object in &page.objects {
        if !record.prefix.contains(&object.key)
            || previous.is_some_and(|key| key.as_str() >= object.key.as_str())
        {
            return Err(checkpoint::corrupt("GC sweep response scope or order"));
        }
        previous = Some(&object.key);
    }
    if let Some(after) = &page.after
        && page
            .objects
            .last()
            .is_none_or(|object| &object.key != after)
    {
        return Err(checkpoint::corrupt("GC sweep response continuation"));
    }
    let mut next = record.clone();
    if admitted > 0 {
        next.after_key = Some(page.objects[admitted - 1].key.clone());
    }
    if admitted == page.objects.len() && page.after.is_none() {
        next.state = SweepState::Complete;
    }
    if admitted > 0 || next.state == SweepState::Complete {
        next.attempts = 0;
        next.retry_at_ms = 0;
        next.error_code = 0;
    }
    Ok(next)
}

#[cfg(test)]
mod tests;
