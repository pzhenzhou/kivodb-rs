//! Bounded JSON control objects: CURRENT pointers, manifests and receipts.
//!
//! This module owns the byte bounds, the JSON codec and the create-only
//! resolution of control objects. It holds no publication policy: Catalog and
//! the checkpoint owner decide what to write, when to retry a round and how to
//! classify each outcome for their callers.
use std::time::Duration;

use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::time::Instant;

use super::{
    BoundedRead, MetadataObjects, Object, ObjectBytes, ObjectError, ObjectIdentity, ObjectKey,
    ReadTarget, WriteCondition,
};
use crate::common::config::SchemaLimits;
use crate::common::schema;

/// Per-request bounds for control-object I/O. The owner derives them once from
/// its configuration and keeps the operation deadline separately.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ControlBounds {
    /// Maximum requests for one read, or put-then-read resolution rounds for
    /// one create-only write.
    pub attempts: usize,
    /// Maximum duration of one request. The operation deadline still applies.
    pub io_timeout: Duration,
}

/// Outcome of a control-object operation. Codec outcomes are separate from the
/// object-store outcome, so each owner can map them to its own error contract.
#[derive(Clone, Debug, thiserror::Error)]
pub(crate) enum ControlError {
    /// The object store reported this outcome.
    #[error("control object error: {0}")]
    Object(#[from] ObjectError),
    /// The encoded value exceeds its byte bound.
    #[error("control object capacity exhausted")]
    ResourceExhausted,
    /// The value cannot be encoded as JSON.
    #[error("invalid control object: {0}")]
    InvalidInput(String),
    /// The stored bytes do not decode as the expected value.
    #[error("control object corruption: {0}")]
    Corruption(String),
    /// A create-only key holds different bytes.
    #[error("control object conflict: {0}")]
    Conflict(String),
    /// Create-only resolution ended without a confirmed outcome.
    #[error("control object {key} outcome unknown")]
    OutcomeUnknown { key: String },
}

/// Encode `value` as JSON and enforce `max` while serializing, before an
/// oversized value exists in memory.
pub(crate) fn encode<T: Serialize>(value: &T, max: usize) -> Result<ObjectBytes, ControlError> {
    struct Bounded {
        bytes: Vec<u8>,
        max: usize,
        exhausted: bool,
    }
    impl std::io::Write for Bounded {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.max.saturating_sub(self.bytes.len()) {
                self.exhausted = true;
                return Err(std::io::Error::other("metadata capacity exceeded"));
            }
            let required = self.bytes.len() + bytes.len();
            if required > self.bytes.capacity() {
                let capacity = required
                    .max(self.bytes.capacity().saturating_mul(2))
                    .min(self.max);
                if self
                    .bytes
                    .try_reserve_exact(capacity - self.bytes.len())
                    .is_err()
                {
                    self.exhausted = true;
                    return Err(std::io::Error::other("metadata allocation failed"));
                }
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut output = Bounded {
        bytes: Vec::new(),
        max,
        exhausted: false,
    };
    if let Err(error) = serde_json::to_writer(&mut output, value) {
        return Err(if output.exhausted {
            ControlError::ResourceExhausted
        } else {
            ControlError::InvalidInput(error.to_string())
        });
    }
    Ok(ObjectBytes::new(output.bytes, max)?)
}

/// Decode JSON after the schema wire-depth check. `max` bounds the input bytes.
pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8], max: usize) -> Result<T, ControlError> {
    let limits = SchemaLimits {
        max_definition_bytes: max,
        ..SchemaLimits::default()
    };
    schema::decode_json(bytes, &limits).map_err(|e| ControlError::Corruption(e.to_string()))
}

/// Read one object. Only transient failures and request timeouts are retried,
/// within `bounds.attempts` and `deadline`.
pub(crate) async fn read<O: MetadataObjects>(
    objects: &O,
    target: ReadTarget,
    max: usize,
    bounds: &ControlBounds,
    deadline: Instant,
) -> Result<Object, ObjectError> {
    read_bounded(objects, target, max, bounds, deadline)
        .await?
        .into_object()
}

async fn read_bounded<O: MetadataObjects>(
    objects: &O,
    target: ReadTarget,
    max: usize,
    bounds: &ControlBounds,
    deadline: Instant,
) -> Result<BoundedRead, ObjectError> {
    let mut last = ObjectError::Transient("read deadline".into());
    for _ in 0..bounds.attempts {
        if Instant::now() >= deadline {
            break;
        }
        match tokio::time::timeout_at(
            deadline.min(Instant::now() + bounds.io_timeout),
            objects.read_bounded(target.clone(), max),
        )
        .await
        {
            Ok(Ok(object)) => return Ok(object),
            Ok(Err(e @ ObjectError::Transient(_))) => last = e,
            Ok(Err(e)) => return Err(e),
            Err(_) => last = ObjectError::Transient("read deadline".into()),
        }
    }
    Err(last)
}

/// Send one conditional write. A request that may have reached the store after
/// its timeout reports `OutcomeUnknown`, never failure.
pub(crate) async fn put<O: MetadataObjects>(
    objects: &O,
    key: ObjectKey,
    bytes: ObjectBytes,
    condition: WriteCondition,
    bounds: &ControlBounds,
    deadline: Instant,
) -> Result<ObjectIdentity, ObjectError> {
    if Instant::now() >= deadline {
        return Err(ObjectError::OutcomeUnknown("operation deadline".into()));
    }
    tokio::time::timeout_at(
        deadline.min(Instant::now() + bounds.io_timeout),
        objects.put(key, bytes, condition),
    )
    .await
    .map_err(|_| ObjectError::OutcomeUnknown("write deadline".into()))?
}

/// Create-only object resolution may confirm matching bytes. Absence after an
/// unknown write is not a rejection. Never delete a possibly committed artifact.
pub(crate) async fn immutable<O: MetadataObjects>(
    objects: &O,
    key: ObjectKey,
    bytes: ObjectBytes,
    bounds: &ControlBounds,
    deadline: Instant,
) -> Result<ObjectIdentity, ControlError> {
    enum Attempt {
        Initial,
        Uncertain,
        ConfirmOnly,
    }
    let mut attempt = Attempt::Initial;
    for _ in 0..bounds.attempts {
        if !matches!(attempt, Attempt::ConfirmOnly) {
            match put(
                objects,
                key.clone(),
                bytes.clone(),
                WriteCondition::IfAbsent,
                bounds,
                deadline,
            )
            .await
            {
                Ok(id) => return Ok(id),
                Err(ObjectError::OutcomeUnknown(_)) => attempt = Attempt::Uncertain,
                // This write may have committed, but the error does not authorize another PUT.
                Err(ObjectError::Unclassified { writing: true, .. }) => {
                    attempt = Attempt::ConfirmOnly
                }
                Err(ObjectError::PreconditionFailed) => {}
                Err(e) if matches!(attempt, Attempt::Initial) => return Err(e.into()),
                Err(_) => {}
            }
        }
        // Once uncertain, the outer loop owns the remaining confirmation attempts.
        let reads = match attempt {
            Attempt::Initial => *bounds,
            _ => ControlBounds {
                attempts: 1,
                ..*bounds
            },
        };
        match read_bounded(
            objects,
            ReadTarget::Latest(key.clone()),
            bytes.len(),
            &reads,
            deadline,
        )
        .await
        {
            Ok(BoundedRead::Object(object)) if object.bytes.as_slice() == bytes.as_slice() => {
                return Ok(object.identity);
            }
            Ok(_) => {
                return Err(ControlError::Conflict(
                    "immutable object bytes differ".into(),
                ));
            }
            Err(e) if matches!(attempt, Attempt::Initial) => return Err(e.into()),
            Err(_) => {}
        }
    }
    Err(ControlError::OutcomeUnknown {
        key: key.as_str().into(),
    })
}

#[cfg(test)]
mod tests;
