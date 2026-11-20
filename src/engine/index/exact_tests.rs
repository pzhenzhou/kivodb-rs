//! BTreeMap contract implementation. It is never a production fallback.
use std::any::Any;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use tokio::task;

use super::EncodedKey;
use super::exact::{
    ExactDirectory, ExactEntries, ExactEntry, ExactLocation, ExactMutation, Generation,
};
use crate::common::identity::{LogIdentity, VersionStamp};
use crate::domain::error::EngineError;
use crate::format::page::FileKey;

pub(crate) struct MemoryExact {
    identity: LogIdentity,
    generation: Generation,
    values: BTreeMap<EncodedKey, ExactLocation>,
    pub(crate) lookups: Arc<AtomicUsize>,
    pub(crate) hold: Option<Arc<LookupHold>>,
}
impl MemoryExact {
    pub(crate) fn empty(identity: LogIdentity, generation: Generation) -> Self {
        Self {
            identity,
            generation,
            values: BTreeMap::new(),
            lookups: Arc::new(AtomicUsize::new(0)),
            hold: None,
        }
    }
}
impl ExactDirectory for MemoryExact {
    fn identity(&self) -> &LogIdentity {
        &self.identity
    }

    fn generation(&self) -> Generation {
        self.generation
    }

    fn lookup_batch(
        &self,
        keys: &[EncodedKey],
        output_bytes: u64,
    ) -> Result<Vec<Option<ExactLocation>>, EngineError> {
        self.lookups.fetch_add(1, Ordering::Relaxed);
        let mut bytes = 0u64;
        for key in keys {
            let value_bytes = self.values.get(key).map_or(0, |value| {
                value.file.cluster_min().len() + value.file.file_id().len()
            });
            bytes = bytes
                .checked_add((size_of::<Option<ExactLocation>>() + value_bytes) as u64)
                .filter(|bytes| *bytes <= output_bytes)
                .ok_or(EngineError::ResourceExhausted {
                    resource: "exact PK results",
                })?;
        }
        Ok(keys
            .iter()
            .map(|key| self.values.get(key).cloned())
            .collect())
    }

    fn scan_prefix<'a>(&'a self, prefix: &'a [u8], entry_bytes: u64) -> ExactEntries<'a> {
        Box::new(
            self.values
                .iter()
                .filter(move |(key, _)| key.as_bytes().starts_with(prefix))
                .map(move |(key, value)| {
                    let bytes = key.as_bytes().len()
                        + value.file.cluster_min().len()
                        + value.file.file_id().len()
                        + size_of::<ExactEntry>();
                    if bytes as u64 > entry_bytes {
                        return Err(EngineError::ResourceExhausted {
                            resource: "exact export entry",
                        });
                    }
                    Ok(ExactEntry {
                        key: key.clone(),
                        value: value.clone(),
                    })
                }),
        )
    }

    fn batch_upsert(
        &self,
        generation: Generation,
        mutations: &[ExactMutation],
    ) -> Result<Arc<dyn ExactDirectory>, EngineError> {
        if self.generation.0.checked_add(1) != Some(generation.0) {
            return Err(EngineError::Conflict {
                reason: "exact directory successor generation".into(),
            });
        }
        let mut values = self.values.clone();
        for mutation in mutations {
            if let Some(value) = &mutation.value {
                values.insert(mutation.key.clone(), value.clone());
            } else {
                values.remove(&mutation.key);
            }
        }
        Ok(Arc::new(Self {
            identity: self.identity.clone(),
            generation,
            values,
            lookups: self.lookups.clone(),
            hold: self.hold.clone(),
        }))
    }
}
#[test]
fn exact_versions_preserve_order_absence_prefix_export_and_failed_build() {
    let initial = MemoryExact::empty(
        LogIdentity {
            table_id: "t".into(),
            history_epoch: "h".into(),
        },
        Generation(0),
    );
    let key = |bytes: &[u8]| EncodedKey::from_record(bytes).unwrap();
    let location = |ordinal| ExactLocation {
        stamp: VersionStamp {
            revision: 1,
            mutation_ordinal: ordinal,
        },
        file: FileKey::new(vec![1], "f".into()).unwrap(),
        ordinal,
    };
    let mutations = vec![
        ExactMutation {
            key: key(&[1, 2]),
            value: Some(location(0)),
        },
        ExactMutation {
            key: key(&[1, 2]),
            value: Some(location(1)),
        },
        ExactMutation {
            key: key(&[1, 3]),
            value: Some(location(2)),
        },
        ExactMutation {
            key: key(&[1, 4, 0]),
            value: Some(location(3)),
        },
    ];
    let old = initial.batch_upsert(Generation(1), &mutations).unwrap();
    let keys = vec![key(&[1, 2]), key(&[1, 9]), key(&[1, 2])];
    assert_eq!(
        old.lookup_batch(&keys, 1 << 20).unwrap(),
        vec![Some(location(1)), None, Some(location(1))]
    );
    assert_eq!(
        old.scan_prefix(&[1, 2], 1 << 20)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        old.scan_prefix(&[], 1 << 20)
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .len(),
        3
    );
    assert!(matches!(
        old.scan_prefix(&[], 0).next().unwrap(),
        Err(EngineError::ResourceExhausted { .. })
    ));
    assert!(matches!(
        old.batch_upsert(Generation(3), &mutations),
        Err(EngineError::Conflict { .. })
    ));
    let new = old
        .batch_upsert(
            Generation(2),
            &[ExactMutation {
                key: keys[0].clone(),
                value: None,
            }],
        )
        .unwrap();
    assert!(
        new.lookup_batch(&keys, 1 << 20)
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
    assert_eq!(
        old.lookup_batch(&keys, 1 << 20).unwrap()[0],
        Some(location(1))
    );
    assert!(
        initial
            .lookup_batch(&keys, 1 << 20)
            .unwrap()
            .iter()
            .all(Option::is_none)
    );
}

#[derive(Default)]
pub(crate) struct LookupHold {
    pub(crate) entered: tokio::sync::Notify,
    released: Mutex<bool>,
    changed: Condvar,
}
impl LookupHold {
    pub(crate) fn release(&self) {
        *self.released.lock().unwrap() = true;
        self.changed.notify_all();
    }
}

// Only the injected barrier uses a blocking thread. Production lookup remains
// on its runtime worker, and the accepted task owns its lease through this hook.
pub(crate) async fn before_lookup(directory: &dyn ExactDirectory) {
    let hold = (directory as &dyn Any)
        .downcast_ref::<MemoryExact>()
        .and_then(|directory| directory.hold.clone());
    let Some(hold) = hold else { return };
    task::spawn_blocking(move || {
        hold.entered.notify_one();
        let mut released = hold.released.lock().unwrap();
        while !*released {
            released = hold.changed.wait(released).unwrap();
        }
    })
    .await
    .expect("exact lookup test hook");
}
