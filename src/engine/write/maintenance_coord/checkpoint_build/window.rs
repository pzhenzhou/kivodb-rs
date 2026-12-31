//! Ordered metadata uploads. The freeze state keeps every accepted ticket across cancellation.
use std::collections::VecDeque;
use std::sync::Arc;

use super::{
    ArtifactBytes, ArtifactCaps, DataObjects, EngineError, FreezeState, ObjectKind, ObjectRef,
    Proposal, Ready, bound, corrupt,
};
use crate::resources::encoding::Admission;
use crate::storage::analytics::file_write::PendingFileWrite;

pub(super) type Uploads = VecDeque<(String, PendingFileWrite<Arc<ObjectRef>>)>;
async fn drain<T>(
    tickets: &mut VecDeque<(String, PendingFileWrite<T>)>,
    mut commit: impl FnMut(String, T),
) -> Result<(), EngineError> {
    let mut first = None;
    while let Some((_, ticket)) = tickets.front_mut() {
        let result = ticket.wait_mut().await;
        let (name, _) = tickets.pop_front().expect("front ticket");
        match result {
            Ok(object) => commit(name, object),
            Err(error) => {
                first.get_or_insert(error);
            }
        }
    }
    first.map_or(Ok(()), Err)
}
impl FreezeState {
    pub(super) fn receipt(&self, name: &str) -> Result<Arc<ObjectRef>, EngineError> {
        self.objects
            .get(name)
            .cloned()
            .ok_or_else(|| corrupt("missing metadata receipt"))
    }

    pub(super) async fn finish_uploads(&mut self) -> Result<(), EngineError> {
        drain(&mut self.uploads, |name, object| {
            self.artifacts.remove(&name);
            self.objects.insert(name, object);
        })
        .await
    }
}
fn check_artifact(
    name: &str,
    kind: ObjectKind,
    length: u64,
    caps: ArtifactCaps,
) -> Result<(), EngineError> {
    bound("checkpoint artifact bytes", length, caps.encoded)?;
    if kind == ObjectKind::Schema
        || (kind == ObjectKind::FileMetadata && name.starts_with("metadata-"))
    {
        bound(
            "checkpoint control metadata decoded bytes",
            length.saturating_mul(32).saturating_add(4096),
            caps.decoded,
        )?;
    }

    Ok(())
}

#[test]
fn p2_binary_shard_and_json_admission() {
    use crate::common::config::AnalyticsFormatLimits;
    use crate::format::zonemap::Shard;

    let caps = AnalyticsFormatLimits::correctness_profile().zonemap;
    let (layout, shard) = Shard::large_test_shard();
    let encoded = shard.encode(caps).unwrap();
    let length = encoded.len() as u64;
    assert!(length > (caps.decoded - 4096) / 32);
    for (name, kind) in [
        ("metadata-f", ObjectKind::FileMetadata),
        ("schema", ObjectKind::Schema),
    ] {
        assert!(matches!(
            check_artifact(name, kind, length, caps),
            Err(EngineError::CheckpointCapacity {
                resource: "checkpoint control metadata decoded bytes",
                ..
            })
        ));
    }
    let small = ArtifactCaps {
        decoded: 6 << 20,
        ..caps
    };
    assert!(matches!(
        shard.encode(small),
        Err(crate::format::FormatError::ResourceExhausted(_))
    ));
    for half in shard.bisect(&layout, usize::MAX).unwrap() {
        half.encode(small).unwrap();
    }
    check_artifact("zonemap-shard-0", ObjectKind::FileMetadata, length, caps).unwrap();

    use crate::object_store::{ObjectBytes, VerifiedBytes};
    let gc = crate::common::config::GcConfig {
        enabled: true,
        ..Default::default()
    };
    let encoded = shard.encode(gc.graph_write_caps(caps)).unwrap();
    let verified = VerifiedBytes::hash(ObjectBytes::new(encoded, usize::MAX).unwrap());
    let children = crate::format::zonemap::graph::children(&verified, gc.graph_ipc()).unwrap();
    assert_eq!(children.len(), shard.len() + 2);
}

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) fn metadata_width(&self) -> usize {
        if self.compacting() {
            1
        } else {
            self.config.upload_concurrency.max(1)
        }
    }

    pub(super) async fn issue_object(
        &self,
        state: &mut FreezeState,
        name: &str,
        kind: ObjectKind,
        bytes: Vec<u8>,
        caps: ArtifactCaps,
    ) -> Result<(), EngineError> {
        if state.objects.contains_key(name) {
            return Ok(());
        }
        if state.uploads.len() >= self.metadata_width() {
            state.finish_uploads().await?;
        }
        let encoded = if let Some(encoded) = state.artifacts.get(name) {
            encoded.clone()
        } else {
            check_artifact(name, kind, bytes.len() as u64, caps)?;
            let admission = loop {
                let attempt = self.writer.artifact_admission(caps.encoded, caps.decoded);
                if state.uploads.is_empty() || matches!(attempt, Ok(Admission::Granted(_))) {
                    break attempt?;
                }
                match attempt {
                    Ok(waiter) => drop(waiter),
                    Err(
                        EngineError::ReservationRejected(_) | EngineError::ResourceExhausted { .. },
                    ) => {}
                    Err(error) => return Err(error),
                }
                state.finish_uploads().await?;
            };
            let encoded = self
                .writer
                .encode_admitted(caps.encoded, admission, move || {
                    Ok(ArtifactBytes {
                        bytes,
                        metadata: (),
                    })
                })?
                .wait()
                .await?
                .file;
            state.artifacts.insert(name.into(), encoded.clone());
            encoded
        };
        let ticket = self.writer.upload_object_owned(
            encoded,
            self.key(name)?,
            kind,
            Some(
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing publication deadline"))?,
            ),
            Some(self.output.clone()),
        )?;
        state.uploads.push_back((name.into(), ticket));
        Ok(())
    }
}

#[tokio::test]
async fn m9_freeze_window_join() {
    for width in 1..=4 {
        let mut queue = VecDeque::new();
        let mut senders = Vec::new();
        for index in 0..width {
            let (tx, rx) = tokio::sync::oneshot::channel();
            senders.push(tx);
            queue.push_back((index.to_string(), PendingFileWrite::test_observer(rx)));
        }
        for index in (1..width).rev() {
            senders
                .pop()
                .unwrap()
                .send(if index == 1 {
                    Err(EngineError::Closed)
                } else {
                    Ok(index)
                })
                .unwrap();
        }
        let mut folded = Vec::new();
        {
            let pending = drain(&mut queue, |_, i| folded.push(i));
            tokio::pin!(pending);
            assert!(futures_util::poll!(&mut pending).is_pending());
        }
        assert_eq!(queue.len(), width);
        senders.pop().unwrap().send(Ok(0)).unwrap();
        let result = drain(&mut queue, |_, i| folded.push(i)).await;
        assert_eq!(result.is_err(), width > 1);
        assert!(queue.is_empty());
        assert_eq!(folded, (0..width).filter(|&i| i != 1).collect::<Vec<_>>());
    }
}
