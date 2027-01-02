//! CURRENT dispatch and exclusion responsibility. Only definitive outcomes can
//! discard a dispatched proposal.
use std::sync::Arc;

use super::retry::ResolutionDisposition;
use crate::authority::Head;
use crate::common::identity::CommitPoint;
use crate::domain::error::{EngineError, RetryClass};
use crate::write::checkpoint_round::PendingPublication;

pub(in crate::write) enum HandoffCapacity<'a> {
    Exact(&'a crate::domain::error::ResourceRejection),
    Workspace,
    Index(u64),
}
pub(in crate::write) fn handoff_capacity(error: &EngineError) -> Option<HandoffCapacity<'_>> {
    let EngineError::ReservationRejected(e) = error else {
        return None;
    };
    match e.dimension {
        "index handoff" => Some(HandoffCapacity::Index(e.required)),
        "handoff workspace" => Some(HandoffCapacity::Workspace),
        "exact memory layers" => Some(HandoffCapacity::Exact(e)),
        _ => None,
    }
}

/// Only authority evidence can make an unresolved CAS terminal. The latest
/// transport diagnostic belongs to the round, independently of this barrier.
pub(super) enum PublicationBarrier {
    Unknown,
    Terminal(EngineError),
}

#[derive(Default)]
pub(in crate::write) struct Dispatch {
    pub(super) head: Option<Head>,
    pub(super) pending: Option<Arc<PendingPublication>>,
    pub(super) barrier: Option<PublicationBarrier>,
    pub(super) attempts: u64,
    pub(super) cas_may_have_started: bool,
}

impl Dispatch {
    pub(super) fn publication_failure(&self) -> Option<EngineError> {
        match self.barrier.as_ref()? {
            PublicationBarrier::Unknown => {
                let owner = self
                    .pending
                    .as_ref()
                    .expect("uncertain CAS has a retained proposal");
                Some(EngineError::PublicationUnknown {
                    identity: owner.current.history.clone(),
                    publication_id: owner.current.publication.clone(),
                })
            }
            PublicationBarrier::Terminal(error) => Some(error.clone()),
        }
    }

    pub(super) fn disposition(&self, error: &EngineError) -> Option<ResolutionDisposition> {
        self.pending.as_ref()?;
        Some(match self.barrier {
            Some(PublicationBarrier::Unknown) => match error.retry_class() {
                RetryClass::PublicationUnknown | RetryClass::Transient | RetryClass::Capacity => {
                    ResolutionDisposition::RetryUnknown
                }
                RetryClass::Lifecycle => ResolutionDisposition::Interrupted,
                RetryClass::Terminal => ResolutionDisposition::Stopped,
            },
            Some(PublicationBarrier::Terminal(_)) => ResolutionDisposition::Stopped,
            None => ResolutionDisposition::Local,
        })
    }

    pub(super) fn resolve_owner(
        &self,
        id: &str,
        active: bool,
    ) -> Result<Arc<PendingPublication>, EngineError> {
        let pending = self
            .pending
            .clone()
            .filter(|p| p.current.publication == id)
            .ok_or_else(|| EngineError::Conflict {
                reason: "no exact pending publication".into(),
            })?;
        if active {
            return Ok(pending);
        }
        if let Some(PublicationBarrier::Terminal(e)) = &self.barrier {
            return Err(e.clone());
        }
        Ok(pending)
    }

    pub(super) fn check_cleanup(
        &self,
        identity: &crate::common::identity::TableHistory,
        failure: Option<EngineError>,
    ) -> Result<(), EngineError> {
        if let Some(pending) = &self.pending {
            if let Some(PublicationBarrier::Terminal(error)) = &self.barrier {
                return Err(error.clone());
            }
            if pending.confirmed.get().is_some() {
                return Err(failure.unwrap_or(EngineError::ResourceExhausted {
                    resource: "confirmed local installation",
                }));
            }
            return Err(EngineError::PublicationUnknown {
                identity: identity.clone(),
                publication_id: pending.current.publication.clone(),
            });
        }
        Ok(())
    }

    pub(super) fn start(&mut self) {
        debug_assert!(self.pending.is_none());
        self.cas_may_have_started = false;
    }

    pub(super) fn undispatched_capacity(&self, error: Option<&EngineError>) -> bool {
        if self.cas_may_have_started || self.pending.is_some() {
            return false;
        }
        match error {
            Some(e) if handoff_capacity(e).is_some() => true,
            Some(EngineError::MaintenanceDeadline {
                phase: "analytics prepare",
            }) => true,
            _ => false,
        }
    }

    pub(in crate::write) fn owns(
        &self,
        p: &PendingPublication,
        target: Option<&CommitPoint>,
    ) -> bool {
        self.pending
            .as_deref()
            .is_some_and(|owner| std::ptr::eq(owner, p))
            && self
                .head
                .as_ref()
                .is_some_and(|h| h.version == p.original.version && h.current == p.original.current)
            && p.current.history == p.original.current.history
            && p.current.generation == p.original.current.generation + 1
            && target
                .is_some_and(|t| t.csn == p.current.checkpoint && t.history == p.current.history)
    }
}
