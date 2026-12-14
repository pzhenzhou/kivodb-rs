//! Vortex executor of one query.
//!
//! Vortex spawns its I/O and decode tasks through this executor. Each task
//! runs on the read runtime and holds the query registration, so Close and
//! DROP wait for Vortex work that a dropped result stream did not stop.
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use futures_util::future::BoxFuture;
use tokio::runtime::Handle;
use vortex::io::runtime::{AbortHandleRef, Executor, Handle as VortexHandle};
use vortex::session::VortexSession;

use crate::query::QuerySnapshot;
use crate::query::registry::Registration;
use crate::storage::segment_checksum;

pub(in crate::query) struct QueryExecutor {
    runtime: Handle,
    registration: Arc<Registration>,
    _snapshot: Arc<QuerySnapshot>,
    /// Each task holds the executor. A Vortex handle holds only a weak
    /// reference, and it must stay valid while a task can spawn more work.
    this: Weak<QueryExecutor>,
    session: OnceLock<VortexSession>,
    #[cfg(test)]
    sessions: Arc<AtomicUsize>,
}

impl QueryExecutor {
    pub(in crate::query) fn new(
        runtime: Handle,
        registration: Arc<Registration>,
        snapshot: Arc<QuerySnapshot>,
        #[cfg(test)] sessions: Arc<AtomicUsize>,
    ) -> Arc<Self> {
        Arc::new_cyclic(|this| Self {
            runtime,
            registration,
            _snapshot: snapshot,
            this: this.clone(),
            session: OnceLock::new(),
            #[cfg(test)]
            sessions,
        })
    }

    /// A Vortex session whose tasks run on this executor. The caller keeps
    /// the executor while it uses the session. Every data file opened with this
    /// session attaches `FileSegments` to verify origin and disk-tier segments.
    pub(in crate::query) fn session(&self) -> &VortexSession {
        // Only a file reader needs the runtime. Its weak handle must never
        // rebind another request or retain the executor through this cell.
        self.session.get_or_init(|| {
            #[cfg(test)]
            self.sessions.fetch_add(1, Ordering::Relaxed);
            segment_checksum::vortex_session_preverified(VortexHandle::new(self.this.clone()))
        })
    }

    /// What a spawned task holds until it ends.
    fn hold(&self) -> (Option<Arc<Self>>, Arc<Registration>) {
        (self.this.upgrade(), self.registration.clone())
    }
}

impl Executor for QueryExecutor {
    fn spawn(&self, task: BoxFuture<'static, ()>) -> AbortHandleRef {
        let hold = self.hold();
        Box::new(
            self.runtime
                .spawn(async move {
                    let _hold = hold;
                    task.await;
                })
                .abort_handle(),
        )
    }

    fn spawn_cpu(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        // Decode work runs on the read workers, as Vortex does for Tokio.
        let hold = self.hold();
        Box::new(
            self.runtime
                .spawn(async move {
                    let _hold = hold;
                    task();
                })
                .abort_handle(),
        )
    }

    fn spawn_blocking_io(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
        let hold = self.hold();
        Box::new(
            self.runtime
                .spawn_blocking(move || {
                    let _hold = hold;
                    task();
                })
                .abort_handle(),
        )
    }
}
