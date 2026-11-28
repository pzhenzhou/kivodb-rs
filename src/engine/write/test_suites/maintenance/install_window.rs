//! Test observation of physical rewrites between two table publication captures.
use super::{ReadView, WriteTable, compaction, maintenance};
use crate::authority::Current;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Generation {
    pub checkpoint: u64,
    pub generation: u64,
    pub publication: String,
    pub files: u64,
}

impl Generation {
    fn capture(current: &Current, view: &ReadView) -> Self {
        Self {
            checkpoint: current.checkpoint,
            generation: current.generation,
            publication: current.publication.clone(),
            files: maintenance::file_count(view),
        }
    }
}

#[derive(Debug)]
pub(crate) struct InstallWindow {
    pub start: Generation,
    pub start_checks: u64,
    pub end_checks: u64,
    pub rewrites: u64,
    pub merges: u64,
    pub witnesses: Vec<(Generation, Generation)>,
}

impl InstallWindow {
    pub(crate) fn checks(&self) -> u64 {
        self.end_checks.saturating_sub(self.start_checks)
    }

    pub(super) fn record(
        &mut self,
        original: &Current,
        old: &ReadView,
        current: &Current,
        new: &ReadView,
    ) {
        assert_eq!(original.history, current.history);
        assert_eq!(original.checkpoint, current.checkpoint);
        assert_eq!(original.generation + 1, current.generation);
        assert_ne!(original.publication, current.publication);
        self.rewrites += 1;
        self.merges += u64::from(maintenance::file_count(new) < maintenance::file_count(old));
        if self.witnesses.len() < 16 {
            self.witnesses.push((
                Generation::capture(original, old),
                Generation::capture(current, new),
            ));
        }
    }
}

impl WriteTable {
    pub(crate) fn start_install_window(&self) -> (Generation, u64) {
        let publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let current = &state.head.as_ref().unwrap().current;
        let start = Generation::capture(current, &publication.index.view);
        let start_checks = compaction::sample(&self.inner).map_or(0, |s| s.checks);
        assert!(state.stats.install_window.is_none());
        state.stats.install_window = Some(InstallWindow {
            start: start.clone(),
            start_checks,
            end_checks: start_checks,
            rewrites: 0,
            merges: 0,
            witnesses: Vec::with_capacity(16),
        });
        (start, start_checks)
    }

    pub(crate) fn finish_install_window(&self) -> (InstallWindow, Generation) {
        let publication = self
            .inner
            .publication
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let mut state = self
            .inner
            .checkpoint
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let end = Generation::capture(
            &state.head.as_ref().unwrap().current,
            &publication.index.view,
        );
        let mut window = state.stats.install_window.take().unwrap();
        window.end_checks =
            compaction::sample(&self.inner).map_or(window.start_checks, |s| s.checks);
        (window, end)
    }
}
