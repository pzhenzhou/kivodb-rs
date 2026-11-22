//! Test observation of physical rewrites between two table publication captures.
use super::{ReadView, WriteTable, maintenance};
use crate::authority::Current;

#[derive(Debug)]
pub(crate) struct Generation {
    pub generation: u64,
    pub publication: String,
    pub files: u64,
}

impl Generation {
    fn capture(current: &Current, view: &ReadView) -> Self {
        Self {
            generation: current.generation,
            publication: current.publication.clone(),
            files: maintenance::file_count(view),
        }
    }
}

#[derive(Debug)]
pub(crate) struct InstallWindow {
    pub start: Generation,
    pub rewrites: u64,
    pub merges: u64,
    pub witnesses: Vec<(Generation, Generation)>,
}

impl InstallWindow {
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
    pub(crate) fn start_install_window(&self) {
        let publication = self.inner.publication.lock().unwrap();
        let mut state = self.inner.checkpoint.lock().unwrap();
        let current = &state.head.as_ref().unwrap().current;
        let start = Generation::capture(current, &publication.index.view);
        assert!(state.stats.install_window.is_none());
        state.stats.install_window = Some(InstallWindow {
            start,
            rewrites: 0,
            merges: 0,
            witnesses: Vec::with_capacity(16),
        });
    }

    pub(crate) fn finish_install_window(&self) -> (InstallWindow, Generation) {
        let publication = self.inner.publication.lock().unwrap();
        let mut state = self.inner.checkpoint.lock().unwrap();
        let end = Generation::capture(
            &state.head.as_ref().unwrap().current,
            &publication.index.view,
        );
        (state.stats.install_window.take().unwrap(), end)
    }
}
