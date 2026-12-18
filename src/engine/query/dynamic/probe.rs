//! Per-history trace and full-scan reference for Dynamic differential tests.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use vortex::array::expr::Expression;

use crate::common::identity::LogIdentity;

#[derive(Default)]
struct State {
    reference: bool,
    column_work: (Vec<usize>, usize),
    unknown_exact_size: bool,
    physical_projections: Vec<String>,
    output_gate: Option<Arc<OutputGate>>,
    view_routes: Vec<bool>,
    scans: Vec<(String, Option<String>, bool)>,
    unshred_calls: u64,
}

static TRACES: Mutex<BTreeMap<String, State>> = Mutex::new(BTreeMap::new());

pub(crate) struct OutputGate {
    pub entered: tokio::sync::Semaphore,
    pub release: tokio::sync::Semaphore,
}

pub(crate) struct Trace(String);
impl Trace {
    pub(crate) fn new(history: &LogIdentity) -> Self {
        let key = history.history_epoch.clone();
        assert!(
            TRACES
                .lock()
                .unwrap()
                .insert(key.clone(), State::default())
                .is_none()
        );
        Self(key)
    }

    pub(crate) fn hold_output(&self) -> Arc<OutputGate> {
        let gate = Arc::new(OutputGate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        TRACES.lock().unwrap().get_mut(&self.0).unwrap().output_gate = Some(gate.clone());
        gate
    }

    pub(crate) fn reference(&self, on: bool) {
        TRACES.lock().unwrap().get_mut(&self.0).unwrap().reference = on;
    }

    pub(crate) fn view_routes(&self) -> Vec<bool> {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().view_routes)
    }

    pub(crate) fn scans(&self) -> Vec<(String, Option<String>, bool)> {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().scans)
    }

    pub(crate) fn unknown_exact_size_once(&self) {
        TRACES
            .lock()
            .unwrap()
            .get_mut(&self.0)
            .unwrap()
            .unknown_exact_size = true;
    }

    pub(crate) fn physical_projections(&self) -> Vec<String> {
        std::mem::take(
            &mut TRACES
                .lock()
                .unwrap()
                .get_mut(&self.0)
                .unwrap()
                .physical_projections,
        )
    }

    pub(crate) fn column_work(&self) -> (Vec<usize>, usize) {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().column_work)
    }

    pub(crate) fn unshred_calls(&self) -> u64 {
        std::mem::take(
            &mut TRACES
                .lock()
                .unwrap()
                .get_mut(&self.0)
                .unwrap()
                .unshred_calls,
        )
    }
}
impl Drop for Trace {
    fn drop(&mut self) {
        TRACES.lock().unwrap().remove(&self.0);
    }
}
pub(in crate::query) fn reference(history: &LogIdentity) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get(&history.history_epoch)
        .is_some_and(|s| s.reference)
}
pub(in crate::query) fn record(
    history: &LogIdentity,
    file: &str,
    projection: Option<&Expression>,
    filter: bool,
) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        state
            .scans
            .push((file.into(), projection.map(ToString::to_string), filter));
    }
}
pub(in crate::query) fn record_unshred(history: &LogIdentity) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        state.unshred_calls += 1;
    }
}

pub(in crate::query) fn record_views(history: &LogIdentity, views: bool) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        state.view_routes.push(views);
    }
}

pub(in crate::query) async fn pause_output(history: &LogIdentity) {
    let gate = TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_epoch)
        .and_then(|s| s.output_gate.take());
    if let Some(gate) = gate {
        gate.entered.add_permits(1);
        gate.release.acquire().await.unwrap().forget();
    }
}

pub(in crate::query) fn physical_projection(history: &LogIdentity, expr: &Expression) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        state.physical_projections.push(expr.to_string());
    }
}

pub(in crate::query) fn unknown_exact_size(history: &LogIdentity) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_epoch)
        .is_some_and(|state| std::mem::take(&mut state.unknown_exact_size))
}

pub(in crate::query) fn fixed_projection(history: &LogIdentity, rows: usize) {
    if let Some(trace) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        trace.column_work.0.push(rows);
    }
}

pub(in crate::query) fn runtime_overlay(history: &LogIdentity) {
    if let Some(trace) = TRACES.lock().unwrap().get_mut(&history.history_epoch) {
        trace.column_work.1 += 1;
    }
}
