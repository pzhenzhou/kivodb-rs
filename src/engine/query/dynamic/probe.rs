//! Per-history trace and full-scan reference for Dynamic differential tests.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use vortex::expr::Expression;

use crate::common::identity::TableHistory;

#[derive(Default)]
struct State {
    reference: bool,
    force_residual: bool,
    fallback_ranges: Vec<std::ops::Range<u64>>,
    wide_declines: usize,
    json_rows: (usize, usize),
    refuse_resolution: bool,
    refuse_patch: bool,
    sparse_work: Vec<&'static str>,
    column_work: (Vec<usize>, usize),
    unknown_exact_sizes: usize,
    physical_projections: Vec<String>,
    output_gate: Option<Arc<OutputGate>>,
    piece_gate: Option<Arc<OutputGate>>,
    root_work: (usize, Vec<usize>),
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
    pub(crate) fn new(history: &TableHistory) -> Self {
        let key = history.history_id.clone();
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

    pub(crate) fn hold_piece(&self) -> Arc<OutputGate> {
        let gate = Arc::new(OutputGate {
            entered: tokio::sync::Semaphore::new(0),
            release: tokio::sync::Semaphore::new(0),
        });
        TRACES.lock().unwrap().get_mut(&self.0).unwrap().piece_gate = Some(gate.clone());
        gate
    }

    pub(crate) fn root_work(&self) -> (usize, Vec<usize>) {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().root_work)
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

    pub(crate) fn refuse_patch_once(&self) {
        TRACES
            .lock()
            .unwrap()
            .get_mut(&self.0)
            .unwrap()
            .refuse_patch = true;
    }

    pub(crate) fn refuse_resolution_once(&self) {
        TRACES
            .lock()
            .unwrap()
            .get_mut(&self.0)
            .unwrap()
            .refuse_resolution = true;
    }

    pub(crate) fn sparse_work(&self) -> Vec<&'static str> {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().sparse_work)
    }

    pub(crate) fn refuse_column_sizes(&self, count: usize) {
        TRACES
            .lock()
            .unwrap()
            .get_mut(&self.0)
            .unwrap()
            .unknown_exact_sizes = count;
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

    pub(crate) fn wide_declines(&self) -> usize {
        TRACES.lock().unwrap()[&self.0].wide_declines
    }

    pub(crate) fn fallback_ranges(&self) -> Vec<std::ops::Range<u64>> {
        std::mem::take(
            &mut TRACES
                .lock()
                .unwrap()
                .get_mut(&self.0)
                .unwrap()
                .fallback_ranges,
        )
    }

    pub(crate) fn force_residual(&self, on: bool) {
        TRACES
            .lock()
            .unwrap()
            .get_mut(&self.0)
            .unwrap()
            .force_residual = on;
    }

    pub(crate) fn json_rows(&self) -> (usize, usize) {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().json_rows)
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
pub(in crate::query) fn reference(history: &TableHistory) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get(&history.history_id)
        .is_some_and(|s| s.reference)
}
pub(in crate::query) fn record(
    history: &TableHistory,
    file: &str,
    projection: Option<&Expression>,
    filter: bool,
) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state
            .scans
            .push((file.into(), projection.map(ToString::to_string), filter));
    }
}
pub(in crate::query) fn fallback_range(
    history: &TableHistory,
    rows: std::ops::Range<u64>,
    decoded_end: Option<u64>,
) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.wide_declines += usize::from(decoded_end.is_some());
        state.fallback_ranges.push(rows);
    }
}

pub(in crate::query) fn force_residual(history: &TableHistory) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get(&history.history_id)
        .is_some_and(|s| s.force_residual)
}

pub(in crate::query) fn rendered(history: &TableHistory, rows: usize) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.json_rows.0 += rows;
    }
}

pub(in crate::query) fn residual_rows(history: &TableHistory, rows: usize) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.json_rows.1 += rows;
    }
}

pub(in crate::query) fn record_unshred(history: &TableHistory) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.unshred_calls += 1;
    }
}

pub(in crate::query) fn record_views(history: &TableHistory, views: bool) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.view_routes.push(views);
    }
}

pub(in crate::query) async fn pause_output(history: &TableHistory) {
    let gate = TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_id)
        .and_then(|s| s.output_gate.take());
    if let Some(gate) = gate {
        gate.entered.add_permits(1);
        gate.release.acquire().await.unwrap().forget();
    }
}

pub(in crate::query) fn physical_projection(history: &TableHistory, expr: &Expression) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.physical_projections.push(expr.to_string());
    }
}

pub(in crate::query) fn patch_projection(history: &TableHistory, schema: &arrow_schema::Schema) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.physical_projections.push(format!(
            "patch({})",
            schema
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
}

pub(in crate::query) fn unknown_exact_size(history: &TableHistory) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_id)
        .is_some_and(|state| {
            let remaining = &mut state.unknown_exact_sizes;
            if *remaining == 0 {
                return false;
            }
            *remaining -= 1;
            true
        })
}

pub(in crate::query) fn fixed_projection(history: &TableHistory, rows: usize) {
    if let Some(trace) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        trace.column_work.0.push(rows);
    }
}

pub(in crate::query) fn runtime_overlay(history: &TableHistory) {
    if let Some(trace) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        trace.column_work.1 += 1;
    }
}

pub(in crate::query) fn sparse_work(history: &TableHistory, event: &'static str) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.sparse_work.push(event);
    }
}

pub(in crate::query) fn refuse_resolution(history: &TableHistory) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_id)
        .is_some_and(|s| std::mem::take(&mut s.refuse_resolution))
}

pub(in crate::query) fn root_overlay(history: &TableHistory, rows: usize) {
    if let Some(state) = TRACES.lock().unwrap().get_mut(&history.history_id) {
        state.root_work.0 += rows;
    }
}
pub(in crate::query) async fn root_piece(history: &TableHistory, rows: usize) {
    let gate = TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_id)
        .and_then(|s| {
            s.root_work.1.push(rows);
            s.piece_gate.take()
        });
    if let Some(gate) = gate {
        gate.entered.add_permits(1);
        gate.release.acquire().await.unwrap().forget();
    }
}

pub(in crate::query) fn refuse_patch(history: &TableHistory) -> bool {
    TRACES
        .lock()
        .unwrap()
        .get_mut(&history.history_id)
        .is_some_and(|s| std::mem::take(&mut s.refuse_patch))
}
