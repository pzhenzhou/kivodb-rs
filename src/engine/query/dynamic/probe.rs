//! Per-history trace and full-scan reference for Dynamic differential tests.
use std::collections::BTreeMap;
use std::sync::Mutex;

use vortex::array::expr::Expression;

use crate::common::identity::LogIdentity;

#[derive(Default)]
struct State {
    reference: bool,
    view_routes: Vec<bool>,
    scans: Vec<(String, Option<String>, bool)>,
    unshred_calls: u64,
}

static TRACES: Mutex<BTreeMap<String, State>> = Mutex::new(BTreeMap::new());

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

    pub(crate) fn reference(&self, on: bool) {
        TRACES.lock().unwrap().get_mut(&self.0).unwrap().reference = on;
    }

    pub(crate) fn view_routes(&self) -> Vec<bool> {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().view_routes)
    }

    pub(crate) fn scans(&self) -> Vec<(String, Option<String>, bool)> {
        std::mem::take(&mut TRACES.lock().unwrap().get_mut(&self.0).unwrap().scans)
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
