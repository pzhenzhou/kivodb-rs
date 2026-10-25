//! Deterministic layout model for compaction policy measurement.
//!
//! Files hold integer cluster keys. The model calls the real selector and the
//! real publication gate. It replaces only row encoding and the commit
//! protocol. Metrics describe the layout and the rewrite cost of the write
//! path. They are structural counts, not read-path measurements.

mod matrix;
mod mirror;
mod model;
mod scale;
mod workloads;

pub(crate) use matrix::policy;
pub(crate) use mirror::{FileShape, Mirror, RealFile, SplitPlan};
pub(crate) use workloads::{fidelity_workloads, put_workloads};
