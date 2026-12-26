//! Lifecycle and concurrency golden workload tests: slow streaming readers
//! pinned across checkpoint/compaction/GC, request cancellation with
//! write-side backlog backpressure, single-knob resource derivation,
//! bounded incremental checkpoints, and credit-based write backpressure.
mod cancel_backpressure_tests;
mod column_updates;
mod dynamic_read_cost_tests;
mod resource_backpressure_tests;
mod slow_reader_gc_tests;
