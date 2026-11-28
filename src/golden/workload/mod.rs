//! Lifecycle and concurrency golden workload tests: slow streaming readers
//! pinned across checkpoint/compaction/GC, and request cancellation with
//! write-side backlog backpressure.
mod cancel_backpressure_tests;
mod slow_reader_gc_tests;
