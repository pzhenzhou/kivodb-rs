//! RAII provenance cannot hide retained leases or leave idle query debt.
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use arrow_array::{Array, Int64Array};
use datafusion::common::DataFusionError;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, UnboundedMemoryPool};

use super::{LeaseKey, MAX_ATTACHMENTS, METADATA_PER_BUFFER, Provenance};

#[test]
fn provenance_deduplicates_leases_and_unregisters_on_last_slice_drop() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let charge = MemoryConsumer::new("lease").register(&pool);
    charge.try_grow(66040).unwrap();
    let owner = Arc::new(AssertUnwindSafe(charge));
    let array = Int64Array::from_iter_values(0..4096).to_data();
    let address = array.buffers()[0].as_ptr() as usize;
    let first = tracker
        .pin(
            array.clone(),
            owner.clone(),
            LeaseKey::of(&owner),
            66040,
            |_| true,
        )
        .unwrap();
    let second = tracker
        .pin(array, owner.clone(), LeaseKey::of(&owner), 66040, |_| true)
        .unwrap();
    drop(owner);
    assert_eq!(
        tracker.retained(&[address, address]).unwrap(),
        66040 + 32 * METADATA_PER_BUFFER
    );
    let slice = first.slice(20, 1);
    drop(first);
    drop(second);
    assert_eq!(pool.reserved(), 66040 + 32 * METADATA_PER_BUFFER);
    assert_eq!(tracker.retained(&[address]).unwrap(), pool.reserved());
    drop(slice);
    assert!(tracker.is_empty());
    assert_eq!(pool.reserved(), 0);
    assert_eq!(tracker.retained(&[address]).unwrap(), 0);
}

#[test]
fn provenance_capacity_failure_releases_partial_registrations() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let array = Int64Array::from_iter_values(0..1).to_data();
    let mut outputs = Vec::new();
    for _ in 0..MAX_ATTACHMENTS {
        outputs.push(
            tracker
                .pin(
                    array.clone(),
                    owner.clone(),
                    LeaseKey::of(&owner),
                    8,
                    |_| true,
                )
                .unwrap(),
        );
    }
    let error = tracker
        .pin(array, owner.clone(), LeaseKey::of(&owner), 8, |_| true)
        .unwrap_err();
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(pool.reserved(), MAX_ATTACHMENTS * METADATA_PER_BUFFER);
    drop(outputs);
    assert_eq!(pool.reserved(), 0);
    assert!(tracker.is_empty());
}

#[test]
fn provenance_poison_fails_without_recovering_or_retaining_resource_owners() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let array = Int64Array::from_iter_values(0..8).to_data();
    let address = array.buffers()[0].as_ptr() as usize;
    let output = tracker
        .pin(array, owner.clone(), LeaseKey::of(&owner), 64, |_| true)
        .unwrap();
    let poisoned = tracker.clone();
    assert!(
        std::thread::spawn(move || {
            let _guard = poisoned.state.lock().unwrap();
            panic!("inject tracker poison");
        })
        .join()
        .is_err()
    );
    assert!(matches!(
        tracker.retained(&[address]),
        Err(DataFusionError::Internal(_))
    ));
    drop(output);
    drop(tracker);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn provenance_empty_lookup_does_not_acquire_the_mutex() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let _guard = tracker.state.lock().unwrap();
    assert_eq!(tracker.retained(&[1, 2, 3]).unwrap(), 0);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn provenance_metadata_reservation_covers_native_allocations() {
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let data = Int64Array::from_iter_values(0..8192).to_data();
    crate::write::allocation_probe::start();
    let output = tracker
        .pin(data, owner.clone(), LeaseKey::of(&owner), 65536, |_| true)
        .unwrap();
    let allocated = crate::write::allocation_probe::stop();
    assert!(
        allocated.bytes <= pool.reserved() as u64,
        "allocated={allocated:?}, charged={}",
        pool.reserved()
    );
    drop(output);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn provenance_partial_failure_rolls_back_only_the_new_attachments() {
    use arrow_array::StringArray;
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let array = Int64Array::from_iter_values(0..1).to_data();
    let mut outputs = Vec::new();
    for _ in 0..MAX_ATTACHMENTS - 1 {
        outputs.push(
            tracker
                .pin(
                    array.clone(),
                    owner.clone(),
                    LeaseKey::of(&owner),
                    8,
                    |_| true,
                )
                .unwrap(),
        );
    }
    let other = Arc::new(());
    let error = tracker
        .pin(
            StringArray::from(vec!["payload"]).to_data(),
            other.clone(),
            LeaseKey::of(&other),
            15,
            |_| true,
        )
        .unwrap_err();
    assert!(matches!(error, DataFusionError::ResourcesExhausted(_)));
    assert_eq!(pool.reserved(), MAX_ATTACHMENTS * METADATA_PER_BUFFER);
    drop(outputs);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn m9_provenance_reuses_one_consumer_for_live_attachments() {
    use std::fmt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use datafusion::execution::memory_pool::MemoryReservation;
    #[derive(Debug, Default)]
    struct CountingPool {
        inner: UnboundedMemoryPool,
        registrations: AtomicUsize,
    }
    impl fmt::Display for CountingPool {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            self.inner.fmt(f)
        }
    }
    impl MemoryPool for CountingPool {
        fn name(&self) -> &str {
            "provenance registration counter"
        }

        fn register(&self, _: &MemoryConsumer) {
            self.registrations.fetch_add(1, Ordering::Relaxed);
        }

        fn grow(&self, r: &MemoryReservation, n: usize) {
            self.inner.grow(r, n);
        }

        fn shrink(&self, r: &MemoryReservation, n: usize) {
            self.inner.shrink(r, n);
        }

        fn try_grow(&self, r: &MemoryReservation, n: usize) -> datafusion::common::Result<()> {
            self.inner.try_grow(r, n)
        }

        fn reserved(&self) -> usize {
            self.inner.reserved()
        }
    }
    let counted = Arc::new(CountingPool::default());
    let pool: Arc<dyn MemoryPool> = counted.clone();
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let data = Int64Array::from_iter_values(0..8192).to_data();
    let outputs = (0..40)
        .map(|_| {
            tracker
                .pin(
                    data.clone(),
                    owner.clone(),
                    LeaseKey::of(&owner),
                    65536,
                    |_| true,
                )
                .unwrap()
        })
        .collect::<Vec<_>>();
    assert_eq!(counted.registrations.load(Ordering::Relaxed), 1);
    drop(outputs);
    assert_eq!(pool.reserved(), 0);
}

#[test]
fn m9_provenance_counts_a_budget_across_an_empty_registration_gap() {
    use std::sync::Barrier;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let pool: Arc<dyn MemoryPool> = Arc::new(UnboundedMemoryPool::default());
    let tracker = Provenance::new(Arc::downgrade(&pool));
    let owner = Arc::new(());
    let data = Int64Array::from_iter_values(0..8192).to_data();
    let address = data.buffers()[0].as_ptr() as usize;
    let first = tracker
        .pin(
            data.clone(),
            owner.clone(),
            LeaseKey::of(&owner),
            65536,
            |_| true,
        )
        .unwrap();
    let expected = tracker.retained(&[address]).unwrap();
    assert!(expected > 65536);
    let entered = Arc::new(Barrier::new(2));
    let resume = Arc::new(Barrier::new(2));
    let worker = {
        let tracker = tracker.clone();
        let entered = entered.clone();
        let resume = resume.clone();
        std::thread::spawn(move || {
            let calls = AtomicUsize::new(0);
            tracker
                .pin(data, owner.clone(), LeaseKey::of(&owner), 65536, |_| {
                    // The second visit occurs after the shared budget is claimed,
                    // before this pin publishes its first buffer registration.
                    if calls.fetch_add(1, Ordering::Relaxed) == 1 {
                        entered.wait();
                        resume.wait();
                    }
                    true
                })
                .unwrap()
        })
    };
    entered.wait();
    drop(first);
    assert!(tracker.is_empty());
    resume.wait();
    let output = worker.join().unwrap();
    assert_eq!(tracker.retained(&[address]).unwrap(), expected);
    drop(output);
    assert_eq!(pool.reserved(), 0);
}
