use std::sync::{Arc, Barrier};
use std::thread;

use arrow_array::{Array, UInt8Array};
use arrow_buffer::{Buffer, ScalarBuffer};

use super::{BackingStats, BufferPins};
use crate::common::config::QueryConfig;
use crate::query::memory::QueryMemory;
use crate::storage;

#[test]
fn escaped_buffer_retains_one_global_and_one_logical_charge_per_query() {
    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let first = ledger.view("one".into(), 1024);
    let second = ledger.view("two".into(), 1024);
    let limited = ledger.view("small".into(), 1);
    let buffer = Buffer::from_slice_ref([7_u8; 64]);
    let bytes = buffer.capacity();
    let stats = Arc::new(BackingStats::default());
    let pins = BufferPins::new(bytes, stats.clone());
    let pin_array = |query| {
        let array = UInt8Array::new(ScalarBuffer::new(buffer.clone(), 0, 64), None);
        storage::pin_data(array.to_data(), &mut |_| pins.acquire(query))
    };
    let escape = pin_array(&first).unwrap().buffers()[0].slice(63);
    let overlap = pin_array(&first).unwrap();
    let other = pin_array(&second).unwrap();
    assert!(pin_array(&limited).is_err());
    assert_eq!(
        (
            ledger.reserved(),
            first.reserved(),
            second.reserved(),
            limited.reserved()
        ),
        (bytes, bytes, bytes, 0)
    );
    assert_eq!((stats.live(), stats.retained()), (bytes, bytes));
    drop((pins, buffer, overlap, other, first, second));
    assert_eq!(escape.as_slice(), &[7]);
    assert_eq!(ledger.reserved(), bytes);
    drop(escape);
    assert_eq!(
        (ledger.reserved(), stats.live(), stats.retained()),
        (0, 0, 0)
    );
}

#[test]
fn concurrent_borrowers_share_one_global_reservation() {
    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let stats = Arc::new(BackingStats::default());
    let pins = Arc::new(BufferPins::new(512, stats.clone()));
    let start = Arc::new(Barrier::new(9));
    let acquired = Arc::new(Barrier::new(9));
    let release = Arc::new(Barrier::new(9));
    thread::scope(|scope| {
        for i in 0..8 {
            let pool = ledger.view(format!("borrower {i}"), 512);
            let pins = pins.clone();
            let start = start.clone();
            let acquired = acquired.clone();
            let release = release.clone();
            scope.spawn(move || {
                start.wait();
                let pin = pins.acquire(&pool).unwrap();
                assert_eq!(pool.reserved(), 512);
                acquired.wait();
                release.wait();
                drop(pin);
                assert_eq!(pool.reserved(), 0);
            });
        }
        start.wait();
        acquired.wait();
        assert_eq!((ledger.reserved(), stats.retained()), (512, 512));
        release.wait();
    });
    assert_eq!((ledger.reserved(), stats.retained()), (0, 0));
    assert_eq!(stats.live(), 512);
    drop(pins);
    assert_eq!(stats.live(), 0);
}

#[test]
fn failed_logical_claim_releases_new_retention_and_can_retry() {
    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let stats = Arc::new(BackingStats::default());
    let pins = BufferPins::new(512, stats.clone());
    let small = ledger.view("small".into(), 1);
    assert!(pins.acquire(&small).is_err());
    assert_eq!(
        (small.reserved(), ledger.reserved(), stats.retained()),
        (0, 0, 0)
    );
    let sufficient = ledger.view("sufficient".into(), 512);
    let pin = pins.acquire(&sufficient).unwrap();
    drop(pin);
    assert_eq!(
        (sufficient.reserved(), ledger.reserved(), stats.retained()),
        (0, 0, 0)
    );
}

#[test]
fn failed_initializer_slots_do_not_block_a_live_borrower_retry() {
    use std::sync::OnceLock;

    use datafusion::execution::memory_pool::MemoryConsumer;

    use super::super::QueryMemoryView;

    let ledger = QueryMemory::new(&QueryConfig::default()).unwrap();
    let stats = Arc::new(BackingStats::default());
    let pins = BufferPins::new(512, stats.clone());
    let pool = ledger.view("retry".into(), 1024);
    // A concurrent caller can still hold a failed slot after its initializer
    // returns. This state contains no lease and must not suppress a new attempt.
    let view = pool.downcast_ref::<QueryMemoryView>().unwrap();
    let full = MemoryConsumer::new("other query").register(&view.pool);
    full.try_grow(QueryConfig::default().memory_bytes as usize)
        .unwrap();
    let failed_global = Arc::new(OnceLock::new());
    pins.borrowers.lock().unwrap().retention = Arc::downgrade(&failed_global);
    thread::scope(|s| {
        s.spawn(|| assert!(pins.acquire(&pool).is_err()))
            .join()
            .unwrap()
    });
    assert!(matches!(failed_global.get(), Some(None)));
    assert!(pins.borrowers.lock().unwrap().retention.upgrade().is_none());
    full.free();
    // A third borrower can also arrive after publication of failure but before cleanup.
    pins.borrowers.lock().unwrap().retention = Arc::downgrade(&failed_global);
    let pin = pins
        .acquire(&pool)
        .expect("retry a completed failed global initializer");
    drop(pin);
    assert_eq!(ledger.reserved(), 0);
    let key = Arc::as_ptr(&view.used) as usize;
    let failed_local = Arc::new(OnceLock::new());
    pins.borrowers
        .lock()
        .unwrap()
        .queries
        .insert(key, Arc::downgrade(&failed_local));
    let local = MemoryConsumer::new("local consumer").register(&pool);
    local.try_grow(1024).unwrap();
    thread::scope(|s| {
        s.spawn(|| assert!(pins.acquire(&pool).is_err()))
            .join()
            .unwrap()
    });
    assert!(matches!(failed_local.get(), Some(None)));
    assert!(!pins.borrowers.lock().unwrap().queries.contains_key(&key));
    local.free();
    pins.borrowers
        .lock()
        .unwrap()
        .queries
        .insert(key, Arc::downgrade(&failed_local));
    let pin = pins
        .acquire(&pool)
        .expect("retry a completed failed query initializer");
    drop(pin);
    assert_eq!(
        (ledger.reserved(), pool.reserved(), stats.retained()),
        (0, 0, 0)
    );
}
