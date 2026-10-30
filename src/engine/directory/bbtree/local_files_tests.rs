use std::sync::Arc;
use std::{fs, io, mem};

use super::{LocalFiles, Retired};
use crate::resources::Ledger;

#[test]
fn failed_unlink_retains_charge_until_successful_retry() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("partial.bbtree");
    fs::write(&path, [1; 64]).unwrap();
    let ledger = Arc::new(Ledger::default());
    let owner = LocalFiles::new(ledger.clone(), 128);
    let mut file = owner.own(path.clone());
    file.reserve(64).unwrap();
    // Move into the same retirement operation used by OwnedFile::drop.
    let retired = Box::new(Retired {
        path: mem::take(&mut file.path),
        _lease: file.lease.take(),
        next: None,
    });
    owner.retire(retired, |_| {
        Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "injected unlink failure",
        ))
    });
    drop(file);
    assert!(path.exists());
    assert_eq!(ledger.used("exact local shards"), 64);
    owner.reclaim().unwrap();
    assert!(!path.exists());
    assert_eq!(ledger.used("exact local shards"), 0);
}

#[test]
fn unfinished_file_is_removed_and_releases_reserved_output() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("partial.bbtree");
    let ledger = Arc::new(Ledger::default());
    let owner = LocalFiles::new(ledger.clone(), 128);
    let mut file = owner.own(path.clone());
    file.reserve(128).unwrap();
    fs::write(&path, [1; 64]).unwrap();
    drop(file);
    assert!(!path.exists());
    assert_eq!(ledger.used("exact local shards"), 0);
}
