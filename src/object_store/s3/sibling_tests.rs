//! Sibling clients must not multiply the database's I/O budgets or Close domain.
use futures_util::poll;

use super::*;
use crate::RuntimeObjects;

fn store() -> S3Store {
    S3Store::new(
        &S3Config {
            endpoint: "http://127.0.0.1:1".into(),
            bucket: "siblings".into(),
            prefix: "same-prefix".into(),
            region: "us-east-1".into(),
            force_path_style: true,
        },
        ObjectLimits::default(),
        Some(S3Credentials {
            access_key: "test".into(),
            secret_key: "test".into(),
            token: None,
        }),
    )
    .unwrap()
}

#[tokio::test]
async fn siblings_have_separate_clients_and_global_budgets() {
    let clients = RuntimeObjects::new(Arc::new(store())).unwrap();
    let stores = [
        &clients.write,
        &clients.index,
        &clients.checkpoint,
        &clients.maintenance,
        &clients.read,
    ];
    let slots = clients
        .write
        .slots
        .acquire_many(clients.write.limits.concurrent_requests as u32)
        .await
        .unwrap();
    let bytes = clients
        .index
        .bytes
        .acquire_many(clients.index.limits.io_bytes)
        .await
        .unwrap();
    let data = clients
        .checkpoint
        .data_slots
        .acquire_many(clients.checkpoint.limits.concurrent_requests as u32)
        .await
        .unwrap();
    for (position, store) in stores.iter().enumerate() {
        for previous in &stores[..position] {
            assert!(!Arc::ptr_eq(&store.metrics, &previous.metrics));
            assert!(
                !Arc::ptr_eq(&store.http, &previous.http),
                "each runtime needs its own HTTP client"
            );
        }
        assert!(store.slots.try_acquire().is_err());
        assert!(store.bytes.try_acquire().is_err());
        assert!(store.data_slots.try_acquire().is_err());
        assert_eq!(store.scope, clients.write.scope);
        assert_eq!(store.bucket_url, clients.write.bucket_url);
        assert_eq!(store.version_tag_bytes(), clients.write.version_tag_bytes());
        let token = clients
            .write
            .version_tag(Some("etag".into()), None)
            .unwrap();
        assert!(store.decode_version_tag(&token).is_ok());
    }
    drop((slots, bytes, data));
    for store in stores {
        assert_eq!(
            store.slots.available_permits(),
            store.limits.concurrent_requests
        );
        assert_eq!(
            store.bytes.available_permits(),
            store.limits.io_bytes as usize
        );
        assert_eq!(
            store.data_slots.available_permits(),
            store.limits.concurrent_requests
        );
    }
}

#[tokio::test]
async fn sibling_close_seals_all_clients_and_joins_accepted_work() {
    let original = store();
    let sibling = original.sibling().unwrap();
    let entered = original.enter().unwrap();
    let mut close = Box::pin(sibling.close());
    assert!(poll!(&mut close).is_pending());
    assert!(matches!(original.enter(), Err(ObjectError::Closed)));
    assert!(matches!(sibling.enter(), Err(ObjectError::Closed)));
    // A new sibling must inherit the sealed state, too.
    let late = sibling.sibling().unwrap();
    assert!(matches!(late.enter(), Err(ObjectError::Closed)));
    let mut second = Box::pin(original.close());
    assert!(poll!(&mut second).is_pending());
    drop(entered);
    close.await;
    second.await;
    late.close().await;
}
