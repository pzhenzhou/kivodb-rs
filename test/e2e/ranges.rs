//! Pinned Range reads through the production S3 adapter and real fixture.
use std::time::Duration;

use kivodb::object_store::{ObjectError, ReadTarget, WriteCondition};

use super::proxy;

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn b1_3_s3_ranges_pin_versions_and_send_one_attempt() {
    super::runtime().block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let proxy = proxy::Proxy::start(super::upstream());
        let prefix = format!("rust-range/{}/", uuid::Uuid::new_v4());
        let config = super::config(&proxy.endpoint, &prefix, &directory);
        let store = super::store(&config);
        let model: Vec<u8> = (0..64).collect();
        let pin = store
            .put(
                super::key("object"),
                super::bytes(&model),
                WriteCondition::IfAbsent,
            )
            .await
            .unwrap();
        for range in [0..1, 7..23, 63..64, 0..64] {
            let actual = store
                .read_range(&pin, range.start, range.end, model.len())
                .await
                .unwrap();
            assert_eq!(
                actual.as_ref(),
                &model[range.start as usize..range.end as usize]
            );
        }
        let replacement: Vec<u8> = model.iter().map(|byte| byte ^ 0xff).collect();
        let current = store
            .put(
                pin.key.clone(),
                super::bytes(&replacement),
                WriteCondition::IfVersion(pin.version.clone()),
            )
            .await
            .unwrap();
        let before = proxy.counts().2;
        assert!(matches!(
            store.read_range(&pin, 7, 23, 16).await,
            Err(ObjectError::PreconditionFailed)
        ));
        assert_eq!(
            proxy.counts().2 - before,
            1,
            "one request, no retry or probe"
        );
        assert_eq!(
            store
                .read_range(&current, 7, 23, 16)
                .await
                .unwrap()
                .as_ref(),
            &replacement[7..23]
        );
        let mut absent = current.clone();
        absent.key = super::key("missing");
        // SeaweedFS returns 412 for both missing and overwritten pinned keys.
        // One conditional response cannot distinguish them. Neither may return bytes.
        let before = proxy.counts().2;
        assert!(matches!(
            store.read_range(&absent, 0, 1, 1).await,
            Err(ObjectError::PreconditionFailed)
        ));
        assert_eq!(
            proxy.counts().2 - before,
            1,
            "one request, no retry or probe"
        );
        let mut wrong_length = current.clone();
        wrong_length.length += 1;
        assert!(matches!(
            store.read_range(&wrong_length, 7, 23, 16).await,
            Err(ObjectError::Corruption(_))
        ));
        for status in [503, 429] {
            proxy.window(
                format!("/kivodb-rs-tests/{prefix}object"),
                true,
                &["GET"],
                Some(status),
                Duration::from_secs(60),
            );
            assert!(matches!(
                store.read_range(&current, 7, 23, 16).await,
                Err(ObjectError::Transient(_))
            ));
            assert_eq!(
                proxy.counts(),
                (1, 1, 0),
                "one failing attempt must send one GET"
            );
        }
        proxy.end_window();
        // Also confirm the ordinary whole-object API remains usable.
        assert_eq!(
            store
                .read(ReadTarget::Pinned(current), model.len())
                .await
                .unwrap()
                .bytes
                .as_slice(),
            replacement
        );
        store.close().await;
    });
}
