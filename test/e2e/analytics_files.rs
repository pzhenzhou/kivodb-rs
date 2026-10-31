use std::sync::Arc;

use kivodb::database::Database;
use kivodb::object_store::{ObjectError, ReadTarget};

use super::proxy::{Fault, Proxy};
use super::{config, key, options, runtime, spec, store, upstream};

/// Incompressible rows (splitmix64), so the encoded file keeps the input size.
fn file_batch(rows: usize, bytes_per_row: usize) -> arrow_array::RecordBatch {
    let mut state = 0_u64;
    let values: Vec<Vec<u8>> = (0..rows)
        .map(|_| {
            (0..bytes_per_row.div_ceil(8))
                .flat_map(|_| {
                    state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
                    let mut z = state;
                    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                    (z ^ (z >> 31)).to_le_bytes()
                })
                .take(bytes_per_row)
                .collect()
        })
        .collect();
    let array = arrow_array::BinaryArray::from_iter_values(values.iter());
    arrow_array::RecordBatch::try_from_iter([("value", Arc::new(array) as arrow_array::ArrayRef)])
        .unwrap()
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_files_above_64_mib_and_at_256_mib_use_independent_upload_capacity() {
    use std::io::Write;

    use kivodb::storage::analytics::file_write::DataObjects;
    use sha2::{Digest, Sha256};
    runtime().block_on(async {
        let dir = tempfile::tempdir().unwrap();
        let mut cfg = config(
            &format!("http://{}", upstream()),
            &format!("analytics/{}/", uuid::Uuid::new_v4()),
            &dir,
        );
        cfg.objects.timeout = std::time::Duration::from_secs(60);
        cfg.analytics_write.retry_timeout = std::time::Duration::from_secs(120);
        let s3 = store(&cfg);
        let db = Database::initialize(s3.clone(), cfg.clone(), "analytics".into())
            .await
            .unwrap();
        let created = db
            .catalog()
            .create_table(spec("t"), options("create"))
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), dir.path().join("files"))
            .unwrap();
        assert_eq!(cfg.objects.max_object_bytes, 64 << 20);
        let mut files = writer
            .encode(file_batch(80, 1 << 20))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(files.len(), 1);
        let file = files.pop().unwrap();
        assert!(file.length() > 64 << 20);
        let length = file.length();
        let digest = file.digest();
        let uploaded = writer
            .upload(file.clone(), key("rust-analytics-1/large.vortex"))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(uploaded.rows, 80);
        let verified = DataObjects::verify_data(&*s3, key(uploaded.data.key()), length, digest)
            .await
            .unwrap();
        assert_eq!(verified.length, length);
        // A data upload creates one object; checksums live inside the file.
        assert!(matches!(
            s3.read(
                ReadTarget::Latest(key("rust-analytics-1/large.vortex.integrity")),
                1 << 20,
            )
            .await,
            Err(ObjectError::NotFound)
        ));
        let path = file.path().to_owned();
        drop(file);
        assert!(!path.exists());

        let source = dir.path().join("hard-cap.encoded");
        let source_copy = source.clone();
        let digest = tokio::task::spawn_blocking(move || {
            let mut file = std::fs::File::create(source_copy).unwrap();
            let buffer = [0_u8; 64 << 10];
            let mut hash = Sha256::new();
            for _ in 0..4096 {
                file.write_all(&buffer).unwrap();
                hash.update(buffer);
            }
            file.sync_all().unwrap();
            <[u8; 32]>::from(hash.finalize())
        })
        .await
        .unwrap();
        let file = writer
            .take_encoded_file(source, 256 << 20, digest, 1)
            .unwrap()
            .wait()
            .await
            .unwrap();
        let uploaded = writer
            .upload(file.clone(), key("rust-analytics-1/hard-cap.encoded"))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(uploaded.data.length(), 256 << 20);
        assert!(
            writer
                .take_encoded_file(dir.path().join("oversized"), (256 << 20) + 1, digest, 1)
                .is_err()
        );
        let confirmed = DataObjects::verify_data(&*s3, key(uploaded.data.key()), 256 << 20, digest)
            .await
            .unwrap();
        assert_eq!(confirmed.sha256, digest);
        drop(file);
        writer.close().await.unwrap();
        db.close().await.unwrap();
    });
}

#[test]
#[ignore = "requires isolated real S3 fixture"]
fn analytics_file_split_faults_cancellation_and_frozen_source_use_real_adapter() {
    use std::io::Write;
    use std::time::Duration;

    use kivodb::api::EngineError;
    runtime().block_on(async {
        let proxy = Proxy::start(upstream());
        let dir = tempfile::tempdir().unwrap();
        let prefix = format!("analytics-faults/{}/", uuid::Uuid::new_v4());
        let mut cfg = config(&proxy.endpoint, &prefix, &dir);
        cfg.analytics_write.target_bytes = 200 << 10;
        cfg.analytics_write.file_bytes = 256 << 10;
        cfg.analytics_write.temporary_bytes = 4 << 20;
        // The independent compaction writer must fit this fixture's small temp budget.
        cfg.compaction.target_bytes = cfg.analytics_write.file_bytes;
        let s3 = store(&cfg);
        let db = Database::initialize(s3.clone(), cfg.clone(), "analytics-faults".into())
            .await
            .unwrap();
        let created = db
            .catalog()
            .create_table(spec("t"), options("create"))
            .await
            .unwrap();
        let table = db.writer(&created.identity).unwrap();
        let writer = table
            .file_writer(s3.clone(), dir.path().join("files"))
            .unwrap();
        let files = writer
            .encode(file_batch(16, 64 << 10))
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(files.len() > 1);
        assert_eq!(files.iter().map(|f| f.rows()).sum::<u64>(), 16);
        for (index, file) in files.iter().enumerate() {
            let key = key(&format!("rust-analytics-1/split-{index}.vortex"));
            if index == 0 {
                proxy.arm_object(key.as_str(), Fault::LoseNextPut);
            }
            let uploaded = writer
                .upload(file.clone(), key)
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert_eq!(uploaded.data.length(), file.length());
            assert_eq!(uploaded.rows, file.rows());
        }
        let file = files[0].clone();
        drop(files);
        let before = proxy.writes();
        let mut source = std::fs::OpenOptions::new()
            .write(true)
            .open(file.path())
            .unwrap();
        source.write_all(b"changed").unwrap();
        drop(source);
        assert!(matches!(
            writer
                .upload(file.clone(), key("rust-analytics-1/changed.vortex"))
                .unwrap()
                .wait()
                .await,
            Err(EngineError::Corruption { .. })
        ));
        assert_eq!(proxy.writes(), before);
        drop(file);
        assert!(matches!(
            writer
                .encode(file_batch(1, 512 << 10))
                .unwrap()
                .wait()
                .await,
            Err(EngineError::ResourceExhausted { .. })
        ));

        let mut files = writer
            .encode(file_batch(1, 64))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let file = files.pop().unwrap();
        let object = key("rust-analytics-1/failure.vortex");
        proxy.window(
            format!("/{}/{prefix}{}", cfg.s3.bucket, object.as_str()),
            true,
            &["PUT", "GET"],
            Some(503),
            Duration::from_secs(10),
        );
        assert!(
            writer
                .upload(file.clone(), object)
                .unwrap()
                .wait()
                .await
                .is_err()
        );
        assert!(file.path().exists());
        proxy.end_window();
        drop(file);

        let mut files = writer
            .encode(file_batch(1, 64))
            .unwrap()
            .wait()
            .await
            .unwrap();
        let file = files.pop().unwrap();
        let path = file.path().to_owned();
        let object = key("rust-analytics-1/canceled.vortex");
        proxy.arm_object(object.as_str(), Fault::HoldNextPut);
        let ticket = writer.upload(file, object).unwrap();
        proxy.reached().await;
        drop(ticket);
        let owner = db.clone();
        let close = tokio::spawn(async move { owner.close().await });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(!close.is_finished());
        assert!(path.exists());
        proxy.release();
        close.await.unwrap().unwrap();
        assert!(!path.exists());
        db.close().await.unwrap();
    });
}
