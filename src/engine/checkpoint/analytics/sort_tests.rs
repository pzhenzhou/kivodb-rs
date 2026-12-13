//! Async spill reads preserve row order and checked EOF coverage.
use std::fs::File;

use arrow_ipc::writer::StreamWriter;
use tempfile::TempDir;

use super::{Row, Run};
use crate::domain::error::EngineError;

struct Fixture {
    _directory: TempDir,
    run: Run,
    rows: Vec<Row>,
}

fn fixture() -> Fixture {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("rows.arrow");
    let rows: Vec<_> = (0..2)
        .map(|ordinal| Row {
            cluster: vec![ordinal as u8],
            primary: vec![ordinal as u8],
            revision: ordinal + 1,
            mutation: 0,
            payload_row: ordinal,
        })
        .collect();
    let mut writer = StreamWriter::try_new(File::create(&path).unwrap(), &super::schema()).unwrap();
    for row in &rows {
        writer
            .write(&super::batch(std::slice::from_ref(row)).unwrap())
            .unwrap();
    }
    writer.finish().unwrap();
    Fixture {
        _directory: directory,
        run: Run::Spill { path, rows: 2 },
        rows,
    }
}

#[tokio::test]
async fn async_spill_reads_match_synchronous_rows_across_batches() {
    let fixture = fixture();
    let mut synchronous = fixture.run.open(4096).unwrap();
    let mut asynchronous = fixture.run.open_async(4096).await.unwrap();
    for row in fixture.rows {
        assert_eq!(synchronous.next().unwrap(), Some(row.clone()));
        assert_eq!(asynchronous.next_async().await.unwrap(), Some(row));
    }
    assert_eq!(synchronous.next().unwrap(), None);
    assert_eq!(asynchronous.next_async().await.unwrap(), None);
}

#[tokio::test]
async fn async_spill_reads_reject_both_missing_and_extra_rows() {
    let fixture = fixture();
    for advertised in [1, 3] {
        let Run::Spill { path, .. } = &fixture.run else {
            unreachable!()
        };
        let run = Run::Spill {
            path: path.clone(),
            rows: advertised,
        };
        let mut reader = run.open_async(4096).await.unwrap();
        let error = loop {
            match reader.next_async().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("incorrect row coverage must not become EOF"),
                Err(error) => break error,
            }
        };
        assert!(matches!(error, EngineError::Corruption { .. }));
    }
}
