//! Compare the logical candidate with the file accepted by the real writer.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_schema::DataType;
use serde_json::{Value, json};
use vortex::buffer::ByteBuffer;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::session::VortexSession;

use super::{Memory, Result, cpu_us, records};
use crate::common::config::FileWriteConfig;
use crate::common::identity::TableHistory;
use crate::resources::Ledger;
use crate::storage::analytics::file_write::{FILE_METADATA_BYTES, FileWriter, scratch_claim};
use crate::storage::data_write::{DataInput, candidate_bytes};
use crate::storage::segment_checksum;
use crate::storage::shredding::{self, statistics};
use crate::write::allocation_probe;

const ROWS: usize = 256;

fn input(paths: usize) -> Result<RecordBatch> {
    let docs = (0..ROWS)
        .map(|row| {
            Some(Value::Object(
                (0..paths)
                    .map(|i| (format!("k{i:04}"), json!(100_000 + i + row)))
                    .collect(),
            ))
        })
        .collect::<Vec<_>>();
    records((0..ROWS as i64).collect(), &docs)
}

// Count constant leaf inputs, including all-null residuals. A flat layout
// can hold different encodings, so its layout id cannot establish constancy.
fn constants(column: &ArrayRef) -> usize {
    if matches!(column.data_type(), DataType::Struct(_)) {
        return column.as_struct().columns().iter().map(constants).sum();
    }
    usize::from(column.slice(1, column.len() - 1) == column.slice(0, column.len() - 1))
}

fn report_file(session: &VortexSession, paths: usize, kind: &str, bytes: Vec<u8>) -> Result<()> {
    let size = bytes.len();
    let buffer = ByteBuffer::from(bytes);
    for sample in 0..5 {
        let start = cpu_us();
        let file = session
            .open_options()
            .include_metadata()
            .open_buffer(buffer.clone())?;
        segment_checksum::require_checksums(&file)?;
        let elapsed = cpu_us() - start;
        assert_eq!(file.row_count(), ROWS as u64);
        let footer = file.footer();
        let footer_bytes = size as u64 - footer.segments_end().unwrap();
        let metadata: u64 = footer
            .metadata_segments()
            .map(|(_, s)| u64::from(s.length))
            .sum();
        eprintln!(
            "DYN_FILE paths={paths} kind={kind} sample={sample} bytes={size} footer={footer_bytes} metadata={metadata} segments={} open_cpu_us={elapsed}",
            footer.segment_map().len()
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "isolated writer and in-memory Vortex open measurement"]
async fn path_cardinality() -> Result<()> {
    let session = segment_checksum::vortex_session(TokioRuntime::current());
    for paths in [16, 32, 48, 64, 80, 96, 128, 256, 512, 1024] {
        let batch = input(paths)?;
        let config = FileWriteConfig {
            shred_max_fields: paths,
            ..Default::default()
        };
        let shape = DataInput::inspect(&batch)?;
        let estimate = shredding::workspace_bytes(&batch, &config);
        let claim = scratch_claim(&shape, &batch, &config);
        let (result, live, peak) = allocation_probe::LIVE_BYTES.with(|state| {
            assert!(state.replace(Some((0, 0))).is_none());
            let result = shredding::encode(&batch, &config, estimate);
            let (live, peak) = state.take().unwrap();
            (result, live, peak)
        });
        let (candidate, outcome) = result?;
        assert_eq!(outcome, shredding::ShredOutcome::Shredded);
        let value = candidate.column(1);
        let layout = value.data_type().size();
        let typed = value
            .as_struct()
            .column_by_name("typed_value")
            .unwrap()
            .as_struct();
        let selected = typed.num_columns();
        let constant = constants(value);
        let nodes = DataInput::inspect(&candidate)?.array_nodes;
        let stats = statistics::packed(value, statistics::LIMIT)?;
        let covered = typed
            .fields()
            .iter()
            .filter(|f| {
                let key = statistics::key([f.name().as_str()]).unwrap();
                let DataType::Struct(parts) = f.data_type() else {
                    unreachable!()
                };
                let (_, leaf) = parts.find("typed_value").unwrap();
                let tag = statistics::physical_tag(leaf.data_type()).unwrap();
                statistics::lookup(&stats, &key, tag).is_some()
            })
            .count();
        let start = cpu_us();
        let bytes =
            candidate_bytes(&session, candidate, batch.schema(), config.footer_bytes).await?;
        let candidate_us = cpu_us() - start;
        report_file(&session, paths, "candidate", bytes)?;
        let dir = tempfile::tempdir()?;
        let writer = FileWriter::new(
            Arc::new(Memory::default()),
            Arc::new(Ledger::default()),
            config,
            dir.path().to_owned(),
            TableHistory {
                table_id: "cost".into(),
                history_id: "cardinality".into(),
            },
        )?;
        let start = cpu_us();
        let held = batch.clone();
        use std::sync::atomic::Ordering::Relaxed;
        allocation_probe::LIVE.store(0, Relaxed);
        allocation_probe::PEAK.store(0, Relaxed);
        allocation_probe::process_start();
        let files = writer.encode(batch)?.wait().await?;
        allocation_probe::process_stop();
        let writer_peak = allocation_probe::PEAK.load(Relaxed);
        let dictionary = held
            .column(1)
            .as_struct()
            .column(0)
            .as_binary::<i32>()
            .value_data()
            .len();
        let encode_us = cpu_us() - start;
        assert_eq!(files.len(), 1);
        let file = &files[0];
        let promoted = if file.dynamic_layout.is_some() {
            selected
        } else {
            0
        };
        assert!(writer_peak as u64 <= claim);
        assert!(layout as u64 <= FILE_METADATA_BYTES / 2);
        assert_eq!(promoted, selected);
        assert!(promoted >= paths.min(124));
        let actual_nodes = if promoted > 0 {
            nodes
        } else {
            shape.array_nodes
        };
        eprintln!(
            "DYN_B paths={paths} writer_peak={writer_peak} dictionary={dictionary} promoted={promoted} nodes={nodes} actual_nodes={actual_nodes} constant={constant} layout={layout} layout_cap={} covered={covered} stats={} estimate={estimate} claim={claim} peak={peak} live={live} candidate_cpu_us={candidate_us} encode_cpu_us={encode_us}",
            FILE_METADATA_BYTES / 2,
            stats.len()
        );
        report_file(&session, paths, "writer", file.verified()?)?;
        drop(files);
        writer.close().await?;
    }
    Ok(())
}
