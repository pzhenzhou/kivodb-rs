//! Fixed-prefix full rewrite. This module never changes table authority.
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Array, RecordBatch, UInt64Array};
use sha2::{Digest, Sha256};
use tokio::sync::OwnedSemaphorePermit;

use super::format::{self, VisibleFile};
use super::{
    Artifact, ArtifactKind, LocalReady, Manifest, ResultRecord, ResultSegment, Utilization, bound,
    corrupt, io, physical,
};
use crate::api::{EngineError, RevisionToken};
use crate::common::config::{CheckpointConfig, SchemaLimits, StorageLimits};
use crate::common::identity::{VersionStamp, fresh_id};
use crate::index::KeyCodec;
use crate::storage::{StorageError, VortexCodec};
use crate::wal::{MutationKind, RecordBody};
use crate::write::ReadView;

/// A reservation follows files through success and failed cleanup, not observers.
pub(crate) struct Directory {
    pub path: PathBuf,
    pub bytes: u64,
    permit: Option<OwnedSemaphorePermit>,
}
impl Directory {
    pub(crate) fn reserved(path: PathBuf, permit: OwnedSemaphorePermit) -> Self {
        Self {
            path,
            bytes: 0,
            permit: Some(permit),
        }
    }

    /// Move the directory reservation with blocking local work, including unwind.
    pub(crate) async fn blocking<T: Send + 'static>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> Result<T, EngineError> + Send + 'static,
    ) -> Result<T, EngineError> {
        let placeholder = Self {
            path: self.path.clone(),
            bytes: self.bytes,
            permit: None,
        };
        let mut owned = std::mem::replace(self, placeholder);
        let (returned, result) = tokio::task::spawn_blocking(move || {
            let result =
                std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| operation(&mut owned)))
                    .unwrap_or_else(|_| {
                        Err(super::worker_error("local directory worker panicked"))
                    });
            (owned, result)
        })
        .await
        .map_err(super::worker_error)?;
        *self = returned;
        result
    }

    pub fn cleanup(&mut self) -> Result<(), EngineError> {
        match std::fs::remove_dir_all(&self.path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(io(e)),
        }
        self.bytes = 0;
        self.permit.take();
        Ok(())
    }
}
pub(crate) struct Bundle {
    pub manifest: Manifest,
    pub directory: Directory,
    pub report: LocalReady,
}
pub(crate) struct Failure {
    pub error: EngineError,
    pub debt: Option<Directory>,
    pub cleanup_failure: Option<EngineError>,
    pub utilization: Utilization,
}
struct Sink<'a> {
    config: &'a CheckpointConfig,
    directory: &'a mut Directory,
    codec: VortexCodec,
    runtime: tokio::runtime::Handle,
    artifacts: Vec<Artifact>,
    descriptor_bytes: u64,
    resident_bytes: u64,
    peak_bytes: u64,
}
fn storage(e: StorageError) -> EngineError {
    match e {
        StorageError::ResourceExhausted { resource, limit } => {
            super::capacity(resource, limit as u64 + 1, limit as u64)
        }
        StorageError::Unsupported(_) => EngineError::Unsupported {
            operation: "checkpoint physical type",
        },
        e => corrupt(e),
    }
}
pub(super) fn codec(c: &CheckpointConfig) -> Result<VortexCodec, EngineError> {
    VortexCodec::new(
        StorageLimits {
            max_file_bytes: c.max_object_bytes,
            max_input_bytes: c.memory_bytes as usize,
            max_rows: c.max_rows,
            max_schema_bytes: (1 << 20).min(c.max_object_bytes),
            ..StorageLimits::default()
        },
        vortex::io::runtime::tokio::TokioRuntime::current(),
    )
    .map_err(storage)
}
impl Sink<'_> {
    fn bytes(&mut self, name: &str, bytes: &[u8]) -> Result<(), EngineError> {
        bound(
            "temporary bytes",
            self.directory.bytes.saturating_add(bytes.len() as u64),
            self.config.temp_bytes,
        )?;
        // Charge before I/O. A partial write remains cleanup debt.
        self.directory.bytes += bytes.len() as u64;
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(self.directory.path.join(name))
            .map_err(io)?;
        f.write_all(bytes).map_err(io)?;
        f.sync_all().map_err(io)
    }

    fn object(
        &mut self,
        kind: ArtifactKind,
        bytes: Vec<u8>,
        rows: u64,
        decoded_bytes: u64,
        schema: Option<arrow_schema::Schema>,
    ) -> Result<(), EngineError> {
        bound(
            "artifact descriptors",
            self.artifacts.len() as u64 + 1,
            self.config.max_artifacts as u64,
        )?;
        bound(
            "object bytes",
            bytes.len() as u64,
            self.config.max_object_bytes as u64,
        )?;
        let name = format!("object-{}.bin", self.artifacts.len());
        self.bytes(&name, &bytes)?;
        let descriptor = Artifact {
            format: 1,
            name,
            kind,
            bytes: bytes.len() as u64,
            sha256: Sha256::digest(&bytes).into(),
            rows,
            decoded_bytes: decoded_bytes
                .saturating_mul(4)
                .saturating_add(4096)
                .min(self.config.memory_bytes),
            schema,
            record_start: 0,
            key_range: None,
        };
        let available = self
            .config
            .memory_bytes
            .saturating_sub(self.resident_bytes)
            .saturating_sub(self.descriptor_bytes)
            / 32;
        let descriptor_size = format::encode(
            &descriptor,
            self.config.max_manifest_bytes.min(available as usize),
            "manifest bytes",
        )?
        .len() as u64;
        self.descriptor_bytes = self
            .descriptor_bytes
            .saturating_add(descriptor_size.saturating_mul(16));
        self.peak_bytes = self.peak_bytes.max(
            self.resident_bytes
                .saturating_add(self.descriptor_bytes)
                .saturating_add(bytes.len() as u64),
        );
        bound(
            "descriptor workspace",
            self.resident_bytes
                .saturating_add(self.descriptor_bytes)
                .saturating_add(bytes.len() as u64),
            self.config.memory_bytes,
        )?;
        self.artifacts.push(descriptor);
        Ok(())
    }

    fn complete_descriptor(
        &mut self,
        start: u64,
        range: super::KeyRange,
    ) -> Result<(), EngineError> {
        let available = self
            .config
            .memory_bytes
            .saturating_sub(self.resident_bytes)
            .saturating_sub(self.descriptor_bytes)
            / 16;
        let bytes = format::encode(
            &range,
            self.config.max_manifest_bytes.min(available as usize),
            "descriptor workspace",
        )?
        .len() as u64;
        self.descriptor_bytes = self
            .descriptor_bytes
            .saturating_add(bytes.saturating_add(32).saturating_mul(16));
        bound(
            "descriptor workspace",
            self.resident_bytes.saturating_add(self.descriptor_bytes),
            self.config.memory_bytes,
        )?;
        self.peak_bytes = self
            .peak_bytes
            .max(self.resident_bytes.saturating_add(self.descriptor_bytes));
        let descriptor = self.artifacts.last_mut().expect("inserted object");
        descriptor.record_start = start;
        descriptor.key_range = Some(range);
        Ok(())
    }

    fn encode(&self, batch: RecordBatch) -> Result<Vec<u8>, StorageError> {
        let available = self
            .config
            .memory_bytes
            .saturating_sub(self.resident_bytes)
            .saturating_sub(self.descriptor_bytes)
            / 2;
        let codec = self.codec.with_output_limit(available as usize);
        self.runtime.block_on(codec.encode(batch))
    }

    fn batch(&mut self, kind: ArtifactKind, batch: RecordBatch) -> Result<(), EngineError> {
        self.batch_at(kind, batch, 0)
    }

    fn batch_at(
        &mut self,
        kind: ArtifactKind,
        batch: RecordBatch,
        start: u64,
    ) -> Result<(), EngineError> {
        let key_range = physical::key_range(&batch)?;
        let schema = Some(batch.schema().as_ref().clone());
        let rows = batch.num_rows() as u64;
        let decoded = batch.get_array_memory_size() as u64;
        match self.encode(batch.clone()) {
            Ok(bytes) => {
                self.object(kind, bytes, rows, decoded, schema)?;
                self.complete_descriptor(start, key_range)
            }
            Err(StorageError::ResourceExhausted { .. }) if rows > 1 => {
                // Compact selections, not slices that retain the entire input.
                let middle = rows / 2;
                for range in [0..middle, middle..rows] {
                    let part_start = start + range.start;
                    let selection = UInt64Array::from(range.collect::<Vec<_>>());
                    let part = arrow_select::take::take_record_batch(&batch, &selection)
                        .map_err(corrupt)?;
                    self.batch_at(kind.clone(), part, part_start)?;
                }
                Ok(())
            }
            Err(error) => Err(storage(error)),
        }
    }
}
#[derive(Clone)]
struct Winner {
    stamp: VersionStamp,
    source: Option<(usize, usize)>,
}
/// Runs only inside a scheduler-owned blocking task with a full workspace lease.
pub(crate) struct Input {
    pub view: Arc<ReadView>,
    /// Complete uncovered interval (C,T]; the view pins base rows and results.
    pub records: crate::write::RunPin,
}
pub(crate) fn build(
    input: Input,
    c: CheckpointConfig,
    permit: OwnedSemaphorePermit,
) -> Result<Bundle, Box<Failure>> {
    let view = input.view;
    let records = input.records;
    let started = Instant::now();
    let mut usage = Utilization::default();
    let mut directory = Directory {
        path: PathBuf::from(&c.directory).join(fresh_id()),
        bytes: 0,
        permit: Some(permit),
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        if view.history_format().is_some() {
            return Err(EngineError::Unsupported {
                operation: "analytics incremental checkpoint",
            });
        }
        if c.base_bloom {
            return Err(EngineError::Unsupported {
                operation: "checkpoint Bloom",
            });
        }
        if records.interval() != (view.checkpoint(), view.queryable())
            || view.checkpoint() >= view.queryable()
        {
            return Err(EngineError::Unsupported {
                operation: "checkpoint requires complete base and tail",
            });
        }
        bound(
            "result records",
            view.queryable(),
            c.max_result_records as u64,
        )?;
        let definition_bytes = format::encode(
            view.schema().as_ref(),
            view.schema()
                .limits()
                .max_definition_bytes
                .min(c.memory_bytes as usize / 16),
            "schema workspace",
        )?;
        usage.input_bytes = definition_bytes.len() as u64;
        let mut results = ResultSegment {
            format: 1,
            history: view.identity().clone(),
            through: view.queryable(),
            records: Vec::new(),
        };
        let mut winners: HashMap<Vec<u8>, Winner> = HashMap::new();
        let mut batches = Vec::new();
        let mut map_bytes = 0u64;
        if let Some(base) = view.resident_base() {
            usage.input_bytes = usage.input_bytes.saturating_add(base.bytes);
            bound(
                "base rewrite workspace",
                usage.input_bytes.saturating_mul(16),
                c.memory_bytes,
            )?;
            results.records = base.results.records.clone();
            let mut files = HashMap::new();
            for (file, rows) in &base.data {
                files.insert(file, batches.len());
                batches.push(rows.clone());
            }
            for (key, row) in &base.primary {
                map_bytes = map_bytes.saturating_add(key.as_bytes().len() as u64 * 4 + 256);
                bound(
                    "base winner workspace",
                    usage
                        .input_bytes
                        .saturating_mul(16)
                        .saturating_add(map_bytes),
                    c.memory_bytes,
                )?;
                winners.insert(
                    key.as_bytes().to_vec(),
                    Winner {
                        stamp: row.stamp,
                        source: Some((
                            *files
                                .get(&row.file)
                                .ok_or_else(|| corrupt("base file missing"))?,
                            usize::try_from(row.ordinal).map_err(corrupt)?,
                        )),
                    },
                );
            }
        }
        for raw in records.records() {
            let record = &raw.record;
            let extra = match &record.body {
                RecordBody::Schema { definition } => format::encode(
                    &definition.definition,
                    view.schema().limits().max_definition_bytes,
                    "schema bytes",
                )?
                .len() as u64,
                RecordBody::Data {
                    operation_id,
                    payload,
                    ..
                } => {
                    operation_id.len() as u64
                        + payload
                            .as_ref()
                            .map(|batch| {
                                format::encode(
                                    batch.schema().as_ref(),
                                    1 << 20,
                                    "physical schema bytes",
                                )
                                .map(|b| b.len() as u64)
                            })
                            .transpose()?
                            .unwrap_or(0)
                }
            };
            usage.input_bytes = usage
                .input_bytes
                .saturating_add(raw.logical_bytes())
                .saturating_add(extra);
            // Reserve room for normalization, sorting, index keys and encode/decode.
            usage.workspace_bytes = usage
                .input_bytes
                .saturating_mul(16)
                .saturating_add(map_bytes);
            bound(
                "full rewrite workspace",
                usage.workspace_bytes,
                c.memory_bytes,
            )?;
            match &record.body {
                RecordBody::Schema { definition } => results.records.push(ResultRecord::Schema {
                    revision: record.revision,
                    schema_version: record.schema_version,
                    definition: definition.definition.clone(),
                }),
                RecordBody::Data {
                    operation_id,
                    request_digest,
                    result,
                    mutations,
                    payload,
                } => {
                    results.records.push(ResultRecord::Data {
                        revision: record.revision,
                        schema_version: record.schema_version,
                        operation: operation_id.clone(),
                        digest: *request_digest,
                        original: result.clone(),
                    });
                    let source = if let Some(batch) = payload {
                        let index = batches.len();
                        batches.push(physical::normalize(batch)?);
                        Some(index)
                    } else {
                        None
                    };
                    for (ordinal, mutation) in mutations.iter().enumerate() {
                        let stamp = VersionStamp {
                            revision: record.revision,
                            mutation_ordinal: ordinal as u64,
                        };
                        let source = match mutation.kind {
                            MutationKind::Delete => None,
                            MutationKind::Put => Some((
                                source.ok_or_else(|| corrupt("missing Put payload"))?,
                                usize::try_from(
                                    mutation
                                        .payload_row
                                        .ok_or_else(|| corrupt("missing Put row"))?,
                                )
                                .map_err(corrupt)?,
                            )),
                        };
                        if !winners.contains_key(&mutation.primary_key) {
                            bound(
                                "winner entries",
                                winners.len() as u64 + 1,
                                c.max_rows as u64,
                            )?;
                            map_bytes = map_bytes
                                .saturating_add(mutation.primary_key.len() as u64 * 4 + 256);
                            bound(
                                "full rewrite workspace",
                                usage
                                    .input_bytes
                                    .saturating_mul(16)
                                    .saturating_add(map_bytes),
                                c.memory_bytes,
                            )?;
                        }
                        let entry = winners
                            .entry(mutation.primary_key.clone())
                            .or_insert(Winner { stamp, source });
                        if stamp > entry.stamp {
                            *entry = Winner { stamp, source };
                        }
                    }
                }
            }
        }
        usage.workspace_bytes = usage
            .input_bytes
            .saturating_mul(16)
            .saturating_add(map_bytes);
        usage.result_records = results.records.len() as u64;
        let result_bytes = format::encode(&results, c.max_result_bytes, "result history bytes")?;
        usage.result_bytes = result_bytes.len() as u64;
        bound(
            "result decode workspace",
            usage.result_bytes.saturating_mul(16),
            c.memory_bytes,
        )?;
        let key_codec = KeyCodec::new(view.schema().limits());
        let bindings = batches
            .iter()
            .map(|batch| key_codec.bind(view.schema(), batch).map_err(corrupt))
            .collect::<Result<Vec<_>, _>>()?;
        let mut sorted = Vec::new();
        let mut dictionaries = physical::Dictionaries::new();
        for (pk, winner) in winners {
            if let Some((batch, row)) = winner.source {
                let keys = bindings[batch]
                    .encode_row_bounded(row as u64, c.memory_bytes as usize / 16)
                    .map_err(super::key_error)?;
                if keys.primary.as_bytes() != pk {
                    return Err(corrupt("winner primary key mismatch"));
                }
                physical::add_dictionary(
                    &keys,
                    &mut dictionaries,
                    c.memory_bytes.saturating_sub(usage.workspace_bytes),
                )?;
                sorted.push((keys.timeline, winner));
            }
        }
        usage.workspace_bytes = usage.workspace_bytes.saturating_add(dictionaries.bytes);
        physical::number_dictionaries(&mut dictionaries);
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        usage.winners = sorted.len() as u64;
        std::fs::create_dir_all(&c.directory).map_err(io)?;
        std::fs::create_dir(&directory.path).map_err(io)?;
        let mut sink = Sink {
            config: &c,
            directory: &mut directory,
            codec: codec(&c)?,
            runtime: tokio::runtime::Handle::current(),
            artifacts: Vec::new(),
            descriptor_bytes: 0,
            resident_bytes: usage.workspace_bytes,
            peak_bytes: usage.workspace_bytes,
        };
        sink.object(
            ArtifactKind::Results,
            result_bytes,
            view.queryable(),
            usage.result_bytes,
            None,
        )?;
        let mut visible = Vec::new();
        let mut start = 0;
        while start < sorted.len() {
            bound("data files", visible.len() as u64 + 1, c.max_files as u64)?;
            let first = sorted[start]
                .1
                .source
                .ok_or_else(|| corrupt("winner source"))?
                .0;
            let schema = batches[first].schema();
            let mut end = start;
            while end < sorted.len() && end - start < c.rows_per_file {
                let b = sorted[end]
                    .1
                    .source
                    .ok_or_else(|| corrupt("winner source"))?
                    .0;
                if batches[b].schema() != schema {
                    break;
                }
                end += 1;
            }
            let (data, encoded) = loop {
                let references = batches
                    .iter()
                    .map(|b| b as &RecordBatch)
                    .collect::<Vec<_>>();
                // Interleave only schema-compatible inputs. Unused source schemas can differ.
                let mut source_ids = Vec::new();
                let mut selected = Vec::new();
                for (_, winner) in &sorted[start..end] {
                    let (b, r) = winner.source.ok_or_else(|| corrupt("winner source"))?;
                    let i = match source_ids.iter().position(|id| *id == b) {
                        Some(i) => i,
                        None => {
                            source_ids.push(b);
                            source_ids.len() - 1
                        }
                    };
                    selected.push((i, r));
                }
                let sources = source_ids
                    .iter()
                    .map(|i| references[*i])
                    .collect::<Vec<_>>();
                let rows = arrow_select::interleave::interleave_record_batch(&sources, &selected)
                    .map_err(corrupt)?;
                let data = physical::data(
                    rows,
                    sorted[start..end]
                        .iter()
                        .map(|(_, w)| w.stamp.revision)
                        .collect(),
                    sorted[start..end]
                        .iter()
                        .map(|(_, w)| w.stamp.mutation_ordinal)
                        .collect(),
                )?;
                match sink.encode(data.clone()) {
                    Ok(bytes) => break (data, bytes),
                    Err(StorageError::ResourceExhausted { .. }) if end - start > 1 => {
                        end = start + (end - start) / 2;
                    }
                    Err(error) => return Err(storage(error)),
                }
            };
            let file = fresh_id();
            sink.object(
                ArtifactKind::Data {
                    file: file.clone(),
                    row_schema: schema.as_ref().clone(),
                },
                encoded,
                data.num_rows() as u64,
                data.get_array_memory_size() as u64,
                Some(data.schema().as_ref().clone()),
            )?;
            sink.complete_descriptor(
                0,
                super::KeyRange {
                    lower: sorted[start].0.as_bytes().to_vec(),
                    upper: sorted[end - 1].0.as_bytes().to_vec(),
                },
            )?;
            let mut index_config = c.clone();
            index_config.memory_bytes = c
                .memory_bytes
                .saturating_sub(sink.resident_bytes)
                .saturating_sub(sink.descriptor_bytes);
            physical::indexes(
                view.schema(),
                &data,
                &schema,
                &file,
                &index_config,
                &dictionaries,
                |kind, batch, key_bytes| {
                    sink.resident_bytes = sink.resident_bytes.saturating_add(key_bytes);
                    let result = sink.batch(kind, batch);
                    sink.resident_bytes -= key_bytes;
                    result
                },
            )?;
            visible.push(VisibleFile {
                file,
                rows: (end - start) as u64,
            });
            start = end;
        }
        let manifest = Manifest {
            format: 1,
            index_format: 1,
            key_codec: 1,
            result_format: 1,
            history: view.identity().clone(),
            generation: view
                .resident_base()
                .map_or(2, |b| b.manifest.generation + 1),
            target: view.queryable(),
            publication: fresh_id(),
            parent: view.base_manifest().cloned(),
            definition: serde_json::from_slice(&definition_bytes).map_err(corrupt)?,
            artifacts: std::mem::take(&mut sink.artifacts),
            all_visible: visible,
            results_from: 1,
            results_through: view.queryable(),
        };
        results.validate(&manifest, &c, view.schema().limits())?;
        let bytes = manifest.encode(&c, view.schema().limits())?;
        sink.bytes("manifest.json", &bytes)?;
        std::fs::File::open(&sink.directory.path)
            .map_err(io)?
            .sync_all()
            .map_err(io)?;
        usage.artifact_bytes = sink.directory.bytes;
        usage.artifact_count = manifest.artifacts.len();
        usage.workspace_bytes = sink.peak_bytes;
        drop(sink);
        // Independent validation reuses the workspace after private build roots die.
        drop(bindings);
        drop(batches);
        drop(sorted);
        drop(dictionaries);
        drop(results);
        drop(definition_bytes);
        validate(&directory.path, &c, view.schema().limits())?;
        Ok(manifest)
    }))
    .unwrap_or_else(|_| Err(super::worker_error("checkpoint artifact worker panicked")));
    usage.build_time = started.elapsed();
    match result {
        Ok(manifest) => {
            let report = LocalReady {
                compaction: None,
                target: RevisionToken {
                    identity: manifest.history.clone(),
                    revision: manifest.target,
                },
                publication: Some(manifest.publication.clone()),
                utilization: usage,
            };
            Ok(Bundle {
                manifest,
                directory,
                report,
            })
        }
        Err(error) => {
            let (debt, cleanup_failure) = match directory.cleanup() {
                Ok(()) => (None, None),
                Err(error) => (Some(directory), Some(error)),
            };
            Err(Box::new(Failure {
                error,
                debt,
                cleanup_failure,
                utilization: usage,
            }))
        }
    }
}
pub(crate) fn read(path: &Path, limit: u64) -> Result<Vec<u8>, EngineError> {
    use std::io::Read;
    let f = std::fs::File::open(path).map_err(io)?;
    bound("local read bytes", f.metadata().map_err(io)?.len(), limit)?;
    let mut bytes = Vec::new();
    f.take(limit.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(io)?;
    bound("local read bytes", bytes.len() as u64, limit)?;
    Ok(bytes)
}
/// Validate a complete local proposal independently of its producing runtime.
/// Call on a bounded blocking worker. This does not install a checkpoint.
pub fn validate(
    path: &Path,
    c: &CheckpointConfig,
    schema_limits: &SchemaLimits,
) -> Result<Manifest, EngineError> {
    c.validate().map_err(|e| EngineError::InvalidInput {
        reason: e.to_string(),
    })?;
    let manifest = Manifest::decode(
        &read(&path.join("manifest.json"), c.max_manifest_bytes as u64)?,
        c,
        schema_limits,
    )?;
    let def = manifest.validate(c, schema_limits)?;
    let codec = codec(c)?;
    let runtime = tokio::runtime::Handle::current();
    let load = |a: &Artifact| -> Result<Vec<u8>, EngineError> {
        let b = read(&path.join(&a.name), c.max_object_bytes as u64)?;
        if b.len() as u64 != a.bytes || <[u8; 32]>::from(Sha256::digest(&b)) != a.sha256 {
            return Err(corrupt("artifact digest/length"));
        }
        Ok(b)
    };
    let restore = |a: &Artifact| -> Result<RecordBatch, EngineError> {
        let b = load(a)?;
        let schema = Arc::new(a.schema.clone().ok_or_else(|| corrupt("artifact schema"))?);
        let restored = runtime
            .block_on(codec.restore(b, schema, a.rows as usize))
            .map_err(storage)?;
        bound(
            "decoded artifact",
            restored.get_array_memory_size() as u64,
            a.decoded_bytes,
        )?;
        Ok(restored)
    };
    let result = manifest
        .artifacts
        .iter()
        .find(|a| a.kind == ArtifactKind::Results)
        .ok_or_else(|| corrupt("missing results"))?;
    let bytes = load(result)?;
    bound(
        "result history bytes",
        bytes.len() as u64,
        c.max_result_bytes as u64,
    )?;
    bound(
        "result decode workspace",
        (bytes.len() as u64).saturating_mul(16),
        c.memory_bytes,
    )?;
    let results: ResultSegment = serde_json::from_slice(&bytes).map_err(corrupt)?;
    results.validate(&manifest, c, schema_limits)?;
    let key_codec = KeyCodec::new(def.limits());
    let mut dictionaries = physical::Dictionaries::new();
    for a in &manifest.artifacts {
        if let ArtifactKind::Data { row_schema, .. } = &a.kind {
            let data = restore(a)?;
            let rows = physical::rows(&data, row_schema)?;
            let binding = key_codec.bind(&def, &rows).map_err(corrupt)?;
            for r in 0..rows.num_rows() {
                physical::add_dictionary(
                    &binding
                        .encode_row_bounded(r as u64, c.memory_bytes as usize / 16)
                        .map_err(super::key_error)?,
                    &mut dictionaries,
                    c.memory_bytes / 4,
                )?;
            }
        }
    }
    physical::number_dictionaries(&mut dictionaries);
    let mut pks = std::collections::HashSet::new();
    let mut pk_bytes = 0u64;
    let mut previous = None;
    let mut checked = std::collections::HashSet::new();
    for a in &manifest.artifacts {
        if let ArtifactKind::Data { file, row_schema } = &a.kind {
            let data = restore(a)?;
            let rows = physical::rows(&data, row_schema)?;
            let revisions = data
                .column(1)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("revision type"))?;
            let ordinals = data
                .column(2)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .ok_or_else(|| corrupt("ordinal type"))?;
            if revisions.null_count() != 0 || ordinals.null_count() != 0 {
                return Err(corrupt("null stamp"));
            }
            let expected = physical::data(
                rows.clone(),
                revisions.values().to_vec(),
                ordinals.values().to_vec(),
            )?;
            if expected.schema() != data.schema() {
                return Err(corrupt("data physical schema"));
            }
            let key_codec = KeyCodec::new(def.limits());
            let binding = key_codec.bind(&def, &rows).map_err(corrupt)?;
            let lower = binding
                .encode_row_bounded(0, c.memory_bytes as usize / 16)
                .map_err(super::key_error)?
                .timeline;
            let upper = binding
                .encode_row_bounded(rows.num_rows() as u64 - 1, c.memory_bytes as usize / 16)
                .map_err(super::key_error)?
                .timeline;
            if a.key_range.as_ref().is_none_or(|range| {
                range.lower != lower.as_bytes() || range.upper != upper.as_bytes()
            }) {
                return Err(corrupt("data key range"));
            }
            for r in 0..rows.num_rows() {
                let revision = revisions.value(r);
                let ordinal = ordinals.value(r);
                match revision
                    .checked_sub(1)
                    .and_then(|i| results.records.get(i as usize))
                {
                    Some(ResultRecord::Data { original, .. })
                        if ordinal < original.affected_rows => {}
                    _ => return Err(corrupt("winner result/stamp")),
                }
                let keys = binding
                    .encode_row_bounded(r as u64, c.memory_bytes as usize / 16)
                    .map_err(super::key_error)?;
                pk_bytes = pk_bytes.saturating_add(keys.primary.as_bytes().len() as u64 * 4 + 128);
                bound("validation primary workspace", pk_bytes, c.memory_bytes / 4)?;
                if !pks.insert(keys.primary)
                    || previous.as_ref().is_some_and(|p| p > &keys.timeline)
                {
                    return Err(corrupt("winner uniqueness/order"));
                }
                previous = Some(keys.timeline);
                bound(
                    "validation winner entries",
                    pks.len() as u64,
                    c.max_rows as u64,
                )?;
            }
            physical::indexes(
                &def,
                &data,
                row_schema,
                file,
                c,
                &dictionaries,
                |kind, expected, _key_bytes| {
                    let mut position = 0usize;
                    for descriptor in manifest.artifacts.iter().filter(|a| a.kind == kind) {
                        let actual = restore(descriptor)?;
                        let range = physical::key_range(&actual)?;
                        if descriptor.record_start != position as u64
                            || descriptor
                                .key_range
                                .as_ref()
                                .is_none_or(|r| r.lower != range.lower || r.upper != range.upper)
                        {
                            return Err(corrupt("index descriptor range"));
                        }
                        let end = position
                            .checked_add(actual.num_rows())
                            .ok_or_else(|| corrupt("index range overflow"))?;
                        if matches!(kind, ArtifactKind::Field { .. }) {
                            physical::validate_postings(&actual, a.rows)?;
                        }
                        if actual.num_rows() == 0
                            || end > expected.num_rows()
                            || actual != expected.slice(position, actual.num_rows())
                        {
                            return Err(corrupt("index typed keys/RowRef/posting mismatch"));
                        }
                        position = end;
                        checked.insert(descriptor.name.clone());
                    }
                    if position != expected.num_rows() {
                        return Err(corrupt("missing index coverage"));
                    }
                    Ok(())
                },
            )?;
        }
    }
    if manifest.artifacts.iter().any(|a| {
        matches!(
            a.kind,
            ArtifactKind::Ordered { .. } | ArtifactKind::Field { .. }
        ) && !checked.contains(&a.name)
    }) {
        return Err(corrupt("extra index coverage"));
    }
    Ok(manifest)
}
