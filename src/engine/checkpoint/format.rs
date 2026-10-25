//! Independent control formats. No Rust map layout or memory row identity persists.
use std::collections::HashSet;
use std::io::Write;

use arrow_schema::Schema;
use serde::{Deserialize, Serialize};

use super::{bound, capacity, corrupt};
use crate::api::EngineError;
use crate::common::config::{CheckpointConfig, SchemaLimits};
use crate::common::identity::LogIdentity;
use crate::common::schema::{FieldPath, TableDef};
use crate::object_store::ObjectIdentity;
use crate::wal::OperationResult;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ArtifactKind {
    Data {
        file: String,
        row_schema: Schema,
    },
    Ordered {
        file: String,
        physical_key: u64,
        aliases: Vec<u64>,
    },
    Field {
        file: String,
        path: FieldPath,
    },
    Results,
}
/// A local immutable object descriptor. Remote version tokens are assigned only
/// by the object owner in the later upload/publication protocol.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KeyRange {
    pub lower: Vec<u8>,
    pub upper: Vec<u8>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Artifact {
    pub format: u32,
    pub name: String,
    pub kind: ArtifactKind,
    pub bytes: u64,
    pub sha256: [u8; 32],
    pub rows: u64,
    pub decoded_bytes: u64,
    pub schema: Option<Schema>,
    pub record_start: u64,
    pub key_range: Option<KeyRange>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VisibleFile {
    pub file: String,
    pub rows: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    pub format: u32,
    pub index_format: u32,
    pub key_codec: u32,
    pub result_format: u32,
    pub history: LogIdentity,
    pub generation: u64,
    pub target: u64,
    pub publication: String,
    pub parent: Option<ObjectIdentity>,
    pub definition: serde_json::Value,
    pub artifacts: Vec<Artifact>,
    pub all_visible: Vec<VisibleFile>,
    pub results_from: u64,
    pub results_through: u64,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ResultRecord {
    Schema {
        revision: u64,
        schema_version: u64,
        definition: serde_json::Value,
    },
    Data {
        revision: u64,
        schema_version: u64,
        operation: String,
        digest: [u8; 32],
        original: OperationResult,
    },
}
impl ResultRecord {
    pub fn revision(&self) -> u64 {
        match self {
            Self::Schema { revision, .. } | Self::Data { revision, .. } => *revision,
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResultSegment {
    pub format: u32,
    pub history: LogIdentity,
    pub through: u64,
    pub records: Vec<ResultRecord>,
}
impl Manifest {
    pub fn encode(
        &self,
        config: &CheckpointConfig,
        schema_limits: &SchemaLimits,
    ) -> Result<Vec<u8>, EngineError> {
        self.validate(config, schema_limits)?;
        encode(self, config.max_manifest_bytes, "manifest bytes")
    }

    pub fn decode(
        bytes: &[u8],
        config: &CheckpointConfig,
        schema_limits: &SchemaLimits,
    ) -> Result<Self, EngineError> {
        bound(
            "manifest bytes",
            bytes.len() as u64,
            config.max_manifest_bytes as u64,
        )?;
        bound(
            "manifest decode workspace",
            (bytes.len() as u64).saturating_mul(16),
            config.memory_bytes,
        )?;
        let manifest: Self = serde_json::from_slice(bytes).map_err(corrupt)?;
        manifest.validate(config, schema_limits)?;
        Ok(manifest)
    }

    pub fn validate(
        &self,
        config: &CheckpointConfig,
        schema_limits: &SchemaLimits,
    ) -> Result<TableDef, EngineError> {
        if self.format != 1
            || self.index_format != 1
            || self.key_codec != 1
            || self.result_format != 1
        {
            return Err(EngineError::Unsupported {
                operation: "checkpoint format version",
            });
        }
        let def = TableDef::decode(
            &encode(
                &self.definition,
                schema_limits.max_definition_bytes,
                "schema bytes",
            )?,
            schema_limits,
        )
        .map_err(corrupt)?;
        if self.history != *def.identity()
            || self.generation < 2
            || self.generation.saturating_sub(1) > self.target
            || self.target == 0
            || self.publication.is_empty()
            || self.results_from != 1
            || self.results_through != self.target
        {
            return Err(corrupt("checkpoint identity/coverage"));
        }
        bound(
            "artifact descriptors",
            self.artifacts.len() as u64,
            config.max_artifacts as u64,
        )?;
        let total_bytes = self
            .artifacts
            .iter()
            .try_fold(0u64, |n, a| n.checked_add(a.bytes))
            .ok_or_else(|| corrupt("artifact byte sum overflow"))?;
        bound("temporary bytes", total_bytes, config.temp_bytes)?;
        let total_rows = self
            .all_visible
            .iter()
            .try_fold(0u64, |n, a| n.checked_add(a.rows))
            .ok_or_else(|| corrupt("visible row sum overflow"))?;
        bound("visible rows", total_rows, config.max_rows as u64)?;
        let mut names = HashSet::new();
        let mut files = HashSet::new();
        let mut results = 0;
        for a in &self.artifacts {
            if a.format != 1 {
                return Err(EngineError::Unsupported {
                    operation: "artifact format version",
                });
            }
            if !safe_name(&a.name) || !names.insert(&a.name) || a.bytes == 0 {
                return Err(corrupt("artifact name/length"));
            }
            bound("object bytes", a.bytes, config.max_object_bytes as u64)?;
            bound("decoded artifact", a.decoded_bytes, config.memory_bytes)?;
            if a.record_start.checked_add(a.rows).is_none() {
                return Err(corrupt("artifact record range"));
            }
            if a.kind == ArtifactKind::Results {
                if a.key_range.is_some() || a.record_start != 0 {
                    return Err(corrupt("result range"));
                }
            } else {
                let range = a
                    .key_range
                    .as_ref()
                    .ok_or_else(|| corrupt("missing key range"))?;
                if range.lower.is_empty() || range.lower > range.upper || a.rows == 0 {
                    return Err(corrupt("invalid key range"));
                }
            }
            if let ArtifactKind::Data { file, .. } = &a.kind {
                if a.record_start != 0 {
                    return Err(corrupt("data record range"));
                }
                if file.is_empty()
                    || !files.insert(file)
                    || a.rows == 0
                    || a.rows > config.rows_per_file as u64
                {
                    return Err(corrupt("data domain"));
                }
            }
            if a.kind == ArtifactKind::Results {
                results += 1;
                if a.schema.is_some() || a.rows != self.target {
                    return Err(corrupt("result descriptor"));
                }
            } else if a.schema.is_none() {
                return Err(corrupt("missing physical schema"));
            }
        }
        bound("data files", files.len() as u64, config.max_files as u64)?;
        let mut visible = HashSet::new();
        for v in &self.all_visible {
            let data = self
                .artifacts
                .iter()
                .find(|a| matches!(&a.kind, ArtifactKind::Data {file,..} if *file==v.file))
                .ok_or_else(|| corrupt("visibility domain"))?;
            if !visible.insert(&v.file) || v.rows != data.rows {
                return Err(corrupt("visibility coverage"));
            }
        }
        if results != 1 || files != visible {
            return Err(corrupt("incomplete checkpoint coverage"));
        }
        for a in &self.artifacts {
            match &a.kind {
                ArtifactKind::Ordered { file, .. } | ArtifactKind::Field { file, .. }
                    if !files.contains(file) =>
                {
                    return Err(corrupt("dangling index domain"));
                }
                _ => {}
            }
        }
        Ok(def)
    }
}
impl ResultSegment {
    pub fn validate(
        &self,
        manifest: &Manifest,
        config: &CheckpointConfig,
        schema_limits: &SchemaLimits,
    ) -> Result<(), EngineError> {
        if self.format != 1 {
            return Err(EngineError::Unsupported {
                operation: "result format version",
            });
        }
        if self.history != manifest.history
            || self.through != manifest.target
            || self.records.len() as u64 != self.through
        {
            return Err(corrupt("result history coverage"));
        }
        bound(
            "result records",
            self.records.len() as u64,
            config.max_result_records as u64,
        )?;
        let def = manifest.validate(config, schema_limits)?;
        let mut ids = HashSet::new();
        for (n, r) in self.records.iter().enumerate() {
            if r.revision() != n as u64 + 1 {
                return Err(corrupt("result revision gap"));
            }
            match r {
                ResultRecord::Data {
                    operation,
                    original,
                    revision,
                    schema_version,
                    ..
                } => {
                    if operation.is_empty()
                        || !ids.insert(operation)
                        || *schema_version != def.schema_version()
                        || original.revision != *revision
                        || original.observed_checkpoint > *revision
                        || (original.status == crate::wal::OperationStatus::ConditionNotMet
                            && original.affected_rows != 0)
                    {
                        return Err(corrupt("original result"));
                    }
                }
                ResultRecord::Schema {
                    definition,
                    schema_version,
                    ..
                } => {
                    let d = TableDef::decode(
                        &encode(
                            definition,
                            schema_limits.max_definition_bytes,
                            "schema bytes",
                        )?,
                        schema_limits,
                    )
                    .map_err(corrupt)?;
                    if d.identity() != &self.history
                        || d.schema_version() != *schema_version
                        || definition != &manifest.definition
                    {
                        return Err(corrupt("result schema position"));
                    }
                }
            }
        }
        Ok(())
    }
}
pub(crate) fn safe_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 128
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.'))
        && name != "."
        && name != ".."
}
pub(crate) fn encode(
    value: &impl Serialize,
    limit: usize,
    resource: &'static str,
) -> Result<Vec<u8>, EngineError> {
    struct Sink {
        bytes: Vec<u8>,
        limit: usize,
        exceeded: bool,
    }
    impl Write for Sink {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if b.len() > self.limit.saturating_sub(self.bytes.len()) {
                self.exceeded = true;
                return Err(std::io::Error::other("limit"));
            }
            self.bytes.extend_from_slice(b);
            Ok(b.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut sink = Sink {
        bytes: Vec::new(),
        limit,
        exceeded: false,
    };
    let r = serde_json::to_writer(&mut sink, value);
    if sink.exceeded {
        return Err(capacity(resource, limit as u64 + 1, limit as u64));
    }
    r.map_err(corrupt)?;
    Ok(sink.bytes)
}
