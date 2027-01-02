//! Exact uncompressed, dictionary-free IPC schemas shared by producer fixtures
//! and future consumers. Keys contain KeyCodec bytes, never JSON wrappers.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType as D, Field, Fields, Schema, SchemaRef};

use super::FormatError;
pub use crate::domain::layout::DirectoryKind;

/// Fixed wire tags, independent of the in-memory enum representation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ResultKind {
    Schema = 1,
    Data = 2,
}

/// Every pack shares these exact identity/role/level bindings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PageSchema {
    pub directory: DirectoryKind,
    pub level: u8,
    pub table: String,
    pub history: String,
    pub comparator: [u8; 32],
}
impl PageSchema {
    pub(crate) fn key_cap(&self, cap: usize) -> usize {
        match self.directory {
            DirectoryKind::Files | DirectoryKind::Deletions => cap
                .saturating_mul(2)
                .saturating_add(2 + crate::domain::layout::refs::IDENTITY_CAP),
            _ => cap,
        }
    }
}
fn f(name: &str, ty: D, nullable: bool) -> Field {
    Field::new(name, ty, nullable)
}
fn u(name: &str) -> Field {
    f(name, D::UInt64, false)
}
fn hash(name: &str) -> Field {
    f(name, D::FixedSizeBinary(32), false)
}
fn structure(fields: Vec<Field>) -> D {
    D::Struct(fields.into())
}
fn list(ty: D) -> D {
    D::List(Arc::new(f("item", ty, false)))
}
pub(super) fn object() -> D {
    structure(vec![
        f("key", D::Utf8, false),
        f("version", D::Utf8, false),
        u("length"),
        hash("sha256"),
        f("kind", D::UInt8, false),
        u("format_version"),
    ])
}
fn coverage() -> D {
    structure(vec![
        u("first"),
        u("last"),
        u("revision_count"),
        u("data_count"),
        u("schema_count"),
    ])
}
fn summary() -> D {
    structure(vec![
        u("count"),
        f("coverage", coverage(), true),
        f("cluster_min", D::Binary, true),
        f("cluster_max", D::Binary, true),
    ])
}
fn file_summary() -> D {
    structure(vec![
        u("files"),
        u("rows"),
        u("covered"),
        u("deleted"),
        u("empty"),
        u("lower_prefix"),
        u("upper_prefix"),
    ])
}
fn page_ref() -> D {
    reference(summary())
}
pub(super) fn file_page_ref() -> D {
    reference(file_summary())
}
fn reference(stats: D) -> D {
    structure(vec![
        f("object", object(), false),
        u("footer_offset"),
        u("footer_length"),
        hash("footer_sha256"),
        u("offset"),
        u("length"),
        hash("sha256"),
        hash("schema"),
        u("decoded_bytes"),
        u("entry_count"),
        f("summary", stats, false),
    ])
}
/// Number of fields in [`data_file`]. Zonemap shards flatten these fields first.
pub(super) const DATA_FILE_FIELDS: usize = 9;
pub(super) fn data_file() -> D {
    structure(vec![
        f("file_id", D::Utf8, false),
        f("data", object(), false),
        u("row_count"),
        hash("schema"),
        u("layout_version"),
        hash("comparator"),
        f("cluster_min", D::Binary, false),
        f("cluster_max", D::Binary, false),
        f("metadata", object(), false),
    ])
}
pub(super) fn selection_root() -> D {
    structure(vec![
        f("table", D::Utf8, false),
        f("history", D::Utf8, false),
        f("file_id", D::Utf8, false),
        u("row_count"),
        u("cardinality"),
        f("mode", D::UInt8, false),
        f("pages", page_ref(), true),
        f("flat", object(), true),
    ])
}
fn gc_identity_type() -> D {
    structure(vec![
        f("key", D::Utf8, false),
        f("version", D::Utf8, false),
        u("length"),
        f("sha256", D::FixedSizeBinary(32), true),
    ])
}

fn gc_work_fields() -> Vec<Field> {
    vec![
        f("object", gc_identity_type(), false),
        f("source_kind", D::UInt8, false),
        f("source", gc_identity_type(), true),
        u("source_position"),
        f("state", D::UInt8, false),
        u("attempts"),
        u("retry_at_ms"),
        u("error_code"),
    ]
}

fn gc_source_fields() -> Vec<Field> {
    vec![
        f("table", D::Utf8, false),
        f("history", D::Utf8, false),
        f("completed_through", gc_identity_type(), true),
        f(
            "traversal",
            structure(vec![
                f("target_head", gc_identity_type(), false),
                f("current", gc_identity_type(), false),
                f("next_parent", gc_identity_type(), true),
                u("next_candidate"),
            ]),
            true,
        ),
    ]
}

#[cfg(test)]
pub(crate) fn gc_graph_fields() -> Vec<Field> {
    gc_graph_fields_inner()
}

fn gc_graph_fields_inner() -> Vec<Field> {
    vec![
        f("object", gc_identity_type(), false),
        f(
            "node",
            structure(vec![
                u("incoming"),
                u("roots"),
                f("coverage", D::UInt8, false),
                u("edges"),
            ]),
            true,
        ),
        f(
            "edge",
            structure(vec![u("ordinal"), f("child", gc_identity_type(), false)]),
            true,
        ),
    ]
}

#[cfg(test)]
pub(crate) fn gc_graph_job_fields() -> Vec<Field> {
    gc_graph_job_fields_inner()
}

fn gc_graph_job_fields_inner() -> Vec<Field> {
    vec![
        f("transition", D::Utf8, false),
        u("job"),
        f("phase", D::UInt8, false),
        f("root", gc_identity_type(), false),
        f("retained_root", gc_identity_type(), true),
        f("object", gc_identity_type(), false),
        u("next_edge"),
        u("applied_chunk"),
    ]
}

#[cfg(test)]
pub(crate) fn gc_sweep_fields() -> Vec<Field> {
    gc_sweep_fields_inner()
}

fn gc_sweep_fields_inner() -> Vec<Field> {
    vec![
        u("sweep_id"),
        f("prefix", D::UInt8, false),
        f("after_key", D::Utf8, true),
        f("state", D::UInt8, false),
        u("attempts"),
        u("retry_at_ms"),
        u("error_code"),
    ]
}

pub fn page_schema(binding: &PageSchema) -> Result<SchemaRef, FormatError> {
    if binding.table.is_empty()
        || binding.history.is_empty()
        || binding.table.len() > 256
        || binding.history.len() > 256
        || binding.level >= 32
    {
        return Err(FormatError::Corruption("page schema binding"));
    }
    let fields = if binding.level != 0 {
        let reference = match binding.directory {
            DirectoryKind::Files | DirectoryKind::Deletions => file_page_ref(),
            _ => page_ref(),
        };
        vec![f("lower", D::Binary, true), f("child", reference, false)]
    } else {
        let mut fields = vec![f("key", D::Binary, false)];
        fields.extend(match binding.directory {
            DirectoryKind::Files => vec![
                f("shard", object(), false),
                f("summary", file_summary(), false),
            ],
            DirectoryKind::Deletions => {
                vec![u("rows"), u("deleted"), f("selection", object(), true)]
            }
            DirectoryKind::GcWork => gc_work_fields(),
            DirectoryKind::GcSource => gc_source_fields(),
            DirectoryKind::GcGraph => gc_graph_fields_inner(),
            DirectoryKind::GcGraphJob => gc_graph_job_fields_inner(),
            DirectoryKind::GcSweep => gc_sweep_fields_inner(),
            DirectoryKind::Operation => vec![
                f("segment", object(), false),
                u("record_index"),
                u("revision"),
            ],
            DirectoryKind::Revision => vec![
                f("segment", object(), false),
                u("record_index"),
                f("record_kind", D::UInt8, false),
                hash("schema"),
            ],
        });
        fields
    };
    let comparator: String = binding
        .comparator
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect();
    Ok(Arc::new(Schema::new_with_metadata(
        fields,
        HashMap::from([
            (
                "kivodb.format".into(),
                match binding.directory {
                    DirectoryKind::GcWork => "gc-work-ipc/1",
                    DirectoryKind::GcSource => "gc-source-ipc/1",
                    DirectoryKind::GcGraph => "gc-graph-ipc/1",
                    DirectoryKind::GcGraphJob => "gc-graph-job-ipc/1",
                    DirectoryKind::GcSweep => "gc-sweep-ipc/1",
                    _ => "analytics-ipc/1",
                }
                .into(),
            ),
            (
                "kivodb.directory".into(),
                (binding.directory as u8).to_string(),
            ),
            ("kivodb.level".into(), binding.level.to_string()),
            ("kivodb.table".into(), binding.table.clone()),
            ("kivodb.history".into(), binding.history.clone()),
            ("kivodb.comparator".into(), comparator),
        ]),
    )))
}

pub fn result_schema() -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        vec![
            u("revision"),
            hash("schema"),
            f("record_kind", D::UInt8, false),
            f("schema_object", object(), true),
            f("operation_id", D::Utf8, true),
            f("request_digest", D::FixedSizeBinary(32), true),
            f("status", D::UInt8, true),
            f("affected_rows", D::UInt64, true),
            f("outcome_revision", D::UInt64, true),
            f("observed_c", D::UInt64, true),
        ],
        HashMap::from([("kivodb.format".into(), "analytics-results/1".into())]),
    ))
}

pub fn selection_schema() -> SchemaRef {
    Arc::new(Schema::new_with_metadata(
        vec![
            f("table", D::Utf8, false),
            f("history", D::Utf8, false),
            f("file_id", D::Utf8, false),
            u("row_count"),
            u("page_number"),
            u("span_start"),
            u("span_end"),
            u("cardinality"),
            f("encoding", D::UInt8, false),
            u("encoding_version"),
            f(
                "ranges",
                list(structure(vec![
                    f("start", D::UInt32, false),
                    f("end", D::UInt32, false),
                ])),
                true,
            ),
            f("positions", list(D::UInt16), true),
            f("bitmap", D::Binary, true),
        ],
        HashMap::from([("kivodb.format".into(), "analytics-selection/1".into())]),
    ))
}

/// Deterministic schema identity from the Arrow library's serialized schema.
/// It binds exact nested column order, nullability and authenticated metadata.
pub fn schema_identity(schema: &Schema) -> Result<[u8; 32], FormatError> {
    use sha2::{Digest, Sha256};
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut bytes, schema)
        .map_err(|_| FormatError::Corruption("schema encoding"))?;
    writer
        .finish()
        .map_err(|_| FormatError::Corruption("schema encoding"))?;
    drop(writer);
    #[cfg(test)]
    let _span = crate::object_store::hash_probe::measure(bytes.len() as u64);
    Ok(Sha256::digest(bytes).into())
}

/// Count fixed schema nodes without trusting any data buffer metadata.
pub fn schema_nodes(fields: &Fields) -> u64 {
    fields
        .iter()
        .map(|field| {
            1 + match field.data_type() {
                D::Struct(children) => schema_nodes(children),
                D::List(child) => schema_nodes(&vec![child.clone()].into()),
                _ => 0,
            }
        })
        .sum()
}
