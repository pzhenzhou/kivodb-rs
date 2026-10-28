//! Exact uncompressed, dictionary-free IPC schemas shared by producer fixtures
//! and future consumers. Keys contain KeyCodec bytes, never JSON wrappers.
use std::collections::HashMap;
use std::sync::Arc;

use arrow_schema::{DataType as D, Field, Fields, Schema, SchemaRef};

use super::FormatError;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum DirectoryKind {
    Primary = 1,
    File = 2,
    Operation = 3,
    Revision = 4,
    Selection = 5,
    /// Durable GC work; this schema does not change analytics leaves.
    GcWork = 6,
    /// Durable retirement-source progress.
    GcSource = 7,
    /// Durable authenticated graph nodes and child edges.
    GcGraph = 8,
    /// Durable graph transition cursors and applied chunk markers.
    GcGraphJob = 9,
    /// Durable lexical discovery progress.
    GcSweep = 10,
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
fn page_ref() -> D {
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
        f("summary", summary(), false),
    ])
}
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
        f("integrity", object(), false),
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
fn stamp() -> D {
    structure(vec![u("revision"), u("mutation_ordinal")])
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
        vec![f("lower", D::Binary, true), f("child", page_ref(), false)]
    } else {
        let mut fields = vec![f("key", D::Binary, false)];
        fields.extend(match binding.directory {
            DirectoryKind::GcWork => super::page::gc_work::fields(),
            DirectoryKind::GcSource => super::page::gc_source::fields(),
            DirectoryKind::GcGraph => super::page::gc_graph::fields(),
            DirectoryKind::GcGraphJob => super::page::gc_graph_job::fields(),
            DirectoryKind::GcSweep => super::page::gc_sweep::fields(),
            DirectoryKind::Primary => vec![
                f("stamp", stamp(), false),
                f(
                    "location",
                    structure(vec![f("file_key", D::UInt32, false), u("ordinal")]),
                    false,
                ),
                // Exactly the first row holds the complete page-local table;
                // subsequent rows are null. This is not an IPC dictionary.
                f(
                    "file_keys",
                    list(structure(vec![
                        f("cluster_min", D::Binary, false),
                        f("file_id", D::Utf8, false),
                    ])),
                    true,
                ),
            ],
            DirectoryKind::File => vec![
                f("data_file", data_file(), false),
                f("deleted", selection_root(), false),
            ],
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
            DirectoryKind::Selection => vec![
                f("page", object(), false),
                u("span_start"),
                u("span_end"),
                u("cardinality"),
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
