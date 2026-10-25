//! Bounded control descriptors. GC work entries remain in Arrow IPC pages.
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::api::EngineError;
use crate::catalog::{CatalogError, persistence};
use crate::checkpoint;
use crate::common::config::{AnalyticsFormatLimits, GcPersistenceConfig};
use crate::gc::control::{GcRevision, decimal};
use crate::object_store::{self, ObjectBytes, ObjectIdentity, ObjectKey, ObjectVersion};
use crate::storage::analytics::tree::Tree;
use crate::storage::analytics::{
    ByteRange, DirectoryKind, GC_PACK_KEY_PREFIX, ObjectKind, ObjectRef, PackRef, PageRef,
    PageSchema, SubtreeSummary,
};

const FORMAT: &str = "kivodb.gc-source-work-graph-job-sweep-snapshot/1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    format: String,
    pub database: String,
    pub fence: String,
    pub revision: GcRevision,
    pub limits: AnalyticsFormatLimits,
    #[serde(deserialize_with = "required_root")]
    pub work: Option<Root>,
    #[serde(deserialize_with = "required_root")]
    pub source: Option<Root>,
    #[serde(deserialize_with = "required_root")]
    pub graph: Option<Root>,
    #[serde(deserialize_with = "required_root")]
    pub graph_job: Option<Root>,
    #[serde(deserialize_with = "required_root")]
    pub sweep: Option<Root>,
}

// An explicit null denotes an empty tree. A missing field is corruption.
fn required_root<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Root>, D::Error> {
    Option::<Root>::deserialize(deserializer)
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Root {
    #[serde(with = "decimal")]
    level: u64,
    object: Identity,
    #[serde(with = "decimal")]
    footer_offset: u64,
    #[serde(with = "decimal")]
    footer_length: u64,
    #[serde(with = "hex")]
    footer_sha256: [u8; 32],
    #[serde(with = "decimal")]
    offset: u64,
    #[serde(with = "decimal")]
    length: u64,
    #[serde(with = "hex")]
    sha256: [u8; 32],
    #[serde(with = "hex")]
    schema: [u8; 32],
    #[serde(with = "decimal")]
    decoded_bytes: u64,
    #[serde(with = "decimal")]
    entries: u64,
    #[serde(with = "decimal")]
    count: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Identity {
    key: ObjectKey,
    version: ObjectVersion,
    #[serde(with = "decimal")]
    length: u64,
    #[serde(with = "hex")]
    sha256: [u8; 32],
}
impl Root {
    pub fn new(level: u8, page: &PageRef) -> Result<Self, EngineError> {
        let object = page.pack().object();
        let SubtreeSummary::Count(count) = page.summary() else {
            return Err(checkpoint::corrupt("GC root summary"));
        };
        Ok(Self {
            level: u64::from(level),
            object: Identity {
                key: ObjectKey::new(object.key())?,
                version: ObjectVersion(object.version().into()),
                length: object.length(),
                sha256: *object.digest(),
            },
            footer_offset: page.pack().footer().offset(),
            footer_length: page.pack().footer().length(),
            footer_sha256: *page.pack().footer_digest(),
            offset: page.range().offset(),
            length: page.range().length(),
            sha256: *page.digest(),
            schema: *page.schema(),
            decoded_bytes: page.decoded_bytes(),
            entries: page.entries(),
            count: *count,
        })
    }

    fn page(&self, limits: &AnalyticsFormatLimits) -> Result<Arc<PageRef>, EngineError> {
        if self.level >= 32
            || !self.object.key.as_str().starts_with(GC_PACK_KEY_PREFIX)
            || self.object.length > limits.pack_bytes
            || self.footer_length > limits.pack_footer.encoded
            || self.length > limits.directory_page.encoded
            || self.decoded_bytes > limits.directory_page.decoded
        {
            return Err(checkpoint::corrupt("GC root scope or bounds"));
        }
        let object = Arc::new(
            ObjectRef::new(
                self.object.key.as_str().into(),
                self.object.version.0.clone(),
                self.object.length,
                self.object.sha256,
                ObjectKind::DirectoryPack,
            )
            .map_err(checkpoint::corrupt)?,
        );
        let footer = ByteRange::new(self.footer_offset, self.footer_length, object.length())
            .map_err(checkpoint::corrupt)?;
        let range = ByteRange::new(self.offset, self.length, object.length())
            .map_err(checkpoint::corrupt)?;
        let pack = Arc::new(
            PackRef::new(object, footer, self.footer_sha256).map_err(checkpoint::corrupt)?,
        );
        PageRef::new(
            pack,
            range,
            self.sha256,
            self.schema,
            self.decoded_bytes,
            self.entries,
            SubtreeSummary::Count(self.count),
        )
        .map(Arc::new)
        .map_err(checkpoint::corrupt)
    }
}
impl Snapshot {
    pub fn new(
        database: String,
        fence: String,
        revision: GcRevision,
        limits: AnalyticsFormatLimits,
        work: Option<Root>,
    ) -> Self {
        Self {
            format: FORMAT.into(),
            database,
            fence,
            revision,
            limits,
            work,
            source: None,
            graph: None,
            graph_job: None,
            sweep: None,
        }
    }

    pub fn tree(&self) -> Result<Tree, EngineError> {
        self.index_tree(DirectoryKind::GcWork)
    }

    pub fn source_tree(&self) -> Result<Tree, EngineError> {
        self.index_tree(DirectoryKind::GcSource)
    }

    pub fn graph_tree(&self) -> Result<Tree, EngineError> {
        self.index_tree(DirectoryKind::GcGraph)
    }

    pub fn graph_job_tree(&self) -> Result<Tree, EngineError> {
        self.index_tree(DirectoryKind::GcGraphJob)
    }

    pub fn sweep_tree(&self) -> Result<Tree, EngineError> {
        self.index_tree(DirectoryKind::GcSweep)
    }

    fn index_tree(&self, directory: DirectoryKind) -> Result<Tree, EngineError> {
        if self.database.is_empty()
            || self.database.len() > 256
            || self.fence.is_empty()
            || self.fence.len() > 256
        {
            return Err(checkpoint::corrupt("GC snapshot identity"));
        }
        self.limits.validate().map_err(checkpoint::corrupt)?;
        let root = match directory {
            DirectoryKind::GcWork => &self.work,
            DirectoryKind::GcSource => &self.source,
            DirectoryKind::GcGraph => &self.graph,
            DirectoryKind::GcGraphJob => &self.graph_job,
            DirectoryKind::GcSweep => &self.sweep,
            _ => return Err(checkpoint::corrupt("non-GC snapshot index")),
        };
        match root {
            None => Tree::empty(
                index_binding(&self.database, directory, 0)?,
                self.limits.clone(),
            )
            .map_err(checkpoint::corrupt),
            Some(root) => Tree::reopen(
                index_binding(
                    &self.database,
                    directory,
                    u8::try_from(root.level).map_err(checkpoint::corrupt)?,
                )?,
                root.page(&self.limits)?,
                self.limits.clone(),
            )
            .map_err(checkpoint::corrupt),
        }
    }

    pub fn encode(&self, config: &GcPersistenceConfig) -> Result<Vec<u8>, EngineError> {
        self.tree()?;
        self.source_tree()?;
        self.graph_tree()?;
        self.graph_job_tree()?;
        self.sweep_tree()?;
        let bytes = persistence::encode(self, config.snapshot_bytes).map_err(metadata_error)?;
        Ok(bytes.as_slice().to_vec())
    }

    pub fn decode(bytes: &ObjectBytes, config: &GcPersistenceConfig) -> Result<Self, EngineError> {
        #[derive(Deserialize)]
        struct Header {
            format: String,
        }
        let header: Header =
            persistence::decode(bytes.as_slice(), config.snapshot_bytes).map_err(metadata_error)?;
        if header.format != FORMAT {
            return Err(EngineError::Unsupported {
                operation: "GC snapshot format",
            });
        }
        let snapshot: Self =
            persistence::decode(bytes.as_slice(), config.snapshot_bytes).map_err(metadata_error)?;
        snapshot.tree()?;
        snapshot.source_tree()?;
        snapshot.graph_tree()?;
        snapshot.graph_job_tree()?;
        snapshot.sweep_tree()?;
        Ok(snapshot)
    }
}
/// Binding used for both fresh trees and authenticated recovered roots.
pub(super) fn binding(database: &str, level: u8) -> PageSchema {
    gc_binding(
        database,
        DirectoryKind::GcWork,
        level,
        "gc-work",
        b"kivodb.gc-work-object-key/1",
    )
}
pub(super) fn index_binding(
    database: &str,
    directory: DirectoryKind,
    level: u8,
) -> Result<PageSchema, EngineError> {
    match directory {
        DirectoryKind::GcWork => Ok(binding(database, level)),
        DirectoryKind::GcSource => Ok(gc_binding(
            database,
            directory,
            level,
            "gc-source",
            b"kivodb.gc-source-history-key/1",
        )),
        DirectoryKind::GcGraph => Ok(gc_binding(
            database,
            directory,
            level,
            "gc-graph",
            b"kivodb.gc-graph-object-version-edge-key/1",
        )),
        DirectoryKind::GcGraphJob => Ok(gc_binding(
            database,
            directory,
            level,
            "gc-graph-job",
            b"kivodb.gc-graph-job-transition-ordinal-key/1",
        )),
        DirectoryKind::GcSweep => Ok(gc_binding(
            database,
            directory,
            level,
            "gc-sweep",
            b"kivodb.gc-sweep-prefix-key/1",
        )),
        _ => Err(checkpoint::corrupt("non-GC snapshot index")),
    }
}
fn gc_binding(
    database: &str,
    directory: DirectoryKind,
    level: u8,
    history: &str,
    comparator: &[u8],
) -> PageSchema {
    PageSchema {
        directory,
        level,
        table: database.into(),
        history: history.into(),
        comparator: object_store::digest(comparator),
    }
}
pub(super) fn identity(object: &ObjectRef) -> Result<ObjectIdentity, EngineError> {
    Ok(ObjectIdentity {
        key: ObjectKey::new(object.key())?,
        version: ObjectVersion(object.version().into()),
        length: object.length(),
        sha256: *object.digest(),
    })
}
fn metadata_error(error: CatalogError) -> EngineError {
    match error {
        CatalogError::ResourceExhausted => EngineError::ResourceExhausted {
            resource: "GC snapshot metadata",
        },
        error => checkpoint::corrupt(error),
    }
}
mod hex {
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(value: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
        let text: String = value.iter().map(|byte| format!("{byte:02x}")).collect();
        serializer.serialize_str(&text)
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<[u8; 32], D::Error> {
        let text = String::deserialize(deserializer)?;
        if text.len() != 64
            || !text
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(serde::de::Error::custom("noncanonical SHA-256"));
        }
        let mut digest = [0; 32];
        for (index, byte) in digest.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&text[index * 2..index * 2 + 2], 16)
                .map_err(serde::de::Error::custom)?;
        }
        Ok(digest)
    }
}
