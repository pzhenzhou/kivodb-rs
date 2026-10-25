//! Dependency-ordered directory pack construction. Candidates never authorize deletion.
use std::collections::BTreeMap;
use std::sync::Arc;

use super::file_write::{ArtifactBytes, DataObjects, EncodedArtifact, FileTicket, FileWriter};
use super::page::Page;
use super::tree::{Candidate, Link, LocalRef, Node};
use super::*;
use crate::api::EngineError;
use crate::common::config::PackBudget;
use crate::object_store::ObjectKey;

struct Block {
    id: LocalRef,
    offset: u64,
    length: u64,
    digest: [u8; 32],
    schema: [u8; 32],
    decoded: u64,
    entries: u64,
    summary: SubtreeSummary,
}
#[derive(Clone, Copy)]
enum EdgeRecording {
    Capture,
    Skip,
}
struct Metadata {
    children: Vec<crate::object_store::ObjectIdentity>,
    blocks: Vec<Block>,
    footer_offset: u64,
    footer_length: u64,
    footer_digest: [u8; 32],
}
struct Pending {
    key: ObjectKey,
    count: usize,
    encoding: Option<FileTicket<EncodedArtifact<Metadata>>>,
    encoded: Option<EncodedArtifact<Metadata>>,
    upload: Option<FileTicket<Arc<ObjectRef>>>,
}
/// A complete local dependency graph and its original upload identities. Keep
/// this owner across errors. A canceled finish future leaves the active ticket
/// here; a subsequent finish joins that same task before starting new work.
pub struct PackProposal {
    candidate: Candidate,
    next: usize,
    references: BTreeMap<LocalRef, Arc<PageRef>>,
    pending: Option<Pending>,
    metadata_lease: Option<Arc<crate::resources::Lease>>,
}
/// Immutable candidate roots and pack pins. Replaced pages are diagnostic GC
/// candidates only. Authority installation and collector protection are separate.
pub struct PackedCandidate {
    _metadata_lease: Arc<crate::resources::Lease>,
    pub root: Option<Arc<PageRef>>,
    pub new_pages: Vec<Arc<PageRef>>,
    pub replaced: Vec<Arc<PageRef>>,
}
impl PackProposal {
    pub fn new(mut candidate: Candidate) -> Result<Self, FormatError> {
        fn reachable(link: &Link, ids: &mut std::collections::BTreeSet<LocalRef>) {
            if let Link::Local(node) = link
                && ids.insert(node.id())
                && let tree::Contents::Internal(children) = node.contents()
            {
                for child in children {
                    reachable(&child.link, ids);
                }
            }
        }
        let mut live = std::collections::BTreeSet::new();
        if let Some(root) = candidate.tree.root() {
            reachable(root, &mut live);
        }
        candidate.pages.retain(|node| live.contains(&node.id()));
        // Group pages by level, children first. A pack holds one level, so the
        // reachable DFS order would cut a pack at every level change. Children
        // are always one level lower, so this order preserves dependencies.
        // Larger packs keep dead pages alive longer; GC reclaims a pack only
        // after all of its pages are unreachable.
        candidate.pages.sort_by_key(|node| node.level());
        let mut seen = BTreeMap::new();
        for node in &candidate.pages {
            if seen.insert(node.id(), node.level()).is_some() {
                return Err(FormatError::Corruption("duplicate local page"));
            }
            if let tree::Contents::Internal(children) = node.contents() {
                for child in children {
                    if let Link::Local(n) = &child.link
                        && (n.level() + 1 != node.level() || seen.get(&n.id()) != Some(&n.level()))
                    {
                        return Err(FormatError::Corruption(
                            "cyclic or unordered page dependencies",
                        ));
                    }
                }
            }
        }
        if let Some(Link::Local(root)) = candidate.tree.root()
            && !seen.contains_key(&root.id())
        {
            return Err(FormatError::Corruption("missing candidate root"));
        }
        Ok(Self {
            candidate,
            next: 0,
            references: BTreeMap::new(),
            pending: None,
            metadata_lease: None,
        })
    }

    pub async fn finish<S: DataObjects + 'static>(
        &mut self,
        writer: &Arc<FileWriter<S>>,
    ) -> Result<PackedCandidate, EngineError> {
        self.finish_before(writer, None).await
    }

    pub(crate) async fn finish_before<S: DataObjects + 'static>(
        &mut self,
        writer: &Arc<FileWriter<S>>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<PackedCandidate, EngineError> {
        self.finish_protected(writer, deadline, None).await
    }

    pub(crate) async fn finish_protected<S: DataObjects + 'static>(
        &mut self,
        writer: &Arc<FileWriter<S>>,
        deadline: Option<tokio::time::Instant>,
        protection: Option<&Arc<crate::gc::Output>>,
    ) -> Result<PackedCandidate, EngineError> {
        let prefix = if matches!(
            self.candidate.tree.binding().directory,
            DirectoryKind::GcWork
                | DirectoryKind::GcSource
                | DirectoryKind::GcGraph
                | DirectoryKind::GcGraphJob
                | DirectoryKind::GcSweep
        ) {
            GC_PACK_KEY_PREFIX
        } else {
            PACK_KEY_PREFIX
        };
        let key_bytes = prefix.len() + 32;
        if self.metadata_lease.is_none() {
            // Each retained reference holds its object strings, its summary
            // tuples and fixed fields. New pages use the planned pack key and
            // version bounds; replaced pages use their actual strings.
            let summary_bytes = |summary: &SubtreeSummary| match summary {
                SubtreeSummary::Files {
                    cluster_min,
                    cluster_max,
                    ..
                } => cluster_min.len() + cluster_max.len(),
                _ => 0,
            };
            let reference = self.candidate.tree.reference_bound();
            let planned = key_bytes + reference.version_bytes() + 2048;
            let new = self
                .candidate
                .pages
                .iter()
                .map(|n| planned + summary_bytes(n.summary()));
            let old = self.candidate.replaced.iter().map(|r| {
                let object = r.pack().object();
                object.key().len() + object.version().len() + summary_bytes(r.summary()) + 2048
            });
            let bytes = new
                .chain(old)
                .chain(std::iter::once(planned))
                .try_fold(0u64, |sum, n| sum.checked_add(n as u64))
                .ok_or_else(|| format("dependency metadata overflow"))?;
            self.metadata_lease = Some(writer.reserve_artifact_metadata(bytes)?);
        }
        while self.next < self.candidate.pages.len() {
            if self.pending.is_none() {
                let limits = self.candidate.tree.limits().clone();
                let mut budget = PackBudget::new(
                    &limits,
                    limits.pack_header_bytes,
                    limits.pack_footer.encoded,
                    limits.pack_footer.decoded,
                )
                .map_err(format)?;
                let level = self.candidate.pages[self.next].level();
                let mut nodes = Vec::new();
                let mut scratch = limits.pack_footer.decoded;
                for node in &self.candidate.pages[self.next..] {
                    if node.level() != level
                        || budget
                            .reserve_page(node.bounds().encoded, node.bounds().decoded)
                            .is_err()
                    {
                        break;
                    }
                    scratch = scratch
                        .checked_add(node.bounds().decoded)
                        .ok_or_else(|| format("pack scratch overflow"))?;
                    nodes.push(node.clone());
                }
                if nodes.is_empty() {
                    return Err(format("pack cannot hold one page"));
                }
                let count = nodes.len();
                let mut binding = self.candidate.tree.binding().clone();
                binding.level = level;
                let key_cap = self.candidate.tree.key_cap();
                let refs = self.references.clone();
                let key = if let Some(protection) = protection {
                    if prefix != PACK_KEY_PREFIX {
                        return Err(format("analytics output cannot own GC packs"));
                    }
                    protection.new_pack()?
                } else {
                    ObjectKey::new(format!("{prefix}{}", crate::common::identity::fresh_id()))?
                };
                // Local parents were sized with this key length.
                if key.as_str().len() != key_bytes {
                    return Err(format("pack key length"));
                }
                let recording = if protection.is_some() {
                    EdgeRecording::Capture
                } else {
                    EdgeRecording::Skip
                };
                let encoding = writer.encode_artifact(budget.bytes(), scratch, move || {
                    let pages = nodes
                        .iter()
                        .map(|node| {
                            node.freeze(&binding, key_cap, &limits, |id| {
                                refs.get(&id)
                                    .cloned()
                                    .ok_or(FormatError::Corruption("parent before confirmed child"))
                            })
                        })
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(format_error)?;
                    encode_pack(&nodes, &pages, &limits, recording)
                })?;
                self.pending = Some(Pending {
                    key,
                    count,
                    encoding: Some(encoding),
                    encoded: None,
                    upload: None,
                });
            }
            let pending = self.pending.as_mut().unwrap();
            if let Some(ticket) = &mut pending.encoding {
                let result = ticket.wait_mut().await;
                pending.encoding = None;
                match result {
                    Ok(encoded) => pending.encoded = Some(encoded),
                    Err(error) => {
                        self.pending = None;
                        return Err(error);
                    }
                }
            }
            if pending.upload.is_none() {
                let encoded = pending
                    .encoded
                    .as_ref()
                    .ok_or_else(|| format("missing encoded pack"))?;
                pending.upload = Some(writer.upload_object_owned(
                    encoded.file.clone(),
                    pending.key.clone(),
                    ObjectKind::DirectoryPack,
                    deadline,
                    protection.cloned(),
                )?);
            }
            let result = pending.upload.as_mut().unwrap().wait_mut().await;
            pending.upload = None;
            // On Unknown, preserve the exact file and key. Retrying confirms or
            // resends that identity through the original upload owner.
            let object = result?;
            let metadata = &pending.encoded.as_ref().unwrap().metadata;
            if let Some(protection) = protection {
                protection.confirmed(references::identity(&object)?, metadata.children.clone())?;
            }
            let pack = Arc::new(
                PackRef::new(
                    object.clone(),
                    ByteRange::new(
                        metadata.footer_offset,
                        metadata.footer_length,
                        object.length(),
                    )
                    .map_err(format)?,
                    metadata.footer_digest,
                )
                .map_err(format)?,
            );
            for block in &metadata.blocks {
                let page = Arc::new(
                    PageRef::new(
                        pack.clone(),
                        ByteRange::new(block.offset, block.length, object.length())
                            .map_err(format)?,
                        block.digest,
                        block.schema,
                        block.decoded,
                        block.entries,
                        block.summary.clone(),
                    )
                    .map_err(format)?,
                );
                if self.references.insert(block.id, page).is_some() {
                    return Err(format("local page frozen twice"));
                }
            }
            self.next += pending.count;
            self.pending = None;
        }
        let root = match self.candidate.tree.root() {
            None => None,
            Some(Link::Remote(r)) => Some(r.clone()),
            Some(Link::Local(n)) => Some(
                self.references
                    .get(&n.id())
                    .cloned()
                    .ok_or_else(|| format("missing frozen root"))?,
            ),
        };
        Ok(PackedCandidate {
            _metadata_lease: self.metadata_lease.as_ref().unwrap().clone(),
            root,
            new_pages: self.references.values().cloned().collect(),
            replaced: self.candidate.replaced.clone(),
        })
    }
}
fn format_error(error: FormatError) -> EngineError {
    match error {
        FormatError::ResourceExhausted(resource) => EngineError::ResourceExhausted { resource },
        FormatError::Unsupported(operation) => EngineError::Unsupported { operation },
        FormatError::Conflict(reason) => EngineError::Conflict {
            reason: reason.into(),
        },
        FormatError::Corruption(reason) => EngineError::Corruption {
            reason: reason.into(),
        },
    }
}
fn format(error: impl std::fmt::Display) -> EngineError {
    EngineError::Corruption {
        reason: error.to_string(),
    }
}
fn encode_pack(
    nodes: &[Arc<Node>],
    pages: &[Page],
    limits: &crate::common::config::AnalyticsFormatLimits,
    recording: EdgeRecording,
) -> Result<ArtifactBytes<Metadata>, EngineError> {
    let schema = page_schema(pages[0].binding()).map_err(format_error)?;
    let mut bytes = Vec::new();
    let mut writer = arrow_ipc::writer::FileWriter::try_new(&mut bytes, &schema).map_err(format)?;
    for page in pages {
        if page_schema(page.binding()).map_err(format_error)? != schema {
            return Err(format("mixed pack schema"));
        }
        writer
            .write(&page.to_batch().map_err(format_error)?)
            .map_err(format)?;
    }
    writer.finish().map_err(format)?;
    drop(writer);
    if bytes.len() as u64 > limits.pack_bytes || bytes.len() < 10 {
        return Err(format("pack byte limit"));
    }
    let footer_len = u32::from_le_bytes(
        bytes[bytes.len() - 10..bytes.len() - 6]
            .try_into()
            .map_err(format)?,
    ) as usize;
    if footer_len as u64 > limits.pack_footer.encoded {
        return Err(format("footer cap"));
    }
    let offset = bytes
        .len()
        .checked_sub(10 + footer_len)
        .ok_or_else(|| format("footer range"))?;
    let footer = arrow_ipc::root_as_footer(&bytes[offset..offset + footer_len]).map_err(format)?;
    let records = footer
        .recordBatches()
        .ok_or_else(|| format("pack blocks"))?;
    if records.len() != pages.len() {
        return Err(format("pack page count"));
    }
    // A pack holds one schema, so its identity is computed once.
    let schema_id = schema_identity(&schema).map_err(format_error)?;
    let mut blocks = Vec::new();
    for (i, page) in pages.iter().enumerate() {
        let block = records.get(i);
        let start = usize::try_from(block.offset()).map_err(format)?;
        let length = usize::try_from(i64::from(block.metaDataLength()) + block.bodyLength())
            .map_err(format)?;
        let end = start
            .checked_add(length)
            .filter(|end| *end <= offset)
            .ok_or_else(|| format("pack page range"))?;
        if length as u64 > page.bounds().encoded {
            return Err(format("page encoding bound"));
        }
        if i == 0 && start as u64 > limits.pack_header_bytes {
            return Err(format("pack header cap"));
        }
        // Check each block against the sizing model, then hash it exactly once.
        super::preflight::preflight_layout(
            &bytes[start..end],
            &schema,
            page.shape(),
            page.bounds().encoded,
            page.bounds().decoded,
        )
        .map_err(format_error)?;
        blocks.push(Block {
            id: nodes[i].id(),
            offset: start as u64,
            length: length as u64,
            digest: crate::object_store::digest(&bytes[start..end]),
            schema: schema_id,
            decoded: page.bounds().decoded,
            entries: page.shape().rows,
            summary: page.summary().clone(),
        });
    }
    let children = if matches!(recording, EdgeRecording::Capture) {
        references::unique(
            pages
                .iter()
                .map(references::page)
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .flatten(),
        )?
    } else {
        Vec::new()
    };
    let metadata = Metadata {
        children,
        blocks,
        footer_offset: offset as u64,
        footer_length: footer_len as u64,
        footer_digest: crate::object_store::digest(&bytes[offset..offset + footer_len]),
    };
    Ok(ArtifactBytes { bytes, metadata })
}

#[cfg(test)]
mod tests;
