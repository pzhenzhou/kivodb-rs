//! Freeze one proposal against the current visible directories.
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use super::{FreezeState, Frozen, Proposal, Ready, Relocation, RetirementCandidates, charge};
use crate::checkpoint::analytics::{format_error, schedule_error};
use crate::checkpoint::compaction::catalog::FileChange;
use crate::checkpoint::compaction::fanout::Bounds;
use crate::checkpoint::{bound, corrupt};
use crate::common::config::AnalyticsFormatLimits;
use crate::common::identity::VersionStamp;
use crate::directory::ExactLocation;
use crate::domain::error::EngineError;
use crate::format::page::FileKey;
use crate::format::records::{OriginalResult, RevisionRecord};
use crate::index::KeyCodec;
use crate::index::base::{DeletionRequest, DirectorySnapshot};
use crate::object_store::ObjectIdentity;
use crate::object_store::control::{self, ControlError};
use crate::resources::Retained;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::{
    Coverage, DataFileRef, DirectoryKind, FileState, ObjectKind, ObjectRef, PageRef, SelectionMode,
    SelectionRoot, SubtreeSummary, read, row_selection, selection_span,
};
use crate::wal::{RecordBody, SchemaDefinition};
use crate::write;
use crate::write::{ReadView, WriteTable};

impl<S: DataObjects + 'static> Ready<S> {
    pub(super) async fn freeze_inner(
        &self,
        state: &mut FreezeState,
        head: Arc<ReadView>,
    ) -> Result<Frozen, EngineError> {
        let deadline = state
            .deadline
            .ok_or_else(|| corrupt("missing publication deadline"))?;
        let previous = head
            .directories()
            .ok_or_else(|| corrupt("missing captured directories"))?
            .clone();
        previous.validate(self.view.schema())?;
        let target = if self.physical_rewrite() {
            previous.checkpoint
        } else {
            self.view.queryable()
        };
        let commit_lease = self.commit_lease.clone();
        let commit = if let Some(mapping) = &self.mapping {
            let table = self.table.upgrade().ok_or(EngineError::Closed)?;
            let policy = write::compaction::lock(&table)?;
            let candidate = policy
                .candidate
                .as_ref()
                .ok_or_else(|| corrupt("compaction candidate absent at commit"))?;
            let catalog = policy
                .catalog
                .as_ref()
                .ok_or_else(|| corrupt("compaction catalog absent at commit"))?;
            let outputs = state
                .data
                .files
                .iter()
                .map(|file| {
                    (
                        Bounds {
                            min: file.cluster_min.clone(),
                            max: file.cluster_max.clone(),
                        },
                        file.data.rows(),
                    )
                })
                .collect();
            Some(
                crate::checkpoint::compaction::commit::prepare(
                    mapping.clone(),
                    candidate,
                    self.view
                        .directories()
                        .expect("captured directories")
                        .clone(),
                    previous.clone(),
                    catalog,
                    outputs,
                    self.deletions.as_ref(),
                    &self.table()?.compaction_config(),
                    deadline,
                    Retained::from_arc(commit_lease.clone().expect("commit lease")),
                    state.page_work.clone().expect("compaction page allowance"),
                )
                .await?,
            )
        } else {
            None
        };
        let mut expectations = BTreeMap::new();
        let mut expected_skips = BTreeSet::new();
        let mut output_states = Vec::new();
        let format = previous.format.clone();
        let generation = previous
            .generation
            .checked_add(1)
            .ok_or_else(|| corrupt("checkpoint generation exhausted"))?;
        let manifest_limit = (format
            .limits()
            .manifest
            .encoded
            .min(format.limits().manifest.decoded.saturating_sub(4096) / 32)
            as usize)
            .min(self.config.max_manifest_bytes);
        let mut retired = RetirementCandidates::new(manifest_limit);
        let caps = format.limits().file_descriptor;
        let schema_bytes = serde_json::to_vec(&SchemaDefinition {
            format_version: 1,
            definition: serde_json::to_value(self.view.schema().as_ref()).map_err(corrupt)?,
        })
        .map_err(corrupt)?;
        let schema = self
            .object(
                state,
                "schema",
                ObjectKind::Schema,
                schema_bytes,
                format.limits().schema,
            )
            .await?;
        if !self.removed.is_empty() {
            let table = WriteTable {
                inner: self.table.upgrade().ok_or(EngineError::Closed)?,
            };
            table.check_compaction_enabled()?;
            let evidence = self
                .evidence
                .as_ref()
                .ok_or_else(|| corrupt("compaction output proof missing"))?;
            if evidence.input_files != self.removed.len()
                || evidence.output_files != state.data.files.len()
                || evidence.output_files > evidence.input_files
            {
                return Err(corrupt("compaction output proof shape"));
            }
        }
        let mut mutation_bytes = 0;
        let mut file_changes = Vec::new();
        let mut zonemap_entries = Vec::new();
        let mut statistics_reservations = Vec::new();
        let statistics_schema =
            crate::checkpoint::analytics::metadata::statistics_schema(self.view.schema());
        let mut primary_changes = BTreeMap::new();
        let sorted = state
            .data
            .sorted
            .open_async(self.config.analytics_sort_chunk_bytes())
            .await?;
        let mut sorted = sorted;
        let mut statistics = Vec::new().into_iter();
        for i in 0..state.data.files.len() {
            if statistics.len() == 0 {
                let end = i
                    .saturating_add(self.config.max_files)
                    .min(state.data.files.len());
                let mut sources = Vec::with_capacity(end - i);
                for file in &state.data.files[i..end] {
                    let retained = self.writer.reserve_artifact_metadata(
                        file.statistics_bytes
                            .saturating_add(file.statistics.length()),
                    )?;
                    statistics_reservations.push(retained);
                    sources.push((file.statistics.clone(), file.statistics_block.clone()));
                }
                let schema = statistics_schema.clone();
                statistics = tokio::task::spawn_blocking(move || {
                    sources
                        .into_iter()
                        .map(|(source, block)| {
                            use std::io::Read;
                            let mut file = std::fs::File::open(source.path())
                                .map_err(crate::checkpoint::io)?;
                            if file.metadata().map_err(crate::checkpoint::io)?.len()
                                != source.length()
                            {
                                return Err(corrupt("staged statistics length"));
                            }
                            let mut bytes =
                                vec![0; usize::try_from(source.length()).map_err(corrupt)?];
                            file.read_exact(&mut bytes).map_err(crate::checkpoint::io)?;
                            if crate::object_store::digest(&bytes) != source.digest() {
                                return Err(corrupt("staged statistics digest"));
                            }
                            crate::format::page::decode_batch(
                                bytes::Bytes::from(bytes).slice(block),
                                schema.clone(),
                            )
                            .map_err(format_error)
                        })
                        .collect::<Result<Vec<_>, EngineError>>()
                })
                .await
                .map_err(crate::checkpoint::worker_error)??
                .into_iter();
            }
            let file = state.data.files[i].clone();
            let data_name = format!("data-{}", file.id);
            let data = if let Some(data) = state.objects.get(&data_name) {
                data.clone()
            } else {
                let uploaded = self
                    .writer
                    .upload_before(
                        file.data.clone(),
                        self.key(&data_name)?,
                        deadline,
                        Some(self.output.clone()),
                    )?
                    .wait()
                    .await?;
                state
                    .objects
                    .insert(data_name.clone(), uploaded.data.clone());
                uploaded.data
            };
            let mut refs = Vec::new();
            let mut artifacts = vec![(
                format!("sparse-{}", file.id),
                ObjectKind::Sparse,
                file.sparse.clone(),
                None,
            )];
            artifacts.extend(file.blooms.iter().map(|(key, bytes)| {
                (
                    format!("bloom-{}-{key}", file.id),
                    ObjectKind::Bloom,
                    bytes.clone(),
                    Some(*key),
                )
            }));
            for (name, kind, bytes, key) in artifacts {
                let reference = if let Some(object) = state.objects.get(&name) {
                    object.clone()
                } else {
                    let object = self
                        .writer
                        .upload_object_owned(
                            bytes,
                            self.key(&name)?,
                            kind,
                            Some(deadline),
                            Some(self.output.clone()),
                        )?
                        .wait()
                        .await?;
                    state.objects.insert(name, object.clone());
                    object
                };
                refs.push((key, reference));
            }
            // This descriptor contains only object identities. Statistics and
            // Bloom payloads stay in their binary artifacts.
            let metadata = self
                .object(
                    state,
                    &format!("metadata-{}", file.id),
                    ObjectKind::FileMetadata,
                    serde_json::to_vec(&refs).map_err(corrupt)?,
                    caps,
                )
                .await?;
            let descriptor = Arc::new(
                DataFileRef::new(
                    file.id.clone(),
                    data,
                    file.data.rows(),
                    *self.view.schema().fingerprint(),
                    1,
                    format
                        .layout()
                        .cluster_comparator(self.view.schema())
                        .and_then(|c| c.identity())
                        .map_err(corrupt)?,
                    file.cluster_min.clone(),
                    file.cluster_max.clone(),
                    metadata,
                    self.view.schema().limits().max_key_bytes,
                )
                .map_err(format_error)?,
            );
            let file_key = FileKey::from_file(&descriptor);
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    file.id,
                    file.data.rows(),
                    0,
                    SelectionMode::None,
                )
                .map_err(format_error)?,
            );
            let file_state = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                descriptor,
                deleted,
            )
            .map_err(format_error)?;
            let file_state = if let Some(commit) = &commit {
                self.output_selection(state, &previous, file_state, &commit.deleted[i])
                    .await?
            } else {
                file_state
            };
            let statistics = statistics
                .next()
                .ok_or_else(|| corrupt("missing staged statistics"))?;
            zonemap_entries.push(crate::storage::analytics::zonemap::Entry {
                file: file_state.data().clone(),
                sparse: state
                    .objects
                    .get(&format!("sparse-{}", file_state.data().file_id()))
                    .cloned()
                    .ok_or_else(|| corrupt("missing sparse reference"))?,
                blooms: file
                    .blooms
                    .iter()
                    .map(|(key, _)| {
                        state
                            .objects
                            .get(&format!("bloom-{}-{key}", file_state.data().file_id()))
                            .cloned()
                            .map(|object| (*key, object))
                            .ok_or_else(|| corrupt("missing Bloom reference"))
                    })
                    .collect::<Result<_, _>>()?,
                pk_covered: {
                    #[cfg(not(test))]
                    {
                        true
                    }
                    #[cfg(test)]
                    {
                        !uncovered_fixture(self.view.schema().identity())
                    }
                },
                statistics,
            });
            output_states.push(file_state.clone());
            charge(
                &mut mutation_bytes,
                4096 + file_key.encoded().len() as u64,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                key: file_key.clone(),
                value: Some(file_state),
            });
            for ordinal in 0..file.data.rows() {
                let row = sorted
                    .next_async()
                    .await?
                    .ok_or_else(|| corrupt("missing final file row"))?;
                if row.cluster < file.cluster_min || row.cluster > file.cluster_max {
                    return Err(corrupt("final cluster extent"));
                }
                charge(
                    &mut mutation_bytes,
                    (row.primary.len() + file_key.encoded().len() + 256) as u64,
                    self.config.memory_bytes,
                )?;
                if let (Some(commit), Some(mapping)) = (&commit, &self.mapping) {
                    let origin = commit
                        .origins
                        .get(&(i, ordinal))
                        .ok_or_else(|| corrupt("missing output origin"))?;
                    expectations.insert(
                        row.primary.clone(),
                        ExactLocation {
                            stamp: VersionStamp {
                                revision: row.revision,
                                mutation_ordinal: row.mutation,
                            },
                            file: FileKey::from_file(mapping.inputs[origin.input].data()),
                            ordinal: origin.ordinal,
                        },
                    );
                    if origin.deleted {
                        expected_skips.insert(row.primary.clone());
                    }
                }
                if primary_changes
                    .insert(
                        row.primary,
                        Some(ExactLocation {
                            stamp: VersionStamp {
                                revision: row.revision,
                                mutation_ordinal: row.mutation,
                            },
                            file: file_key.clone(),
                            ordinal,
                        }),
                    )
                    .is_some()
                {
                    return Err(corrupt("duplicate PK winner"));
                }
            }
        }
        if sorted.next_async().await?.is_some() {
            return Err(corrupt("unassigned final row"));
        }
        let codec = KeyCodec::new(self.view.schema().limits());
        for (key, winner) in self.view.roots().primary() {
            if winner.location.is_none() {
                let physical = codec
                    .physical_primary(self.view.schema(), format.layout(), key)
                    .map_err(crate::checkpoint::key_error)?;
                charge(
                    &mut mutation_bytes,
                    physical.as_bytes().len() as u64 + 256,
                    self.config.memory_bytes,
                )?;
                primary_changes.insert(physical.as_bytes().to_vec(), None);
            }
        }
        for key in &self.removed {
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 256,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                key: key.clone(),
                value: None,
            });
        }
        for key in &self.removed {
            let file = previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("missing file metadata"))?
                .file(key)
                .map_err(format_error)?
                .ok_or_else(|| corrupt("retired input absent from head"))?;
            self.retire_file(state, &file, &mut retired).await?;
        }
        for (key, overlay) in self.view.roots().base_overlay() {
            let file = previous
                .files
                .as_ref()
                .ok_or_else(|| corrupt("missing file metadata"))?
                .file(key)
                .map_err(format_error)?
                .ok_or_else(|| corrupt("overlay file absent from captured directory"))?;
            if FileKey::from_file(file.data()) != *key {
                return Err(corrupt("overlay FileID"));
            }
            bound(
                "selection directory mutations",
                overlay.pages.len() as u64 * 512 + mutation_bytes,
                self.config.memory_bytes,
            )?;
            let mut changes = BTreeMap::new();
            for (number, overlay_page) in &overlay.pages {
                let (start, end) =
                    selection_span(file.data().row_count(), *number).map_err(format_error)?;
                let prior = if matches!(file.deleted().mode(), SelectionMode::None) {
                    row_selection::RowSelection::new(
                        overlay.domain.clone(),
                        row_selection::Membership::None,
                    )
                    .map_err(format_error)?
                } else {
                    self.deletions
                        .page(DeletionRequest {
                            snapshot: previous.clone(),
                            file: file.clone(),
                            number: *number,
                            output_bytes: format.limits().selection_page.decoded,
                            deadline: state
                                .deadline
                                .ok_or_else(|| corrupt("missing publication deadline"))?,
                            lease: Retained::from_arc(self.writer.reserve_artifact_metadata(
                                format.limits().selection_page.decoded,
                            )?),
                        })
                        .await?
                };
                if prior.domain() != &overlay.domain || prior.cardinality() > end - start {
                    return Err(corrupt("deletion source domain"));
                }
                let mut positions = Vec::new();
                let mut prior_count = 0;
                for ordinal in start..end {
                    let deleted = prior.contains(ordinal).map_err(format_error)?;
                    prior_count += u64::from(deleted);
                    if deleted
                        || overlay_page
                            .contains(ordinal - start)
                            .map_err(format_error)?
                    {
                        positions.push(ordinal);
                    }
                }
                if prior_count != prior.cardinality() {
                    return Err(corrupt("deletion source page extent"));
                }
                let merged = row_selection::RowSelection::new(
                    overlay.domain.clone(),
                    row_selection::Membership::Positions(Arc::new(positions)),
                )
                .map_err(format_error)?;
                let page = row_selection::SelectionPage::from_selection(
                    &merged,
                    *number,
                    format.limits().selection_page,
                )
                .map_err(format_error)?
                .ok_or_else(|| corrupt("empty changed deletion page"))?;
                changes.insert(*number, page);
            }
            let (object, cardinality) = self.selection_object(state, &file, changes).await?;
            if cardinality == file.data().row_count() {
                self.retire_selection(state, &file, None, &mut retired)
                    .await?;
            } else {
                let numbers: Vec<_> = overlay.pages.keys().copied().collect();
                self.retire_selection(state, &file, Some(&numbers), &mut retired)
                    .await?;
            }
            let mode = if cardinality == file.data().row_count() {
                SelectionMode::All
            } else {
                SelectionMode::Flat(object)
            };
            let deleted = Arc::new(
                SelectionRoot::new(
                    previous.identity.table_id.clone(),
                    previous.identity.history_epoch.clone(),
                    key.file_id().into(),
                    file.data().row_count(),
                    cardinality,
                    mode,
                )
                .map_err(format_error)?,
            );
            let file = FileState::new(
                &previous.identity.table_id,
                &previous.identity.history_epoch,
                file.data().clone(),
                deleted,
            )
            .map_err(format_error)?;
            charge(
                &mut mutation_bytes,
                key.encoded().len() as u64 + 4096,
                self.config.memory_bytes,
            )?;
            file_changes.push(FileChange {
                key: key.clone(),
                value: Some(file),
            });
        }
        let mut revision_changes = Vec::new();
        let mut operation_changes = Vec::new();
        let mut covered = self.view.checkpoint();
        let mut records = Vec::new();
        for raw in self.view.tail().records() {
            if covered.checked_add(1) != Some(raw.record.revision) {
                return Err(corrupt("checkpoint result gap"));
            }
            covered = raw.record.revision;
            let body = match &raw.record.body {
                RecordBody::Schema { definition } => {
                    let reference = self
                        .object(
                            state,
                            &format!("schema-revision-{}", raw.record.revision),
                            ObjectKind::Schema,
                            serde_json::to_vec(definition).map_err(corrupt)?,
                            format.limits().schema,
                        )
                        .await?;
                    OriginalResult::Schema {
                        definition: reference,
                    }
                }
                RecordBody::Data {
                    operation_id,
                    request_digest,
                    result,
                    ..
                } => OriginalResult::Data {
                    operation_id: operation_id.clone(),
                    request_digest: *request_digest,
                    outcome: result.clone(),
                },
            };
            records.push(
                RevisionRecord::new(
                    raw.record.revision,
                    *self.view.schema().fingerprint(),
                    body,
                    format.limits().result_segment,
                )
                .map_err(format_error)?,
            );
            if records.len() == 128 {
                self.segment(
                    state,
                    &mut records,
                    &mut revision_changes,
                    &mut operation_changes,
                    &mut mutation_bytes,
                )
                .await?;
            }
        }
        if covered != self.view.queryable() {
            return Err(corrupt("incomplete result coverage"));
        }
        if !records.is_empty() {
            self.segment(
                state,
                &mut records,
                &mut revision_changes,
                &mut operation_changes,
                &mut mutation_bytes,
            )
            .await?;
        }
        operation_changes.sort_by(|a, b| a.key.cmp(&b.key));
        if operation_changes.windows(2).any(|w| w[0].key == w[1].key) {
            return Err(corrupt("operation result duplicate"));
        }
        let operation_tree = self.tree(DirectoryKind::Operation, previous.operations.clone())?;
        let keys: Vec<_> = operation_changes.iter().map(|m| m.key.clone()).collect();
        if self
            .scheduler
            .lookup(
                &operation_tree,
                &keys,
                state
                    .deadline
                    .ok_or_else(|| corrupt("missing publication deadline"))?,
                &read::ReadCancellation::default(),
            )
            .await
            .map_err(schedule_error)?
            .iter()
            .any(Option::is_some)
        {
            return Err(corrupt("operation already in base"));
        }
        self.check_exact_origins(&previous, &expectations, &expected_skips)?;
        for key in &expected_skips {
            primary_changes.remove(key);
        }
        debug_assert!(
            expectations.keys().all(|key| {
                expected_skips.contains(key)
                    || primary_changes.get(key).is_some_and(|location| {
                        location.as_ref().is_some_and(|location| {
                            output_states.iter().any(|file| {
                                location.file == FileKey::from_file(file.data())
                                    && location.ordinal < file.data().row_count()
                            })
                        })
                    })
            }),
            "every surviving compaction output has its new exact location"
        );
        let exact = Some(
            self.exact_directory(state, &previous, target, &primary_changes, &mut retired)
                .await?,
        );
        if let (Some(commit), Some(mapping), Some(evidence)) =
            (&commit, &self.mapping, &self.evidence)
        {
            let survives = evidence.live_overlap.as_ref().is_some_and(|witness| {
                crate::checkpoint::compaction::commit::live_overlap(
                    &commit.live_inputs,
                    &witness.cluster,
                ) && mapping
                    .inputs
                    .iter()
                    .position(|file| FileKey::from_file(file.data()) == witness.file)
                    .is_some_and(|input| {
                        commit.origins.values().any(|origin| {
                            origin.input == input
                                && origin.ordinal == witness.ordinal
                                && !origin.deleted
                        })
                    })
            });
            if evidence.removed_dead_rows == 0
                && state.data.files.len() == mapping.inputs.len()
                && !survives
            {
                let policy = write::compaction::lock(
                    self.table.upgrade().ok_or(EngineError::Closed)?.as_ref(),
                )?;
                return Err(EngineError::CompactionNoBenefit {
                    plan: policy
                        .candidate
                        .as_ref()
                        .ok_or_else(|| corrupt("missing compaction plan"))?
                        .identity
                        .clone(),
                });
            }
        }
        let catalog = self.table.upgrade().and_then(|table| {
            write::compaction::prepare_catalog(
                &table,
                previous.generation,
                generation,
                &file_changes,
            )
        });
        let files = Some(
            self.file_metadata(state, &previous, zonemap_entries, &file_changes)
                .await?,
        );
        let operations = self
            .directory(state, "operations", operation_tree, operation_changes)
            .await?;
        let revisions = self
            .directory(
                state,
                "revisions",
                self.tree(DirectoryKind::Revision, previous.revisions.clone())?,
                revision_changes,
            )
            .await?;
        let coverage = match revisions.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Revisions(c)) => *c,
            _ => return Err(corrupt("missing revision coverage")),
        };
        let operations_count = match operations.as_ref().map(|p| p.summary()) {
            Some(SubtreeSummary::Count(n)) => *n,
            None => 0,
            _ => return Err(corrupt("operation count")),
        };
        coverage
            .check_root(target, operations_count)
            .map_err(format_error)?;
        #[derive(serde::Serialize)]
        struct Manifest<'a> {
            format: &'static str,
            table: &'a str,
            history: &'a str,
            generation: u64,
            checkpoint: u64,
            publication: &'a str,
            parent: Option<&'a ObjectIdentity>,
            retired: &'a [ObjectIdentity],
            schema: &'a ObjectRef,
            pk: Option<&'a crate::directory::bbtree::persist::Remote>,
            zonemap_index: &'a ObjectRef,
            deletions: &'a ObjectRef,
            operations: &'a Option<Arc<PageRef>>,
            revisions: &'a Option<Arc<PageRef>>,
            coverage: Coverage,
            operation_count: u64,
            limits: &'a AnalyticsFormatLimits,
        }
        let manifest = Manifest {
            format: "kivodb.manifest/analytics-1",
            table: &previous.identity.table_id,
            history: &previous.identity.history_epoch,
            generation,
            checkpoint: target,
            publication: self.output.publication(),
            parent: head.base_manifest(),
            retired: &retired.objects,
            schema: &schema,
            pk: exact.as_ref().map(|directory| directory.metadata()),
            zonemap_index: &files.as_ref().expect("frozen file metadata").index,
            deletions: &files.as_ref().expect("frozen file metadata").deletions,
            operations: &operations,
            revisions: &revisions,
            coverage,
            operation_count: operations_count,
            limits: format.limits(),
        };
        let bytes = control::encode(&manifest, manifest_limit).map_err(|e| match e {
            ControlError::ResourceExhausted => crate::checkpoint::capacity(
                "analytics manifest",
                manifest_limit as u64 + 1,
                manifest_limit as u64,
            ),
            e => corrupt(e),
        })?;
        let root_bytes = [&operations, &revisions]
            .into_iter()
            .flatten()
            .map(|p| {
                (p.pack().object().key().len() + p.pack().object().version().len() + 512) as u64
            })
            .sum::<u64>()
            + (64 << 10);
        let mut inputs = Vec::new();
        for view in [&self.view, &head] {
            let root = view
                .protection
                .clone()
                .ok_or_else(|| corrupt("missing input root capability"))?;
            if !inputs.iter().any(|old| Arc::ptr_eq(old, &root)) {
                inputs.push(root);
            }
        }
        let construction = self.output.seal(&bytes, inputs)?;
        Ok(Frozen {
            construction,
            upload_work: state.upload_work.clone(),
            relocation: self.mapping.clone().map(|mapping| Relocation {
                page_work: state.page_work.clone().expect("compaction page allowance"),
                mapping,
                outputs: output_states,
                deleted: commit.as_ref().expect("relocation commit").deleted.clone(),
            }),
            catalog,
            snapshot: DirectorySnapshot {
                identity: previous.identity.clone(),
                manifest: None,
                generation,
                checkpoint: target,
                exact: exact.map(|directory| directory.into_version()),
                files,
                operations,
                revisions,
                format,
                lease: Some(Retained::from_arc(
                    self.writer.reserve_artifact_metadata(root_bytes)?,
                )),
            },
            bytes: self.output.hold_bytes(bytes)?,
        })
    }
}

#[cfg(test)]
static UNCOVERED_FIXTURES: std::sync::Mutex<BTreeSet<(String, String)>> =
    std::sync::Mutex::new(BTreeSet::new());

#[cfg(test)]
#[must_use]
pub(in crate::write) struct UncoveredFixture((String, String));

#[cfg(test)]
impl Drop for UncoveredFixture {
    fn drop(&mut self) {
        UNCOVERED_FIXTURES.lock().unwrap().remove(&self.0);
    }
}

#[cfg(test)]
impl WriteTable {
    /// Keep this test history's newly written files uncovered until the guard drops.
    pub(in crate::write) fn uncovered_fixture(&self) -> UncoveredFixture {
        let identity = self.identity();
        let key = (identity.table_id.clone(), identity.history_epoch.clone());
        assert!(UNCOVERED_FIXTURES.lock().unwrap().insert(key.clone()));
        UncoveredFixture(key)
    }
}

#[cfg(test)]
fn uncovered_fixture(identity: &crate::common::identity::LogIdentity) -> bool {
    UNCOVERED_FIXTURES
        .lock()
        .unwrap()
        .contains(&(identity.table_id.clone(), identity.history_epoch.clone()))
}
