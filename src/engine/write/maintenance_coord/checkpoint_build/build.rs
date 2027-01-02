//! Build entry points for local checkpoint and compaction proposals.
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use futures_util::future::BoxFuture;
use tokio::task;

use super::{Backend, Builder, Bundle, FreezeState, Ready};
use crate::checkpoint::analytics::sort;
use crate::checkpoint::build::{BuildExit, Directory, Failure, Input};
use crate::checkpoint::compaction::{AttemptStage, Readers};
use crate::checkpoint::{LocalReady, Utilization};
use crate::common::config::CheckpointConfig;
use crate::common::identity::CommitPoint;
use crate::domain::error::EngineError;
use crate::resources::encoding::EncodingRound;
use crate::storage::analytics::file_write::DataObjects;
use crate::write::table_core::{
    check_compaction_enabled, compaction_accounting, compaction_lock, new_output,
    reserve_compaction_workspace,
};

impl<S: DataObjects + 'static> Backend for Builder<S> {
    fn compact<'a>(
        &'a self,
        input: Input,
        mut directory: Directory,
        config: CheckpointConfig,
        readers: Option<Readers>,
        stage: &'a mut AttemptStage,
    ) -> BoxFuture<'a, Result<Bundle, Failure>> {
        Box::pin(async move {
            let deadline = directory.deadline(config.retry_round_timeout);
            let round = directory
                .job()
                .cloned()
                .map_or_else(|| EncodingRound::new(deadline), EncodingRound::compaction);
            let writer = self.compaction_writer.for_round(round.clone());
            writer.reset_upload_stats();
            let started = Instant::now();
            let view = input.capture().clone();
            let result = async {
                directory.step().await?;
                let readers = readers.ok_or(EngineError::Unsupported {
                    operation: "analytics compaction readers",
                })?;
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                #[cfg(test)]
                table.service.executors.probe.physical.wait().await;
                let store = table.service.store.clone();
                directory
                    .blocking(move |d| d.create(store.database_id()).map_err(crate::checkpoint::io))
                    .await?;
                let settings = table.service.config.compaction.clone();
                let snapshot = view
                    .directories()
                    .ok_or_else(|| crate::checkpoint::corrupt("missing compaction base"))?
                    .clone();
                let lease = reserve_compaction_workspace(&table)?;
                let policy = compaction_lock(&table)?;
                if let Some(inputs) = policy.ordinal_inputs(snapshot.generation)? {
                    check_compaction_enabled(&table)?;
                    *stage = AttemptStage::Encode;
                    let changes =
                        super::columns::maintain(&table, &view, &writer, &config, deadline, inputs)
                            .await?;
                    let data = crate::checkpoint::analytics::data::LocalData {
                        files: Vec::new(),
                        sorted: sort::Sorter::default().finish(&mut directory, &config)?,
                    };
                    return Ok((data, Vec::new(), None, None, None, Some(changes)));
                }
                let candidate = policy.require_candidate()?;
                if candidate.retirement() {
                    let data = crate::checkpoint::analytics::data::LocalData {
                        files: Vec::new(),
                        sorted: sort::Sorter::default().finish(&mut directory, &config)?,
                    };
                    let evidence = candidate.verify(&[], &[0], None, &settings)?;
                    return Ok((
                        data,
                        candidate.identity.inputs.clone(),
                        Some(evidence),
                        None,
                        None,
                        None,
                    ));
                }
                let commit_lease = compaction_accounting(&table)?.reserve_commit(
                    candidate.inputs.iter().map(|f| f.live()).sum(),
                    candidate.inputs.len(),
                    settings.memory_bytes.min(config.memory_bytes),
                )?;
                let check_enabled = || check_compaction_enabled(&table);
                let input = crate::checkpoint::compaction::BuildInput {
                    canonical_target: table.service.config.compaction_canonical_target(),
                    settings,
                    deadline,
                    snapshot,
                    lease,
                    commit_lease,
                    candidate,
                    check_enabled: &check_enabled,
                    stage,
                };
                crate::checkpoint::compaction::build(
                    input,
                    view.clone(),
                    &mut directory,
                    &config,
                    writer.clone(),
                    readers,
                )
                .await
                .map(|built| {
                    (
                        built.data,
                        built.removed,
                        Some(built.evidence),
                        Some(built.mapping),
                        Some(built.commit_lease),
                        None,
                    )
                })
            }
            .await
            .and_then(|built| {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                Ok((
                    built,
                    crate::protection::Output::open_for(&table.service.protection, true)?,
                ))
            });
            match result {
                Ok((built, output)) => {
                    let (data, removed, evidence, mapping, commit_lease, mut ordinal) = built;
                    let mut columns = BTreeMap::new();
                    if let Some(changes) = &mut ordinal {
                        for (key, change) in changes {
                            change.stage(key.file_id(), &mut columns);
                        }
                    }
                    let bytes = columns.values().map(|f| f.length()).sum::<u64>();
                    let id = output.publication().to_owned();
                    let report = LocalReady {
                        compaction: evidence.clone(),
                        target: CommitPoint {
                            history: view.identity().clone(),
                            csn: view.indexed_csn(),
                        },
                        publication: Some(id.clone()),
                        utilization: Utilization {
                            winners: data.files.iter().map(|f| f.rows).sum(),
                            result_records: view.indexed_csn() - view.checkpoint_csn(),
                            artifact_bytes: bytes
                                + data.files.iter().map(|f| f.length).sum::<u64>(),
                            artifact_count: data.files.len() + columns.len(),
                            workspace_bytes: config.memory_bytes,
                            build_time: started.elapsed(),
                            ..Default::default()
                        },
                    };
                    let proposal = Arc::new(Ready {
                        ordinal,
                        cut: None,
                        exact_resources: self.exact_resources.clone(),
                        exact_work: self.exact_work.clone(),
                        exact_directory: self.exact_directory.clone(),
                        view,
                        removed,
                        mapping,
                        evidence,
                        output,
                        config,
                        writer: self
                            .compaction_publication_writer
                            .for_round(EncodingRound::publication(deadline, round.job().cloned())),
                        round,
                        scheduler: self.scheduler.clone(),
                        table: self.table.clone(),
                        deletions: self.deletions.clone(),
                        state: Mutex::new(Some(FreezeState {
                            physical: super::rebase::Physical::new(directory.bytes),
                            commit_lease,
                            exact: None,
                            data,
                            columns,
                            artifacts: BTreeMap::new(),
                            objects: BTreeMap::new(),
                            packs: BTreeMap::new(),
                            uploads: Default::default(),
                            roots: BTreeMap::new(),
                            frozen: None,
                            page_work: None,
                            upload_work: None,
                            deadline: None,
                        })),
                    });
                    *stage = AttemptStage::Upload;
                    if let Err(error) = proposal.upload_build(&writer).await {
                        if let Some(table) = self.table.upgrade() {
                            let stats = writer.upload_stats();
                            if crate::write::table_core::compaction_update(&table, |state| {
                                state.record_uploads(None, &stats);
                                Ok(())
                            })
                            .is_err()
                            {
                                crate::write::table_core::mark_service_failed(&table.service);
                            }
                        }
                        drop(proposal);
                        let cleanup_failure = directory
                            .blocking(|directory| directory.cleanup())
                            .await
                            .err();
                        return Err(Failure {
                            error,
                            debt: cleanup_failure.as_ref().map(|_| directory),
                            cleanup_failure,
                            utilization: Utilization::default(),
                        });
                    }
                    Ok(Bundle {
                        waiter: None,
                        report,
                        directory,
                        proposal,
                    })
                }
                Err(error) => {
                    let cleanup_failure = directory.blocking(|d| d.cleanup()).await.err();
                    Err(Failure {
                        error,
                        debt: cleanup_failure.as_ref().map(|_| directory),
                        cleanup_failure,
                        utilization: Utilization::default(),
                    })
                }
            }
        })
    }

    fn build(
        &self,
        input: Input,
        directory: Directory,
        config: CheckpointConfig,
        deadline: tokio::time::Instant,
    ) -> BoxFuture<'_, Result<Bundle, Failure<BuildExit>>> {
        Box::pin(async move {
            let round = EncodingRound::new(deadline);
            let writer = self.writer.for_round(round.clone());
            writer.reset_upload_stats();
            let started = Instant::now();
            let view = input.capture().clone();
            let table_ref = self.table.upgrade();
            let work_config = config.clone();
            let sort_timer = table_ref.as_ref().map(|table| {
                crate::common::metrics::ElapsedMicros::start(
                    &table.checkpoint_timings.sort_winners_us,
                )
            });
            let owner = table_ref.clone();
            let encoder = writer.clone();
            let encoding = writer.enter_mandatory_encode();
            let result = task::spawn_blocking(move || {
                let mut directory = directory;
                let sorted = owner
                    .as_ref()
                    .ok_or(BuildExit::Failed(EngineError::Closed))
                    .and_then(|table| {
                        directory
                            .create(table.service.store.database_id())
                            .map_err(crate::checkpoint::io)?;
                        let endpoint = {
                            let _timer = crate::common::metrics::ElapsedMicros::start(
                                &table.checkpoint_timings.cut_endpoint_us,
                            );
                            super::consolidate::endpoint(table, &input, deadline)?
                        };
                        let physical = endpoint.as_ref().unwrap_or_else(|| input.capture());
                        if endpoint.is_some() || matches!(input, Input::HistoricalCut(_)) {
                            let columns = {
                                let _timer = crate::common::metrics::ElapsedMicros::start(
                                    &table.checkpoint_timings.prepare_columns_us,
                                );
                                tokio::runtime::Handle::current().block_on(
                                    super::columns::prepare(
                                        table,
                                        physical,
                                        &encoder,
                                        &work_config,
                                        deadline,
                                    ),
                                )?
                            };
                            super::cut::build(
                                table,
                                physical,
                                &mut directory,
                                &work_config,
                                deadline,
                                columns,
                            )
                        } else {
                            Ok(super::cut::Prepared {
                                sorted: sort::winners(physical, &mut directory, &work_config)?,
                                cut: None,
                                assignments: Default::default(),
                            })
                        }
                    });
                (directory, sorted)
            })
            .await;
            drop(sort_timer);
            let (mut directory, sorted) = match result {
                Ok(value) => value,
                Err(e) => {
                    return Err(Failure {
                        error: crate::checkpoint::worker_error(e).into(),
                        debt: None,
                        cleanup_failure: None,
                        utilization: Utilization::default(),
                    });
                }
            };
            let mut cut = None;
            let encoded = match sorted {
                Ok(prepared) => {
                    let sorted = prepared.sorted;
                    cut = prepared.cut;
                    let encode_timer = table_ref.as_ref().map(|table| {
                        crate::common::metrics::ElapsedMicros::start(
                            &table.checkpoint_timings.data_encode_us,
                        )
                    });
                    let res = crate::checkpoint::analytics::data::encode(
                        view.clone(),
                        sorted,
                        prepared.assignments,
                        writer.clone(),
                        config.clone(),
                    )
                    .await;
                    drop(encode_timer);
                    res.map_err(BuildExit::Failed)
                }
                Err(error) => Err(error),
            };
            drop(encoding);
            let encoded = encoded.and_then(|data| {
                let table = self.table.upgrade().ok_or(EngineError::Closed)?;
                Ok((data, new_output(&table)?))
            });
            match encoded {
                Ok((data, output)) => {
                    let id = output.publication().to_owned();
                    let mut artifact_count = data.files.len();
                    let mut artifact_bytes = data.files.iter().map(|f| f.length).sum::<u64>();
                    let mut columns = BTreeMap::new();
                    if let Some(cut) = &mut cut {
                        for (key, change) in &mut cut.columns {
                            change.stage(key.file_id(), &mut columns);
                        }
                    }
                    artifact_count += columns.len();
                    artifact_bytes += columns.values().map(|f| f.length()).sum::<u64>();
                    let report = LocalReady {
                        compaction: None,
                        target: CommitPoint {
                            history: view.identity().clone(),
                            csn: view.indexed_csn(),
                        },
                        publication: Some(id.clone()),
                        utilization: Utilization {
                            winners: data.files.iter().map(|f| f.rows).sum(),
                            result_records: view.indexed_csn() - view.checkpoint_csn(),
                            artifact_bytes,
                            artifact_count,
                            workspace_bytes: config.memory_bytes,
                            build_time: started.elapsed(),
                            ..Default::default()
                        },
                    };
                    Ok(Bundle {
                        waiter: None,
                        report,
                        directory,
                        proposal: Arc::new(Ready {
                            ordinal: None,
                            cut,
                            exact_resources: self.exact_resources.clone(),
                            exact_work: self.exact_work.clone(),
                            exact_directory: self.exact_directory.clone(),
                            view,
                            removed: Vec::new(),
                            mapping: None,
                            evidence: None,
                            output,
                            config,
                            writer,
                            round,
                            scheduler: self.scheduler.clone(),
                            table: self.table.clone(),
                            deletions: self.deletions.clone(),
                            state: Mutex::new(Some(FreezeState {
                                physical: Default::default(),
                                commit_lease: None,
                                exact: None,
                                data,
                                columns,
                                artifacts: BTreeMap::new(),
                                objects: BTreeMap::new(),
                                packs: BTreeMap::new(),
                                uploads: Default::default(),
                                roots: BTreeMap::new(),
                                frozen: None,
                                page_work: None,
                                upload_work: None,
                                deadline: None,
                            })),
                        }),
                    })
                }
                Err(error) => {
                    let cleanup_failure = directory.blocking(|d| d.cleanup()).await.err();
                    Err(Failure {
                        error,
                        debt: cleanup_failure.as_ref().map(|_| directory),
                        cleanup_failure,
                        utilization: Utilization::default(),
                    })
                }
            }
        })
    }
}
