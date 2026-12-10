//! Exact committed row lookup for the table commit owner. Its lifetime belongs
//! to the accepted write, even when the public query registry is sealed.
use std::collections::BTreeSet;
use std::sync::Arc;

use arrow_array::RecordBatch;
use datafusion::execution::TaskContext;
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use futures_util::TryStreamExt;

use super::pk::{KeyHit, KeyLookup};
use super::pk_fetch::RowFetch;
use crate::common::identity::LogIdentity;
use crate::domain::error::EngineError;
use crate::index::EncodedKey;
use crate::query::access::FileProjection;
use crate::query::error::from_datafusion;
use crate::query::memory::GrantedQueryPool;
use crate::query::registry::{Registering, Registry};
use crate::query::request::QueryLimits;
use crate::query::{MutationField, QueryMetrics, QueryService, QuerySnapshot, Visibility};

pub(crate) struct MutationRows {
    pub present: BTreeSet<EncodedKey>,
    pub batches: Vec<RecordBatch>,
    pub observed: u64,
    pub base_files: u64,
    pub base_rows: u64,
    _charge: Option<MemoryReservation>,
}

impl QueryService {
    pub(crate) async fn mutation_rows(
        self: &Arc<Self>,
        table: LogIdentity,
        capture: impl FnMut() -> Result<QuerySnapshot, EngineError> + Send + 'static,
        keys: Vec<EncodedKey>,
        fields: Option<Arc<[MutationField]>>,
    ) -> Result<MutationRows, EngineError> {
        let service = self.clone();
        self.read
            .spawn(async move {
                let budget = service.config.query.max_query_memory_bytes;
                let registry = Arc::new(Registry::default());
                let registration = registry.register(
                    registry.next_id(),
                    Registering {
                        table,
                        visibility: Visibility::RealTime,
                        metrics: Arc::new(QueryMetrics::mutation()),
                        memory: service.memory.view("mutation lookup".into(), budget),
                    },
                )?;
                let (snapshot, grant) = service
                    .memory
                    .admit(registration.memory(), &registration, 1, capture)
                    .await?;
                let snapshot = Arc::new(
                    service
                        .increments
                        .resolve(
                            snapshot.with_grant(grant.delta),
                            &service.read,
                            &service.config.write,
                            Some(registration.clone()),
                            || false,
                        )
                        .await?,
                );
                let observed = snapshot.view().queryable();
                let operators = Arc::new(GrantedQueryPool::new(
                    registration.clone(),
                    service.config.query.operator_min_bytes as usize,
                ));
                operators.install(grant.operators);
                let pool: Arc<dyn MemoryPool> = operators.clone();
                let charge = Arc::new(MemoryConsumer::new("mutation row lookup").register(&pool));
                charge
                    .try_grow(
                        keys.iter()
                            .map(|k| k.as_bytes().len().saturating_mul(2) + 256)
                            .sum(),
                    )
                    .map_err(from_datafusion)?;
                let hits = KeyLookup::new(&snapshot, budget, registration.clone(), charge.clone())
                    .lookup(&keys)
                    .await?;
                let mut distinct_base_files = BTreeSet::new();
                let mut base_rows = 0_u64;
                for hit in &hits {
                    if let KeyHit::Base(location) = hit {
                        base_rows += 1;
                        distinct_base_files.insert(location.file.encoded());
                    }
                }
                let base_files = distinct_base_files.len() as u64;
                drop(distinct_base_files);
                let present = keys
                    .into_iter()
                    .zip(&hits)
                    .filter(|(_, hit)| !matches!(hit, KeyHit::Absent))
                    .map(|(key, _)| key)
                    .collect();
                let mut batches = Vec::new();
                if let Some(fields) = fields {
                    let context = service.context(
                        &registration,
                        &snapshot,
                        QueryLimits {
                            memory_bytes: budget,
                            threads: std::num::NonZeroUsize::MIN,
                        },
                    );
                    let indices = bind_fields(&fields, snapshot.view().schema(), &context.schema)?;
                    let output = Arc::new(
                        context
                            .schema
                            .project(&indices)
                            .map_err(crate::checkpoint::corrupt)?,
                    );
                    let projection = FileProjection::from_indices(Some(&indices), None);
                    #[cfg(test)]
                    let hits = service.hooks.mutation.lock().unwrap().apply(&output, hits);
                    let mut rows = RowFetch {
                        context: &context,
                        projection: &projection,
                        output: &output,
                    }
                    .fetch(hits, Arc::new(TaskContext::default()))
                    .await?;
                    while let Some(batch) = rows.try_next().await.map_err(from_datafusion)? {
                        charge
                            .try_grow(batch.get_array_memory_size())
                            .map_err(from_datafusion)?;
                        batches.push(batch);
                    }
                }
                let retained_bytes: usize =
                    batches.iter().map(RecordBatch::get_array_memory_size).sum();
                drop(charge);
                drop(snapshot);
                let retained = if retained_bytes == 0 {
                    None
                } else {
                    let reservation =
                        operators.split_retained(retained_bytes).unwrap_or_else(|| {
                            let direct: Arc<dyn MemoryPool> = registration.memory().clone();
                            MemoryConsumer::new("mutation retained rows").register(&direct)
                        });
                    if reservation.size() < retained_bytes {
                        reservation
                            .try_grow(retained_bytes - reservation.size())
                            .map_err(from_datafusion)?;
                    }
                    Some(reservation)
                };
                drop(operators);
                Ok(MutationRows {
                    present,
                    batches,
                    observed,
                    base_files,
                    base_rows,
                    _charge: retained,
                })
            })
            .await
            .map_err(crate::checkpoint::worker_error)?
    }
}

fn bind_fields(
    fields: &[MutationField],
    definition: &crate::common::schema::TableDef,
    schema: &arrow_schema::Schema,
) -> Result<Vec<usize>, EngineError> {
    if fields.is_empty() {
        return Err(crate::checkpoint::corrupt("empty Update projection"));
    }
    fields
        .iter()
        .map(|field| {
            let declared = definition.fields().get(field.index);
            let physical = schema.fields().get(field.index);
            match (declared, physical) {
                (Some(d), Some(p)) if d.id == field.id && &d.name == p.name() => Ok(field.index),
                _ => Err(crate::checkpoint::corrupt(
                    "mutation projection does not match pinned schema",
                )),
            }
        })
        .collect()
}

#[cfg(test)]
impl crate::query::tests::MutationProbe {
    fn apply(&mut self, output: &arrow_schema::Schema, mut hits: Vec<KeyHit>) -> Vec<KeyHit> {
        use crate::query::tests::MutationFault;
        if let Some(log) = &mut self.projections {
            log.push(
                output
                    .fields()
                    .iter()
                    .map(|field| field.name().clone())
                    .collect(),
            );
        }
        match self.fault.take() {
            Some(MutationFault::WrongOrdinal) => {
                let KeyHit::Base(location) = &mut hits[0] else {
                    panic!("expected Base key")
                };
                location.ordinal = (location.ordinal + 1) % 3;
            }
            Some(MutationFault::DuplicateTail) => {
                let KeyHit::Tail(version) = &hits[0] else {
                    panic!("expected Tail key")
                };
                hits.push(KeyHit::Tail(version.clone()));
            }
            Some(MutationFault::Missing) => {
                hits.pop();
            }
            None => {}
        }
        hits
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stored_projection_rejects_changed_id_or_missing_ordinal() {
        let spec = crate::ddl::parse_create_table("CREATE TABLE stale (id BIGINT NOT NULL, x BIGINT NOT NULL, value DYNAMIC, PRIMARY KEY(id))").unwrap().spec;
        let def = spec
            .compile(
                LogIdentity {
                    table_id: "stale".into(),
                    history_epoch: "h".into(),
                },
                &Default::default(),
            )
            .unwrap();
        let schema = crate::storage::relation::table_schema(&def);
        let id = def.fields()[0].id;
        assert_eq!(
            bind_fields(&[MutationField { index: 0, id }], &def, &schema).unwrap(),
            [0]
        );
        for fields in [
            vec![],
            vec![MutationField {
                index: 0,
                id: def.fields()[1].id,
            }],
            vec![MutationField { index: 10, id }],
        ] {
            assert!(matches!(
                bind_fields(&fields, &def, &schema),
                Err(EngineError::Corruption { .. })
            ));
        }
    }
}
