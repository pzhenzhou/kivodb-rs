//! Durable depth-first graph transitions. Count effects and cursors commit together.
use std::sync::Arc;

use super::transaction::{Changes, Transaction};
use crate::api::EngineError;
use crate::checkpoint;
use crate::common::identity;
use crate::object_store::ObjectIdentity;
use crate::storage::analytics::file_write::DataObjects;
use crate::storage::analytics::page::LeafValue;
use crate::storage::analytics::page::gc_graph::{
    Coverage, EdgeOrdinal, GraphRecord, GraphValue, Node,
};
use crate::storage::analytics::page::gc_graph_job::{
    ChunkSequence, GraphJobRecord, JobOrdinal, JobPhase, TransitionId,
};
use crate::storage::analytics::tree::{Expectation, Mutation};

fn node_key(object: &ObjectIdentity) -> Result<Vec<u8>, EngineError> {
    GraphRecord {
        object: object.clone(),
        value: GraphValue::Node(Node {
            incoming: 0,
            roots: 0,
            coverage: Coverage::Prefix {
                next: EdgeOrdinal(0),
            },
        }),
    }
    .key()
    .map_err(checkpoint::corrupt)
}
fn graph_change(record: GraphRecord, previous: Option<LeafValue>) -> Result<Mutation, EngineError> {
    Ok(Mutation {
        key: record.key().map_err(checkpoint::corrupt)?,
        expected: previous.map_or(Expectation::Absent, Expectation::Value),
        value: Some(LeafValue::GcGraph(Arc::new(record))),
    })
}
fn job_change(job: GraphJobRecord, previous: Option<LeafValue>) -> Mutation {
    Mutation {
        key: job.key(),
        expected: previous.map_or(Expectation::Absent, Expectation::Value),
        value: Some(LeafValue::GcGraphJob(Arc::new(job))),
    }
}
pub(super) async fn check_child<S: DataObjects>(
    transaction: &Transaction<S>,
    child: &ObjectIdentity,
) -> Result<(), EngineError> {
    match transaction
        .lookup(transaction.current.graph(), node_key(child)?)
        .await?
    {
        Some(LeafValue::GcGraph(record)) if record.object == *child => match &record.value {
            GraphValue::Node(node)
                if node.incoming > 0 && matches!(node.coverage, Coverage::Complete { .. }) =>
            {
                Ok(())
            }
            _ => Err(checkpoint::corrupt("recovered child coverage")),
        },
        _ => Err(checkpoint::corrupt(
            "recovered child missing or conflicting",
        )),
    }
}
pub(super) async fn begin<S: DataObjects>(
    transaction: &mut Transaction<S>,
    root: ObjectIdentity,
    phase: JobPhase,
) -> Result<(), EngineError> {
    let job = GraphJobRecord {
        transition: TransitionId::new(identity::fresh_id()).map_err(checkpoint::corrupt)?,
        job: JobOrdinal(0),
        phase,
        root: root.clone(),
        retained_root: None,
        object: root,
        next_edge: EdgeOrdinal(0),
        applied_chunk: ChunkSequence(0),
    };
    transaction
        .commit(Changes {
            jobs: vec![job_change(job, None)],
            ..Changes::default()
        })
        .await
}
/// Return false only when no durable graph job remains. A crash at any commit
/// boundary either preserves the old chunk or installs its effect and marker.
pub(super) async fn step<S: DataObjects>(
    transaction: &mut Transaction<S>,
) -> Result<bool, EngineError> {
    let stack = transaction
        .scan(transaction.current.graph_job(), None, 129)
        .await?;
    if stack.len() > 128 {
        return Err(EngineError::ResourceExhausted {
            resource: "GC graph depth",
        });
    }
    let Some(row) = stack.last() else {
        return Ok(false);
    };
    let LeafValue::GcGraphJob(job) = &row.value else {
        return Err(checkpoint::corrupt("graph job row"));
    };
    if job.job.0 as usize + 1 != stack.len() {
        return Err(checkpoint::corrupt("graph job stack gap"));
    }
    for (depth, row) in stack.iter().enumerate() {
        if !matches!(&row.value, LeafValue::GcGraphJob(ancestor) if ancestor.transition == job.transition && ancestor.root == job.root && ancestor.phase == job.phase && ancestor.job.0 == depth as u64)
        {
            return Err(checkpoint::corrupt("mixed graph transition stack"));
        }
    }
    let mut next = (**job).clone();
    let key = node_key(&job.object)?;
    let old = transaction
        .lookup(transaction.current.graph(), key.clone())
        .await?;
    if old.is_none() {
        let mut prefix = Vec::new();
        prefix.extend_from_slice(&(job.object.key.as_str().len() as u16).to_be_bytes());
        prefix.extend_from_slice(job.object.key.as_str().as_bytes());
        let rows = transaction
            .scan(transaction.current.graph(), Some(prefix.clone()), 1)
            .await?;
        if rows.first().is_some_and(|row| row.key.starts_with(&prefix)) {
            return Err(checkpoint::corrupt(
                "immutable graph key has conflicting identity",
            ));
        }
    }
    let mut node = match &old {
        Some(LeafValue::GcGraph(record)) if record.object == job.object => match &record.value {
            GraphValue::Node(node) => node.clone(),
            _ => return Err(checkpoint::corrupt("graph node role")),
        },
        None if job.phase == JobPhase::Add && job.applied_chunk.0 == 0 => Node {
            incoming: 0,
            roots: 0,
            coverage: Coverage::Prefix {
                next: EdgeOrdinal(0),
            },
        },
        _ => return Err(checkpoint::corrupt("graph missing or conflicting node")),
    };
    let mut changes = Changes::default();
    if job.applied_chunk.0 == 0 {
        let live = node
            .incoming
            .checked_add(node.roots)
            .ok_or_else(|| checkpoint::corrupt("graph count overflow"))?;
        let count = if job.job.0 == 0 {
            &mut node.roots
        } else {
            &mut node.incoming
        };
        *count = match job.phase {
            JobPhase::Add => count.checked_add(1),
            JobPhase::Remove => count.checked_sub(1),
        }
        .ok_or_else(|| checkpoint::corrupt("graph count transition"))?;
        if (job.phase == JobPhase::Add && live > 0) || (job.phase == JobPhase::Remove && live > 1) {
            if !matches!(node.coverage, Coverage::Complete { .. }) {
                return Err(checkpoint::corrupt("cycle or incomplete shared graph"));
            }
            changes.graph.push(graph_change(
                GraphRecord {
                    object: job.object.clone(),
                    value: GraphValue::Node(node),
                },
                old,
            )?);
            changes.jobs.push(Mutation {
                key: row.key.clone(),
                expected: Expectation::Value(row.value.clone()),
                value: None,
            });
            transaction.commit(changes).await?;
            return Ok(true);
        }
        next.applied_chunk = ChunkSequence(1);
        changes.graph.push(graph_change(
            GraphRecord {
                object: job.object.clone(),
                value: GraphValue::Node(node),
            },
            old,
        )?);
        changes.jobs.push(job_change(next, Some(row.value.clone())));
        transaction.commit(changes).await?;
        return Ok(true);
    }
    let child = match job.phase {
        JobPhase::Add => {
            let children = transaction.children(&job.object).await?;
            if job.next_edge.0 > children.len() as u64 {
                return Err(checkpoint::corrupt("graph child cursor"));
            }
            children.get(job.next_edge.0 as usize).cloned()
        }
        JobPhase::Remove => match node.coverage {
            Coverage::Complete { edges } if job.next_edge.0 < edges => {
                let probe = GraphRecord {
                    object: job.object.clone(),
                    value: GraphValue::Edge {
                        ordinal: job.next_edge,
                        child: job.root.clone(),
                    },
                };
                match transaction
                    .lookup(
                        transaction.current.graph(),
                        probe.key().map_err(checkpoint::corrupt)?,
                    )
                    .await?
                {
                    Some(LeafValue::GcGraph(record)) if record.object == job.object => {
                        match &record.value {
                            GraphValue::Edge { ordinal, child } if ordinal == &job.next_edge => {
                                Some(child.clone())
                            }
                            _ => return Err(checkpoint::corrupt("graph edge cursor")),
                        }
                    }
                    _ => return Err(checkpoint::corrupt("missing covered graph edge")),
                }
            }
            Coverage::Complete { edges } if job.next_edge.0 == edges => None,
            _ => return Err(checkpoint::corrupt("remove incomplete graph")),
        },
    };
    if let Some(child) = child {
        if stack.iter().any(|row| matches!(&row.value, LeafValue::GcGraphJob(ancestor) if ancestor.object.key == child.key)) {
            return Err(checkpoint::corrupt("graph cycle"));
        }
        let edge = GraphRecord {
            object: job.object.clone(),
            value: GraphValue::Edge {
                ordinal: job.next_edge,
                child: child.clone(),
            },
        };
        let edge_key = edge.key().map_err(checkpoint::corrupt)?;
        let previous_edge = transaction
            .lookup(transaction.current.graph(), edge_key.clone())
            .await?;
        match job.phase {
            JobPhase::Add => {
                if previous_edge.is_some() {
                    return Err(checkpoint::corrupt("graph edge replay without marker"));
                }
                changes.graph.push(graph_change(edge, None)?);
                node.coverage = Coverage::Prefix {
                    next: EdgeOrdinal(job.next_edge.0 + 1),
                };
            }
            JobPhase::Remove => changes.graph.push(Mutation {
                key: edge_key,
                expected: previous_edge.map_or(Expectation::Absent, Expectation::Value),
                value: None,
            }),
        }
        let child_job = GraphJobRecord {
            job: JobOrdinal(job.job.0 + 1),
            object: child,
            next_edge: EdgeOrdinal(0),
            applied_chunk: ChunkSequence(0),
            ..(**job).clone()
        };
        changes.jobs.push(job_change(child_job, None));
        next.next_edge = EdgeOrdinal(
            job.next_edge
                .0
                .checked_add(1)
                .ok_or_else(|| checkpoint::corrupt("graph ordinal overflow"))?,
        );
        next.applied_chunk = ChunkSequence(
            job.applied_chunk
                .0
                .checked_add(1)
                .ok_or_else(|| checkpoint::corrupt("graph chunk overflow"))?,
        );
        changes.jobs.push(job_change(next, Some(row.value.clone())));
        changes.graph.push(graph_change(
            GraphRecord {
                object: job.object.clone(),
                value: GraphValue::Node(node),
            },
            old,
        )?);
    } else {
        transaction.forget_children(&job.object);
        if job.phase == JobPhase::Add {
            node.coverage = Coverage::Complete {
                edges: job.next_edge.0,
            };
            changes.graph.push(graph_change(
                GraphRecord {
                    object: job.object.clone(),
                    value: GraphValue::Node(node),
                },
                old,
            )?);
        } else {
            if node.roots != 0 || node.incoming != 0 {
                return Err(checkpoint::corrupt("live graph removal"));
            }
            changes.graph.push(Mutation {
                key,
                expected: old.map_or(Expectation::Absent, Expectation::Value),
                value: None,
            });
        }
        changes.jobs.push(Mutation {
            key: row.key.clone(),
            expected: Expectation::Value(row.value.clone()),
            value: None,
        });
    }
    transaction.commit(changes).await?;
    Ok(true)
}
