//! Native optimizer replacements must preserve the scan's output and binding target.
use std::sync::Arc;

use arrow_schema::{DataType, Field, Schema};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_optimizer::filter_pushdown::FilterPushdown;
use datafusion::physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::{ProjectionExec, ProjectionExpr};

use super::PendingScan;
use super::description::ScanDescription;

#[test]
fn m9_native_pushdown_binds_the_active_leaf_at_each_partition_count() {
    for partitions in [1, 2, 4] {
        for fetch in [None, Some(16)] {
            let schema = Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("keep", DataType::Boolean, true),
            ]));
            let description =
                ScanDescription::new(schema.clone(), vec![0, 1], None, 2, None, None, None);
            let original = Arc::new(PendingScan::new(description, partitions).unwrap());
            let filter = FilterExec::try_new(Arc::new(Column::new("keep", 1)), original.clone())
                .unwrap()
                .with_fetch(fetch)
                .unwrap();
            let plan: Arc<dyn ExecutionPlan> = Arc::new(
                ProjectionExec::try_new(
                    vec![ProjectionExpr::new(Arc::new(Column::new("id", 0)), "id")],
                    filter,
                )
                .unwrap(),
            );
            let config = ConfigOptions::new();
            let plan = FilterPushdown::new().optimize(plan, &config).unwrap();
            let plan = ProjectionPushdown::new().optimize(plan, &config).unwrap();
            let mut names = Vec::new();
            let mut active = None;
            plan.apply(|node| {
                names.push(node.name().to_string());
                if node.downcast_ref::<PendingScan>().is_some() {
                    assert!(active.is_none());
                    active = Some(node.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            assert!(!names.iter().any(|name| name == "FilterExec"));
            assert_eq!(
                names.iter().any(|name| name == "LocalLimitExec"),
                fetch.is_some()
            );
            assert_eq!(
                names.iter().any(|name| name == "ProjectionExec"),
                fetch.is_some()
            );
            let active = active.unwrap();
            let pending = active.downcast_ref::<PendingScan>().unwrap();
            assert_eq!(
                pending.properties().partitioning.partition_count(),
                partitions
            );
            assert_eq!(
                pending.schema().fields().len(),
                if fetch.is_some() { 2 } else { 1 }
            );
            assert!(!std::ptr::eq(pending, original.as_ref()));
            original
                .bind(Arc::new(EmptyExec::new(schema).with_partitions(partitions)))
                .unwrap();
            assert!(
                pending
                    .execute(0, Arc::new(TaskContext::default()))
                    .is_err()
            );
            let unbound = active.clone().reset_state().unwrap();
            assert!(
                unbound
                    .execute(0, Arc::new(TaskContext::default()))
                    .is_err()
            );
            pending
                .bind(Arc::new(
                    EmptyExec::new(pending.schema()).with_partitions(partitions),
                ))
                .unwrap();
            assert!(pending.execute(0, Arc::new(TaskContext::default())).is_ok());
            let reset = active.clone().reset_state().unwrap();
            assert!(reset.execute(0, Arc::new(TaskContext::default())).is_ok());
        }
    }
}

#[test]
fn m9_native_replacements_reuse_unchanged_compiled_scan_filter() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("keep", DataType::Boolean, true),
    ]));
    let predicate: Arc<dyn datafusion::physical_expr::PhysicalExpr> =
        Arc::new(Column::new("keep", 1));
    let description = ScanDescription::new(
        schema,
        vec![0, 1],
        Some(predicate.clone()),
        2,
        None,
        None,
        None,
    );
    let compiled = description.filter();
    assert!(
        Arc::ptr_eq(&compiled, &description.filter()),
        "duplicate compiled filter in one scan"
    );
    let (updated, flags) = description.absorb(&[predicate]).unwrap();
    assert_eq!(flags.len(), 1);
    assert!(
        Arc::ptr_eq(&compiled, &updated.filter()),
        "accepted existing logical conjunct must reuse its compiled evaluation"
    );
    let pending: Arc<dyn ExecutionPlan> = Arc::new(PendingScan::new(updated.clone(), 2).unwrap());
    let projection = ProjectionExec::try_new(
        vec![ProjectionExpr::new(Arc::new(Column::new("id", 0)), "id")],
        pending,
    )
    .unwrap();
    let projected = updated.project(&projection).unwrap().unwrap();
    assert!(Arc::ptr_eq(&compiled, &projected.filter()));
}
