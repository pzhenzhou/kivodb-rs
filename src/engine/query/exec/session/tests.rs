//! Request isolation at the boundary between planning and execution.
use std::num::NonZeroUsize;
use std::sync::Arc;

use datafusion::common::config::TableOptions;

use super::PlanningDefaults;
use crate::query::exec::session;

#[test]
fn m9_planning_config_preserves_registered_functions() {
    let defaults = PlanningDefaults::new(4, 4096, &Default::default()).unwrap();
    let first = defaults.request(session::config(1, 1024));
    for parts in 1..=4 {
        let partitions = NonZeroUsize::new(parts).unwrap();
        let state = defaults.request(defaults.config(partitions));
        let expected = TableOptions::default_from_session_config(state.config_options());
        assert_eq!(state.table_options().entries(), expected.entries());
        let repeated = defaults.request(defaults.config(partitions));
        assert!(
            Arc::ptr_eq(state.config_options(), repeated.config_options()),
            "one immutable configuration per partition count"
        );
        assert_eq!(state.config().target_partitions(), parts);
        assert_eq!(
            state
                .config_options()
                .execution
                .sort_spill_reservation_bytes,
            4096
        );
        let props = state.execution_props();
        assert!(props.query_execution_start_time.is_some());
        assert!(!Arc::ptr_eq(
            &first.execution_props().alias_generator,
            &props.alias_generator
        ));
        assert!(!state.runtime_env().disk_manager.tmp_files_enabled());
        assert!(state.catalog_list().catalog_names().is_empty());
        for (name, udf) in state.scalar_functions() {
            // now and the timestamp conversions always return a replacement.
            // It must be equivalent under every supported request option.
            if let Some(updated) = udf.inner().with_updated_config(state.config_options()) {
                assert_eq!(&updated, udf.as_ref(), "{name}");
            }
        }
    }
}

#[tokio::test]
async fn now_uses_the_request_execution_start() {
    use arrow_array::TimestampNanosecondArray;
    use datafusion::dataframe::DataFrame;

    let defaults = PlanningDefaults::new(2, 1024, &Default::default()).unwrap();
    let state = defaults.request(defaults.config(NonZeroUsize::new(2).unwrap()));
    let start = state.execution_props().query_execution_start_time.unwrap();
    let statement = state
        .sql_to_statement("SELECT now()", &state.config_options().sql_parser.dialect)
        .unwrap();
    let plan = state.statement_to_plan(statement).await.unwrap();
    let batches = DataFrame::new(state, plan).collect().await.unwrap();
    let now = batches[0]
        .column(0)
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .unwrap();
    assert_eq!(now.value(0), start.timestamp_nanos_opt().unwrap());
}
