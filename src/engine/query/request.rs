//! One query request and its effective bounds (HLD V1, V2, K8).
use std::collections::HashSet;
use std::num::NonZeroUsize;

use arrow_array::ArrayRef;

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;
use crate::storage::owned_arrays;

/// The visibility boundary of one query (HLD 3.3). One query has one mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Visibility {
    /// Data through Q. Callers await queryability of a returned revision first.
    Indexed,
    /// Data through I at capture time, including the unindexed (Q, I] delta.
    #[default]
    RealTime,
}

/// A SQL query against one table. `threads` and `memory_bytes` can only lower
/// the configured defaults (K8).
#[derive(Clone, Debug)]
pub struct QueryRequest {
    pub sql: String,
    /// One-row parameter arrays, in `$1`, `$2`, ... order.
    pub params: Vec<ArrayRef>,
    pub visibility: Visibility,
    /// Upper bound on this query's read workers. `None` uses all read workers.
    pub threads: Option<NonZeroUsize>,
    /// Upper bound on this query's memory. `None` uses `query.max_query_memory_bytes`.
    pub memory_bytes: Option<u64>,
}

impl QueryRequest {
    pub(super) fn own_parameters(&mut self, limit: usize) -> Result<(), EngineError> {
        self.params = owned_arrays::owned(&self.params, limit, "query parameter bytes")?;
        Ok(())
    }

    /// A real-time query with the configured bounds.
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            params: Vec::new(),
            visibility: Visibility::default(),
            threads: None,
            memory_bytes: None,
        }
    }
}

/// Bounds that apply to one admitted query.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueryLimits {
    pub memory_bytes: u64,
    /// T_q: DataFusion partitions and scan partitions of this query (K1).
    pub threads: NonZeroUsize,
}

impl QueryLimits {
    /// Reject a request that tries to raise a configured bound.
    pub(crate) fn for_request(
        request: &QueryRequest,
        config: &KivoConfig,
    ) -> Result<Self, EngineError> {
        validate_input(request, &config.query)?;
        let groups = config
            .threads
            .groups()
            .map_err(|error| EngineError::InvalidInput {
                reason: error.to_string(),
            })?;
        let workers = NonZeroUsize::new(groups.read).ok_or_else(|| EngineError::InvalidInput {
            reason: "no read workers are configured".into(),
        })?;
        let threads = request.threads.unwrap_or(workers);
        if threads > workers {
            return Err(EngineError::InvalidInput {
                reason: format!(
                    "query threads exceed the {} configured read workers",
                    groups.read
                ),
            });
        }
        let maximum = config.query.max_query_memory_bytes;
        let memory_bytes = request.memory_bytes.unwrap_or(maximum);
        if memory_bytes > maximum {
            return Err(EngineError::InvalidInput {
                reason: format!("query memory exceeds query.max_query_memory_bytes ({maximum})"),
            });
        }
        Ok(Self {
            memory_bytes,
            threads,
        })
    }
}

fn validate_input(
    request: &QueryRequest,
    config: &crate::common::config::QueryConfig,
) -> Result<(), EngineError> {
    if request.sql.len() > config.max_sql_bytes {
        return Err(EngineError::ResourceExhausted {
            resource: "query SQL bytes",
        });
    }
    if request.params.len() > config.max_parameters {
        return Err(EngineError::ResourceExhausted {
            resource: "query parameter count",
        });
    }
    let mut remaining = config.max_parameter_bytes;
    let mut seen = HashSet::new();
    fn charge(
        buffer: &arrow_buffer::Buffer,
        seen: &mut HashSet<std::ptr::NonNull<u8>>,
        remaining: &mut usize,
    ) -> Result<(), EngineError> {
        if seen.insert(buffer.data_ptr()) {
            *remaining =
                remaining
                    .checked_sub(buffer.capacity())
                    .ok_or(EngineError::ResourceExhausted {
                        resource: "query parameter bytes",
                    })?;
        }
        Ok(())
    }
    fn visit(
        data: &arrow_data::ArrayData,
        seen: &mut HashSet<std::ptr::NonNull<u8>>,
        remaining: &mut usize,
    ) -> Result<(), EngineError> {
        for buffer in data.buffers() {
            charge(buffer, seen, remaining)?;
        }
        for child in data.child_data() {
            visit(child, seen, remaining)?;
        }
        Ok(())
    }
    // ArrayData omits an all-valid null bitmap. A slice can still retain
    // the entire parent bitmap. Visit the concrete arrays to charge it.
    fn validity(
        array: &dyn arrow_array::Array,
        seen: &mut HashSet<std::ptr::NonNull<u8>>,
        remaining: &mut usize,
    ) -> Result<(), EngineError> {
        use arrow_array::cast::AsArray;
        use arrow_schema::DataType;
        if let Some(nulls) = array.nulls() {
            charge(nulls.buffer(), seen, remaining)?;
        }
        let child = match array.data_type() {
            DataType::Struct(_) => {
                for child in array.as_struct().columns() {
                    validity(child.as_ref(), seen, remaining)?;
                }
                return Ok(());
            }
            DataType::Union(fields, _) => {
                for (id, _) in fields.iter() {
                    validity(array.as_union().child(id).as_ref(), seen, remaining)?;
                }
                return Ok(());
            }
            DataType::List(_) => array.as_list::<i32>().values(),
            DataType::LargeList(_) => array.as_list::<i64>().values(),
            DataType::ListView(_) => array.as_list_view::<i32>().values(),
            DataType::LargeListView(_) => array.as_list_view::<i64>().values(),
            DataType::FixedSizeList(_, _) => array.as_fixed_size_list().values(),
            DataType::Dictionary(_, _) => array.as_any_dictionary().values(),
            DataType::RunEndEncoded(_, _) => array.as_any_ree().values(),
            DataType::Map(_, _) => return validity(array.as_map().entries(), seen, remaining),
            _ => return Ok(()),
        };
        validity(child.as_ref(), seen, remaining)
    }
    for param in &request.params {
        if param.len() != 1 {
            return Err(EngineError::InvalidInput {
                reason: "each SQL parameter must contain one row".into(),
            });
        }
        validity(param.as_ref(), &mut seen, &mut remaining)?;
        visit(&param.to_data(), &mut seen, &mut remaining)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Array, Int64Array, StructArray};

    use super::*;

    #[test]
    fn input_bounds_count_shared_sliced_and_nested_buffers_once() {
        let input = Int64Array::from_iter((0..2048).map(|n| (n != 17).then_some(n)));
        let bytes =
            input.to_data().buffers()[0].capacity() + input.nulls().unwrap().buffer().capacity();
        let first: ArrayRef = Arc::new(input.slice(10, 1));
        let nested = StructArray::from(vec![(
            Arc::new(arrow_schema::Field::new(
                "child",
                arrow_schema::DataType::Int64,
                true,
            )),
            first.clone(),
        )]);
        let mut r = QueryRequest::new("SELECT $1");
        r.params = vec![first, Arc::new(nested)];
        let mut config = crate::common::config::QueryConfig {
            max_sql_bytes: r.sql.len(),
            max_parameters: 2,
            max_parameter_bytes: bytes,
            ..Default::default()
        };
        validate_input(&r, &config).unwrap();
        let mut copied = r.clone();
        copied.own_parameters(bytes).unwrap();
        let nested = copied.params[1]
            .as_any()
            .downcast_ref::<StructArray>()
            .unwrap();
        assert_eq!(copied.params[0].to_data(), r.params[0].to_data());
        assert_eq!(
            nested.column(0).to_data().buffers()[0].data_ptr(),
            copied.params[0].to_data().buffers()[0].data_ptr()
        );
        assert_ne!(
            copied.params[0].to_data().buffers()[0].data_ptr(),
            r.params[0].to_data().buffers()[0].data_ptr()
        );
        config.max_parameter_bytes -= 1;
        assert!(matches!(
            validate_input(&r, &config),
            Err(EngineError::ResourceExhausted {
                resource: "query parameter bytes"
            })
        ));
        config.max_parameters = 1;
        assert!(matches!(
            validate_input(&r, &config),
            Err(EngineError::ResourceExhausted {
                resource: "query parameter count"
            })
        ));
        r.params = vec![Arc::new(input)];
        assert!(matches!(
            validate_input(&r, &config),
            Err(EngineError::InvalidInput { .. })
        ));
        r.sql.push(' ');
        assert!(matches!(
            validate_input(&r, &config),
            Err(EngineError::ResourceExhausted {
                resource: "query SQL bytes"
            })
        ));
    }
}
