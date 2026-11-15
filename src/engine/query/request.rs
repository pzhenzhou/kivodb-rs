//! One query request and its effective bounds (HLD V1, V2, K8).
use std::num::NonZeroUsize;

use arrow_array::ArrayRef;

use crate::common::config::KivoConfig;
use crate::domain::error::EngineError;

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
