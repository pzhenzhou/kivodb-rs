//! Error mapping between KivoDB and DataFusion.
//!
//! A KivoDB error crosses DataFusion and Vortex as an external error and comes
//! back unchanged, so its class survives the trip. This file is the only place
//! that knows the mapping.
use std::error::Error;

use arrow_schema::ArrowError;
use datafusion::error::DataFusionError;
use vortex::error::VortexError;

use crate::domain::error::EngineError;

/// Wrap a KivoDB error for DataFusion.
pub(super) fn to_datafusion(error: EngineError) -> DataFusionError {
    DataFusionError::External(Box::new(error))
}

/// Wrap a KivoDB error for Vortex.
pub(super) fn to_vortex(error: EngineError) -> VortexError {
    VortexError::external(error)
}

/// Return the KivoDB error in the source chain, or classify a DataFusion
/// error. A failure never becomes an empty result.
pub(super) fn from_datafusion(error: DataFusionError) -> EngineError {
    classify(error, Origin::Engine)
}

/// SQL planning can evaluate constants; the result stream evaluates row expressions.
pub(super) fn from_sql(error: DataFusionError) -> EngineError {
    classify(error, Origin::Sql)
}

enum Origin {
    Engine,
    Sql,
}

fn classify(error: DataFusionError, origin: Origin) -> EngineError {
    if let Some(engine) = find_engine(&error) {
        return engine.clone();
    }
    match error.find_root() {
        DataFusionError::ArrowError(arrow, _)
            if matches!(origin, Origin::Sql)
                && matches!(
                    arrow.as_ref(),
                    ArrowError::CastError(_) | ArrowError::DivideByZero | ArrowError::ParseError(_)
                ) =>
        {
            EngineError::InvalidInput {
                reason: error.to_string(),
            }
        }
        DataFusionError::IoError(_) => EngineError::ResourceExhausted {
            resource: "query spill",
        },
        DataFusionError::ArrowError(error, _)
            if matches!(error.as_ref(), ArrowError::IoError(_, _)) =>
        {
            EngineError::ResourceExhausted {
                resource: "query spill",
            }
        }
        DataFusionError::ResourcesExhausted(_) => EngineError::ResourceExhausted {
            resource: "query memory",
        },
        DataFusionError::SQL(..) | DataFusionError::Plan(_) | DataFusionError::SchemaError(..) => {
            EngineError::InvalidInput {
                reason: error.to_string(),
            }
        }
        DataFusionError::NotImplemented(_) => EngineError::Unsupported {
            operation: "SQL feature",
        },
        _ => EngineError::ComponentFailed {
            component: "query execution",
            reason: error.to_string(),
        },
    }
}

/// Return the KivoDB error in the source chain of a Vortex error.
pub(super) fn from_vortex(error: VortexError) -> EngineError {
    find_engine(&error)
        .cloned()
        .unwrap_or_else(|| EngineError::ComponentFailed {
            component: "query file scan",
            reason: error.to_string(),
        })
}

fn find_engine<'a>(error: &'a (dyn Error + 'static)) -> Option<&'a EngineError> {
    let mut level: Option<&(dyn Error + 'static)> = Some(error);
    while let Some(current) = level {
        if let Some(engine) = current.downcast_ref::<EngineError>() {
            return Some(engine);
        }
        level = current.source();
    }
    None
}

pub(super) fn poisoned(component: &'static str) -> EngineError {
    EngineError::ComponentFailed {
        component,
        reason: "lock poisoned".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_classifies_value_errors_and_preserves_engine_failures() {
        for arrow in [
            ArrowError::CastError("bad integer".into()),
            ArrowError::ParseError("bad timestamp".into()),
            ArrowError::DivideByZero,
        ] {
            let error = DataFusionError::from(arrow).context("while evaluating expression");
            assert!(
                matches!(from_sql(error), EngineError::InvalidInput { reason }
                if reason.contains("while evaluating expression"))
            );
        }
        for error in [
            ArrowError::CastError("file type".into()),
            ArrowError::ParseError("file encoding".into()),
        ] {
            let storage = from_datafusion(error.into());
            assert!(matches!(
                from_sql(to_datafusion(storage)),
                EngineError::ComponentFailed { .. }
            ));
        }
        let corrupt = EngineError::Corruption {
            reason: "invalid segment".into(),
        };
        assert!(
            matches!(from_sql(to_datafusion(corrupt).context("reading a file")),
            EngineError::Corruption { reason } if reason == "invalid segment")
        );
        assert!(matches!(
            from_sql(DataFusionError::Internal("bad plan".into())),
            EngineError::ComponentFailed { .. }
        ));
        assert!(matches!(
            from_sql(DataFusionError::ResourcesExhausted("sort".into())),
            EngineError::ResourceExhausted {
                resource: "query memory"
            }
        ));
    }

    #[test]
    fn engine_errors_survive_datafusion_and_vortex() {
        use std::io;
        use std::sync::Arc;

        let local = EngineError::LocalIo(Arc::new(io::Error::other("KivoDB-owned I/O")));
        assert!(matches!(
            from_datafusion(to_datafusion(local)),
            EngineError::LocalIo(_)
        ));
        assert!(matches!(
            from_datafusion(DataFusionError::IoError(io::Error::other("spill"))),
            EngineError::ResourceExhausted {
                resource: "query spill"
            }
        ));
        let unsupported = EngineError::Unsupported {
            operation: "Tail scan",
        };
        let wrapped = DataFusionError::External(Box::new(to_vortex(unsupported)))
            .context("ScanExec partition 0");
        assert!(matches!(
            from_datafusion(wrapped),
            EngineError::Unsupported {
                operation: "Tail scan"
            }
        ));
        assert!(matches!(
            from_datafusion(DataFusionError::ResourcesExhausted("sort".into())),
            EngineError::ResourceExhausted { .. }
        ));
        assert!(matches!(
            from_datafusion(DataFusionError::Plan("no table t2".into())),
            EngineError::InvalidInput { .. }
        ));
        assert!(matches!(
            from_datafusion(DataFusionError::Execution("join".into())),
            EngineError::ComponentFailed { .. }
        ));
    }
}
