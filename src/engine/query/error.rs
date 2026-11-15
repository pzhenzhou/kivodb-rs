//! Error mapping between KivoDB and DataFusion (HLD 1.1, E5, R7).
//!
//! A KivoDB error crosses DataFusion and Vortex as an external error and comes
//! back unchanged, so its class survives the trip. This file is the only place
//! that knows the mapping.
use std::backtrace::Backtrace;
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
    VortexError::External(Box::new(error), Box::new(Backtrace::capture()))
}

/// Return the KivoDB error in the source chain, or classify a DataFusion
/// error. A failure never becomes an empty result.
pub(super) fn from_datafusion(error: DataFusionError) -> EngineError {
    if let Some(engine) = find_engine(&error) {
        return engine.clone();
    }
    match error.find_root() {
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

#[cfg(test)]
mod tests {
    use super::*;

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
