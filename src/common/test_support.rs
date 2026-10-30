//! Process fault injection shared by recovery tests.
use std::{env, process};
#[cfg(test)]
pub(crate) fn recovery_crashpoint(point: &str) {
    if env::var("KIVO_RECOVERY_CRASH").as_deref() == Ok(point) {
        process::exit(86);
    }
}
