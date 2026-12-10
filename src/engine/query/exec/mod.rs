//! Query execution operators, SQL session planning, PK lookup, and result cursor.
pub(in crate::query) mod cpu_slots;
pub(in crate::query) mod cursor;
pub(in crate::query) mod executor;
mod mutation_lookup;
pub(in crate::query) mod pk;
mod pk_fetch;
#[cfg(test)]
pub(crate) mod pk_tests;
pub(in crate::query) mod scan;
pub(in crate::query) mod session;
pub(in crate::query) mod table;
#[cfg(test)]
pub(in crate::query) mod tail;
#[cfg(not(test))]
mod tail;
pub(in crate::query) use tail::cache as tail_cache;
#[cfg(test)]
pub(crate) mod tail_tests;
mod views;

#[cfg(test)]
pub(in crate::query) use views::output;

pub(in crate::query) use self::cursor::Message;
pub use self::cursor::QueryCursor;
pub(crate) use self::cursor::RESULT_QUEUE;
pub(in crate::query) use self::executor::QueryExecutor;
pub(crate) use self::mutation_lookup::MutationRows;
pub(in crate::query) use self::scan::ScanContext;
#[cfg(test)]
pub(in crate::query) use self::scan::{ScanExec, ScanTask};
#[cfg(test)]
pub(in crate::query) use self::table::KivoTable;
