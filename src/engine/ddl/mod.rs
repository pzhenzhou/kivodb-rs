//! SQL DDL parsing and lowering to immutable KivoDB table specifications.
//!
//! Uses Apache DataFusion's `DFParser` (`sqlparser`) to obtain a lossless
//! `CREATE TABLE` AST and lowers it into `catalog::TableSpec`. Catalog remains
//! the sole owner of DDL publication, receipts, and history lifecycles.

mod create_table;
mod types;

#[cfg(test)]
mod tests;

pub use create_table::{CreateTablePlan, parse_create_table};
