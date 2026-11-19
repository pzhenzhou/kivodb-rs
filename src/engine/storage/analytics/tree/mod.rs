//! Synchronous path-copying B+tree. See docs/index-tree-contract.md for the
//! bbolt algorithm reference and Kivo's ownership and byte-split adaptations.
//! This module performs no I/O and has no publication or reclamation authority.

use super::page::{LeafValue, VerifiedPage};

mod resources;
pub mod scheduler;
pub use resources::NodeReservation;

mod builder;
mod node;
mod operations;
mod view;
pub use node::{Branch, Contents, Link, LocalRef, Node};
pub use operations::{BuildError, Candidate, Expectation, Mismatch, Mutation, PageSet, Tree};
pub(crate) use view::check_page_interval;
use view::{View, view};
#[cfg(test)]
mod tests;

#[cfg(test)]
pub(crate) mod profile;
