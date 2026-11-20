//! Synchronous path-copying B+tree. The algorithm reference is bbolt v1.4.3
//! (68e6b96e6b74ebc396ac1aa7186c92e616960bd1, MIT, Copyright 2013 Ben Johnson).
//! KivoDB owns immutable pages and splits them by encoded size.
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
