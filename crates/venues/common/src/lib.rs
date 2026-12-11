//! Shared error types, alpha-field helpers and the document revision type for
//! generated venue crates.

#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]

pub mod alpha;
pub mod appendage;
pub mod error;
pub mod iteration;

pub use alpha::trim_alpha;
pub use appendage::AppendageIter;
pub use error::{ParseError, TrailingBytes, WrongLength};
pub use iteration::Iteration;
