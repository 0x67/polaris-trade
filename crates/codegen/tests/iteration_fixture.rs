//! Compiles and runs the module generated from `iteration_fixture/schema.yaml`.
//!
//! No public venue schema uses values, ranges or layouts, so this fixture is
//! where their generated code is compiled, linted and run. The module and its
//! parity test are committed; `tests/drift.rs` keeps them equal to fresh output
//! and rewrites them when asked. The generated bench stub is committed with
//! them and is not built.

// generated tests import `proto_<venue>::<ns>`, the name a venue crate has
extern crate self as proto_fixture;

#[path = "iteration_fixture/src/feed_v2/mod.rs"]
pub mod feed_v2;

#[path = "iteration_fixture/tests/parity_feed_v2.rs"]
mod parity_feed_v2;
