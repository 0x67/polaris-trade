#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! gRPC ingest source. [`GrpcLink`] reads the `polaris.feed.v1.Feed/Subscribe`
//! call a broker serves, as the link of a
//! [`SequencedSource`](source_sequenced::SequencedSource), which turns the
//! call's messages into frames, answers gaps and reconnects.
//!
//! tonic has no non-blocking read, so the call runs on a thread of its own,
//! named `polaris-grpc-feed`, with a current-thread tokio runtime. Messages
//! reach the session thread through a bounded queue that `poll` reads with
//! `try_recv`, so a poll never blocks and the session thread never enters a
//! runtime. A full queue stops the thread reading the call, and HTTP/2 flow
//! control then stalls the broker instead of dropping data.
//!
//! # Features
//!
//! - `testing`: `testing::ScriptedServer`, a loopback `Feed` server that
//!   meets each `Subscribe` call with the next link script.

mod config;
mod error;
mod inbox;
mod link;
#[cfg(feature = "testing")]
pub mod testing;

pub use config::GrpcConfig;
pub use error::GrpcError;
pub use link::GrpcLink;
