#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! gRPC ingest source. [`GrpcLink`] reads the `polaris.feed.v1.Feed/Subscribe`
//! call a broker serves, and `GrpcAcceptLink` reads the `Feed/Publish` call a
//! broker opens, each as the link of a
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
//! - `listen`: `GrpcAcceptLink` and its config, which add tonic's server
//!   half.
//! - `testing` (turns on `listen`): `testing::ScriptedServer`, a loopback
//!   `Feed` server that meets each `Subscribe` call with the next link script,
//!   and `testing::dial_in`, a broker that plays the scripts into a
//!   listening link.

#[cfg(feature = "listen")]
mod accept;
mod config;
mod error;
mod inbox;
mod link;
#[cfg(feature = "testing")]
pub mod testing;

#[cfg(feature = "listen")]
pub use accept::GrpcAcceptLink;
pub use config::GrpcConfig;
#[cfg(feature = "listen")]
pub use config::{GrpcListenConfig, ListenTls};
pub use error::GrpcError;
pub use link::GrpcLink;
