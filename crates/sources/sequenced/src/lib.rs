#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! The polaris feed contract, `polaris.feed.v1`, that a broker implements to
//! send market data to polaris over gRPC or WebSocket.
//!
//! [`v1::FeedMessage`] has a stream id, a session id, a sequence number, a
//! [`v1::Kind`] and zero or more opaque payloads, so sequential, batched,
//! snapshot and mixed delivery use one message type. The schema is
//! `proto/polaris/feed/v1/feed.proto` in this crate.
//!
//! The Rust types are generated and checked in under `src/generated/`, so the
//! build needs no `protoc` and no build script. The `generated` test
//! regenerates them with `protox` and `tonic-prost-build` and fails when the
//! committed file differs; `BLESS=1 cargo nextest run -p
//! polaris-source-sequenced --test generated` rewrites it.
//!
//! [`Tracker`] holds the sequence state of one subscription: which payloads of
//! a message reach the venue adapter and with which `venue_seq`, when a gap
//! needs a fresh subscription, when an image or a new session needs the
//! session rebuilt, and which [`Loss`]es to publish. It does no I/O, so every
//! transport shares it.
//!
//! # Features
//!
//! - `rpc`: the tonic client (`v1::feed_client`) and server (`v1::feed_server`)
//!   of the `Feed` service. Without it the crate does not depend on tonic.

/// Messages and service stubs of `polaris.feed.v1`.
// generated code: a lint fix or doc added here is lost on the next regeneration
#[allow(missing_docs, unused_qualifications, clippy::pedantic)]
pub mod v1 {
    include!("generated/polaris.feed.v1.rs");
}

mod tracker;

pub use tracker::{Loss, Tracker, TrackerCounters, Verdict};
