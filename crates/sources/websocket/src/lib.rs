#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! WebSocket [`IngestSource`](md_pipeline::IngestSource) over `tungstenite`.
//!
//! [`WebSocketSource`] holds one connection per [`ChannelConfig`] and polls
//! them in turn over non-blocking sockets, with no runtime and no `.await`.
//! Each text or binary message becomes one [`WebSocketFrame`] that owns the
//! message `Bytes` as read, stamped with `ts_recv` right after the read and
//! with a per-channel counter as its `venue_seq`.
//!
//! Each connect of a channel follows a [`ConnectPlan`]: the URL, upgrade
//! headers and subscribe messages. A [`Connect::Fixed`] channel uses one plan
//! every time; a [`Connect::Planned`] channel asks the host's planner for a new
//! one before every attempt, for feeds whose login token expires. A channel
//! can also send a [`Keepalive`] on a timer from inside `recv_batch` and
//! reconnect when nothing answers it in time.
//!
//! A lost connection reconnects inside `recv_batch`: the call polls the live
//! channels first, and the lost channel retries after a backoff with a blocking
//! connect bounded by `connect_timeout` that sends its plan's headers and
//! subscribe messages. A successful reconnect skips one counter value, so the
//! adapter sees a sequence gap where messages were probably lost. With an
//! attempt limit set, the source ends with `IngestError::Closed` once a
//! channel fails that many attempts in a row, counting a reconnect that closes
//! before delivering a message. Parsing venue messages belongs to the adapter.
//!
//! The source has no frame pool, so it never returns `PoolExhausted`; messages
//! past `max` stay in the socket or in the library's read buffer. The
//! permessage-deflate extension is not supported.
//!
//! With the `sequenced` feature, `WebSocketLink` carries the polaris feed
//! contract instead: each subscribe opens a connection whose first message is
//! the binary `SubscribeRequest`, each binary message after it is one
//! `FeedMessage`, and a `SequencedSource` over the link numbers, checks and
//! resumes the feed.
//!
//! # Features
//!
//! - `sequenced`: `WebSocketLink` and `WebSocketLinkConfig`. Without it the
//!   crate does not depend on prost or the feed contract.
//! - `testing`: `testing::Server`, a scripted local server, plain or over
//!   TLS, and with `sequenced` a feed server that plays link scripts.

mod config;
mod connect;
mod error;
mod keepalive;
mod redact;
#[cfg(feature = "sequenced")]
mod sequenced;
mod source;
#[cfg(feature = "testing")]
pub mod testing;

pub use config::{
    ChannelConfig, ClientMessage, Connect, ConnectAttempt, ConnectPlan, ConnectPlanner, Keepalive,
    PlanError, WebSocketConfig,
};
pub use error::WebSocketError;
#[cfg(feature = "sequenced")]
pub use sequenced::{WebSocketLink, WebSocketLinkConfig};
pub use source::{Reconnect, WebSocketFrame, WebSocketSource};
