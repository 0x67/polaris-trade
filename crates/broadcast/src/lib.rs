#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
#![warn(clippy::undocumented_unsafe_blocks)]
//! `SoupBinTCP` rebroadcast server.
//!
//! One upstream `SoupBinTCP` session is stored as it arrives and served to many
//! downstream clients, each from the sequence its login asks for. Message
//! payloads pass through unread, so the server works for any venue that
//! speaks `SoupBinTCP`.
//!
//! | Feature | Enables |
//! | --- | --- |
//! | `bin` | `config` and `host`: the YAML config and the socket loop of the standalone server |
//! | `compressed` | the compressed `SoupBinTCP` variant, one zlib stream per connection: `Compression::Zlib` toward clients, and a zlib login in [`UpstreamConfig`] |
//! | `exporter` | `bin` and `observability`, and a metrics exporter in the binary for a config's `observability` block |
//! | `observability` | the metrics below through `metrics`, behind `transport_core::telemetry::metrics_enabled`, the upstream client's own, and `describe_metrics` for their units |
//!
//! | Metric | Kind | Labels |
//! | --- | --- | --- |
//! | `broadcast.clients` | gauge, open client connections, logged in or not | none |
//! | `broadcast.logins` | counter | `outcome`: `accepted`, `not_authorized`, `session_not_available` |
//! | `broadcast.disconnects` | counter | `cause`: a [`CloseCause::label`] |
//! | `broadcast.store.sequence` | gauge, newest stored sequence | none |
//! | `broadcast.store.bytes` | gauge, bytes stored | none |
//! | `broadcast.upstream.reconnects` | counter, upstream dials after the first | none |
//! | `broadcast.client.lag` | gauge, stored messages not yet sent to the account | `account` |
//!
//! [`Server::poll`] sets the gauges once per heartbeat interval. The client
//! gauge also changes with every accept and close, and a connection that
//! closes sets its account's lag to 0. The counters change with their event.

mod accounts;
#[cfg(feature = "bin")]
pub mod config;
mod error;
#[cfg(feature = "bin")]
pub mod host;
mod obs;
mod server;
mod session;
mod store;
mod upstream;

pub use accounts::{Account, AccountId, Accounts};
pub use error::BroadcastError;
#[cfg(feature = "observability")]
pub use obs::describe_metrics;
pub use server::{Readiness, Server, ServerLimits, SlotId};
pub use session::{ClientSession, CloseCause, Compression, SessionEvent, SessionLimits};
pub use store::{Appended, Capacity, SequenceStore};
pub use upstream::{SoupBinUpstream, UpstreamConfig, UpstreamStep};
