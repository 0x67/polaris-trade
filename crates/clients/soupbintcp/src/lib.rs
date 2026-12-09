#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
#![warn(clippy::undocumented_unsafe_blocks)]
//! `SoupBinTCP` v3.0 client: wire codec, session state machine, heartbeats,
//! and the compressed variant as a setting of each session.
//!
//! One protocol state machine drives two APIs over [`SoupBinClient`]:
//! synchronous [`SoupBinClient::start`] and [`SoupBinClient::poll`] for
//! transports with [`transport_core::StreamRecv`] and
//! [`transport_core::StreamTrySend`] (busy-poll or parked, no runtime), and
//! async [`SoupBinClient::connect`] and [`SoupBinClient::recv`] for transports
//! adding [`transport_core::StreamSend`] and [`transport_core::AsyncReady`].
//!
//! | Feature | Enables |
//! | --- | --- |
//! | `compressed` | `flate2`, which a session with [`Compression::Zlib`] reads the server stream through |
//! | `tokio` | `SoupBinClient::recv_managed`, heartbeats driven by tokio timer |
//! | `observability` | `client.sessions` and `client.heartbeats` counters through `metrics`, behind `transport_core::telemetry::metrics_enabled`, and `describe_metrics` for their units |

pub mod client;
pub mod codec;
#[cfg(feature = "compressed")]
pub mod compressed;
pub mod config;
pub mod error;
pub mod event;
pub mod frame;
mod inflate;
mod session;

pub use client::{ClientState, SoupBinClient};
pub use codec::{PacketFrame, PacketType, parse_packet};
#[cfg(feature = "compressed")]
pub use compressed::CompressedReader;
pub use config::{Compression, SoupBinClientConfig};
pub use error::SoupBinError;
pub use event::{SoupBinEvent, SoupBinMessage};
pub use frame::Frame;
#[cfg(feature = "observability")]
pub use session::describe_metrics;
