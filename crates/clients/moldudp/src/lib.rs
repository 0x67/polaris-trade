#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! `MoldUDP64` client: wire codec, [`SequenceReassembler`], [`GapRequestHandler`],
//! [`AbArbiter`], [`MoldUdpReceiver`].
//!
//! Receiver runs over caller-built legs of any [`transport_core::DatagramRecv`]:
//! caller binds each leg and joins its multicast group, then hands legs over.
//! Receive is synchronous ([`MoldUdpReceiver::poll`]); async `recv` exists when
//! legs implement [`transport_core::AsyncReady`]. Gap recovery is opt-in type
//! state: [`MoldUdpReceiver::with_requester`] attaches unicast socket that sends
//! re-requests and reads retransmissions.
//!
//! | Feature | Enables |
//! | --- | --- |
//! | `observability` | `client.gaps` counter through `metrics`, behind `transport_core::telemetry::metrics_enabled`, and `describe_metrics` for its unit |

pub mod ab;
pub mod codec;
pub mod config;
pub mod error;
pub mod event;
pub mod frame;
pub mod gap;
pub mod reassembly;
pub mod receiver;

pub use ab::{AbArbiter, ArbiterStats, ArbiterVerdict, StreamStats};
pub use codec::{DownstreamHeader, MessageBlockIter, PacketKind, parse_header};
pub use config::MoldUdpReceiverConfig;
pub use error::MoldUdpError;
pub use event::MoldUdpEvent;
pub use frame::{Frame, MessageView, OwnedFrame};
pub use gap::{GapRequest, GapRequestEmitter, GapRequestHandler};
pub use reassembly::{DrainCursor, SequenceReassembler, Slot};
#[cfg(feature = "observability")]
pub use receiver::describe_metrics;
pub use receiver::{
    AsyncRecovery, MIN_LEG_POOL_CAPACITY, MoldUdpOutcome, MoldUdpReceiver, NoRecovery,
    ReceiverStats, Recovery, Requester,
};
