#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
#![warn(clippy::undocumented_unsafe_blocks)]
//! `SoupBinTCP` rebroadcast server.
//!
//! One upstream `SoupBinTCP` session is stored as it arrives and served to many
//! downstream clients, each from the sequence its login asks for. Message
//! payloads pass through unread, so the server works for any venue that
//! speaks `SoupBinTCP`.

mod accounts;
mod error;
mod server;
mod session;
mod store;
mod upstream;

pub use accounts::{Account, AccountId, Accounts};
pub use error::BroadcastError;
pub use server::{Readiness, Server, ServerLimits, SlotId};
pub use session::{ClientSession, CloseCause, SessionEvent, SessionLimits};
pub use store::{Appended, Capacity, SequenceStore};
pub use upstream::{SoupBinUpstream, UpstreamConfig, UpstreamStep};
