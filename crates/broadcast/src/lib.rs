#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! `SoupBinTCP` rebroadcast server.
//!
//! One upstream `SoupBinTCP` session is stored as it arrives and served to many
//! downstream clients, each from the sequence its login asks for. Message
//! payloads pass through unread, so the server works for any venue that
//! speaks `SoupBinTCP`.

mod error;
mod store;

pub use error::BroadcastError;
pub use store::{Appended, Capacity, SequenceStore};
