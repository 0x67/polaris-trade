//! Typed failures of the library entry points.

use client_soupbintcp::SoupBinError;

/// Why a store or server call was refused.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BroadcastError {
    /// A message arrived ahead of the next sequence the store holds, so one
    /// or more messages before it are missing.
    #[error("sequence gap: expected {expected}, got {got}")]
    SequenceGap {
        /// Sequence the store would have taken next.
        expected: u64,
        /// Sequence of the message that arrived.
        got: u64,
    },
    /// No session is live: none was started, or the last one has ended.
    #[error("no live session")]
    NoSession,
    /// An entry of the local account list was refused. The password is never
    /// part of the error.
    #[error("invalid account {username:?}: {reason}")]
    InvalidAccount {
        /// User name of the refused entry, as configured.
        username: String,
        /// What is wrong with the entry.
        reason: &'static str,
    },
    /// The upstream accepted the login at a later sequence than the store
    /// needs, so the messages between the two cannot be had.
    #[error("upstream gap: the store needs sequence {needed}, the upstream starts at {accepted}")]
    UpstreamGap {
        /// Sequence the store needs next.
        needed: u64,
        /// Sequence the upstream will send first.
        accepted: u64,
    },
    /// The upstream answered the login with Login Rejected `A`. Not retried,
    /// so a wrong password does not cause repeated failed logins.
    #[error("upstream rejected the login: not authorized")]
    UpstreamNotAuthorized,
    /// A failure of the `SoupBinTCP` client crate: a message that does not
    /// fit a packet, or an upstream zlib stream that this build cannot read.
    #[error(transparent)]
    Wire(#[from] SoupBinError),
}
