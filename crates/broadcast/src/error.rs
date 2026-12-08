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
    /// A message that does not fit a `SoupBinTCP` packet.
    #[error(transparent)]
    Wire(#[from] SoupBinError),
}
