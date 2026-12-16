//! Errors from standing up a [`WebSocketSource`](crate::WebSocketSource).

use md_pipeline::StreamId;

use crate::config::PlanError;

/// Failure to start a source. Later connection loss is handled inside
/// `recv_batch` and surfaces only as `IngestError::Closed`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WebSocketError {
    /// The configuration lists no channels.
    #[error("websocket source needs at least one channel")]
    NoChannels,
    /// Two channels name the same stream. Each channel numbers its messages
    /// on its own, so sharing a stream would show the adapter false gaps.
    #[error("two websocket channels use {0:?}")]
    DuplicateStream(StreamId),
    /// The platform root store gave no usable certificate for `wss://` channels.
    #[error("loading platform root certificates failed")]
    NativeRoots(#[source] std::io::Error),
    /// A channel's keepalive has a zero interval or timeout.
    #[error("keepalive of {0:?} needs a nonzero interval and timeout")]
    InvalidKeepalive(StreamId),
    /// The planner of a channel failed on its first connect.
    #[error("connect plan for {stream:?} failed")]
    Plan {
        /// Stream of the channel.
        stream: StreamId,
        /// What the planner returned.
        #[source]
        source: PlanError,
    },
    /// The first connect, TLS handshake, upgrade or subscribe of a channel failed.
    #[error("websocket connect to {url} failed")]
    Connect {
        /// Channel URL without its userinfo, query and fragment.
        url: String,
        /// Underlying connect or handshake error.
        #[source]
        source: Box<tungstenite::Error>,
    },
}
