//! Source and per-channel settings.

use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use md_pipeline::StreamId;

use crate::redact::RedactedUrl;

/// One message a channel sends after the upgrade. `Debug` prints the length
/// only, since a login message can hold credentials.
#[derive(Clone, PartialEq, Eq)]
pub enum ClientMessage {
    /// Sent as a text message.
    Text(String),
    /// Sent as a binary message.
    Binary(Bytes),
}

impl fmt::Debug for ClientMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ClientMessage::Text(text) => write!(f, "Text({} bytes)", text.len()),
            ClientMessage::Binary(bytes) => write!(f, "Binary({} bytes)", bytes.len()),
        }
    }
}

/// A message a channel sends on a timer to keep the connection open.
#[derive(Clone, Debug)]
pub struct Keepalive {
    /// Sent as is; the server's reply reaches the adapter as a frame.
    pub message: ClientMessage,
    /// Time from the connect to the first send, and between sends.
    pub interval: Duration,
    /// How long the channel may deliver no message after an unanswered send
    /// before the source drops it.
    pub timeout: Duration,
}

/// What one connect sends: the URL, the upgrade headers and the subscribe
/// messages, in order.
///
/// `Debug` prints the URL without its userinfo, query and fragment, header
/// names and message lengths only, since any of those can hold credentials.
#[derive(Clone)]
pub struct ConnectPlan {
    /// `ws://` or `wss://` URL.
    pub url: String,
    /// Request headers sent on the upgrade request, as name and value.
    pub headers: Vec<(String, String)>,
    /// Messages sent in order after the upgrade.
    pub subscribe: Vec<ClientMessage>,
}

impl fmt::Debug for ConnectPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("ConnectPlan")
            .field("url", &format_args!("{}", RedactedUrl(&self.url)))
            .field("headers", &header_names)
            .field("subscribe", &self.subscribe)
            .finish()
    }
}

/// Which connect a planner is asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ConnectAttempt {
    /// The channel's stream.
    pub stream: StreamId,
    /// 0 for the channel's first connect, then one more for each later
    /// attempt, failed ones included.
    pub index: u64,
}

/// Error a planner returns. The source logs it with `Display`, so it must not
/// hold a secret.
pub type PlanError = Box<dyn std::error::Error + Send + Sync>;

/// Builds the plan for each connect of a channel. The source calls it on the
/// polling thread right before the dial, so it must build the plan from
/// memory, without I/O, and return an error when it cannot.
pub type ConnectPlanner =
    Arc<dyn Fn(ConnectAttempt) -> Result<ConnectPlan, PlanError> + Send + Sync>;

/// Where a channel's connects come from.
#[derive(Clone)]
pub enum Connect {
    /// The same plan on every connect.
    Fixed(ConnectPlan),
    /// A plan the host builds before every connect.
    Planned(ConnectPlanner),
}

impl fmt::Debug for Connect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Connect::Fixed(plan) => f.debug_tuple("Fixed").field(plan).finish(),
            Connect::Planned(_) => f.write_str("Planned"),
        }
    }
}

/// One WebSocket connection: which [`StreamId`] its frames carry and where
/// each of its connects comes from.
#[derive(Clone, Debug)]
pub struct ChannelConfig {
    /// Stream every frame from this channel is tagged with.
    pub stream: StreamId,
    /// The plan of every connect, fixed or built by the host.
    pub connect: Connect,
    /// Message sent on a timer to keep the connection open; `None` sends none.
    pub keepalive: Option<Keepalive>,
}

/// Settings for a [`WebSocketSource`](crate::WebSocketSource).
#[derive(Clone, Debug)]
pub struct WebSocketConfig {
    /// Connections to hold, polled in turn.
    pub channels: Vec<ChannelConfig>,
    /// Client TLS config for `wss://` channels. `None` uses the platform root store.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// Largest accepted message in bytes; a bigger one drops the connection.
    pub max_message_size: usize,
    /// Largest accepted frame in bytes; a bigger one drops the connection.
    pub max_frame_size: usize,
    /// Bound on one whole connect: socket connect, TLS and upgrade handshakes
    /// and subscribe. Name resolution is not bounded.
    pub connect_timeout: Duration,
    /// Failed attempts in a row before the source reports `Closed`. A
    /// reconnect that closes before delivering a message counts as failed.
    /// `Some(0)` closes the source on the first lost connection; `None`
    /// retries until the source is dropped.
    pub reconnect_attempts: Option<u32>,
    /// Wait after a loss before the next attempt; doubles per failed attempt
    /// up to `backoff_max`.
    pub backoff_initial: Duration,
    /// Upper bound of the wait between attempts.
    pub backoff_max: Duration,
}

impl WebSocketConfig {
    /// Defaults: platform roots, 64 MiB messages, 16 MiB frames, 5 s connect
    /// timeout, no attempt limit, 100 ms to 5 s backoff.
    pub fn new(channels: Vec<ChannelConfig>) -> Self {
        WebSocketConfig {
            channels,
            tls: None,
            max_message_size: 64 << 20,
            max_frame_size: 16 << 20,
            connect_timeout: Duration::from_secs(5),
            reconnect_attempts: None,
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
        }
    }
}
