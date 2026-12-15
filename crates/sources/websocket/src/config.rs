//! Source and per-channel settings.

use std::{fmt, sync::Arc, time::Duration};

use bytes::Bytes;
use md_pipeline::StreamId;

/// One message a channel sends after the upgrade. `Debug` prints the length
/// only, since a login message can hold credentials.
#[derive(Clone, PartialEq, Eq)]
pub enum SubscribeMessage {
    /// Sent as a text message.
    Text(String),
    /// Sent as a binary message.
    Binary(Bytes),
}

impl fmt::Debug for SubscribeMessage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SubscribeMessage::Text(text) => write!(f, "Text({} bytes)", text.len()),
            SubscribeMessage::Binary(bytes) => write!(f, "Binary({} bytes)", bytes.len()),
        }
    }
}

/// One WebSocket connection: where it connects, which [`StreamId`] its frames
/// carry, and what it sends on every (re)connect.
///
/// `Debug` prints header names only, since header values can hold credentials.
#[derive(Clone)]
pub struct ChannelConfig {
    /// `ws://` or `wss://` URL.
    pub url: String,
    /// Stream every frame from this channel is tagged with.
    pub stream: StreamId,
    /// Request headers sent on the upgrade request, as name and value.
    pub headers: Vec<(String, String)>,
    /// Messages sent in order after the upgrade, replayed on reconnect.
    pub subscribe: Vec<SubscribeMessage>,
}

impl fmt::Debug for ChannelConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("ChannelConfig")
            .field("url", &self.url)
            .field("stream", &self.stream)
            .field("headers", &header_names)
            .field("subscribe", &self.subscribe)
            .finish()
    }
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
