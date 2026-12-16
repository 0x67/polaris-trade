//! [`WebSocketLink`]: the polaris feed contract over a WebSocket.

use std::{fmt, io, sync::Arc, time::Duration};

use bytes::Bytes;
use prost::Message as _;
use source_sequenced::{
    LinkError, SequencedLink,
    v1::{Cursor, FeedMessage, SubscribeRequest},
};
use tungstenite::{Error, Message};

use crate::{
    config::ClientMessage,
    connect::{Dial, Socket, native_roots, open},
    error::WebSocketError,
    redact::RedactedUrl,
};

/// Settings of a [`WebSocketLink`].
///
/// `Debug` prints the URL without its userinfo, query and fragment, and header
/// names only, since any of those can hold credentials.
#[derive(Clone)]
pub struct WebSocketLinkConfig {
    /// `ws://` or `wss://` URL of the feed server.
    pub url: String,
    /// Request headers sent on every upgrade, as name and value.
    pub headers: Vec<(String, String)>,
    /// Client TLS config for a `wss://` URL. `None` uses the platform root store.
    pub tls: Option<Arc<rustls::ClientConfig>>,
    /// Largest accepted message in bytes; a bigger one drops the connection.
    pub max_message_size: usize,
    /// Largest accepted frame in bytes; a bigger one drops the connection.
    pub max_frame_size: usize,
    /// Bound on one whole connect: socket connect, TLS and upgrade handshakes
    /// and the subscribe request. Name resolution is not bounded.
    pub connect_timeout: Duration,
}

impl WebSocketLinkConfig {
    /// Defaults: no headers, platform roots, 64 MiB messages, 16 MiB frames,
    /// 5 s connect timeout.
    #[must_use]
    pub fn new(url: String) -> Self {
        WebSocketLinkConfig {
            url,
            headers: Vec::new(),
            tls: None,
            max_message_size: 64 << 20,
            max_frame_size: 16 << 20,
            connect_timeout: Duration::from_secs(5),
        }
    }
}

impl fmt::Debug for WebSocketLinkConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let header_names: Vec<&str> = self.headers.iter().map(|(name, _)| name.as_str()).collect();
        f.debug_struct("WebSocketLinkConfig")
            .field("url", &format_args!("{}", RedactedUrl(&self.url)))
            .field("headers", &header_names)
            .field("tls", &self.tls.is_some())
            .field("max_message_size", &self.max_message_size)
            .field("max_frame_size", &self.max_frame_size)
            .field("connect_timeout", &self.connect_timeout)
            .finish()
    }
}

/// The polaris feed contract over a WebSocket, as the link of a
/// [`SequencedSource`](source_sequenced::SequencedSource).
///
/// Each subscribe opens a new connection whose first message is the binary
/// `SubscribeRequest` with the cursors; every binary message after it is one
/// `FeedMessage`. A message that does not decode is dropped, with one `warn`
/// per connection. The socket is non-blocking, so `poll` never waits; a
/// subscribe blocks for up to `connect_timeout`.
pub struct WebSocketLink {
    config: WebSocketLinkConfig,
    ws: Option<Socket>,
    /// A loss found by a poll that still handed out messages.
    failed: Option<LinkError>,
    undecodable_logged: bool,
}

impl WebSocketLink {
    /// A link to `config.url`. It connects on the first subscribe.
    ///
    /// # Errors
    ///
    /// [`WebSocketError::NativeRoots`] when the URL is `wss://` with no TLS
    /// config and the platform root store gives no usable certificate.
    pub fn new(mut config: WebSocketLinkConfig) -> Result<Self, WebSocketError> {
        if config.tls.is_none() && config.url.starts_with("wss://") {
            config.tls = Some(native_roots().map_err(WebSocketError::NativeRoots)?);
        }
        Ok(WebSocketLink {
            config,
            ws: None,
            failed: None,
            undecodable_logged: false,
        })
    }
}

impl SequencedLink for WebSocketLink {
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError> {
        if let Some(mut ws) = self.ws.take() {
            // best effort: the old connection is dropped either way
            let _ = ws.close(None);
            let _ = ws.flush();
        }
        self.failed = None;
        self.undecodable_logged = false;

        let request = SubscribeRequest {
            cursors: cursors.to_vec(),
        };
        let subscribe = [ClientMessage::Binary(Bytes::from(request.encode_to_vec()))];
        let config = &self.config;
        let dial = Dial {
            url: &config.url,
            headers: &config.headers,
            subscribe: &subscribe,
            tls: config.tls.as_ref(),
            max_message_size: config.max_message_size,
            max_frame_size: config.max_frame_size,
            connect_timeout: config.connect_timeout,
        };
        let ws = open(&dial).map_err(|err| LinkError::Transport(Box::new(err)))?;
        tracing::info!(url = %RedactedUrl(&config.url), "feed websocket connected");
        self.ws = Some(ws);
        Ok(())
    }

    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError> {
        if let Some(err) = self.failed.take() {
            return Err(err);
        }
        let Some(ws) = self.ws.as_mut() else {
            return Err(LinkError::Ended);
        };

        let mut n = 0;
        let mut replies = false;
        let end = loop {
            if n == max {
                break Ok(());
            }
            let undecodable = match ws.read() {
                Ok(Message::Binary(bytes)) => match FeedMessage::decode(bytes) {
                    Ok(message) => {
                        out.push(message);
                        n += 1;
                        continue;
                    }
                    Err(err) => err.to_string(),
                },
                Ok(Message::Text(_)) => "a text message".to_owned(),
                Ok(Message::Ping(_)) => {
                    replies = true;
                    continue;
                }
                Ok(Message::Pong(_) | Message::Frame(_)) => continue,
                Ok(Message::Close(_)) => {
                    replies = true;
                    break Err(LinkError::Ended);
                }
                Err(Error::Io(err)) if err.kind() == io::ErrorKind::WouldBlock => break Ok(()),
                Err(err) => break Err(LinkError::Transport(Box::new(err))),
            };
            if !self.undecodable_logged {
                self.undecodable_logged = true;
                tracing::warn!(url = %RedactedUrl(&self.config.url), error = %undecodable, "feed message did not decode and was dropped");
            }
        };
        if replies {
            // pong or close reply queued by the library; a failed flush shows
            // again on the next read
            let _ = ws.flush();
        }

        match end {
            Ok(()) => Ok(n),
            Err(err) => {
                self.ws = None;
                if n == 0 {
                    return Err(err);
                }
                self.failed = Some(err);
                Ok(n)
            }
        }
    }
}
