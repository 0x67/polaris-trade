//! The source, its frame type and the per-channel link state.

use std::{
    borrow::Cow,
    io,
    sync::Arc,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use bytes::Bytes;
use md_pipeline::{IngestError, IngestFrame, IngestSource, StreamId};
use tungstenite::{Error, Message};

use crate::{
    config::{
        ChannelConfig, ClientMessage, Connect, ConnectAttempt, ConnectPlan, Keepalive, PlanError,
        WebSocketConfig,
    },
    connect::{Dial, Socket, native_roots, open},
    error::WebSocketError,
    keepalive::{KeepaliveAction, KeepaliveState},
    redact::RedactedUrl,
};

/// One WebSocket message: the payload bytes as the library read them, the
/// receive timestamp, the stream of the channel it came from, and the
/// channel's message counter as `venue_seq`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WebSocketFrame {
    payload: Bytes,
    ts_recv: u64,
    stream: StreamId,
    venue_seq: u64,
}

impl WebSocketFrame {
    /// A frame a host source adds beside the ones the source reads, such as a
    /// response fetched over HTTP.
    #[inline]
    pub fn new(payload: Bytes, ts_recv: u64, stream: StreamId, venue_seq: u64) -> Self {
        Self {
            payload,
            ts_recv,
            stream,
            venue_seq,
        }
    }

    /// Take the payload without a copy, to keep it past the frame.
    #[inline]
    pub fn into_payload(self) -> Bytes {
        self.payload
    }
}

impl IngestFrame for WebSocketFrame {
    #[inline]
    fn payload(&self) -> &[u8] {
        &self.payload
    }
    #[inline]
    fn ts_recv(&self) -> u64 {
        self.ts_recv
    }
    #[inline]
    fn stream(&self) -> StreamId {
        self.stream
    }
    #[inline]
    fn venue_seq(&self) -> u64 {
        self.venue_seq
    }
}

/// A channel that reconnected. What the broker sent while it was down is
/// lost, and `skipped_seq` is the `venue_seq` the source skipped for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reconnect {
    /// Stream of the channel.
    pub stream: StreamId,
    /// The counter value no frame carries.
    pub skipped_seq: u64,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

enum Link {
    /// `failures` counts failed attempts in a row. A reconnect adds one and a
    /// delivered message clears it, so a connection that closes before
    /// sending anything keeps counting toward giving up.
    Up {
        ws: Box<Socket>,
        failures: u32,
        /// Timer of the channel's keepalive, restarted at each connect.
        keepalive: Option<KeepaliveState>,
    },
    Down {
        failures: u32,
        retry_at: Instant,
    },
}

/// Ingest source over one WebSocket connection per configured channel.
pub struct WebSocketSource {
    config: WebSocketConfig,
    links: Vec<Link>,
    /// Per channel, the `venue_seq` of its next message. Starts at 1.
    next_seq: Vec<u64>,
    /// Per channel, the `ConnectAttempt::index` of its next plan.
    attempts: Vec<u64>,
    /// Reconnects since the caller last drained them.
    reconnects: Vec<Reconnect>,
    failed_reconnects: u64,
    first: usize,
    closed: bool,
}

impl WebSocketSource {
    /// Connect every channel and send its subscribe messages. Failing here
    /// does not retry: the caller sees the first error.
    ///
    /// # Errors
    ///
    /// [`WebSocketError::NoChannels`] for an empty channel list,
    /// [`WebSocketError::DuplicateStream`] when two channels share a stream,
    /// [`WebSocketError::InvalidKeepalive`] for a keepalive with a zero
    /// interval or timeout, [`WebSocketError::Plan`] for the first planner
    /// that fails,
    /// [`WebSocketError::NativeRoots`] when a `wss://` URL meets no TLS config
    /// and the platform root store gives no usable certificate, or
    /// [`WebSocketError::Connect`] for the first channel that fails to connect.
    pub fn connect(mut config: WebSocketConfig) -> Result<Self, WebSocketError> {
        if config.channels.is_empty() {
            return Err(WebSocketError::NoChannels);
        }
        for (i, channel) in config.channels.iter().enumerate() {
            if config.channels[..i]
                .iter()
                .any(|c| c.stream == channel.stream)
            {
                return Err(WebSocketError::DuplicateStream(channel.stream));
            }
        }
        for channel in &config.channels {
            if let Some(keepalive) = &channel.keepalive
                && (keepalive.interval.is_zero() || keepalive.timeout.is_zero())
            {
                return Err(WebSocketError::InvalidKeepalive(channel.stream));
            }
        }
        let mut links = Vec::with_capacity(config.channels.len());
        for channel in &config.channels {
            let plan = resolve(channel, 0).map_err(|source| WebSocketError::Plan {
                stream: channel.stream,
                source,
            })?;
            ensure_tls(&mut config.tls, &plan.url).map_err(WebSocketError::NativeRoots)?;
            let ws =
                open(&Dial::new(&plan, &config)).map_err(|source| WebSocketError::Connect {
                    url: RedactedUrl(&plan.url).to_string(),
                    source: Box::new(source),
                })?;
            tracing::info!(url = %RedactedUrl(&plan.url), stream = channel.stream.0, "websocket channel connected");
            links.push(Link::Up {
                ws: Box::new(ws),
                failures: 0,
                keepalive: started(channel),
            });
        }
        Ok(WebSocketSource {
            next_seq: vec![1; links.len()],
            attempts: vec![1; links.len()],
            reconnects: Vec::new(),
            failed_reconnects: 0,
            config,
            links,
            first: 0,
            closed: false,
        })
    }

    /// Move out the reconnects since the last call, oldest first. Each one
    /// happens between two `recv_batch` calls, so a caller that drains them
    /// between batches sees each before the frames after it.
    pub fn drain_reconnects(&mut self, out: &mut Vec<Reconnect>) {
        out.append(&mut self.reconnects);
    }

    /// Failed reconnect attempts since the source connected.
    pub fn failed_reconnects(&self) -> u64 {
        self.failed_reconnects
    }

    fn lose(&mut self, i: usize, failures: u32, err: &Error) {
        let stream = self.config.channels[i].stream;
        tracing::warn!(stream = stream.0, %err, "websocket channel lost");
        self.links[i] = Link::Down {
            failures,
            retry_at: Instant::now() + self.backoff(failures),
        };
    }

    /// One reconnect step for a down channel: attempt when due, or give up
    /// when the failure budget is spent. Never sleeps.
    fn retry(&mut self, i: usize) {
        let Link::Down { failures, retry_at } = self.links[i] else {
            return;
        };
        let stream = self.config.channels[i].stream;
        if self.spent(failures) {
            tracing::error!(stream = stream.0, failures, "websocket channel gave up");
            self.closed = true;
            return;
        }
        let now = Instant::now();
        if now < retry_at {
            return;
        }
        let index = self.attempts[i];
        self.attempts[i] += 1;
        match self.redial(i, index) {
            Ok(ws) => {
                self.links[i] = Link::Up {
                    ws: Box::new(ws),
                    failures: failures + 1,
                    keepalive: started(&self.config.channels[i]),
                };
                // messages sent while the channel was down are lost, so the
                // adapter must see a sequence gap before the next one
                self.reconnects.push(Reconnect {
                    stream,
                    skipped_seq: self.next_seq[i],
                });
                self.next_seq[i] += 1;
            }
            // a planner error, a root load error and a failed dial all
            // count as one failed attempt
            Err(err) => {
                self.failed_reconnects += 1;
                let failures = failures + 1;
                let delay = self.backoff(failures);
                tracing::warn!(stream = stream.0, %err, failures, retry_in = ?delay, "websocket reconnect failed");
                self.links[i] = Link::Down {
                    failures,
                    retry_at: now + delay,
                };
                if self.spent(failures) {
                    tracing::error!(stream = stream.0, failures, "websocket channel gave up");
                    self.closed = true;
                }
            }
        }
    }

    /// Plan attempt `index` of channel `i` and connect with it.
    fn redial(&mut self, i: usize, index: u64) -> Result<Socket, PlanError> {
        let channel = &self.config.channels[i];
        let plan = resolve(channel, index)?;
        ensure_tls(&mut self.config.tls, &plan.url)?;
        let ws = open(&Dial::new(&plan, &self.config))?;
        tracing::info!(url = %RedactedUrl(&plan.url), stream = channel.stream.0, "websocket channel reconnected");
        Ok(ws)
    }

    fn spent(&self, failures: u32) -> bool {
        self.config
            .reconnect_attempts
            .is_some_and(|limit| failures >= limit)
    }

    fn backoff(&self, failures: u32) -> Duration {
        self.config
            .backoff_initial
            .saturating_mul(1 << failures.min(16))
            .min(self.config.backoff_max)
    }
}

/// A new timer for a channel that just connected, if it has a keepalive.
fn started(channel: &ChannelConfig) -> Option<KeepaliveState> {
    channel
        .keepalive
        .as_ref()
        .map(|keepalive| KeepaliveState::started(Instant::now(), keepalive))
}

/// Act on a channel's keepalive timer after its read. `delivered`: the read
/// returned a message. `drained`: it read until the socket had nothing more.
/// `Err` means the connection is gone.
fn keep_alive(
    ws: &mut Socket,
    state: &mut KeepaliveState,
    keepalive: &Keepalive,
    now: Instant,
    delivered: bool,
    drained: bool,
) -> Result<(), Error> {
    match state.step(now, delivered, drained, keepalive) {
        KeepaliveAction::Wait => Ok(()),
        KeepaliveAction::Expired { waited } => Err(Error::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            format!("keepalive unanswered for {waited:?}"),
        ))),
        KeepaliveAction::Flush => match ws.flush() {
            Ok(()) => {
                state.flushed();
                Ok(())
            }
            Err(err) if would_block(&err) => Ok(()),
            Err(err) => Err(err),
        },
        KeepaliveAction::Send => {
            let message = match &keepalive.message {
                ClientMessage::Text(text) => Message::text(text.as_str()),
                ClientMessage::Binary(bytes) => Message::binary(bytes.clone()),
            };
            let written = ws.write(message).and_then(|()| ws.flush());
            state.sent(now, keepalive);
            match written {
                Ok(()) => Ok(()),
                // the library keeps the frame in its write buffer
                Err(err) if would_block(&err) => {
                    state.blocked();
                    Ok(())
                }
                Err(err) => Err(err),
            }
        }
    }
}

fn would_block(err: &Error) -> bool {
    matches!(err, Error::Io(io) if io.kind() == io::ErrorKind::WouldBlock)
}

/// The plan for one connect: borrowed for a fixed channel, built by the
/// planner otherwise. The caller has counted the attempt.
fn resolve(channel: &ChannelConfig, index: u64) -> Result<Cow<'_, ConnectPlan>, PlanError> {
    match &channel.connect {
        Connect::Fixed(plan) => Ok(Cow::Borrowed(plan)),
        Connect::Planned(planner) => planner(ConnectAttempt {
            stream: channel.stream,
            index,
        })
        .map(Cow::Owned),
    }
}

/// Loads the platform roots into `tls` the first time a `wss://` URL meets a
/// source without a TLS config. A free function over the one field, so a plan
/// borrowed from `config.channels` can stay alive across the call.
fn ensure_tls(tls: &mut Option<Arc<rustls::ClientConfig>>, url: &str) -> io::Result<()> {
    if tls.is_none() && url.starts_with("wss://") {
        *tls = Some(native_roots()?);
    }
    Ok(())
}

/// Read up to `budget` data messages, numbering them from `next_seq`. `Err`
/// means the connection is gone.
fn drain(
    ws: &mut Socket,
    stream: StreamId,
    next_seq: &mut u64,
    out: &mut Vec<WebSocketFrame>,
    budget: usize,
) -> (usize, Result<(), Error>) {
    let mut n = 0;
    let mut replies = false;
    let end = loop {
        if n == budget {
            break Ok(());
        }
        let payload = match ws.read() {
            Ok(Message::Text(text)) => Bytes::from(text),
            Ok(Message::Binary(bytes)) => bytes,
            Ok(Message::Ping(_)) => {
                replies = true;
                continue;
            }
            Ok(Message::Pong(_) | Message::Frame(_)) => continue,
            Ok(Message::Close(_)) => {
                replies = true;
                break Err(Error::ConnectionClosed);
            }
            Err(Error::Io(err)) if err.kind() == io::ErrorKind::WouldBlock => break Ok(()),
            Err(err) => break Err(err),
        };
        out.push(WebSocketFrame {
            payload,
            ts_recv: now_ns(),
            stream,
            venue_seq: *next_seq,
        });
        *next_seq += 1;
        n += 1;
    };
    if replies {
        // pong or close reply queued by the library; a failed flush shows
        // again on the next read
        let _ = ws.flush();
    }
    (n, end)
}

impl IngestSource for WebSocketSource {
    type Frame = WebSocketFrame;

    // Live channels are polled before lost ones retry. A due retry blocks for
    // up to `connect_timeout`, which delays this call's frames and the next
    // poll of the live channels. Once a channel gives up, the call that finds
    // no frames reports `Closed`.
    fn recv_batch(&mut self, out: &mut Vec<Self::Frame>, max: usize) -> Result<usize, IngestError> {
        if self.closed {
            return Err(IngestError::Closed);
        }
        let channels = self.links.len();
        let mut n = 0;
        // read once per call, and only when a channel has a keepalive
        let mut now: Option<Instant> = None;
        for step in 0..channels {
            let i = (self.first + step) % channels;
            if let Link::Up {
                ws,
                failures,
                keepalive,
            } = &mut self.links[i]
            {
                let channel = &self.config.channels[i];
                let budget = max - n;
                let (read, mut end) = drain(ws, channel.stream, &mut self.next_seq[i], out, budget);
                n += read;
                if read > 0 {
                    *failures = 0;
                }
                if end.is_ok()
                    && let (Some(state), Some(settings)) = (keepalive, &channel.keepalive)
                {
                    let now = *now.get_or_insert_with(Instant::now);
                    end = keep_alive(ws, state, settings, now, read > 0, read < budget);
                }
                if let Err(err) = end {
                    let failures = *failures;
                    self.lose(i, failures, &err);
                }
            }
        }
        for i in 0..channels {
            self.retry(i);
        }
        self.first = (self.first + 1) % channels;
        if self.closed && n == 0 {
            return Err(IngestError::Closed);
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::ensure_tls;

    #[test]
    fn ensure_tls_loads_roots_once_for_wss() {
        let mut tls = None;

        ensure_tls(&mut tls, "ws://127.0.0.1:1/").expect("plain url");
        assert!(tls.is_none());

        ensure_tls(&mut tls, "wss://feed.example/").expect("platform roots");
        let loaded = tls.clone().expect("roots loaded for wss");

        ensure_tls(&mut tls, "wss://other.example/").expect("roots kept");
        assert!(Arc::ptr_eq(&loaded, tls.as_ref().expect("roots kept")));
    }
}
