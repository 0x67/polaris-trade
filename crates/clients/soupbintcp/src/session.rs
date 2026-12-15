//! One protocol state machine (login, sequence, outbound buffer, heartbeat
//! deadlines) shared by async and sync drivers, plus sync driver itself.
//!
//! Receive lands bytes straight into decode buffer's spare capacity through
//! [`StreamRecv::recv_into`], so uncompressed stream has one copy; framing
//! (`split_to`) adds no copy after. Outbound bytes queue in one buffer
//! whose front is resume point of partial write, so both drivers share it and
//! wire order holds.

use std::time::Instant;

use bytes::{Buf, BufMut, BytesMut};
use transport_core::{StreamRecv, StreamTrySend};

use crate::{
    client::{ClientState, SoupBinClient},
    codec::{self, PacketType},
    config::{Compression, SoupBinClientConfig},
    error::SoupBinError,
    event::{SoupBinEvent, SoupBinMessage},
    frame::Frame,
    inflate::Inflater,
};

/// `protocol` label on every `client.*` metric and log event.
const PROTOCOL: &str = "soupbintcp";

/// Login outcome while authenticating.
pub(crate) enum Login {
    Accepted { session: [u8; 10], sequence: u64 },
    Rejected(u8),
}

/// Streaming outcome, owned so caller borrows `last_frame` only where it returns.
pub(crate) enum Streamed {
    Data(u64),
    Event(SoupBinEvent),
}

#[cfg(feature = "observability")]
const SESSIONS: &str = "client.sessions";
#[cfg(feature = "observability")]
const HEARTBEATS: &str = "client.heartbeats";

/// Give the installed recorder a unit and a description for each client
/// metric. A recorder takes them when it first sees the metric, so call this
/// right after the install, before any session starts.
#[cfg(feature = "observability")]
pub fn describe_metrics() {
    use metrics::{Unit, describe_counter};

    describe_counter!(
        SESSIONS,
        Unit::Count,
        "Session events: login, logout and end of session"
    );
    describe_counter!(HEARTBEATS, Unit::Count, "Heartbeats sent");
}

#[cfg(feature = "observability")]
fn record_session(event: &'static str) {
    if transport_core::telemetry::metrics_enabled() {
        metrics::counter!(SESSIONS, "protocol" => PROTOCOL, "event" => event).increment(1);
    }
}

#[cfg(not(feature = "observability"))]
fn record_session(_event: &'static str) {}

pub(crate) struct Session {
    pub(crate) state: ClientState,
    cfg: SoupBinClientConfig,
    decode_buf: BytesMut,
    last_frame: BytesMut,
    // queued bytes not yet written; front is where partial write resumes
    out: BytesMut,
    // session id server assigned at login
    assigned_id: String,
    next_expected_sequence: u64,
    last_send: Instant,
    last_recv: Instant,
    login_deadline: Instant,
    // set for a zlib stream
    inflate: Option<Inflater>,
    // compressed bytes land here first (inflate needs contiguous input, second
    // copy); unconsumed tail waits for next inflate step
    recv_staging: BytesMut,
}

impl Session {
    /// # Errors
    ///
    /// [`SoupBinError::CompressionUnavailable`] for a zlib stream in a build
    /// without the `compressed` feature.
    #[cfg_attr(
        feature = "compressed",
        expect(
            clippy::unnecessary_wraps,
            reason = "fails only in a build without the feature"
        )
    )]
    pub(crate) fn new(cfg: SoupBinClientConfig, now: Instant) -> Result<Self, SoupBinError> {
        let (inflate, recv_staging) = match cfg.compression {
            Compression::Plain => (None, BytesMut::new()),
            #[cfg(feature = "compressed")]
            Compression::Zlib => (
                Some(Inflater::new(cfg.decode_buf_capacity)),
                BytesMut::with_capacity(cfg.decode_buf_capacity),
            ),
            #[cfg(not(feature = "compressed"))]
            Compression::Zlib => return Err(SoupBinError::CompressionUnavailable),
        };

        Ok(Self {
            state: ClientState::Authenticating,
            decode_buf: BytesMut::with_capacity(cfg.decode_buf_capacity),
            last_frame: BytesMut::new(),
            out: BytesMut::with_capacity(cfg.max_frame_size),
            assigned_id: String::new(),
            next_expected_sequence: 0,
            last_send: now,
            last_recv: now,
            login_deadline: now,
            inflate,
            recv_staging,
            cfg,
        })
    }

    pub(crate) fn next_expected_sequence(&self) -> u64 {
        self.next_expected_sequence
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.assigned_id
    }

    pub(crate) fn login_deadline(&self) -> Instant {
        self.login_deadline
    }

    pub(crate) fn next_deadline(&self) -> Instant {
        match self.state {
            ClientState::Authenticating => self.login_deadline,
            ClientState::Streaming | ClientState::Closed => {
                let recv_due = self.last_recv + self.cfg.heartbeat_timeout;
                // queued bytes wake caller via writable readiness; stale `last_send` would spin it
                if self.out.is_empty() {
                    recv_due.min(self.last_send + self.cfg.heartbeat_interval)
                } else {
                    recv_due
                }
            }
        }
    }

    pub(crate) fn frame(&self, sequence: u64) -> Frame<'_> {
        Frame {
            payload: &self.last_frame,
            sequence,
        }
    }

    /// Append one packet to outbound buffer; appends nothing on error.
    ///
    /// # Errors
    ///
    /// [`SoupBinError::FrameTooLarge`] when `payload` passes 65534 bytes:
    /// `u16` length prefix counts type byte too.
    pub(crate) fn queue(&mut self, ty: PacketType, payload: &[u8]) -> Result<(), SoupBinError> {
        codec::encode_packet(&mut self.out, ty, payload)
    }

    pub(crate) fn queue_login(&mut self, now: Instant) {
        codec::encode_login_request(
            &mut self.out,
            &codec::LoginRequest {
                username: &self.cfg.username,
                password: &self.cfg.password,
                requested_session: &self.cfg.requested_session,
                requested_sequence: self.cfg.requested_sequence_number,
            },
        );
        self.login_deadline = now + self.cfg.login_timeout;
    }

    pub(crate) fn queue_heartbeat(&mut self) -> Result<(), SoupBinError> {
        self.queue(PacketType::ClientHeartbeat, &[])?;
        // counter only: per-heartbeat log would flood
        #[cfg(feature = "observability")]
        if transport_core::telemetry::metrics_enabled() {
            metrics::counter!(HEARTBEATS, "protocol" => PROTOCOL).increment(1);
        }
        Ok(())
    }

    /// Close after logout was queued (sync) or written (async).
    pub(crate) fn close_logout(&mut self) {
        self.state = ClientState::Closed;
        record_session("logout");
        tracing::info!(protocol = PROTOCOL, session = %self.assigned_id, "soupbintcp logout");
    }

    pub(crate) fn login_timed_out(&mut self) -> SoupBinError {
        self.state = ClientState::Closed;
        // unsent login is abandoned: later polls report end of session, not retry it
        self.out.clear();
        tracing::warn!(protocol = PROTOCOL, timeout = ?self.cfg.login_timeout, "soupbintcp login timeout");
        SoupBinError::LoginTimeout {
            timeout: self.cfg.login_timeout,
        }
    }

    pub(crate) fn pending_out(&self) -> &[u8] {
        &self.out
    }

    /// Async driver wrote whole outbound buffer.
    pub(crate) fn sent_all(&mut self, now: Instant) {
        self.out.clear();
        self.last_send = now;
    }

    /// Write queued bytes until empty or socket full, resuming where previous
    /// partial write stopped.
    pub(crate) fn flush<T: StreamTrySend>(
        &mut self,
        transport: &mut T,
        now: Instant,
    ) -> Result<(), SoupBinError> {
        while !self.out.is_empty() {
            let n = transport.try_send(&self.out)?;
            if n == 0 {
                return Ok(());
            }
            self.out.advance(n);
            if self.out.is_empty() {
                self.last_send = now;
            }
        }
        Ok(())
    }

    /// Nothing queued and send silence past `heartbeat_interval`.
    pub(crate) fn heartbeat_due(&self, now: Instant) -> bool {
        self.out.is_empty() && now.duration_since(self.last_send) > self.cfg.heartbeat_interval
    }

    /// Server silent past `heartbeat_timeout`: close and report true.
    pub(crate) fn heartbeat_timed_out(&mut self, now: Instant) -> bool {
        let silent = now.duration_since(self.last_recv);
        if silent <= self.cfg.heartbeat_timeout {
            return false;
        }
        self.state = ClientState::Closed;
        self.out.clear();
        tracing::warn!(protocol = PROTOCOL, session = %self.assigned_id, ?silent, "soupbintcp heartbeat timeout");
        true
    }

    /// Compressed input not yet inflated: next `ingest` reads no socket, so
    /// async driver must not wait on readiness first.
    pub(crate) fn staged(&self) -> bool {
        self.inflate
            .as_ref()
            .is_some_and(|inflate| !self.recv_staging.is_empty() || inflate.capped())
    }

    /// Land one `recv_into` chunk or inflate one step; `false` once transport
    /// reads nothing, so parked caller may wait. Uncompressed: straight into
    /// decode buffer's spare capacity. Compressed: socket bytes go to staging
    /// only once staging drained, and each call inflates at most
    /// `decode_buf_capacity` bytes for caller to dispatch before next. Refreshes
    /// server liveness only on bytes read.
    pub(crate) fn ingest<T: StreamRecv>(
        &mut self,
        transport: &mut T,
        now: Instant,
    ) -> Result<bool, SoupBinError> {
        let capacity = self.cfg.decode_buf_capacity;
        let Some(inflate) = &mut self.inflate else {
            let read = land(transport, &mut self.decode_buf, capacity)? > 0;
            if read {
                self.last_recv = now;
            }
            return Ok(read);
        };

        // read the socket only once staged input and pending output are used up
        if self.recv_staging.is_empty() && !inflate.capped() {
            if land(transport, &mut self.recv_staging, capacity)? == 0 {
                return Ok(false);
            }
            self.last_recv = now;
        }
        let (consumed, inflated) = inflate.feed(&self.recv_staging)?;
        self.decode_buf.extend_from_slice(inflated);
        self.recv_staging.advance(consumed);
        Ok(true)
    }

    /// Split next whole packet off decode buffer, guarding `max_frame_size`
    /// on length prefix first.
    fn take_packet(&mut self) -> Result<Option<(PacketType, BytesMut)>, SoupBinError> {
        if let Some(prefix) = self.decode_buf.first_chunk::<2>() {
            let total = 2 + usize::from(u16::from_be_bytes(*prefix));
            if total > self.cfg.max_frame_size {
                return Err(SoupBinError::FrameTooLarge {
                    size: total,
                    max: self.cfg.max_frame_size,
                });
            }
        }
        let Some((frame, consumed)) = codec::parse_packet(&self.decode_buf)? else {
            return Ok(None);
        };
        let ty = frame.ty;
        let payload_len = frame.payload.len();
        let mut packet = self.decode_buf.split_to(consumed);
        Ok(Some((ty, packet.split_off(consumed - payload_len))))
    }

    /// Dispatch buffered packets while authenticating. Server heartbeat before
    /// accept is liveness (slow server), debug drops; `None` when no whole
    /// login answer is buffered.
    pub(crate) fn dispatch_login(&mut self, now: Instant) -> Result<Option<Login>, SoupBinError> {
        while let Some((ty, bytes)) = self.take_packet()? {
            match ty {
                PacketType::LoginAccepted => {
                    let codec::LoginAccepted { session, sequence } =
                        codec::parse_login_accepted(&bytes)?;
                    codec::parse_ascii_field(&session)?.clone_into(&mut self.assigned_id);
                    self.next_expected_sequence = sequence;
                    self.last_recv = now;
                    self.state = ClientState::Streaming;
                    record_session("login");
                    tracing::info!(
                        protocol = PROTOCOL,
                        session = %self.assigned_id,
                        next_expected_sequence = sequence,
                        "soupbintcp login accepted"
                    );
                    return Ok(Some(Login::Accepted { session, sequence }));
                }
                PacketType::LoginRejected => {
                    let Some(&reason) = bytes.first() else {
                        return Err(SoupBinError::ProtocolViolation(
                            "login rejected without reason code".into(),
                        ));
                    };
                    self.state = ClientState::Closed;
                    tracing::warn!(protocol = PROTOCOL, reason = %char::from(reason), "soupbintcp login rejected");
                    return Ok(Some(Login::Rejected(reason)));
                }
                PacketType::Debug | PacketType::ServerHeartbeat => {}
                other => {
                    return Err(SoupBinError::ProtocolViolation(format!(
                        "unexpected packet type during login: {other:?}"
                    )));
                }
            }
        }
        Ok(None)
    }

    /// Dispatch first non-debug buffered packet while streaming; `None` when no
    /// whole packet is buffered.
    pub(crate) fn dispatch_stream(&mut self) -> Result<Option<Streamed>, SoupBinError> {
        while let Some((ty, bytes)) = self.take_packet()? {
            match ty {
                PacketType::SequencedData => {
                    let sequence = self.next_expected_sequence;
                    self.next_expected_sequence += 1;
                    self.last_frame = bytes;
                    return Ok(Some(Streamed::Data(sequence)));
                }
                PacketType::ServerHeartbeat => {
                    return Ok(Some(Streamed::Event(SoupBinEvent::HeartbeatReceived)));
                }
                PacketType::EndOfSession => {
                    self.state = ClientState::Closed;
                    // server closes next; queued writes would only meet reset
                    self.out.clear();
                    record_session("eos");
                    tracing::info!(protocol = PROTOCOL, session = %self.assigned_id, "soupbintcp end of session");
                    return Ok(Some(Streamed::Event(SoupBinEvent::EndOfSession)));
                }
                PacketType::Debug => {}
                other => {
                    return Err(SoupBinError::ProtocolViolation(format!(
                        "unexpected packet type in streaming state: {other:?}"
                    )));
                }
            }
        }
        Ok(None)
    }
}

/// One `recv_into` into `buf`'s spare capacity, returning bytes read.
fn land<T: StreamRecv>(
    transport: &mut T,
    buf: &mut BytesMut,
    capacity: usize,
) -> Result<usize, SoupBinError> {
    // reserve first: `split_to` shrinks spare, starved reserve would hand out empty slice
    buf.reserve(capacity);
    let n = transport.recv_into(buf.spare_capacity_mut())?;
    // SAFETY: `StreamRecv` contract: `Ok(n)` only after `recv_into`
    // initialised exactly first `n` bytes of spare slice, `n <= len`.
    unsafe { buf.advance_mut(n) };
    Ok(n)
}

/// Sync API for transports with partial write: busy-poll on pinned core, or
/// parked on readiness (register `MioTcp` in `ReadySet` before `start`, wait
/// until [`next_deadline`](SoupBinClient::next_deadline) whenever `poll`
/// returns `None`). No runtime.
impl<T: StreamRecv + StreamTrySend> SoupBinClient<T> {
    /// Queue login request over connected `transport` and write what fits.
    /// `now` must come from the clock later `poll` calls use: the login
    /// timeout counts from it.
    ///
    /// # Errors
    ///
    /// [`SoupBinError::Transport`] when first write fails;
    /// [`SoupBinError::CompressionUnavailable`] for a zlib stream in a build
    /// without the `compressed` feature.
    pub fn start(
        transport: T,
        cfg: SoupBinClientConfig,
        now: Instant,
    ) -> Result<Self, SoupBinError> {
        let mut client = Self::new(transport, cfg, now)?;
        client.session.queue_login(now);
        client.session.flush(&mut client.transport, now)?;
        Ok(client)
    }

    /// Advance session at `now`: resume pending writes, queue client heartbeat
    /// when due, receive and dispatch until message or drained socket. Yields
    /// data, or [`SoupBinEvent`] for every lifecycle signal. `Ok(None)`: nothing
    /// happened, socket drained, so parked caller may wait.
    ///
    /// # Errors
    ///
    /// [`SoupBinError::EndOfSession`] once closed and flushed;
    /// [`SoupBinError::LoginTimeout`]; protocol failures; `Transport(PeerClosed)`
    /// when server closes without end of session.
    pub fn poll(&mut self, now: Instant) -> Result<Option<SoupBinMessage<'_>>, SoupBinError> {
        self.session.flush(&mut self.transport, now)?;
        match self.session.state {
            ClientState::Closed if self.session.out.is_empty() => Err(SoupBinError::EndOfSession),
            ClientState::Closed => Ok(None),
            ClientState::Authenticating => self.poll_login(now),
            ClientState::Streaming => self.poll_stream(now),
        }
    }

    /// Queue `payload` as `Unsequenced Data (U)`, written by later `poll`s.
    /// Always plain, also on a zlib stream.
    ///
    /// # Errors
    ///
    /// [`SoupBinError::EndOfSession`] once closed;
    /// [`SoupBinError::FrameTooLarge`] when `payload` passes 65534 bytes,
    /// queueing nothing.
    pub fn queue_unsequenced(&mut self, payload: &[u8]) -> Result<(), SoupBinError> {
        if self.session.state == ClientState::Closed {
            return Err(SoupBinError::EndOfSession);
        }
        self.session.queue(PacketType::UnsequencedData, payload)
    }

    /// Queue `Logout Request (O)` and close; later `poll`s flush it, then
    /// return [`SoupBinError::EndOfSession`].
    ///
    /// # Errors
    ///
    /// [`SoupBinError::EndOfSession`] when already closed.
    pub fn queue_logout(&mut self) -> Result<(), SoupBinError> {
        if self.session.state == ClientState::Closed {
            return Err(SoupBinError::EndOfSession);
        }
        self.session.queue(PacketType::LogoutRequest, &[])?;
        self.session.close_logout();
        Ok(())
    }

    fn poll_login(&mut self, now: Instant) -> Result<Option<SoupBinMessage<'_>>, SoupBinError> {
        loop {
            match self.session.dispatch_login(now)? {
                Some(Login::Accepted { session, sequence }) => {
                    return Ok(Some(SoupBinMessage::Event(SoupBinEvent::LoginAccepted {
                        session,
                        sequence,
                    })));
                }
                Some(Login::Rejected(reason)) => {
                    return Ok(Some(SoupBinMessage::Event(SoupBinEvent::LoginRejected {
                        reason,
                    })));
                }
                None => {}
            }
            if !self.session.ingest(&mut self.transport, now)? {
                break;
            }
        }
        if now >= self.session.login_deadline {
            return Err(self.session.login_timed_out());
        }
        Ok(None)
    }

    fn poll_stream(&mut self, now: Instant) -> Result<Option<SoupBinMessage<'_>>, SoupBinError> {
        // before receive, so busy feed never starves client heartbeats
        if self.session.heartbeat_due(now) {
            self.session.queue_heartbeat()?;
            self.session.flush(&mut self.transport, now)?;
            return Ok(Some(SoupBinMessage::Event(SoupBinEvent::HeartbeatSent)));
        }
        loop {
            match self.session.dispatch_stream()? {
                Some(Streamed::Data(sequence)) => {
                    return Ok(Some(SoupBinMessage::Data(self.session.frame(sequence))));
                }
                Some(Streamed::Event(event)) => return Ok(Some(SoupBinMessage::Event(event))),
                None => {}
            }
            // loop until drained: edge-triggered readiness never re-reports leftovers
            if !self.session.ingest(&mut self.transport, now)? {
                break;
            }
        }
        if self.session.heartbeat_timed_out(now) {
            return Ok(Some(SoupBinMessage::Event(SoupBinEvent::HeartbeatTimeout)));
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use core::mem::MaybeUninit;
    use std::time::Duration;

    use transport_core::{Transport, TransportError};

    use super::*;

    /// Reads nothing and accepts no bytes: silent peer, full send buffer.
    struct Stalled;

    impl Transport for Stalled {
        fn name(&self) -> &'static str {
            "stalled"
        }
    }

    // SAFETY: returns `Ok(0)`, claiming no bytes of `dst`.
    unsafe impl StreamRecv for Stalled {
        fn recv_into(&mut self, _dst: &mut [MaybeUninit<u8>]) -> Result<usize, TransportError> {
            Ok(0)
        }
    }

    impl StreamTrySend for Stalled {
        fn try_send(&mut self, _buf: &[u8]) -> Result<usize, TransportError> {
            Ok(0)
        }
    }

    #[test]
    fn next_deadline_skips_heartbeat_while_writes_queued() {
        let mut session = Session::new(
            SoupBinClientConfig {
                heartbeat_interval: Duration::from_millis(1),
                heartbeat_timeout: Duration::from_secs(30),
                ..Default::default()
            },
            Instant::now(),
        )
        .unwrap();
        session.state = ClientState::Streaming;
        // send backpressure: bytes stay queued past heartbeat interval
        session.out.extend_from_slice(b"stuck");
        assert_eq!(
            session.next_deadline(),
            session.last_recv + session.cfg.heartbeat_timeout
        );
    }

    #[test]
    fn login_timeout_drops_unsent_login() {
        let cfg = SoupBinClientConfig::default();
        let timeout = cfg.login_timeout;
        // an hour off the real clock: the timeout must count from `start`'s
        // instant, as it does for a host on a replay or test clock
        let start = Instant::now() + Duration::from_hours(1);
        let mut client = SoupBinClient::start(Stalled, cfg, start).unwrap();
        let late = start + timeout;

        let early = client.poll(start + timeout.saturating_sub(Duration::from_millis(1)));
        assert!(matches!(early, Ok(None)), "{early:?}");
        let first = client.poll(late);
        assert!(
            matches!(first, Err(SoupBinError::LoginTimeout { .. })),
            "{first:?}"
        );
        let next = client.poll(late);
        assert!(matches!(next, Err(SoupBinError::EndOfSession)), "{next:?}");
    }

    #[cfg(not(feature = "compressed"))]
    #[test]
    fn zlib_without_feature_is_unavailable() {
        let cfg = SoupBinClientConfig {
            compression: Compression::Zlib,
            ..Default::default()
        };
        let started = SoupBinClient::start(Stalled, cfg, Instant::now());
        assert!(
            matches!(started, Err(SoupBinError::CompressionUnavailable)),
            "a session that would read the zlib stream as plain packets"
        );
    }

    // one-landing ingest of a plain stream
    mod ingest {
        use core::mem::MaybeUninit;

        use transport_core::{Transport, TransportError};

        use super::super::*;

        /// Copies buffered bytes into `dst` on `recv_into`, recording last `dst`
        /// length. Drives ingest without socket.
        struct MockStream {
            pending: Vec<u8>,
            last_dst_len: usize,
        }

        impl Transport for MockStream {
            fn name(&self) -> &'static str {
                "mock-stream"
            }
        }

        // SAFETY: writes `dst[..n]` for returned `n`, and `n <= dst.len()`.
        unsafe impl StreamRecv for MockStream {
            fn recv_into(&mut self, dst: &mut [MaybeUninit<u8>]) -> Result<usize, TransportError> {
                self.last_dst_len = dst.len();
                let n = self.pending.len().min(dst.len());
                for (slot, byte) in dst[..n].iter_mut().zip(self.pending.drain(..n)) {
                    slot.write(byte);
                }
                Ok(n)
            }
        }

        #[test]
        fn ingest_lands_once_with_no_extra_allocation() {
            let payload = b"steady-state payload, sized well under decode_buf_capacity".to_vec();
            let mut transport = MockStream {
                pending: payload.clone(),
                last_dst_len: 0,
            };
            let mut session = Session::new(
                SoupBinClientConfig {
                    decode_buf_capacity: 4096,
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();
            // warm to steady state so ingest's own reserve is no-op
            session.decode_buf.reserve(session.cfg.decode_buf_capacity);

            let now = Instant::now();
            let info = allocation_counter::measure(|| {
                session.ingest(&mut transport, now).unwrap();
            });
            assert_eq!(info.count_total, 0, "steady-state ingest must not allocate");
            assert_eq!(&session.decode_buf[..], &payload[..]);
        }

        #[test]
        fn ingest_reserve_keeps_spare_available_after_repeated_consume() {
            // regression: without reserve before spare_capacity_mut, split_to
            // eventually starves recv_into to zero-length slice
            let mut transport = MockStream {
                pending: b"0123456789".repeat(20),
                last_dst_len: 0,
            };
            let mut session = Session::new(
                SoupBinClientConfig {
                    decode_buf_capacity: 64,
                    ..Default::default()
                },
                Instant::now(),
            )
            .unwrap();

            for _ in 0..20 {
                session.ingest(&mut transport, Instant::now()).unwrap();
                assert!(
                    transport.last_dst_len > 0,
                    "recv_into starved to empty slice"
                );
                // mimic take_packet consuming front of decode buffer
                let take = session.decode_buf.len().min(10);
                let _ = session.decode_buf.split_to(take);
            }
        }
    }
}
