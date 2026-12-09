//! One downstream client: login, replay, live stream, heartbeats and close.
//!
//! A session owns its transport and is advanced by [`ClientSession::poll`],
//! which never blocks. Plain delivery buffers no data: the store's arena is
//! the buffer and a session holds a byte offset into it, so a slow client
//! only has an older offset. A session with `Compression::Zlib` deflates
//! from the same offset into a buffer of its own.

#[cfg(feature = "compressed")]
mod deflate;

use std::{
    mem,
    time::{Duration, Instant},
};

use client_soupbintcp::{
    PacketType,
    codec::{self, LoginAccepted, RejectReason},
    parse_packet,
};
use transport_core::{StreamRecv, StreamTrySend, TransportError};

use crate::{AccountId, Accounts, SequenceStore, obs};

// most arena bytes one poll writes, so a client that replays the whole day
// cannot hold up the live ones
const MAX_SEND_PER_POLL: usize = 256 * 1024;
// most reads one poll makes; a client that floods packets continues next poll
const MAX_READS_PER_POLL: usize = 4;
const LENGTH_PREFIX: usize = 2;
// Login Accepted, the longest control packet, is 33 bytes
const CONTROL_CAPACITY: usize = 64;

/// How a session writes its stream to the client.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Compression {
    /// `SoupBinTCP` packets as they are.
    #[default]
    Plain,
    /// The compressed variant: everything sent goes through one zlib stream
    /// per connection, flushed at the end of each write. The client's
    /// packets are read plain. A session keeps a compressor and a 64 KiB
    /// buffer, about 380 KiB per connection.
    #[cfg(feature = "compressed")]
    Zlib,
}

/// Timers and limits of one client session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SessionLimits {
    /// Send a Server Heartbeat after this long without a write.
    pub heartbeat_interval: Duration,
    /// Close a logged-in client that sent nothing for this long.
    pub client_timeout: Duration,
    /// Close a connection that has not logged in after this long.
    pub login_timeout: Duration,
    /// Largest packet a client may send, in bytes with its length prefix. A
    /// Login Request is 49 bytes.
    pub max_client_packet: usize,
    /// The stream of a client whose account sets none, and of the Login
    /// Rejected that answers a login matching no account.
    pub compression: Compression,
}

impl Default for SessionLimits {
    /// Heartbeat every 1 s, client timeout 15 s, login timeout 30 s, client
    /// packets up to 1024 bytes, plain stream.
    fn default() -> Self {
        Self {
            heartbeat_interval: Duration::from_secs(1),
            client_timeout: Duration::from_secs(15),
            login_timeout: Duration::from_secs(30),
            max_client_packet: 1024,
            compression: Compression::Plain,
        }
    }
}

/// Why a session closed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CloseCause {
    /// The client sent a Logout Request.
    Logout,
    /// A newer login for the same account took its place.
    Replaced,
    /// No Login Request arrived within the login timeout.
    LoginTimeout,
    /// The logged-in client sent nothing within the client timeout.
    ClientTimeout,
    /// The user name or password matched no account; Login Rejected `A`.
    NotAuthorized,
    /// The requested session is not the one being served, or none is served
    /// yet; Login Rejected `S`.
    SessionNotAvailable,
    /// The client sent a packet it may not send, or a malformed one.
    Protocol,
    /// The client closed the connection.
    PeerClosed,
    /// The upstream session ended and the client received all of it.
    EndOfSession,
    /// A new upstream session started before the client had the old one.
    SessionReset,
    /// The transport failed.
    Io,
}

impl CloseCause {
    /// Name of the cause in log lines and in the `cause` metric label.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Logout => "logout",
            Self::Replaced => "replaced",
            Self::LoginTimeout => "login_timeout",
            Self::ClientTimeout => "client_timeout",
            Self::NotAuthorized => "not_authorized",
            Self::SessionNotAvailable => "session_not_available",
            Self::Protocol => "protocol",
            Self::PeerClosed => "peer_closed",
            Self::EndOfSession => "end_of_session",
            Self::SessionReset => "session_reset",
            Self::Io => "io",
        }
    }
}

/// What one [`ClientSession::poll`] call reports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SessionEvent {
    /// The login was accepted; `sequence` is the one in Login Accepted.
    LoggedIn {
        /// Account the login matched.
        account: AccountId,
        /// Sequence of the first message the client will receive.
        sequence: u64,
    },
    /// The session closed. Reported once.
    Closed(CloseCause),
}

#[derive(Clone, Copy)]
enum State {
    AwaitingLogin,
    // logged in, asked for a sequence the store has not reached
    Waiting { sequence: u64 },
    // logged in; `offset` is the next arena byte to send, or on a zlib stream
    // the next one to deflate
    Streaming { offset: u64 },
    // Login Rejected or End of Session is queued; close once it is written
    Closing(CloseCause),
    Closed(CloseCause),
}

/// The server side of one `SoupBinTCP` connection.
///
/// The host marks the session readable and writable from its readiness
/// source, or before every poll on a busy-poll thread, and calls
/// [`poll`](Self::poll) with the current time.
pub struct ClientSession<T> {
    // `None` once closed: dropping the transport closes the connection
    transport: Option<T>,
    state: State,
    limits: SessionLimits,
    // at most one partial client packet between polls
    inbound: Vec<u8>,
    // Login Accepted, Login Rejected, heartbeat or End of Session
    control: Vec<u8>,
    control_sent: usize,
    // the client's zlib stream, from the login on when its account or the
    // limits ask for one
    #[cfg(feature = "compressed")]
    deflater: Option<deflate::Deflater>,
    // store epoch at login; an offset is valid for that upstream session only
    epoch: u32,
    // start of the running timeout: accept, the last client bytes after
    // login, or the start of closing
    idle_since: Instant,
    last_send: Instant,
    readable: bool,
    writable: bool,
    close_reported: bool,
}

impl<T: StreamRecv + StreamTrySend> ClientSession<T> {
    /// Session over a connection accepted at `now`, waiting for its login.
    #[must_use]
    pub fn new(transport: T, now: Instant, limits: &SessionLimits) -> Self {
        Self {
            transport: Some(transport),
            state: State::AwaitingLogin,
            limits: *limits,
            inbound: Vec::with_capacity(limits.max_client_packet.max(LENGTH_PREFIX)),
            control: Vec::with_capacity(CONTROL_CAPACITY),
            control_sent: 0,
            #[cfg(feature = "compressed")]
            deflater: None,
            epoch: 0,
            idle_since: now,
            last_send: now,
            // bytes may have arrived, and the socket may accept bytes, before
            // the first readiness report
            readable: true,
            writable: true,
            close_reported: false,
        }
    }

    /// The transport reported bytes to read.
    pub fn mark_readable(&mut self) {
        self.readable = true;
    }

    /// The transport reported room to write.
    pub fn mark_writable(&mut self) {
        self.writable = true;
    }

    /// Read what the client sent, write what its socket accepts and apply the
    /// timers. Never blocks; returns at most one event.
    pub fn poll(
        &mut self,
        now: Instant,
        store: &SequenceStore,
        accounts: &Accounts,
    ) -> Option<SessionEvent> {
        if let State::Closed(cause) = self.state {
            return self.report_close(cause);
        }
        // before any write: the offset belongs to the earlier upstream session
        if self.logged_in() && store.epoch() != self.epoch {
            self.close(CloseCause::SessionReset);
        }

        let logged_in = self.read(now, store, accounts);
        self.apply_timeout(now);
        self.write_control(now);
        self.write_data(now, store);
        self.queue_idle_packet(now, store);
        self.write_control(now);
        if let State::Closing(cause) = self.state
            && self.output_idle()
        {
            self.close(cause);
        }

        match (logged_in, self.state) {
            // a close in the same poll is reported by the next one
            (Some(event), _) => Some(event),
            (None, State::Closed(cause)) => self.report_close(cause),
            (None, _) => None,
        }
    }

    /// Close now, without writing anything more. No effect once closed.
    pub fn close(&mut self, cause: CloseCause) {
        if !matches!(self.state, State::Closed(_)) {
            self.state = State::Closed(cause);
            self.transport = None;
        }
    }

    /// Whether the session has closed and dropped its transport.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        matches!(self.state, State::Closed(_))
    }

    /// Arena offset of the next byte to send; `None` unless streaming. On a
    /// zlib stream it is the next byte to deflate, up to one 32 KiB refill
    /// ahead of what the socket has taken.
    #[must_use]
    pub fn offset(&self) -> Option<u64> {
        match self.state {
            State::Streaming { offset } => Some(offset),
            _ => None,
        }
    }

    /// Whether another [`poll`](Self::poll) would make progress now, with no
    /// new readiness report. A poll stops after 256 KiB of data and after
    /// four reads, and a host that waits for readiness edges gets no new one
    /// for bytes that were already there. A session that closed in the poll
    /// that reported its login has its close still to report.
    #[must_use]
    pub fn has_work(&self, store: &SequenceStore) -> bool {
        if self.is_closed() {
            return !self.close_reported;
        }
        let unsent = match self.state {
            State::Streaming { offset } => offset < store.end_offset(),
            _ => false,
        };
        self.readable || (self.writable && (unsent || !self.output_idle()))
    }

    /// When [`poll`](Self::poll) must run next if nothing else wakes the
    /// host: the running timeout, or the next heartbeat when that is sooner.
    /// `None` once closed.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        let (limit, _) = self.timeout()?;
        let timeout = self.idle_since.checked_add(limit);
        // a full socket takes no heartbeat: writable readiness wakes the host
        if !self.logged_in() || !self.writable {
            return timeout;
        }

        let heartbeat = self.last_send.checked_add(self.limits.heartbeat_interval);
        [timeout, heartbeat].into_iter().flatten().min()
    }

    fn logged_in(&self) -> bool {
        matches!(self.state, State::Waiting { .. } | State::Streaming { .. })
    }

    // nothing waits for the socket: no control packet and no deflated bytes
    fn output_idle(&self) -> bool {
        #[cfg(feature = "compressed")]
        if self
            .deflater
            .as_ref()
            .is_some_and(|deflater| !deflater.is_empty())
        {
            return false;
        }
        self.control.is_empty()
    }

    fn report_close(&mut self, cause: CloseCause) -> Option<SessionEvent> {
        if mem::replace(&mut self.close_reported, true) {
            return None;
        }
        Some(SessionEvent::Closed(cause))
    }

    // the running timeout and the cause it closes with; `None` once closed
    fn timeout(&self) -> Option<(Duration, CloseCause)> {
        match self.state {
            State::AwaitingLogin => Some((self.limits.login_timeout, CloseCause::LoginTimeout)),
            State::Waiting { .. } | State::Streaming { .. } => {
                Some((self.limits.client_timeout, CloseCause::ClientTimeout))
            }
            // a client that never reads its reject or End of Session must not
            // hold the connection
            State::Closing(cause) => Some((self.limits.client_timeout, cause)),
            State::Closed(_) => None,
        }
    }

    fn apply_timeout(&mut self, now: Instant) {
        if let Some((limit, cause)) = self.timeout()
            && now.saturating_duration_since(self.idle_since) >= limit
        {
            self.close(cause);
        }
    }

    // read and handle client packets; returns the login event if one was accepted
    fn read(
        &mut self,
        now: Instant,
        store: &SequenceStore,
        accounts: &Accounts,
    ) -> Option<SessionEvent> {
        let mut logged_in = None;
        for _ in 0..MAX_READS_PER_POLL {
            if !self.readable {
                break;
            }
            // nothing a closing client sends is used, but it is still read:
            // closing a socket with unread input resets the connection and
            // drops what is queued to send
            if matches!(self.state, State::Closing(_)) {
                self.inbound.clear();
            }
            let Some(transport) = self.transport.as_mut() else {
                break;
            };

            // handled packets are removed after every read, so there is room
            // while the pending packet is within the limit
            let received = match transport.recv_into(self.inbound.spare_capacity_mut()) {
                Ok(0) => {
                    self.readable = false;
                    break;
                }
                Ok(received) => received,
                Err(err) => {
                    self.close(close_cause(&err));
                    break;
                }
            };
            // SAFETY: `StreamRecv` returns `Ok(n)` only with `n` within the
            // slice it was given, here the spare capacity, and after it
            // initialised those `n` bytes.
            unsafe { self.inbound.set_len(self.inbound.len() + received) };
            if self.logged_in() {
                self.idle_since = now;
            }

            if let Some(event) = self.handle_packets(now, store, accounts) {
                logged_in = Some(event);
            }
        }
        logged_in
    }

    // packets are handled before login and while logged in
    fn reads_input(&self) -> bool {
        matches!(self.state, State::AwaitingLogin) || self.logged_in()
    }

    fn handle_packets(
        &mut self,
        now: Instant,
        store: &SequenceStore,
        accounts: &Accounts,
    ) -> Option<SessionEvent> {
        // taken so a packet can borrow the buffer while the session changes
        let mut inbound = mem::take(&mut self.inbound);
        let mut logged_in = None;
        let mut handled = 0;

        while self.reads_input() {
            let rest = &inbound[handled..];
            if let Some(prefix) = rest.first_chunk::<LENGTH_PREFIX>() {
                let length = usize::from(u16::from_be_bytes(*prefix));
                if length == 0 || LENGTH_PREFIX + length > self.limits.max_client_packet {
                    self.close(CloseCause::Protocol);
                    break;
                }
            }

            match parse_packet(rest) {
                Ok(Some((packet, used))) => {
                    handled += used;
                    let event = self.handle_packet(packet.ty, packet.payload, now, store, accounts);
                    logged_in = logged_in.or(event);
                }
                Ok(None) => break,
                Err(_) => self.close(CloseCause::Protocol),
            }
        }

        inbound.drain(..handled);
        self.inbound = inbound;
        logged_in
    }

    fn handle_packet(
        &mut self,
        ty: PacketType,
        payload: &[u8],
        now: Instant,
        store: &SequenceStore,
        accounts: &Accounts,
    ) -> Option<SessionEvent> {
        match (self.state, ty) {
            (State::AwaitingLogin, PacketType::LoginRequest) => {
                return self.login(payload, now, store, accounts);
            }
            // liveness is counted per read, and nothing a client sends is
            // forwarded anywhere
            (
                State::Waiting { .. } | State::Streaming { .. },
                PacketType::ClientHeartbeat | PacketType::Debug | PacketType::UnsequencedData,
            ) => {}
            (State::Waiting { .. } | State::Streaming { .. }, PacketType::LogoutRequest) => {
                self.close(CloseCause::Logout);
            }
            _ => self.close(CloseCause::Protocol),
        }
        None
    }

    fn login(
        &mut self,
        payload: &[u8],
        now: Instant,
        store: &SequenceStore,
        accounts: &Accounts,
    ) -> Option<SessionEvent> {
        let Ok(login) = codec::parse_login_request(payload) else {
            self.close(CloseCause::Protocol);
            return None;
        };
        let Some(account) = accounts.check(login.username, login.password) else {
            // A wrong password matches no account either. Answering it in the
            // account's stream would tell a stranger which user names exist.
            self.start_stream(self.limits.compression);
            self.reject(
                RejectReason::NotAuthorized,
                CloseCause::NotAuthorized,
                login.username,
                now,
            );
            return None;
        };
        self.start_stream(
            accounts
                .compression(account)
                .unwrap_or(self.limits.compression),
        );
        let session = match store.session() {
            Some(session)
                if login.requested_session.is_empty()
                    || login.requested_session.as_bytes() == session.trim_ascii() =>
            {
                *session
            }
            _ => {
                self.reject(
                    RejectReason::SessionNotAvailable,
                    CloseCause::SessionNotAvailable,
                    login.username,
                    now,
                );
                return None;
            }
        };

        let sequence = match login.requested_sequence {
            0 => store.next_sequence(),
            requested => requested,
        };
        self.state = match store.offset_of(sequence) {
            Some(offset) => State::Streaming { offset },
            None => State::Waiting { sequence },
        };
        self.epoch = store.epoch();
        self.idle_since = now;
        codec::encode_login_accepted(&mut self.control, &LoginAccepted { session, sequence });

        Some(SessionEvent::LoggedIn { account, sequence })
    }

    // The stream everything is written in from here on. A session writes
    // nothing before it answers the login, so the client gets no byte outside
    // it.
    #[cfg_attr(
        not(feature = "compressed"),
        expect(clippy::unused_self, reason = "only a zlib stream keeps state")
    )]
    fn start_stream(&mut self, compression: Compression) {
        match compression {
            Compression::Plain => {}
            #[cfg(feature = "compressed")]
            Compression::Zlib => self.deflater = Some(deflate::Deflater::new()),
        }
    }

    fn reject(&mut self, reason: RejectReason, cause: CloseCause, username: &str, now: Instant) {
        codec::encode_login_rejected(&mut self.control, reason);
        self.state = State::Closing(cause);
        self.idle_since = now;

        if cause == CloseCause::NotAuthorized {
            tracing::warn!(username, reason = cause.label(), "client login rejected");
        } else {
            // the usual answer while the upstream has no session yet, once
            // per client that retries
            tracing::info!(username, reason = cause.label(), "client login rejected");
        }
        obs::login(cause.label());
    }

    fn write_control(&mut self, now: Instant) {
        #[cfg(feature = "compressed")]
        if self.deflater.is_some() {
            return self.write_control_deflated(now);
        }
        if self.control.is_empty() || !self.writable {
            return;
        }
        let Some(transport) = self.transport.as_mut() else {
            return;
        };

        match transport.try_send(&self.control[self.control_sent..]) {
            Ok(sent) => {
                if sent > 0 {
                    self.last_send = now;
                }
                self.control_sent += sent;
                if self.control_sent == self.control.len() {
                    self.control.clear();
                    self.control_sent = 0;
                } else {
                    self.writable = false;
                }
            }
            Err(err) => self.close(close_cause(&err)),
        }
    }

    // arena bytes from the session's offset, once no control packet is pending
    fn write_data(&mut self, now: Instant, store: &SequenceStore) {
        if let State::Waiting { sequence } = self.state
            && let Some(offset) = store.offset_of(sequence)
        {
            self.state = State::Streaming { offset };
        }
        let State::Streaming { offset } = self.state else {
            return;
        };
        #[cfg(feature = "compressed")]
        if self.deflater.is_some() {
            return self.write_data_deflated(now, store, offset);
        }
        // `write_control` ran first: it emptied the control buffer or cleared
        // `writable`, so data never overtakes a control packet
        if !self.writable {
            return;
        }
        let Some(transport) = self.transport.as_mut() else {
            return;
        };

        let pending = store.read_from(offset);
        let batch = &pending[..pending.len().min(MAX_SEND_PER_POLL)];
        if batch.is_empty() {
            return;
        }
        match transport.try_send(batch) {
            Ok(sent) => {
                if sent > 0 {
                    self.last_send = now;
                }
                if sent < batch.len() {
                    self.writable = false;
                }
                self.state = State::Streaming {
                    offset: offset + sent as u64,
                };
            }
            Err(err) => self.close(close_cause(&err)),
        }
    }

    // End of Session or a heartbeat, only between two data packets: while
    // waiting, or with every stored byte sent. One at a time, so a client
    // that stops reading has one packet queued, not one per interval
    fn queue_idle_packet(&mut self, now: Instant, store: &SequenceStore) {
        let caught_up = match self.state {
            State::Waiting { .. } => true,
            State::Streaming { offset } => offset >= store.end_offset(),
            _ => false,
        };
        if !caught_up || !self.output_idle() {
            return;
        }

        if store.ended() {
            self.queue_control(PacketType::EndOfSession);
            self.state = State::Closing(CloseCause::EndOfSession);
            self.idle_since = now;
        } else if now.saturating_duration_since(self.last_send) >= self.limits.heartbeat_interval {
            self.queue_control(PacketType::ServerHeartbeat);
        }
    }

    // a packet with no payload: length 1, then the type byte
    fn queue_control(&mut self, ty: PacketType) {
        self.control.extend_from_slice(&[0, 1, ty as u8]);
    }
}

fn close_cause(err: &TransportError) -> CloseCause {
    match err {
        TransportError::PeerClosed => CloseCause::PeerClosed,
        _ => CloseCause::Io,
    }
}
