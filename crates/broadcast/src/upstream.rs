//! The one upstream `SoupBinTCP` login that fills the store.
//!
//! The driver does not connect: it asks the host to dial with
//! [`UpstreamStep::Dial`] and the host hands the connected transport to
//! [`SoupBinUpstream::attach`]. The store is the only state a resume needs,
//! so a reconnect and a restart of the server take the same path.

use std::{
    mem,
    time::{Duration, Instant},
};

use client_soupbintcp::{
    SoupBinClient, SoupBinClientConfig, SoupBinError, SoupBinEvent, SoupBinMessage,
};
use transport_core::{StreamRecv, StreamTrySend};

use crate::{BroadcastError, SequenceStore, obs};

// most messages one poll handles, so a burst upstream cannot starve delivery
const MAX_MESSAGES_PER_POLL: usize = 256;
// wait after a lost connection or a failed dial: 100 ms doubling to 3.2 s
const RECONNECT_BASE: Duration = Duration::from_millis(100);
const RECONNECT_MAX_DOUBLINGS: u32 = 5;
const REJECT_NOT_AUTHORIZED: u8 = b'A';

/// How the server logs in upstream.
#[derive(Clone, Debug)]
pub struct UpstreamConfig {
    /// Exchange credentials, timeouts, buffer sizes and whether the exchange
    /// sends the zlib stream. The requested session and sequence are set per
    /// login from the store.
    pub login: SoupBinClientConfig,
    /// Wait before the next login after End of Session, after a Login
    /// Rejected `S`, and after a login accepted under a session the store has
    /// already ended.
    pub session_retry: Duration,
}

impl Default for UpstreamConfig {
    /// The client's defaults and a 30 s session retry.
    fn default() -> Self {
        Self {
            login: SoupBinClientConfig::default(),
            session_retry: Duration::from_secs(30),
        }
    }
}

/// What the host does after [`SoupBinUpstream::poll`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UpstreamStep {
    /// Nothing to do before [`SoupBinUpstream::next_deadline`] or the next
    /// readable report.
    Idle,
    /// Connect a transport, then call [`SoupBinUpstream::attach`] or
    /// [`SoupBinUpstream::dial_failed`].
    Dial,
    /// Messages were handled and more may be waiting: poll again before
    /// parking.
    Progress,
}

#[expect(
    clippy::large_enum_variant,
    reason = "one driver per server, never moved while connected; a box would add an indirection to every upstream poll"
)]
enum Link<T> {
    Idle { retry_at: Instant },
    // `Dial` was returned; waiting for `attach` or `dial_failed`
    Dialing,
    Connected(SoupBinClient<T>),
    // a fault a new login would only repeat
    Stopped,
}

// what one poll decided about the connection
enum Next {
    Keep,
    // drop the connection and log in again after the session retry
    RetryLater,
    // the connection is lost: log in again after the reconnect backoff
    Reconnect,
    Stop(BroadcastError),
}

/// Fills a [`SequenceStore`] from one upstream `SoupBinTCP` session, across
/// reconnects and session boundaries.
pub struct SoupBinUpstream<T> {
    config: UpstreamConfig,
    link: Link<T>,
    // lost connections and failed dials since the upstream last sent data
    // or a heartbeat
    failures: u32,
    // the upstream rejected a login for the stored session: ask for a blank
    // one until a login is accepted
    stored_rejected: bool,
    // a dial was asked for before: the next one is a reconnect
    dialed: bool,
}

impl<T: StreamRecv + StreamTrySend> SoupBinUpstream<T> {
    /// Driver whose first [`poll`](Self::poll) at or after `now` asks for a
    /// dial.
    ///
    /// # Errors
    ///
    /// [`BroadcastError::Wire`] with `CompressionUnavailable` when the login
    /// asks for a zlib stream and the client crate was built without its
    /// `compressed` feature. Every dial would fail the same way.
    pub fn new(config: UpstreamConfig, now: Instant) -> Result<Self, BroadcastError> {
        if !config.login.compression.is_available() {
            return Err(SoupBinError::CompressionUnavailable.into());
        }

        Ok(Self {
            config,
            link: Link::Idle { retry_at: now },
            failures: 0,
            stored_rejected: false,
            dialed: false,
        })
    }

    /// The host connected after a [`UpstreamStep::Dial`]. Sends the login:
    /// the store's session id and next sequence while it holds a live
    /// session, a blank session and sequence 1 otherwise. Without a `Dial`
    /// before it the transport is dropped and nothing is sent.
    pub fn attach(&mut self, transport: T, now: Instant, store: &SequenceStore) {
        if !matches!(self.link, Link::Dialing) {
            return;
        }
        let stored = store
            .session()
            .filter(|_| !store.ended() && !self.stored_rejected);
        let mut login = self.config.login.clone();
        login.requested_session = stored.map_or_else(String::new, |session| {
            String::from_utf8_lossy(session).into()
        });
        login.requested_sequence_number = stored.map_or(1, |_| store.next_sequence());

        match SoupBinClient::start(transport, login, now) {
            Ok(client) => self.link = Link::Connected(client),
            Err(err) => {
                tracing::warn!(%err, "upstream login could not be sent");
                self.reconnect_later(now);
            }
        }
    }

    /// The dial after a [`UpstreamStep::Dial`] failed; the next one is asked
    /// for after the reconnect backoff. No effect without a `Dial` before it.
    pub fn dial_failed(&mut self, now: Instant) {
        if matches!(self.link, Link::Dialing) {
            tracing::warn!(failures = self.failures, "upstream dial failed");
            self.reconnect_later(now);
        }
    }

    fn reconnect_later(&mut self, now: Instant) {
        let doublings = self.failures.min(RECONNECT_MAX_DOUBLINGS);
        self.failures = self.failures.saturating_add(1);
        self.link = idle_for(now, RECONNECT_BASE * 2_u32.pow(doublings));
    }

    /// Read what the upstream sent and append it to `store`, at most 256
    /// messages per call.
    ///
    /// # Errors
    ///
    /// [`BroadcastError::UpstreamNotAuthorized`] on Login Rejected `A` and
    /// [`BroadcastError::UpstreamGap`] when the accepted sequence is above
    /// the one the store needs; a store error when an append is refused.
    /// After any of them the driver asks for no further dial.
    pub fn poll(
        &mut self,
        now: Instant,
        store: &mut SequenceStore,
    ) -> Result<UpstreamStep, BroadcastError> {
        let client = match &mut self.link {
            Link::Idle { retry_at } if now >= *retry_at => {
                self.link = Link::Dialing;
                if mem::replace(&mut self.dialed, true) {
                    tracing::debug!(failures = self.failures, "upstream reconnect");
                    obs::upstream_reconnect();
                }
                return Ok(UpstreamStep::Dial);
            }
            Link::Idle { .. } | Link::Dialing | Link::Stopped => return Ok(UpstreamStep::Idle),
            Link::Connected(client) => client,
        };

        let mut handled = 0;
        let next = loop {
            if handled == MAX_MESSAGES_PER_POLL {
                break Next::Keep;
            }
            let event = match client.poll(now) {
                Ok(Some(SoupBinMessage::Data(frame))) => {
                    if let Err(err) = store.append(frame.sequence(), frame.as_ref()) {
                        break Next::Stop(err);
                    }
                    handled += 1;
                    self.failures = 0;
                    continue;
                }
                Ok(Some(SoupBinMessage::Event(event))) => event,
                Ok(None) => break Next::Keep,
                Err(err) => {
                    tracing::warn!(%err, "upstream connection lost");
                    break Next::Reconnect;
                }
            };

            handled += 1;
            match event {
                SoupBinEvent::LoginAccepted { session, sequence } => {
                    match accept(store, session, sequence) {
                        Next::Keep => self.stored_rejected = false,
                        other => break other,
                    }
                }
                SoupBinEvent::LoginRejected {
                    reason: REJECT_NOT_AUTHORIZED,
                } => break Next::Stop(BroadcastError::UpstreamNotAuthorized),
                // the store is not ended here: one reject is no proof that
                // the day is over, and an ended session is never refilled
                SoupBinEvent::LoginRejected { .. } => {
                    self.stored_rejected = true;
                    break Next::RetryLater;
                }
                SoupBinEvent::EndOfSession => {
                    store.end_session();
                    break Next::RetryLater;
                }
                SoupBinEvent::HeartbeatTimeout => break Next::Reconnect,
                SoupBinEvent::HeartbeatReceived => self.failures = 0,
                SoupBinEvent::HeartbeatSent => {}
            }
        };

        match next {
            Next::Keep => {}
            Next::RetryLater => self.link = idle_for(now, self.config.session_retry),
            Next::Reconnect => self.reconnect_later(now),
            Next::Stop(err) => {
                self.link = Link::Stopped;
                return Err(err);
            }
        }
        Ok(if handled > 0 {
            UpstreamStep::Progress
        } else {
            UpstreamStep::Idle
        })
    }

    /// When [`poll`](Self::poll) must run next if nothing else wakes the
    /// host: the next dial, or the client's heartbeat and timeout. `None`
    /// while a dial is running and after a fault that stopped the driver.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Instant> {
        match &self.link {
            Link::Idle { retry_at } => Some(*retry_at),
            Link::Connected(client) => Some(client.next_deadline()),
            Link::Dialing | Link::Stopped => None,
        }
    }
}

// apply a Login Accepted to the store
fn accept(store: &mut SequenceStore, session: [u8; 10], sequence: u64) -> Next {
    // sequences start at 1; from 0 every message would be stored one early
    if sequence == 0 {
        tracing::warn!("upstream accepted the login at sequence 0");
        return Next::Reconnect;
    }
    let resumed = store.session() == Some(&session);
    // the exchange still serves the day the store already has in full
    if resumed && store.ended() {
        return Next::RetryLater;
    }

    // a lower sequence is fine: the store drops the repeats
    let needed = if resumed { store.next_sequence() } else { 1 };
    if sequence > needed {
        return Next::Stop(BroadcastError::UpstreamGap {
            needed,
            accepted: sequence,
        });
    }
    if !resumed {
        store.start_session(session);
        tracing::info!(
            session = %String::from_utf8_lossy(&session).trim_end(),
            "upstream session started"
        );
    }
    Next::Keep
}

// a delay too long for the clock never ends, which is the stopped state
fn idle_for<T>(now: Instant, delay: Duration) -> Link<T> {
    now.checked_add(delay)
        .map_or(Link::Stopped, |retry_at| Link::Idle { retry_at })
}
