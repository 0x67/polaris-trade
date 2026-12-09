//! The upstream driver against a scripted exchange on the in-memory pipe,
//! with the clock passed in.

mod support;

use std::time::{Duration, Instant};

use client_soupbintcp::{
    PacketType, SoupBinClientConfig,
    codec::{self, LoginAccepted, RejectReason},
    parse_packet,
};
use polaris_broadcast::{
    BroadcastError, Capacity, SequenceStore, SoupBinUpstream, UpstreamConfig, UpstreamStep,
};
use support::pipe::{Pipe, PipeHandle, pipe};

const FIRST_DAY: [u8; 10] = *b"SESSION001";
const NEXT_DAY: [u8; 10] = *b"SESSION002";
const END_OF_SESSION: [u8; 3] = [0, 1, b'Z'];
const SESSION_RETRY_MS: u64 = 30_000;

/// The driver and the store it fills, on a clock that starts at 0 ms.
struct Rig {
    upstream: SoupBinUpstream<Pipe>,
    store: SequenceStore,
    start: Instant,
}

/// The fields of one upstream Login Request.
#[derive(Debug, PartialEq, Eq)]
struct Login {
    username: String,
    password: String,
    session: String,
    sequence: u64,
}

fn config() -> UpstreamConfig {
    UpstreamConfig {
        login: SoupBinClientConfig {
            username: "EXCH01".into(),
            password: "exchpass".into(),
            ..SoupBinClientConfig::default()
        },
        session_retry: Duration::from_millis(SESSION_RETRY_MS),
    }
}

impl Rig {
    fn new() -> Self {
        let start = Instant::now();
        Self {
            upstream: SoupBinUpstream::new(config(), start).expect("plain upstream"),
            store: SequenceStore::with_capacity(Capacity {
                messages: 4096,
                bytes: 1 << 20,
            }),
            start,
        }
    }

    fn at(&self, ms: u64) -> Instant {
        self.start + Duration::from_millis(ms)
    }

    fn poll(&mut self, ms: u64) -> Result<UpstreamStep, BroadcastError> {
        self.upstream.poll(self.at(ms), &mut self.store)
    }

    /// A poll at `ms` that must not fail.
    fn step(&mut self, ms: u64) -> UpstreamStep {
        self.poll(ms).expect("poll")
    }

    /// The poll at `ms` asks for a dial; connect and return the exchange end.
    fn dial(&mut self, ms: u64) -> PipeHandle {
        assert_eq!(
            self.poll(ms).expect("poll"),
            UpstreamStep::Dial,
            "at {ms} ms"
        );
        let (transport, exchange) = pipe();
        self.upstream.attach(transport, self.at(ms), &self.store);
        exchange
    }

    /// Poll at `ms` until the driver has nothing more to handle.
    fn drain(&mut self, ms: u64) {
        for _ in 0..100 {
            if self.step(ms) == UpstreamStep::Idle {
                return;
            }
        }
        panic!("driver still busy after 100 polls");
    }

    /// First connection at 0 ms: the exchange accepts `FIRST_DAY` at sequence
    /// 1 and sends messages `1..=messages`.
    fn connected(messages: u64) -> (Self, PipeHandle) {
        let mut rig = Self::new();
        let exchange = rig.dial(0);
        exchange.take_written();
        exchange.send(&accepted(FIRST_DAY, 1));
        exchange.send(&data(1..=messages));
        rig.drain(0);
        (rig, exchange)
    }

    /// As [`connected`](Self::connected), then the connection drops and the
    /// driver dials again at 100 ms.
    fn reconnected(messages: u64) -> (Self, PipeHandle) {
        let (mut rig, exchange) = Self::connected(messages);
        exchange.close_peer();
        rig.drain(0);
        let exchange = rig.dial(100);
        (rig, exchange)
    }

    fn stored(&self) -> Vec<Vec<u8>> {
        let mut bytes = self.store.read_from(0);
        let mut payloads = Vec::new();
        while !bytes.is_empty() {
            let (packet, used) = parse_packet(bytes).unwrap().unwrap();
            payloads.push(packet.payload.to_vec());
            bytes = &bytes[used..];
        }
        payloads
    }
}

fn payload(sequence: u64) -> Vec<u8> {
    format!("message {sequence}").into_bytes()
}

fn accepted(session: [u8; 10], sequence: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    codec::encode_login_accepted(&mut bytes, &LoginAccepted { session, sequence });
    bytes
}

fn rejected(reason: RejectReason) -> Vec<u8> {
    let mut bytes = Vec::new();
    codec::encode_login_rejected(&mut bytes, reason);
    bytes
}

// Sequenced Data packets with the payloads of `sequences`
fn data(sequences: impl IntoIterator<Item = u64>) -> Vec<u8> {
    let mut bytes = Vec::new();
    for sequence in sequences {
        codec::encode_packet(&mut bytes, PacketType::SequencedData, &payload(sequence))
            .expect("data packet");
    }
    bytes
}

// the one Login Request the driver wrote to `exchange`
fn login(exchange: &PipeHandle) -> Login {
    let written = exchange.take_written();
    let (packet, used) = parse_packet(&written).expect("well-formed").expect("whole");
    assert_eq!(used, written.len(), "one packet");
    assert_eq!(packet.ty, PacketType::LoginRequest);
    let request = codec::parse_login_request(packet.payload).expect("login request");
    Login {
        username: request.username.into(),
        password: request.password.into(),
        session: request.requested_session.into(),
        sequence: request.requested_sequence,
    }
}

fn exchange_login(session: &str, sequence: u64) -> Login {
    Login {
        username: "EXCH01".into(),
        password: "exchpass".into(),
        session: session.into(),
        sequence,
    }
}

#[test]
fn first_login_requests_sequence_one() {
    let mut rig = Rig::new();
    let exchange = rig.dial(0);

    assert_eq!(login(&exchange), exchange_login("", 1));
    // nothing more is asked of the host while the login is out
    assert_eq!(rig.step(1), UpstreamStep::Idle);
}

#[test]
fn messages_are_appended_with_their_sequence() {
    let (rig, _exchange) = Rig::connected(50);

    assert_eq!(rig.store.session(), Some(&FIRST_DAY));
    assert_eq!(rig.store.next_sequence(), 51);
    assert_eq!(rig.stored(), (1..=50).map(payload).collect::<Vec<_>>());
}

#[test]
fn reconnect_requests_store_position() {
    let (mut rig, exchange) = Rig::connected(50);
    exchange.close_peer();
    rig.drain(10);

    assert_eq!(rig.step(109), UpstreamStep::Idle);
    let exchange = rig.dial(110);
    assert_eq!(login(&exchange), exchange_login("SESSION001", 51));
    assert!(!rig.store.ended());
}

#[test]
fn accepted_sequence_rows() {
    // the exchange honours the request: the stream continues
    let (mut rig, exchange) = Rig::reconnected(100);
    exchange.send(&accepted(FIRST_DAY, 101));
    exchange.send(&data(101..=103));
    rig.drain(100);
    assert_eq!(rig.stored(), (1..=103).map(payload).collect::<Vec<_>>());

    // it starts earlier: 90..=100 arrive again, with other bytes, and are dropped
    let (mut rig, exchange) = Rig::reconnected(100);
    exchange.send(&accepted(FIRST_DAY, 90));
    for _ in 90..=100 {
        let mut repeat = Vec::new();
        codec::encode_packet(&mut repeat, PacketType::SequencedData, b"repeat").unwrap();
        exchange.send(&repeat);
    }
    exchange.send(&data(101..=103));
    rig.drain(100);
    assert_eq!(rig.stored(), (1..=103).map(payload).collect::<Vec<_>>());

    // it starts later: the messages between cannot be had
    let (mut rig, exchange) = Rig::reconnected(100);
    exchange.send(&accepted(FIRST_DAY, 150));
    exchange.send(&data(150..=152));
    let err = rig.poll(100).unwrap_err();
    assert!(
        matches!(
            err,
            BroadcastError::UpstreamGap {
                needed: 101,
                accepted: 150
            }
        ),
        "{err:?}"
    );
    assert_eq!(rig.store.next_sequence(), 101);
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(3_600_000), UpstreamStep::Idle, "no new dial");

    // a new session that does not start at 1 has the same hole
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&accepted(FIRST_DAY, 5));
    let err = rig.poll(0).unwrap_err();
    assert!(
        matches!(
            err,
            BroadcastError::UpstreamGap {
                needed: 1,
                accepted: 5
            }
        ),
        "{err:?}"
    );
    assert_eq!(rig.store.session(), None);

    // sequence 0 is no sequence: drop the connection and log in again
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&accepted(FIRST_DAY, 0));
    exchange.send(&data(1..=3));
    rig.drain(0);
    assert_eq!(rig.store.session(), None);
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(99), UpstreamStep::Idle);
    assert_eq!(rig.step(100), UpstreamStep::Dial);
}

#[test]
fn reject_rows() {
    // `A`: fatal, and never dialled again
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&rejected(RejectReason::NotAuthorized));
    let err = rig.poll(1).unwrap_err();
    assert!(
        matches!(err, BroadcastError::UpstreamNotAuthorized),
        "{err:?}"
    );
    assert_eq!(rig.step(3_600_000), UpstreamStep::Idle);
    assert_eq!(rig.upstream.next_deadline(), None);

    // `S` on a blank login: no session upstream yet, ask again after the retry
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&rejected(RejectReason::SessionNotAvailable));
    rig.drain(1);
    assert_eq!(rig.store.session(), None);
    assert_eq!(rig.step(SESSION_RETRY_MS), UpstreamStep::Idle);
    let exchange = rig.dial(SESSION_RETRY_MS + 1);
    assert_eq!(login(&exchange), exchange_login("", 1));

    // `S` on a login for the stored session: the next login is blank, and
    // the store stays as it is, because one reject is no proof of a finished day
    let (mut rig, exchange) = Rig::reconnected(10);
    assert_eq!(login(&exchange), exchange_login("SESSION001", 11));
    exchange.send(&rejected(RejectReason::SessionNotAvailable));
    rig.drain(100);
    assert!(!rig.store.ended());
    assert_eq!(rig.step(100 + SESSION_RETRY_MS - 1), UpstreamStep::Idle);
    let exchange = rig.dial(100 + SESSION_RETRY_MS);
    assert_eq!(login(&exchange), exchange_login("", 1));

    // the session is still there after all: the repeats are dropped and the
    // stream continues
    exchange.send(&accepted(FIRST_DAY, 1));
    exchange.send(&data(1..=12));
    rig.drain(100 + SESSION_RETRY_MS);
    assert_eq!(rig.stored(), (1..=12).map(payload).collect::<Vec<_>>());

    // and the next reconnect asks for the stored session again
    exchange.close_peer();
    rig.drain(200 + SESSION_RETRY_MS);
    let exchange = rig.dial(300 + SESSION_RETRY_MS);
    assert_eq!(login(&exchange), exchange_login("SESSION001", 13));
}

#[test]
fn rejected_session_gives_way_to_the_next_one() {
    let (mut rig, exchange) = Rig::reconnected(10);
    let epoch = rig.store.epoch();
    exchange.send(&rejected(RejectReason::SessionNotAvailable));
    rig.drain(100);

    // the blank login lands in the next day's session
    let exchange = rig.dial(100 + SESSION_RETRY_MS);
    exchange.take_written();
    exchange.send(&accepted(NEXT_DAY, 1));
    exchange.send(&data(1..=2));
    rig.drain(100 + SESSION_RETRY_MS);

    assert_eq!(rig.store.session(), Some(&NEXT_DAY));
    assert_eq!(rig.store.epoch(), epoch + 1);
    assert_eq!(rig.stored(), (1..=2).map(payload).collect::<Vec<_>>());
}

#[test]
fn ended_session_is_not_refilled() {
    let (mut rig, exchange) = Rig::connected(10);
    exchange.send(&END_OF_SESSION);
    rig.drain(0);
    assert!(rig.store.ended());
    let (end, epoch) = (rig.store.end_offset(), rig.store.epoch());

    // the exchange still serves the finished day under the same session id
    assert_eq!(rig.step(SESSION_RETRY_MS - 1), UpstreamStep::Idle);
    let exchange = rig.dial(SESSION_RETRY_MS);
    assert_eq!(login(&exchange), exchange_login("", 1));
    exchange.send(&accepted(FIRST_DAY, 1));
    exchange.send(&data(1..=10));
    rig.drain(SESSION_RETRY_MS);

    assert_eq!(
        (rig.store.end_offset(), rig.store.epoch(), rig.store.ended()),
        (end, epoch, true)
    );
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(2 * SESSION_RETRY_MS - 1), UpstreamStep::Idle);
    rig.dial(2 * SESSION_RETRY_MS);
}

#[test]
fn backoff_doubles_to_the_cap() {
    let mut rig = Rig::new();
    assert_eq!(rig.step(0), UpstreamStep::Dial);
    let mut now = 0;

    for wait in [100, 200, 400, 800, 1600, 3200, 3200] {
        rig.upstream.dial_failed(rig.at(now));
        assert_eq!(rig.step(now + wait - 1), UpstreamStep::Idle, "{wait}");
        assert_eq!(rig.step(now + wait), UpstreamStep::Dial, "{wait}");
        now += wait;
    }

    // a login that is accepted and then dropped does not start it again:
    // an upstream that drops every session would be dialled every 100 ms
    let (transport, exchange) = pipe();
    rig.upstream.attach(transport, rig.at(now), &rig.store);
    exchange.send(&accepted(FIRST_DAY, 1));
    rig.drain(now);
    exchange.close_peer();
    rig.drain(now);
    assert_eq!(rig.step(now + 3199), UpstreamStep::Idle);
    now += 3200;

    // data does
    let exchange = rig.dial(now);
    exchange.send(&accepted(FIRST_DAY, 1));
    exchange.send(&data(1..=1));
    rig.drain(now);
    exchange.close_peer();
    rig.drain(now);
    assert_eq!(rig.step(now + 99), UpstreamStep::Idle);
    now += 100;

    // and so does a heartbeat: the wait is 100 ms again, not 200 ms
    let exchange = rig.dial(now);
    exchange.send(&accepted(FIRST_DAY, 2));
    exchange.send(&[0, 1, b'H']);
    rig.drain(now);
    exchange.close_peer();
    rig.drain(now);
    assert_eq!(rig.step(now + 99), UpstreamStep::Idle);
    assert_eq!(rig.step(now + 100), UpstreamStep::Dial);
}

#[test]
fn session_boundary_reaches_the_store() {
    let (mut rig, exchange) = Rig::connected(5);
    let epoch = rig.store.epoch();
    exchange.send(&END_OF_SESSION);
    rig.drain(0);
    assert!(rig.store.ended());
    assert!(exchange.is_dropped());

    let exchange = rig.dial(SESSION_RETRY_MS);
    assert_eq!(login(&exchange), exchange_login("", 1));
    exchange.send(&accepted(NEXT_DAY, 1));
    exchange.send(&data(1..=3));
    rig.drain(SESSION_RETRY_MS);

    assert_eq!(rig.store.session(), Some(&NEXT_DAY));
    assert_eq!(rig.store.epoch(), epoch + 1);
    assert!(!rig.store.ended());
    assert_eq!(rig.stored(), (1..=3).map(payload).collect::<Vec<_>>());
}

#[test]
fn poll_bounds_work_per_call() {
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&accepted(FIRST_DAY, 1));
    rig.drain(0);

    exchange.send(&data(1..=1000));
    assert_eq!(rig.step(1), UpstreamStep::Progress);
    assert_eq!(rig.store.next_sequence(), 257);
    rig.drain(1);
    assert_eq!(rig.store.next_sequence(), 1001);
}

#[test]
fn silent_upstream_reconnects_with_backoff() {
    // no answer to the login within the login timeout
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    rig.drain(30_001);
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(30_100), UpstreamStep::Idle);
    assert_eq!(rig.step(30_101), UpstreamStep::Dial);

    // no bytes for longer than the heartbeat timeout
    let (mut rig, exchange) = Rig::connected(1);
    rig.drain(20_000);
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(20_099), UpstreamStep::Idle);
    let exchange = rig.dial(20_100);
    assert_eq!(login(&exchange), exchange_login("SESSION001", 2));
}

#[test]
fn login_that_cannot_be_written_backs_off() {
    let mut rig = Rig::new();
    assert_eq!(rig.step(0), UpstreamStep::Dial);
    let (transport, exchange) = pipe();
    exchange.break_transport();
    rig.upstream.attach(transport, rig.at(0), &rig.store);

    assert!(exchange.is_dropped());
    assert_eq!(rig.step(99), UpstreamStep::Idle);
    assert_eq!(rig.step(100), UpstreamStep::Dial);
}

#[test]
fn stopped_driver_ignores_the_host() {
    let mut rig = Rig::new();
    let exchange = rig.dial(0);
    exchange.send(&rejected(RejectReason::NotAuthorized));
    rig.poll(1).unwrap_err();

    // a host that reports a dial nobody asked for must not cause a login
    rig.upstream.dial_failed(rig.at(2));
    let (transport, exchange) = pipe();
    rig.upstream.attach(transport, rig.at(2), &rig.store);
    assert_eq!(exchange.take_written(), b"");
    assert!(exchange.is_dropped());
    assert_eq!(rig.step(3_600_000), UpstreamStep::Idle);
}

// A client that cannot read zlib is refused before the first dial: every
// login would fail the same way, and the driver would reconnect without end.
// The client crate's build decides, not this crate's feature.
#[test]
fn zlib_login_follows_the_client_build() {
    let mut zlib = config();
    zlib.login.compression = client_soupbintcp::Compression::Zlib;

    let built = SoupBinUpstream::<Pipe>::new(zlib, Instant::now());
    if client_soupbintcp::Compression::Zlib.is_available() {
        assert!(built.is_ok(), "a client that reads zlib");
    } else {
        let refused = built.err();
        assert!(
            matches!(
                refused,
                Some(BroadcastError::Wire(
                    client_soupbintcp::SoupBinError::CompressionUnavailable
                ))
            ),
            "{refused:?}"
        );
    }
}

#[test]
fn upstream_config_debug_redacts_password() {
    let shown = format!("{:?}", config());
    assert!(shown.contains("EXCH01"), "{shown}");
    assert!(!shown.contains("exchpass"), "{shown}");
}
