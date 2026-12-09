//! One client session over the in-memory pipe, with the clock passed in: no
//! socket and no runtime.

mod support;

use std::time::{Duration, Instant};

use client_soupbintcp::{
    PacketType,
    codec::{self, LoginAccepted},
};
use polaris_broadcast::{
    Account, Accounts, Capacity, ClientSession, CloseCause, SequenceStore, SessionEvent,
    SessionLimits,
};
use support::{
    pipe::{Pipe, PipeHandle, pipe},
    soup::{data_sequences, login_request, packets, payload},
};

const SESSION: [u8; 10] = *b"SESSION001";
const HEARTBEAT: [u8; 3] = [0, 1, b'H'];
const END_OF_SESSION: [u8; 3] = [0, 1, b'Z'];
// Login Accepted: length prefix, type, session (10), sequence (20)
const LOGIN_ACCEPTED_LEN: usize = 33;

/// A session, its client end and the store it reads, on a clock that starts
/// at 0 ms.
struct Rig {
    session: ClientSession<Pipe>,
    client: PipeHandle,
    store: SequenceStore,
    accounts: Accounts,
    start: Instant,
}

impl Rig {
    /// Store with a live upstream session holding messages `1..=messages`.
    fn new(messages: u64) -> Self {
        let mut rig = Self::without_upstream();
        rig.store.start_session(SESSION);
        rig.append(1..=messages);
        rig
    }

    /// No upstream session has been accepted yet.
    fn without_upstream() -> Self {
        Self::with_limits(&SessionLimits::default())
    }

    /// No upstream session yet, and a session with `limits`.
    fn with_limits(limits: &SessionLimits) -> Self {
        let (transport, client) = pipe();
        let start = Instant::now();
        Self {
            session: ClientSession::new(transport, start, limits),
            client,
            // room for every test, so appends never reallocate
            store: SequenceStore::with_capacity(Capacity {
                messages: 16_384,
                bytes: 16 << 20,
            }),
            accounts: Accounts::new(&[Account {
                username: "DESK01".into(),
                password: "secret".into(),
                compression: None,
            }])
            .expect("valid account"),
            start,
        }
    }

    fn append(&mut self, sequences: impl IntoIterator<Item = u64>) {
        for sequence in sequences {
            self.store
                .append(sequence, &payload(sequence))
                .expect("append");
        }
    }

    fn at(&self, ms: u64) -> Instant {
        self.start + Duration::from_millis(ms)
    }

    /// One poll at `ms` on a host that reports every socket ready, as a
    /// busy-poll loop does.
    fn poll(&mut self, ms: u64) -> Option<SessionEvent> {
        self.session.mark_readable();
        self.session.mark_writable();
        self.session.poll(self.at(ms), &self.store, &self.accounts)
    }

    /// Poll at `ms` until a poll writes nothing; returns everything written.
    fn drain(&mut self, ms: u64) -> Vec<u8> {
        let mut written = Vec::new();
        for _ in 0..100_000 {
            self.poll(ms);
            let more = self.client.take_written();
            if more.is_empty() {
                return written;
            }
            written.extend(more);
        }
        panic!("session still writes after 100000 polls");
    }

    fn send_login(&self, username: &str, password: &str, session: &str, sequence: u64) {
        self.client
            .send(&login_request(username, password, session, sequence));
    }

    fn send_packet(&self, ty: PacketType, payload: &[u8]) {
        let mut packet = Vec::new();
        codec::encode_packet(&mut packet, ty, payload).expect("client packet");
        self.client.send(&packet);
    }

    /// Log in at 0 ms asking for `sequence`, and return Login Accepted plus
    /// whatever else that poll wrote.
    fn login(&mut self, sequence: u64) -> Vec<u8> {
        self.send_login("DESK01", "secret", "", sequence);
        let event = self.poll(0);
        assert!(
            matches!(event, Some(SessionEvent::LoggedIn { .. })),
            "{event:?}"
        );
        self.client.take_written()
    }
}

fn login_accepted(bytes: &[u8]) -> LoginAccepted {
    let (ty, payload) = &packets(&bytes[..LOGIN_ACCEPTED_LEN])[0];
    assert_eq!(*ty, PacketType::LoginAccepted);
    codec::parse_login_accepted(payload).expect("login accepted")
}

#[test]
fn login_outcomes() {
    struct Row {
        username: &'static str,
        password: &'static str,
        session: &'static str,
        upstream: bool,
        // the reject reason and close cause, or `None` when accepted
        refused: Option<(u8, CloseCause)>,
    }
    let row = |username, password, session, upstream, refused| Row {
        username,
        password,
        session,
        upstream,
        refused,
    };
    let unauthorized = Some((b'A', CloseCause::NotAuthorized));
    let unavailable = Some((b'S', CloseCause::SessionNotAvailable));

    for (index, row) in [
        row("DESK01", "secret", "", true, None),
        row("desk01", "SECRET", "SESSION001", true, None),
        row("DESK01", "wrong", "", true, unauthorized),
        row("NOBODY", "secret", "", true, unauthorized),
        row("DESK01", "secret", "SESSION002", true, unavailable),
        row("DESK01", "secret", "", false, unavailable),
        // the account check comes first, so a stranger learns nothing about sessions
        row("NOBODY", "secret", "SESSION002", true, unauthorized),
    ]
    .into_iter()
    .enumerate()
    {
        let mut rig = if row.upstream {
            Rig::new(3)
        } else {
            Rig::without_upstream()
        };
        rig.send_login(row.username, row.password, row.session, 1);
        let event = rig.poll(0);
        let written = rig.client.take_written();

        match row.refused {
            None => {
                assert!(
                    matches!(event, Some(SessionEvent::LoggedIn { sequence: 1, .. })),
                    "row {index}: {event:?}"
                );
                assert_eq!(packets(&written)[0].0, PacketType::LoginAccepted);
                assert!(!rig.client.is_dropped(), "row {index}");
            }
            Some((reason, cause)) => {
                assert_eq!(event, Some(SessionEvent::Closed(cause)), "row {index}");
                assert_eq!(
                    packets(&written),
                    [(PacketType::LoginRejected, vec![reason])],
                    "row {index}"
                );
                assert!(rig.client.is_dropped(), "row {index}");
                assert_eq!(rig.poll(1), None, "row {index}: close reported twice");
            }
        }
    }
}

#[test]
fn accepted_login_reports_session_and_sequence() {
    let mut rig = Rig::new(100);
    rig.send_login("DESK01", "secret", "", 42);

    let event = rig.poll(0);
    let Some(SessionEvent::LoggedIn { account, sequence }) = event else {
        panic!("{event:?}");
    };
    assert_eq!(sequence, 42);
    assert_eq!(rig.accounts.username(account), "DESK01");
    assert_eq!(
        login_accepted(&rig.client.take_written()),
        LoginAccepted {
            session: SESSION,
            sequence: 42
        }
    );
}

#[test]
fn requested_sequence_rows() {
    // requested sequence, sequence in Login Accepted, first stored message sent
    for (requested, accepted, first) in [
        (1, 1, Some(1)),
        (50, 50, Some(50)),
        // 0 is "from the next message": none of the stored ones
        (0, 101, None),
        (101, 101, None),
    ] {
        let mut rig = Rig::new(100);
        let written = rig.login(requested);
        assert_eq!(login_accepted(&written).sequence, accepted, "{requested}");
        assert_eq!(
            data_sequences(&written[LOGIN_ACCEPTED_LEN..]),
            first.map_or(Vec::new(), |first| (first..=100).collect()),
            "request {requested}"
        );

        rig.append(101..=102);
        assert_eq!(
            data_sequences(&rig.drain(1)),
            [101, 102],
            "request {requested}"
        );
    }
}

#[test]
fn sequence_beyond_store_waits_then_streams() {
    let mut rig = Rig::new(100);
    let written = rig.login(106);
    assert_eq!(login_accepted(&written).sequence, 106);
    assert_eq!(written.len(), LOGIN_ACCEPTED_LEN);

    // messages 101..=105 arrive one per second: heartbeats only
    for (second, sequence) in (1..).zip(101..=105) {
        rig.append([sequence]);
        assert_eq!(rig.drain(second * 1000), HEARTBEAT, "after {sequence}");
    }

    rig.append(106..=107);
    assert_eq!(data_sequences(&rig.drain(5500)), [106, 107]);
}

#[test]
fn stream_is_ordered_and_complete() {
    let mut rig = Rig::new(40);
    let mut written = rig.login(1)[LOGIN_ACCEPTED_LEN..].to_vec();

    // live appends in bursts of 1, 2, 3, ... with a poll after each
    let mut next = 41;
    for burst in 1..=20 {
        rig.append(next..next + burst);
        next += burst;
        written.extend(rig.drain(1));
    }

    assert_eq!(written, rig.store.read_from(0));
    assert_eq!(rig.session.offset(), Some(rig.store.end_offset()));
}

#[test]
fn partial_writes_deliver_the_same_bytes() {
    let run = |window: usize| {
        let mut rig = Rig::new(60);
        rig.client.set_window(window);
        rig.send_login("DESK01", "secret", "", 1);
        let mut written = rig.drain(0);
        rig.append(61..=90);
        written.extend(rig.drain(1));
        written
    };

    let whole = run(usize::MAX);
    assert_eq!(data_sequences(&whole[LOGIN_ACCEPTED_LEN..]).len(), 90);
    assert_eq!(run(7), whole);
}

#[test]
fn control_packet_never_splits_a_data_packet() {
    let mut rig = Rig::new(0);
    rig.login(1);

    // the socket fills 5 bytes into message 1, then the heartbeat interval passes
    rig.append([1]);
    rig.client.set_window(5);
    rig.poll(10);
    rig.client.set_window(0);
    rig.poll(1500);
    rig.poll(3000);
    let mut written = rig.client.take_written();
    assert_eq!(written.len(), 5);
    rig.client.set_window(usize::MAX);
    written.extend(rig.drain(3001));
    assert_eq!(data_sequences(&written), [1]);

    // a heartbeat is 2 bytes out when message 2 arrives: it is finished first
    rig.client.set_window(2);
    rig.poll(4001);
    rig.append([2]);
    rig.client.set_window(usize::MAX);
    let written = [rig.client.take_written(), rig.drain(4002)].concat();
    assert_eq!(written[..3], HEARTBEAT);
    assert_eq!(data_sequences(&written[3..]), [2]);
}

#[test]
fn heartbeat_after_send_silence() {
    let mut rig = Rig::new(0);
    rig.login(1);

    rig.poll(999);
    assert_eq!(rig.client.take_written(), b"", "1 ms before the interval");
    rig.poll(1000);
    assert_eq!(rig.client.take_written(), HEARTBEAT);

    // data at 1500 ms restarts the interval
    rig.append([1]);
    rig.poll(1500);
    assert_eq!(data_sequences(&rig.client.take_written()), [1]);
    rig.poll(2000);
    rig.poll(2499);
    assert_eq!(rig.client.take_written(), b"", "inside the interval");
    rig.poll(2500);
    assert_eq!(rig.client.take_written(), HEARTBEAT);
}

#[test]
fn login_timeout_closes() {
    let mut rig = Rig::new(3);

    assert_eq!(rig.poll(29_999), None);
    assert!(!rig.client.is_dropped());
    assert_eq!(
        rig.poll(30_000),
        Some(SessionEvent::Closed(CloseCause::LoginTimeout))
    );
    assert!(rig.client.is_dropped());
    assert_eq!(rig.client.take_written(), b"");
}

#[test]
fn client_silence_closes() {
    let closed = Some(SessionEvent::Closed(CloseCause::ClientTimeout));

    let mut rig = Rig::new(3);
    rig.login(0);
    assert_eq!(rig.poll(14_999), None);
    assert_eq!(rig.poll(15_000), closed);
    assert!(rig.client.is_dropped());

    // a Client Heartbeat at 10 s gives another full timeout
    let mut rig = Rig::new(3);
    rig.login(0);
    rig.send_packet(PacketType::ClientHeartbeat, &[]);
    assert_eq!(rig.poll(10_000), None);
    assert_eq!(rig.poll(24_999), None);
    assert_eq!(rig.poll(25_000), closed);
}

#[test]
fn client_packet_rows() {
    let packet = |ty: PacketType, payload: &[u8]| {
        let mut bytes = Vec::new();
        codec::encode_packet(&mut bytes, ty, payload).expect("client packet");
        bytes
    };
    let second_login = login_request("DESK01", "secret", "", 1);
    let limit = SessionLimits::default().max_client_packet;
    let protocol = Some(CloseCause::Protocol);

    // bytes the logged-in client sends, and the cause the session closes with
    for (name, bytes, closes) in [
        ("debug", packet(PacketType::Debug, b"note"), None),
        (
            "unsequenced data",
            packet(PacketType::UnsequencedData, b"order"),
            None,
        ),
        (
            "client heartbeat",
            packet(PacketType::ClientHeartbeat, &[]),
            None,
        ),
        (
            "logout",
            packet(PacketType::LogoutRequest, &[]),
            Some(CloseCause::Logout),
        ),
        ("second login", second_login, protocol),
        (
            "server-only type",
            packet(PacketType::SequencedData, b"data"),
            protocol,
        ),
        ("unknown type", vec![0, 1, b'?'], protocol),
        ("zero length", vec![0, 0], protocol),
        (
            "packet at the limit",
            packet(PacketType::Debug, &vec![b'x'; limit - 3]),
            None,
        ),
        (
            "packet one byte over the limit",
            packet(PacketType::Debug, &vec![b'x'; limit - 2]),
            protocol,
        ),
        (
            "two packets in one read",
            [
                packet(PacketType::Debug, b"a"),
                packet(PacketType::LogoutRequest, &[]),
            ]
            .concat(),
            Some(CloseCause::Logout),
        ),
    ] {
        let mut rig = Rig::new(3);
        rig.login(0);
        let offset = rig.session.offset();

        rig.client.send(&bytes);
        let event = rig.poll(10);
        assert_eq!(event, closes.map(SessionEvent::Closed), "{name}");
        assert_eq!(rig.client.take_written(), b"", "{name}: nothing is written");
        assert_eq!(rig.client.is_dropped(), closes.is_some(), "{name}");
        if closes.is_none() {
            assert_eq!(rig.session.offset(), offset, "{name}");
            // the session still streams
            rig.append([4]);
            assert_eq!(data_sequences(&rig.drain(11)), [4], "{name}");
        }
    }
}

#[test]
fn non_login_packet_before_login_closes() {
    for ty in [PacketType::ClientHeartbeat, PacketType::UnsequencedData] {
        let mut rig = Rig::new(3);
        rig.send_packet(ty, &[]);
        // a login behind it is not looked at
        rig.send_login("DESK01", "secret", "", 1);

        assert_eq!(
            rig.poll(0),
            Some(SessionEvent::Closed(CloseCause::Protocol)),
            "{ty:?}"
        );
        assert_eq!(rig.client.take_written(), b"", "{ty:?}");
        assert!(rig.client.is_dropped(), "{ty:?}");
    }
}

#[test]
fn peer_close_ends_the_session() {
    let mut rig = Rig::new(3);
    rig.login(0);

    rig.client.close_peer();
    assert_eq!(
        rig.poll(10),
        Some(SessionEvent::Closed(CloseCause::PeerClosed))
    );
    assert!(rig.session.is_closed());
}

#[test]
fn blocked_client_keeps_offset_and_buffers_nothing() {
    let mut rig = Rig::new(10);
    rig.login(1);
    let offset = rig.session.offset();
    assert_eq!(offset, Some(rig.store.end_offset()));

    rig.client.set_window(0);
    rig.append(11..=10_010);
    // polls across several heartbeat intervals, inside the client timeout
    let polls = allocation_counter::measure(|| {
        for ms in (0..10_000).step_by(100) {
            assert_eq!(rig.poll(ms), None);
        }
    });
    assert_eq!(polls.count_total, 0, "a blocked session allocated");
    assert_eq!(rig.session.offset(), offset);
    assert!(!rig.session.has_work(&rig.store), "blocked, not busy");
    assert_eq!(rig.client.take_written(), b"");

    rig.client.set_window(usize::MAX);
    let sequences = data_sequences(&rig.drain(10_001));
    assert_eq!(sequences, (11..=10_010).collect::<Vec<_>>());
}

#[test]
fn blocked_idle_client_has_one_heartbeat_queued() {
    let mut rig = Rig::new(3);
    rig.login(0);

    // the client keeps sending heartbeats and reads nothing for 10 intervals
    rig.client.set_window(0);
    for second in 1..=10 {
        rig.send_packet(PacketType::ClientHeartbeat, &[]);
        assert_eq!(rig.poll(second * 1000), None);
    }

    rig.client.set_window(usize::MAX);
    assert_eq!(rig.drain(10_001), HEARTBEAT);
}

#[test]
fn replay_is_capped_per_poll() {
    const CAP: usize = 256 * 1024;
    let mut rig = Rig::without_upstream();
    rig.store.start_session(SESSION);
    // 10,000 packets of 1027 bytes: about 10 MiB
    for sequence in 1..=10_000 {
        rig.store.append(sequence, &[0x11; 1024]).expect("append");
    }

    let first = rig.login(1);
    assert_eq!(first.len(), LOGIN_ACCEPTED_LEN + CAP);
    rig.poll(1);
    assert_eq!(rig.client.take_written().len(), CAP);
    assert_eq!(rig.session.offset(), Some(2 * CAP as u64));

    // the socket took everything, so no readiness report follows: the
    // session has to say that it stopped at the cap
    assert!(rig.session.has_work(&rig.store));
    rig.drain(2);
    assert_eq!(rig.session.offset(), Some(rig.store.end_offset()));
    assert!(!rig.session.has_work(&rig.store));
}

#[test]
fn client_input_is_bounded_per_poll() {
    const HEARTBEATS: usize = 3000;
    let mut rig = Rig::new(1);
    rig.login(0);
    for _ in 0..HEARTBEATS {
        rig.send_packet(PacketType::ClientHeartbeat, &[]);
    }

    // four reads into a 1024-byte buffer; after the first, one byte of a
    // split packet stays in it
    assert_eq!(rig.poll(1), None);
    assert_eq!(rig.client.unread(), HEARTBEATS * 3 - (1024 + 3 * 1023));
    assert!(rig.session.has_work(&rig.store));

    // a host polls again for as long as the session says so
    let mut polls = 0;
    while rig.session.has_work(&rig.store) {
        assert_eq!(rig.poll(2), None);
        polls += 1;
    }
    assert_eq!(rig.client.unread(), 0);
    assert!(polls < 10, "{polls} polls");
    assert!(!rig.session.is_closed());
}

#[test]
fn next_deadline_rows() {
    let mut rig = Rig::new(3);
    assert_eq!(
        rig.session.next_deadline(),
        Some(rig.at(30_000)),
        "login timeout"
    );

    rig.login(0);
    assert_eq!(rig.session.next_deadline(), Some(rig.at(1000)), "heartbeat");

    // data the socket does not take: no heartbeat is due, and a deadline in
    // the past would make a parked host spin
    rig.client.set_window(0);
    rig.append(4..=5);
    rig.poll(500);
    rig.poll(2000);
    assert_eq!(rig.session.next_deadline(), Some(rig.at(15_000)));

    rig.client.set_window(usize::MAX);
    rig.drain(2500);
    assert_eq!(rig.session.next_deadline(), Some(rig.at(3500)));

    // a heartbeat the socket does not take
    rig.client.set_window(0);
    rig.poll(3500);
    rig.poll(5000);
    assert_eq!(rig.session.next_deadline(), Some(rig.at(15_000)));

    assert_eq!(
        rig.poll(15_000),
        Some(SessionEvent::Closed(CloseCause::ClientTimeout))
    );
    assert_eq!(rig.session.next_deadline(), None);
}

#[test]
fn login_restarts_the_timeout() {
    let mut rig = Rig::new(1);
    rig.send_login("DESK01", "secret", "", 1);
    let event = rig.poll(20_000);
    assert!(
        matches!(event, Some(SessionEvent::LoggedIn { .. })),
        "{event:?}"
    );

    // 20 s after accept is past the client timeout, which starts at login
    assert_eq!(rig.poll(20_001), None);
    assert_eq!(rig.poll(34_999), None);
    assert_eq!(
        rig.poll(35_000),
        Some(SessionEvent::Closed(CloseCause::ClientTimeout))
    );
}

#[test]
fn partial_packet_counts_as_client_activity() {
    let mut rig = Rig::new(1);
    rig.login(0);

    // the first byte of a length prefix
    rig.client.send(&[0]);
    assert_eq!(rig.poll(10_000), None);
    assert_eq!(rig.poll(24_999), None);
    assert_eq!(
        rig.poll(25_000),
        Some(SessionEvent::Closed(CloseCause::ClientTimeout))
    );
}

#[test]
fn transport_error_closes_with_io() {
    let mut rig = Rig::new(1);
    rig.login(0);

    rig.client.break_transport();
    assert_eq!(rig.poll(1), Some(SessionEvent::Closed(CloseCause::Io)));
    assert!(rig.client.is_dropped());
}

#[test]
fn rejected_client_that_never_reads_is_closed() {
    let mut rig = Rig::new(1);
    rig.client.set_window(0);
    rig.send_login("DESK01", "wrong", "", 1);
    assert_eq!(rig.poll(5000), None);

    // what it still sends is read and dropped, and does not keep it open
    rig.send_packet(PacketType::ClientHeartbeat, &[]);
    assert_eq!(rig.poll(10_000), None);
    assert_eq!(rig.client.unread(), 0);

    // the client timeout runs from the reject
    assert_eq!(rig.poll(19_999), None);
    assert_eq!(
        rig.poll(20_000),
        Some(SessionEvent::Closed(CloseCause::NotAuthorized))
    );
    assert_eq!(rig.client.take_written(), b"");
}

#[test]
fn unread_end_of_session_closes_after_the_client_timeout() {
    let mut rig = Rig::new(2);
    rig.login(1);
    rig.send_packet(PacketType::ClientHeartbeat, &[]);
    rig.drain(10_000);

    rig.client.set_window(0);
    rig.store.end_session();
    assert_eq!(rig.poll(14_000), None);

    // the timeout runs from End of Session, not from the last client bytes
    assert_eq!(rig.poll(28_999), None);
    assert_eq!(
        rig.poll(29_000),
        Some(SessionEvent::Closed(CloseCause::EndOfSession))
    );
}

#[test]
fn end_of_session_follows_last_message() {
    let mut rig = Rig::new(10);
    // 16 bytes per write keep the session behind the store
    rig.client.set_window(16);
    rig.send_login("DESK01", "secret", "", 1);
    rig.poll(0);
    rig.append(11..=12);
    rig.store.end_session();

    let mut closed = None;
    for _ in 0..1000 {
        if let Some(SessionEvent::Closed(cause)) = rig.poll(1) {
            closed = Some(cause);
            break;
        }
    }
    assert_eq!(closed, Some(CloseCause::EndOfSession));
    assert!(rig.client.is_dropped());

    let written = rig.client.take_written();
    let (data, end) = written[LOGIN_ACCEPTED_LEN..]
        .split_last_chunk::<3>()
        .expect("End of Session");
    assert_eq!(data_sequences(data), (1..=12).collect::<Vec<_>>());
    assert_eq!(*end, END_OF_SESSION);
}

#[test]
fn waiting_client_gets_end_of_session() {
    let mut rig = Rig::new(100);
    rig.login(106);

    rig.store.end_session();
    assert_eq!(
        rig.poll(1),
        Some(SessionEvent::Closed(CloseCause::EndOfSession))
    );
    assert_eq!(rig.client.take_written(), END_OF_SESSION);
    assert!(rig.client.is_dropped());
}

#[test]
fn new_session_closes_old_clients() {
    let mut rig = Rig::new(2);
    rig.login(0);

    // longer than the old session, so the old offset is inside the new arena
    rig.store.start_session(*b"SESSION002");
    rig.append(1..=50);
    assert_eq!(
        rig.poll(1),
        Some(SessionEvent::Closed(CloseCause::SessionReset))
    );
    assert_eq!(
        rig.client.take_written(),
        b"",
        "no message of the new session"
    );
    assert!(rig.client.is_dropped());
}

#[cfg(feature = "compressed")]
mod zlib {
    use flate2::{Decompress, FlushDecompress};
    use polaris_broadcast::Compression;

    use super::*;

    const NOISE_LEN: usize = 1024;

    /// A payload that does not compress.
    fn noise(sequence: u64) -> Vec<u8> {
        let mut state = sequence.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
        (0..NOISE_LEN)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state.to_le_bytes()[0]
            })
            .collect()
    }

    fn rig(compression: Compression) -> Rig {
        let mut rig = Rig::with_limits(&SessionLimits {
            compression,
            ..SessionLimits::default()
        });
        rig.store.start_session(SESSION);
        rig
    }

    /// One session from its login to the end of the upstream session, with
    /// `window` bytes accepted per write. Returns what it wrote in each step.
    fn script(compression: Compression, window: usize) -> Vec<Vec<u8>> {
        let mut rig = rig(compression);
        rig.append(1..=12_000);
        rig.client.set_window(window);

        // Login Accepted and the replay
        rig.send_login("DESK01", "secret", "", 1);
        let mut steps = vec![rig.drain(0)];
        // a heartbeat
        steps.push(rig.drain(1000));
        // the client's own heartbeat, sent plain, keeps it past the 15 s
        // client timeout
        rig.send_packet(PacketType::ClientHeartbeat, &[]);
        steps.push(rig.drain(10_000));
        // live messages, more than one poll sends
        for sequence in 12_001..=12_400 {
            rig.store
                .append(sequence, &noise(sequence))
                .expect("append");
        }
        steps.push(rig.drain(20_000));
        // End of Session, then the close
        rig.store.end_session();
        steps.push(rig.drain(20_000));

        assert!(rig.client.is_dropped(), "closed after End of Session");
        steps
    }

    /// Inflates a session's writes as they arrive, as a client of the
    /// compressed variant does.
    fn inflate(stream: &mut Decompress, mut deflated: &[u8]) -> Vec<u8> {
        let mut inflated = Vec::new();
        loop {
            inflated.reserve(64 * 1024);
            let before = stream.total_in();
            stream
                .decompress_vec(deflated, &mut inflated, FlushDecompress::None)
                .expect("zlib stream");
            let used = usize::try_from(stream.total_in() - before).expect("within the input");
            deflated = &deflated[used..];

            // done once the input is used up and the output had room left
            if deflated.is_empty() && inflated.len() < inflated.capacity() {
                return inflated;
            }
        }
    }

    #[test]
    fn zlib_output_inflates_to_plain_output() {
        for window in [usize::MAX, 7] {
            let plain = script(Compression::Plain, window);
            let deflated = script(Compression::Zlib, window);

            // the script did what it says: every message, then End of Session
            let packets = packets(&plain.concat());
            let data = packets
                .iter()
                .filter(|(ty, _)| *ty == PacketType::SequencedData)
                .count();
            assert_eq!(data, 12_400, "window {window}");
            assert_eq!(
                packets.last().map(|(ty, _)| *ty),
                Some(PacketType::EndOfSession)
            );

            // Every step ends flushed, so the client has all of it before the
            // next one starts. The client's login and heartbeat were plain.
            let mut stream = Decompress::new(true);
            for (step, (plain, deflated)) in plain.iter().zip(&deflated).enumerate() {
                assert!(
                    inflate(&mut stream, deflated) == *plain,
                    "step {step} with window {window}"
                );
            }
        }
    }

    #[test]
    fn zlib_reject_is_written_before_the_close() {
        let mut rig = rig(Compression::Zlib);
        // a byte per write, so the reject is still in the buffer when its
        // control packet is gone
        rig.client.set_window(1);
        rig.send_login("DESK01", "wrong", "", 1);

        let mut closed = None;
        for _ in 0..1000 {
            if let Some(SessionEvent::Closed(cause)) = rig.poll(0) {
                closed = Some(cause);
                break;
            }
        }
        assert_eq!(closed, Some(CloseCause::NotAuthorized));

        let written = rig.client.take_written();
        let reject = inflate(&mut Decompress::new(true), &written);
        assert_eq!(reject, [0, 2, b'J', b'A']);
    }

    // The account's stream carries its Login Accepted, and a reject once its
    // password is checked. A login that matches no account is answered in
    // the listener's.
    #[test]
    fn account_stream_takes_the_place_of_the_listener() {
        use Compression::{Plain, Zlib};

        const ACCEPTED: &[u8] = &[0, 31, b'A'];
        const UNAVAILABLE: &[u8] = &[0, 2, b'J', b'S'];
        const UNAUTHORIZED: &[u8] = &[0, 2, b'J', b'A'];

        // listener, account, password, requested session, the stream of the
        // answer, and how the answer starts
        for (listener, account, password, session, sent, answer) in [
            (Plain, Zlib, "secret", "", Zlib, ACCEPTED),
            (Zlib, Plain, "secret", "", Plain, ACCEPTED),
            (Plain, Zlib, "secret", "SESSION002", Zlib, UNAVAILABLE),
            (Plain, Zlib, "wrong", "", Plain, UNAUTHORIZED),
        ] {
            let mut rig = rig(listener);
            rig.accounts = Accounts::new(&[Account {
                username: "DESK01".into(),
                password: "secret".into(),
                compression: Some(account),
            }])
            .expect("valid account");
            rig.send_login("DESK01", password, session, 1);

            let written = rig.drain(0);
            let read = if sent == Zlib {
                inflate(&mut Decompress::new(true), &written)
            } else {
                written
            };
            assert!(
                read.starts_with(answer),
                "{listener:?} listener, {account:?} account, password {password}: {read:?}"
            );
        }
    }

    #[test]
    fn zlib_replay_is_capped_per_poll() {
        const CAP: u64 = 256 * 1024;
        let mut rig = rig(Compression::Zlib);
        // about 1 MiB
        for sequence in 1..=1000 {
            rig.store
                .append(sequence, &noise(sequence))
                .expect("append");
        }

        rig.login(1);
        assert_eq!(rig.session.offset(), Some(CAP));
        // the socket took everything, so the session has to say that it
        // stopped at the cap
        assert!(rig.session.has_work(&rig.store));
        rig.poll(1);
        assert_eq!(rig.session.offset(), Some(2 * CAP));

        rig.drain(2);
        assert_eq!(rig.session.offset(), Some(rig.store.end_offset()));
        assert!(!rig.session.has_work(&rig.store));
    }

    #[test]
    fn zlib_blocked_client_holds_one_buffer() {
        let mut rig = rig(Compression::Zlib);
        rig.append(1..=3);
        rig.login(1);
        rig.client.take_written();

        rig.client.set_window(0);
        for sequence in 4..=1000 {
            rig.store
                .append(sequence, &noise(sequence))
                .expect("append");
        }
        // polls across several heartbeat intervals, inside the client timeout
        let polls = allocation_counter::measure(|| {
            for ms in (0..10_000).step_by(100) {
                assert_eq!(rig.poll(ms), None);
            }
        });
        assert_eq!(polls.count_total, 0, "a blocked session allocated");
        assert!(!rig.session.has_work(&rig.store), "blocked, not busy");
        assert_eq!(rig.client.take_written(), b"");

        // one refill of 32 KiB is deflated and waits; the rest stays in the
        // store
        let sent = rig.session.offset().expect("streaming");
        let after_login = rig.store.offset_of(4).expect("stored");
        assert_eq!(sent - after_login, 32 * 1024);
    }
}
