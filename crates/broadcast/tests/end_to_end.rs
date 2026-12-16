//! The server loop on loopback sockets: a scripted exchange or a replay file
//! upstream, the real `SoupBinClient` downstream.

mod support;

use std::{
    fs,
    io::{self, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

#[cfg(feature = "compressed")]
use client_soupbintcp::SoupBinClientConfig;
use client_soupbintcp::{Compression, SoupBinEvent};
use md_capture::{CaptureMeta, RawWriter};
use polaris_broadcast::{
    config::BroadcastConfig,
    host::{Host, HostError},
};
use support::{
    net::{Downstream, Exchange, Leg, RunningHost},
    rig::LOGIN_ACCEPTED_LEN,
    secrets::upstream_password,
    soup::{login_request, payload},
};

const FIXTURE: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../venues/nasdaq/tests/fixtures/nasdaq_itch_v5_prefix.bin"
);
const FIXTURE_MESSAGES: u64 = 14_348;

fn leg(first: u64, last: u64) -> Leg {
    Leg {
        pause: Duration::ZERO,
        first,
        last,
    }
}

// A config whose store is sized for a test, so parallel tests do not each
// reserve a gigabyte.
fn config(upstream: &str) -> String {
    format!(
        "
upstream: {upstream}
listen: 127.0.0.1:0
accounts:
  - {{ username: DESK01, password: desk-pass }}
capacity: {{ messages: 20000, bytes: 20000000 }}
heartbeat_interval: 50ms
"
    )
}

fn live(exchange: &Exchange) -> String {
    live_at(exchange.addr)
}

fn live_at(endpoint: SocketAddr) -> String {
    config(&format!(
        "{{ kind: live, endpoint: '{endpoint}', login: {{ username: USER01, password_env: UPSTREAM_PASSWORD }} }}"
    ))
}

fn replay(path: &Path) -> String {
    config(&format!("{{ kind: replay, path: '{}' }}", path.display()))
}

fn scratch(name: &str, bytes: &[u8]) -> PathBuf {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    fs::write(&path, bytes).expect("scratch file");
    path
}

// A capture container of `(stream, payload)` rows.
fn capture(rows: &[(u16, &[u8])]) -> Vec<u8> {
    let meta = CaptureMeta {
        venue: 1,
        date: 20_260_105,
        schema: 1,
        feed: 0,
        iteration: md_capture::ITERATION_UNSPECIFIED,
    };
    let mut writer = RawWriter::new(Vec::new(), meta).expect("capture header");
    for (stream, payload) in rows {
        writer.write_row(*stream, 0, payload).expect("capture row");
    }
    writer.finish().expect("capture body")
}

// Log in on a raw connection and read the Login Accepted.
fn expect_login_accepted(stream: &mut TcpStream, index: usize) {
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .expect("read timeout");
    stream
        .write_all(&login_request("DESK01", "desk-pass", "", 0))
        .expect("login");

    let mut answer = [0; LOGIN_ACCEPTED_LEN];
    stream
        .read_exact(&mut answer)
        .unwrap_or_else(|err| panic!("connection {index} got no answer: {err}"));
    assert_eq!(answer[2], b'A', "connection {index}");
}

#[test]
fn client_receives_every_message_in_order() {
    let exchange = Exchange::start(vec![leg(1, 5000)], payload);
    let host = RunningHost::start(&live(&exchange));
    exchange.release();

    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    client.expect_messages(1..=5000, payload);

    host.stop().expect("clean stop");
    // the exchange login went out once, blank, from the start
    assert_eq!(exchange.logins(), [(String::new(), 1)]);
}

#[test]
fn upstream_drop_is_a_pause() {
    let reconnect = Leg {
        pause: Duration::from_millis(300),
        ..leg(2001, 5000)
    };
    let exchange = Exchange::start(vec![leg(1, 2000), reconnect], payload);
    let host = RunningHost::start(&live(&exchange));
    exchange.release();

    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    client.expect_messages(1..=2000, payload);
    // the exchange has closed its connection and accepts again in 300 ms
    let before = client.heartbeats;
    exchange.release();
    client.expect_messages(2001..=5000, payload);

    assert!(
        client.heartbeats > before,
        "heartbeats while the upstream was away"
    );
    host.stop().expect("clean stop");
    assert_eq!(
        exchange.logins(),
        [(String::new(), 1), ("SESSION001".to_owned(), 2001)]
    );
}

// The two sides are set apart: the exchange deflates and the client reads
// plain packets. The second connection has a zlib stream of its own.
#[cfg(feature = "compressed")]
#[test]
fn compressed_exchange_to_plain_client() {
    let exchange = Exchange::start_on(
        TcpListener::bind("127.0.0.1:0").expect("bind"),
        Compression::Zlib,
        vec![leg(1, 2000), leg(2001, 5000)],
        payload,
    );
    let upstream = format!(
        "{{ kind: live, endpoint: '{}', login: {{ username: USER01, password_env: UPSTREAM_PASSWORD }}, compression: zlib }}",
        exchange.addr
    );
    let host = RunningHost::start(&config(&upstream));
    exchange.release();

    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    client.expect_messages(1..=2000, payload);
    exchange.release();
    client.expect_messages(2001..=5000, payload);

    host.stop().expect("clean stop");
    assert_eq!(
        exchange.logins(),
        [(String::new(), 1), ("SESSION001".to_owned(), 2001)]
    );
}

#[cfg(feature = "compressed")]
#[test]
fn plain_exchange_to_compressed_client() {
    let exchange = Exchange::start(vec![leg(1, 5000)], payload);
    let host = RunningHost::start(&format!("{}compression: zlib\n", live(&exchange)));
    exchange.release();

    let login = SoupBinClientConfig {
        username: "DESK01".into(),
        password: "desk-pass".into(),
        compression: Compression::Zlib,
        ..SoupBinClientConfig::default()
    };
    let mut client = Downstream::login_as(host.addr, &login, None);
    client.expect_messages(1..=5000, payload);

    host.stop().expect("clean stop");
}

// The server inflates the exchange's stream and deflates the client's with a
// stream of its own, so the client reads the same messages.
#[cfg(feature = "compressed")]
#[test]
fn compressed_exchange_to_compressed_client() {
    let exchange = Exchange::start_on(
        TcpListener::bind("127.0.0.1:0").expect("bind"),
        Compression::Zlib,
        vec![leg(1, 5000)],
        payload,
    );
    let upstream = format!(
        "{{ kind: live, endpoint: '{}', login: {{ username: USER01, password_env: UPSTREAM_PASSWORD }}, compression: zlib }}",
        exchange.addr
    );
    let host = RunningHost::start(&format!("{}compression: zlib\n", config(&upstream)));
    exchange.release();

    let login = SoupBinClientConfig {
        username: "DESK01".into(),
        password: "desk-pass".into(),
        compression: Compression::Zlib,
        ..SoupBinClientConfig::default()
    };
    let mut client = Downstream::login_as(host.addr, &login, None);
    client.expect_messages(1..=5000, payload);

    host.stop().expect("clean stop");
    assert_eq!(exchange.logins(), [(String::new(), 1)]);
}

#[test]
fn exchange_that_opens_late_is_dialled_again() {
    // a port nothing listens on yet
    let endpoint = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("free port");
    let host = RunningHost::start(&live_at(endpoint));
    // long enough for the first dials to be refused
    thread::sleep(Duration::from_millis(250));

    let listener = TcpListener::bind(endpoint).expect("the port is still free");
    let exchange = Exchange::start_on(listener, Compression::Plain, vec![leg(1, 100)], payload);
    exchange.release();
    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    client.expect_messages(1..=100, payload);

    host.stop().expect("clean stop");
    assert_eq!(exchange.logins(), [(String::new(), 1)]);
}

#[test]
fn restart_rebuilds_from_sequence_one() {
    // the exchange is 500 messages into its session when the server starts
    let exchange = Exchange::start(vec![leg(1, 500)], payload);
    let host = RunningHost::start(&live(&exchange));

    // accepted before the store has reached message 400
    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 400, None);
    assert_eq!(client.accepted, 400);
    exchange.release();
    client.expect_messages(400..=500, payload);

    host.stop().expect("clean stop");
    assert_eq!(exchange.logins(), [(String::new(), 1)]);
}

fn large(sequence: u64) -> Vec<u8> {
    let mut bytes = payload(sequence);
    bytes.resize(1000, 0xab);
    bytes
}

#[test]
fn small_receive_buffer_client_receives_everything() {
    // 16 MB, more than a loopback socket pair buffers, to a 4 KiB reader
    let exchange = Exchange::start(vec![leg(1, 16_000)], large);
    let host = RunningHost::start(&live(&exchange));
    exchange.release();

    let mut slow = Downstream::login(host.addr, "DESK01", "desk-pass", 1, Some(4096));
    slow.expect_messages(1..=16_000, large);

    host.stop().expect("clean stop");
}

#[test]
fn replay_file_reaches_a_client_and_ends() {
    let file = fs::read(FIXTURE).expect("fixture");
    let host = RunningHost::start(&replay(Path::new(FIXTURE)));

    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut rest = file.as_slice();
    for expected in 1..=FIXTURE_MESSAGES {
        let (length, tail) = rest.split_first_chunk::<2>().expect("length prefix");
        let (message, tail) = tail.split_at(usize::from(u16::from_be_bytes(*length)));
        rest = tail;

        let (sequence, bytes) = client.next_message(deadline);
        assert_eq!(sequence, expected);
        assert!(bytes == message, "payload of message {expected}");
    }

    assert!(
        rest.is_empty(),
        "the fixture has {FIXTURE_MESSAGES} messages"
    );
    assert_eq!(client.next_event(deadline), SoupBinEvent::EndOfSession);
    host.stop().expect("clean stop");
}

#[test]
fn capture_file_reaches_a_client_and_ends() {
    let rows: [(u16, &[u8]); 3] = [(7, b"first"), (7, b"second"), (7, b"third")];
    let host = RunningHost::start(&replay(&scratch("one-stream.mdc", &capture(&rows))));

    let mut client = Downstream::login(host.addr, "DESK01", "desk-pass", 1, None);
    let deadline = Instant::now() + Duration::from_secs(20);
    for (expected, (_, payload)) in (1..).zip(rows) {
        let (sequence, bytes) = client.next_message(deadline);
        assert_eq!((sequence, bytes.as_slice()), (expected, payload));
    }

    assert_eq!(client.next_event(deadline), SoupBinEvent::EndOfSession);
    host.stop().expect("clean stop");
}

#[test]
fn burst_of_connections_is_accepted() {
    let (host, release) = RunningHost::bind_held(&replay(Path::new(FIXTURE)));
    // all queued before the host's first turn, behind one readiness report
    let mut burst: Vec<TcpStream> = (0..32)
        .map(|_| TcpStream::connect(host.addr).expect("connect"))
        .collect();
    drop(release);

    for (index, stream) in burst.iter_mut().enumerate() {
        expect_login_accepted(stream, index);
    }

    host.stop().expect("clean stop");
}

#[test]
fn connections_over_the_limit_are_closed() {
    let yaml = format!("{}max_connections: 2\n", replay(Path::new(FIXTURE)));
    let (host, release) = RunningHost::bind_held(&yaml);
    // all queued before the host's first turn, behind one readiness report
    let mut queued: Vec<TcpStream> = (0..5)
        .map(|_| TcpStream::connect(host.addr).expect("connect"))
        .collect();
    drop(release);

    // the host takes connections in the order they were made
    for (index, stream) in queued.iter_mut().enumerate().skip(2) {
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("read timeout");
        match stream.read(&mut [0]) {
            Ok(0) => {}
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted
                ) => {}
            other => panic!("connection {index} was not closed: {other:?}"),
        }
    }
    expect_login_accepted(&mut queued[0], 0);

    host.stop().expect("clean stop");
}

#[test]
fn store_that_cannot_be_reserved_is_refused() {
    // more than a `Vec` can hold, and more than an address space has
    for bytes in [u64::MAX, 1 << 60] {
        let yaml = replay(Path::new(FIXTURE)).replace("20000000", &bytes.to_string());
        let config =
            BroadcastConfig::from_yaml(&yaml, upstream_password("up-pass")).expect("config");

        let Err(error) = Host::bind(config) else {
            panic!("a store of {bytes} bytes was reserved");
        };

        assert!(matches!(error, HostError::Capacity(_)), "{error:?}");
    }
}

#[test]
fn unusable_replay_files_are_refused() {
    // a classic pcap magic, and a file no reader claims
    let pcap = scratch("refused.pcap", &[0xd4, 0xc3, 0xb2, 0xa1, 2, 0, 4, 0]);
    let unknown = scratch("refused.dat", b"neither magic nor extension");
    let missing = Path::new(env!("CARGO_TARGET_TMPDIR")).join("missing.bin");

    for (path, reason) in [
        (pcap, "pcap files are not supported"),
        (unknown, "unrecognized replay container"),
        (missing, "container detect io"),
    ] {
        let config = BroadcastConfig::from_yaml(&replay(&path), upstream_password("up-pass"))
            .expect("config");

        let Err(error) = Host::bind(config) else {
            panic!("{} was accepted", path.display());
        };

        assert!(matches!(error, HostError::Replay { .. }), "{error:?}");
        let message = error.to_string();
        assert!(
            message.contains(&path.display().to_string()) && message.contains(reason),
            "{message}"
        );
    }
}

#[test]
fn unreadable_replay_files_end_the_run() {
    // a gzip header with no deflate stream behind it
    let corrupt = scratch(
        "corrupt.bin.gz",
        &[
            0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff,
        ],
    );
    let two_streams = scratch(
        "two-streams.mdc",
        &capture(&[(1, b"first"), (1, b"second"), (2, b"other")]),
    );
    let whole = capture(&[(1, &[7; 4000]), (1, &[9; 4000])]);
    let cut = scratch("cut.mdc", &whole[..whole.len() - 6]);
    // one record a byte longer than a Sequenced Data packet carries
    let mut record = vec![0xff, 0xff];
    record.resize(2 + 0xffff, b'x');
    let oversized = scratch("oversized.bin", &record);

    for (path, reason) in [
        (corrupt, ""),
        (two_streams, "the file has more than one stream"),
        (cut, "capture io error"),
        (oversized, "65535"),
    ] {
        let host = RunningHost::start(&replay(&path));

        let error = host.join().expect_err("the run ends by itself");

        assert!(matches!(error, HostError::Replay { .. }), "{error:?}");
        let message = error.to_string();
        assert!(
            message.contains(&path.display().to_string()) && message.contains(reason),
            "{message}"
        );
    }
}
