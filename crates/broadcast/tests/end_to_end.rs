//! The server loop on loopback sockets: a scripted exchange or a replay file
//! upstream, the real `SoupBinClient` downstream.

mod support;

use std::{
    fs,
    io::{Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    path::{Path, PathBuf},
    thread,
    time::{Duration, Instant},
};

use client_soupbintcp::SoupBinEvent;
use polaris_broadcast::{
    config::BroadcastConfig,
    host::{Host, HostError},
};
use support::{
    net::{Downstream, Exchange, Leg, RunningHost},
    rig::LOGIN_ACCEPTED_LEN,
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
        "{{ kind: live, endpoint: '{endpoint}', login: {{ username: USER01, password: up-pass }} }}"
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
    let exchange = Exchange::start_on(listener, vec![leg(1, 100)], payload);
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
fn burst_of_connections_is_accepted() {
    let host = RunningHost::start(&replay(Path::new(FIXTURE)));
    // all connected before the first login, so several wait at the listener
    // behind one readiness report
    let mut burst: Vec<TcpStream> = (0..32)
        .map(|_| TcpStream::connect(host.addr).expect("connect"))
        .collect();

    for (index, stream) in burst.iter_mut().enumerate() {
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

    host.stop().expect("clean stop");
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
        let config = BroadcastConfig::from_yaml(&replay(&path)).expect("config");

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
fn corrupt_replay_file_ends_the_run() {
    // a gzip header with no deflate stream behind it
    let corrupt = scratch(
        "corrupt.bin.gz",
        &[
            0x1f, 0x8b, 8, 0, 0, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff, 0xff,
        ],
    );
    let host = RunningHost::start(&replay(&corrupt));

    let error = host.join().expect_err("the run ends by itself");

    assert!(matches!(error, HostError::Replay { .. }), "{error:?}");
    assert!(error.to_string().contains("corrupt.bin.gz"), "{error}");
}
