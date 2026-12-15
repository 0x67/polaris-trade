//! `GrpcLink` against a scripted loopback server: the scenarios every link
//! passes, then what only a call on its own thread can get wrong: the bounded
//! queue, a replaced call, the subscribe bound, and the thread's end. Last,
//! TLS and the metadata each call carries.

use std::{
    net::{Ipv4Addr, TcpListener},
    num::NonZeroUsize,
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use source_grpc::{GrpcConfig, GrpcError, GrpcLink, testing::ScriptedServer};
use source_sequenced::{
    LinkError, SequencedLink,
    testing::{LinkCase, Script, run_link_cases},
    v1::{Cursor, FeedMessage, Kind},
};

const DEADLINE: Duration = Duration::from_secs(5);

/// A link that owns its server, so the server lives as long as the source.
struct Served {
    link: GrpcLink,
    _server: ScriptedServer,
}

impl SequencedLink for Served {
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError> {
        self.link.subscribe(cursors)
    }

    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError> {
        self.link.poll(out, max)
    }
}

fn data(seq: u64, payload: Bytes) -> FeedMessage {
    FeedMessage {
        stream: 0,
        session: "s1".into(),
        seq,
        kind: Kind::Data.into(),
        payloads: vec![payload],
        snapshot_last: false,
    }
}

fn serve(messages: Vec<FeedMessage>) -> Script {
    Script::Serve {
        messages,
        then_fail: false,
    }
}

fn start(scripts: Vec<Script>, queue: usize) -> (ScriptedServer, GrpcLink) {
    let server = ScriptedServer::start(scripts).expect("server");
    let config = GrpcConfig {
        queue: NonZeroUsize::new(queue).expect("queue"),
        ..GrpcConfig::new(server.endpoint())
    };
    let link = GrpcLink::connect(config).expect("link");
    (server, link)
}

fn first_cursor() -> Vec<Cursor> {
    vec![Cursor {
        stream: 0,
        session: String::new(),
        next_seq: 0,
    }]
}

/// Poll until `want` messages arrived.
fn drain(link: &mut GrpcLink, want: usize) -> Vec<u64> {
    let mut out = Vec::new();
    let start = Instant::now();
    while out.len() < want {
        link.poll(&mut out, 64).expect("poll");
        assert!(
            start.elapsed() < DEADLINE,
            "got {} of {want} messages",
            out.len()
        );
    }
    out.iter().map(|m| m.seq).collect()
}

/// Wait until `count` is above 0 and holds still, and return it.
fn settled(count: impl Fn() -> usize) -> usize {
    let start = Instant::now();
    let mut last = count();
    loop {
        thread::sleep(Duration::from_millis(200));
        let now = count();
        if now > 0 && now == last {
            return now;
        }
        assert!(start.elapsed() < DEADLINE, "count still moving at {now}");
        last = now;
    }
}

#[test]
fn grpc_link_matches_scripted_link() {
    run_link_cases(&LinkCase::ALL, |scripts| {
        let server = ScriptedServer::start(scripts).expect("server");
        let log = server.log();
        let link = GrpcLink::connect(GrpcConfig::new(server.endpoint())).expect("link");
        (
            Served {
                link,
                _server: server,
            },
            log,
        )
    });
}

/// A full queue stops the link reading the call, HTTP/2 flow control then
/// holds the server's send, and every message arrives once the queue drains.
#[test]
fn full_queue_stalls_the_server() {
    const COUNT: u64 = 1_000;
    let payload = Bytes::from(vec![7; 16 * 1024]);
    let messages = (1..=COUNT).map(|seq| data(seq, payload.clone())).collect();
    let (server, mut link) = start(vec![serve(messages)], 4);
    link.subscribe(&first_cursor()).expect("subscribe");

    let stalled = settled(|| server.sent());
    assert!(
        (stalled as u64) < COUNT,
        "the server sent all {COUNT} messages to a link that read none"
    );

    let count = usize::try_from(COUNT).expect("fits");
    assert_eq!(drain(&mut link, count), (1..=COUNT).collect::<Vec<_>>());
}

/// Messages a replaced call left in the queue never reach a poll.
#[test]
fn a_new_subscribe_discards_the_old_call() {
    let old = (1..=100)
        .map(|seq| data(seq, Bytes::from_static(b"o")))
        .collect();
    let new = vec![data(200, Bytes::from_static(b"n"))];
    let (server, mut link) = start(vec![serve(old), serve(new)], 4);
    link.subscribe(&first_cursor()).expect("first subscribe");
    // every message is past the server, and the queue is full of them
    assert_eq!(settled(|| server.sent()), 100);

    link.subscribe(&first_cursor()).expect("second subscribe");
    assert_eq!(drain(&mut link, 1), [200]);
    thread::sleep(Duration::from_millis(50));
    assert!(matches!(link.poll(&mut Vec::new(), 64), Ok(0)));
}

/// A server that takes the connection and never answers fails the subscribe
/// at the bound, so the session thread is held no longer.
#[test]
fn an_unanswered_subscribe_fails_at_the_bound() {
    // the kernel completes the handshake into the backlog; nobody reads
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
    let config = GrpcConfig {
        connect_timeout: Duration::from_millis(200),
        ..GrpcConfig::new(format!("http://{}", listener.local_addr().expect("addr")))
    };
    let mut link = GrpcLink::connect(config).expect("link");

    let start = Instant::now();
    assert!(link.subscribe(&first_cursor()).is_err());
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "took {:?}",
        start.elapsed()
    );
}

/// Dropping the link inside a host's tokio runtime ends the call and joins
/// the feed thread, without the panic of a runtime dropped in async code.
#[test]
fn dropping_the_link_inside_a_runtime_ends_the_call() {
    // a silent call, so only the end of the thread can close it
    let server = ScriptedServer::start(vec![serve(Vec::new())]).expect("server");
    let host = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");
    host.block_on(async {
        let mut link = GrpcLink::connect(GrpcConfig::new(server.endpoint())).expect("link");
        link.subscribe(&first_cursor()).expect("subscribe");
        assert_eq!(server.open_calls(), 1);
        drop(link);
    });

    let start = Instant::now();
    while server.open_calls() > 0 {
        assert!(start.elapsed() < DEADLINE, "the call outlived the link");
        thread::sleep(Duration::from_millis(5));
    }
}

/// Over TLS the link reaches a server whose self-signed root it trusts, and
/// the call carries the configured metadata.
#[test]
fn tls_call_carries_the_metadata() {
    let message = data(1, Bytes::from_static(b"d"));
    let server = ScriptedServer::start_tls(vec![serve(vec![message])]).expect("server");
    let config = GrpcConfig {
        metadata: vec![("authorization".into(), "Bearer t".into())],
        tls_root: server.tls_root().map(<[u8]>::to_vec),
        ..GrpcConfig::new(server.endpoint())
    };
    let mut link = GrpcLink::connect(config).expect("link");
    link.subscribe(&first_cursor()).expect("subscribe over TLS");
    assert_eq!(drain(&mut link, 1), [1]);
    let metadata = server.metadata();
    let sent = metadata[0]
        .get("authorization")
        .map(|v| v.to_str().expect("ascii"));
    assert_eq!(sent, Some("Bearer t"));
}

/// A server whose certificate does not chain to the trusted root fails the
/// subscribe, and no call reaches it.
#[test]
fn untrusted_certificate_fails_the_subscribe() {
    let server = ScriptedServer::start_tls(vec![serve(Vec::new())]).expect("server");
    let other = ScriptedServer::start_tls(Vec::new()).expect("other server");
    let config = GrpcConfig {
        tls_root: other.tls_root().map(<[u8]>::to_vec),
        ..GrpcConfig::new(server.endpoint())
    };
    let mut link = GrpcLink::connect(config).expect("link");
    assert!(link.subscribe(&first_cursor()).is_err());
    assert!(server.metadata().is_empty());
}

/// Metadata that tonic cannot send fails at connect, naming the entry.
#[test]
fn invalid_metadata_fails_at_connect() {
    for (name, value) in [("Not A Key", "v"), ("authorization", "line\nbreak")] {
        let config = GrpcConfig {
            metadata: vec![(name.into(), value.into())],
            ..GrpcConfig::new("http://127.0.0.1:1")
        };
        match GrpcLink::connect(config) {
            Err(GrpcError::Metadata { name: bad }) => assert_eq!(bad, name),
            Err(other) => panic!("{name}: expected a metadata error, got {other}"),
            Ok(_) => panic!("{name}: connect accepted invalid metadata"),
        }
    }
}
