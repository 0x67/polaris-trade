//! `WebSocketSource` against a local scripted server, plain and over TLS.

pub mod support;

use std::{
    sync::{Arc, Mutex, mpsc},
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use md_pipeline::{
    IngestError, IngestFrame, IngestSource, StreamId,
    ingest::testing::{IngestCase, ScenarioSpec, run_ingest_cases},
};
use source_websocket::{
    ChannelConfig, ClientMessage, Connect, ConnectAttempt, ConnectPlan, ConnectPlanner, Keepalive,
    Reconnect, WebSocketConfig, WebSocketError, WebSocketFrame, WebSocketSource,
    testing::{Conn, Server, text_frame},
};
use support::{assert_no_secret, capture, event};
use tungstenite::Message;

const DEADLINE: Duration = Duration::from_secs(5);

fn payloads(frames: &[WebSocketFrame]) -> Vec<String> {
    frames
        .iter()
        .map(|f| String::from_utf8(f.payload().to_vec()).expect("utf8 payload"))
        .collect()
}

/// Poll until `want` frames arrived.
fn collect(src: &mut WebSocketSource, want: usize) -> Vec<WebSocketFrame> {
    let mut out = Vec::new();
    let start = Instant::now();
    while out.len() < want {
        src.recv_batch(&mut out, 8).expect("source open");
        assert!(
            start.elapsed() < DEADLINE,
            "got {} of {want} frames",
            out.len()
        );
        thread::sleep(Duration::from_millis(1));
    }
    out
}

/// The plan of a fixed channel, to change what it sends.
fn fixed_plan(channel: &mut ChannelConfig) -> &mut ConnectPlan {
    match &mut channel.connect {
        Connect::Fixed(plan) => plan,
        Connect::Planned(_) => panic!("expected a fixed channel"),
    }
}

/// Each planner call: the attempt and when it came.
type PlanLog = Arc<Mutex<Vec<(ConnectAttempt, Instant)>>>;

/// A planner that logs each call and plans `{base}feed?n={index}` with header
/// `x-attempt: {index}` and subscribe text `sub {index}`, or fails where
/// `fails` says so.
fn logged_planner(
    base: &str,
    fails: impl Fn(u64) -> bool + Send + Sync + 'static,
) -> (ConnectPlanner, PlanLog) {
    let log = PlanLog::default();
    let calls = log.clone();
    let base = base.to_string();
    let planner: ConnectPlanner = Arc::new(move |attempt: ConnectAttempt| {
        calls
            .lock()
            .expect("plan log")
            .push((attempt, Instant::now()));
        if fails(attempt.index) {
            return Err("token not ready".into());
        }
        Ok(ConnectPlan {
            url: format!("{base}feed?n={}", attempt.index),
            headers: vec![("x-attempt".to_string(), attempt.index.to_string())],
            subscribe: vec![ClientMessage::Text(format!("sub {}", attempt.index))],
        })
    });
    (planner, log)
}

fn indexes(log: &PlanLog) -> Vec<(StreamId, u64)> {
    log.lock()
        .expect("plan log")
        .iter()
        .map(|(attempt, _)| (attempt.stream, attempt.index))
        .collect()
}

/// Poll until the source reports `Closed`; returns the frames read before it.
fn until_closed(src: &mut WebSocketSource) -> Vec<WebSocketFrame> {
    let mut out = Vec::new();
    let start = Instant::now();
    loop {
        match src.recv_batch(&mut out, 8) {
            Ok(_) => {}
            Err(IngestError::Closed) => return out,
            Err(other) => panic!("unexpected {other:?}"),
        }
        assert!(start.elapsed() < DEADLINE, "source never closed");
        thread::sleep(Duration::from_millis(1));
    }
}

// Every preloaded frame must be readable before the source is returned:
// `DrainsInOrder` stops at the first `Ok(0)`. The settle covers loopback
// delivery after the server's last write returned.
fn conformance(tls: bool) {
    let report = run_ingest_cases(
        &[
            IngestCase::EmptyYieldsZero,
            IngestCase::RespectsMax,
            IngestCase::DrainsInOrder,
        ],
        |spec: ScenarioSpec| {
            let (ready_tx, ready_rx) = mpsc::channel();
            let frames = spec.frames;
            let server = Server::start(tls, 1, move |_, conn| {
                for frame in &frames {
                    conn.send_binary(frame.payload());
                }
                ready_tx.send(()).expect("ready");
                conn.hold();
            });
            let src = WebSocketSource::connect(server.config(&[])).expect("connect");
            ready_rx.recv().expect("frames written");
            thread::sleep(Duration::from_millis(50));
            src
        },
    );
    assert!(report.all_passed(), "failures: {:?}", report.results);
}

#[test]
fn conformance_plain() {
    conformance(false);
}

#[test]
fn conformance_tls() {
    conformance(true);
}

fn peer_close(tls: bool) {
    let server = Server::start(tls, 1, |_, conn| {
        conn.send_text("hello");
        conn.close_and_wait()
    });
    let mut src = WebSocketSource::connect(server.config(&[])).expect("connect");
    assert_eq!(payloads(&until_closed(&mut src)), ["hello"]);
    assert_eq!(src.recv_batch(&mut Vec::new(), 8), Err(IngestError::Closed));
    assert_eq!(server.join(), [true], "client must answer the close frame");
}

#[test]
fn peer_close_frame_ends_source_plain() {
    peer_close(false);
}

#[test]
fn peer_close_frame_ends_source_tls() {
    peer_close(true);
}

fn tcp_drop(tls: bool) {
    let server = Server::start(tls, 1, |_, conn| conn.send_text("last"));
    let mut src = WebSocketSource::connect(server.config(&[])).expect("connect");
    assert_eq!(payloads(&until_closed(&mut src)), ["last"]);
    server.join();
}

#[test]
fn tcp_drop_without_close_frame_ends_source_plain() {
    tcp_drop(false);
}

#[test]
fn tcp_drop_without_close_frame_ends_source_tls() {
    tcp_drop(true);
}

fn half_frame(tls: bool) {
    let frame = text_frame(&[b'a'; 40]);
    let (half_tx, half_rx) = mpsc::channel();
    let (go_tx, go_rx) = mpsc::channel();
    let go_rx = Mutex::new(go_rx);
    let server = Server::start(tls, 1, move |_, conn| {
        conn.write_raw(&frame[..20]);
        half_tx.send(()).expect("half");
        go_rx.lock().expect("lock").recv().expect("go");
        conn.write_raw(&frame[20..]);
        conn.hold();
    });
    let mut src = WebSocketSource::connect(server.config(&[])).expect("connect");
    half_rx.recv().expect("first half written");
    thread::sleep(Duration::from_millis(50));
    let mut out = Vec::new();
    assert_eq!(
        src.recv_batch(&mut out, 8),
        Ok(0),
        "half a frame is not ready"
    );
    go_tx.send(()).expect("go");
    let frames = collect(&mut src, 1);
    assert_eq!(frames[0].payload(), [b'a'; 40]);
}

#[test]
fn half_received_frame_reads_as_nothing_ready_plain() {
    half_frame(false);
}

#[test]
fn half_received_frame_reads_as_nothing_ready_tls() {
    half_frame(true);
}

fn reconnect_replays_headers_and_subscribe(tls: bool) {
    let server = Server::start(tls, 2, |index, conn| {
        let seen = (conn.header("x-api-key"), [conn.read(), conn.read()]);
        conn.send_text(if index == 0 { "first" } else { "second" });
        if index == 1 {
            conn.hold();
        }
        seen
    });
    let mut config = server.config(&[
        ClientMessage::Text("sub-a".to_string()),
        ClientMessage::Binary(Bytes::from_static(&[0x00, 0x01, 0xff])),
    ]);
    fixed_plan(&mut config.channels[0]).headers =
        vec![("x-api-key".to_string(), "key-123".to_string())];
    config.reconnect_attempts = Some(3);
    config.backoff_initial = Duration::from_millis(1);
    let mut src = WebSocketSource::connect(config).expect("connect");
    assert_eq!(payloads(&collect(&mut src, 2)), ["first", "second"]);
    drop(src);
    let expected = (
        Some("key-123".to_string()),
        [
            Message::text("sub-a"),
            Message::binary(vec![0x00, 0x01, 0xff]),
        ],
    );
    assert_eq!(server.join(), [expected.clone(), expected]);
}

#[test]
fn reconnect_replays_headers_and_subscribe_messages_plain() {
    reconnect_replays_headers_and_subscribe(false);
}

#[test]
fn reconnect_replays_headers_and_subscribe_messages_tls() {
    reconnect_replays_headers_and_subscribe(true);
}

fn subprotocol_offered_and_answered(tls: bool) {
    let server = Server::start(tls, 1, |_, conn| {
        conn.send_text("ready");
        conn.hold();
        conn.header("sec-websocket-protocol")
    });
    let mut config = server.config(&[]);
    fixed_plan(&mut config.channels[0]).headers =
        vec![("Sec-WebSocket-Protocol".to_string(), "feed.v1".to_string())];
    let mut src = WebSocketSource::connect(config).expect("connect");
    assert_eq!(payloads(&collect(&mut src, 1)), ["ready"]);
    drop(src);
    assert_eq!(server.join(), [Some("feed.v1".to_string())]);
}

#[test]
fn subprotocol_header_is_offered_and_answered_plain() {
    subprotocol_offered_and_answered(false);
}

#[test]
fn subprotocol_header_is_offered_and_answered_tls() {
    subprotocol_offered_and_answered(true);
}

#[test]
fn reconnect_skips_one_sequence_number() {
    let server = Server::start(false, 2, |index, conn| {
        if index == 0 {
            conn.send_text("a");
            conn.send_text("b");
        } else {
            conn.send_text("c");
            conn.hold();
        }
    });
    let mut config = server.config(&[]);
    config.reconnect_attempts = Some(3);
    config.backoff_initial = Duration::from_millis(1);
    let mut src = WebSocketSource::connect(config).expect("connect");
    let frames = collect(&mut src, 3);
    assert_eq!(payloads(&frames), ["a", "b", "c"]);
    let seqs: Vec<u64> = frames.iter().map(IngestFrame::venue_seq).collect();
    assert_eq!(seqs, [1, 2, 4]);
    let mut reconnects = Vec::new();
    src.drain_reconnects(&mut reconnects);
    assert_eq!(
        reconnects,
        [Reconnect {
            stream: StreamId(0),
            skipped_seq: 3
        }],
        "the skipped number is reported"
    );
}

// A host source that adds a frame marking the reconnect relies on this order:
// the reconnect is drained before the new connection's first frame arrives.
#[test]
fn reconnect_is_drained_before_any_frame_of_the_new_connection() {
    let server = Server::start(false, 2, |index, conn| {
        if index == 0 {
            conn.send_text("a");
        } else {
            conn.send_text("b");
            conn.hold();
        }
    });
    let mut config = server.config(&[]);
    config.reconnect_attempts = Some(3);
    config.backoff_initial = Duration::from_millis(1);
    let mut src = WebSocketSource::connect(config).expect("connect");

    // each batch's payloads, with the reconnects drained right after it
    let mut batches: Vec<(Vec<String>, usize)> = Vec::new();
    let start = Instant::now();
    while !batches
        .iter()
        .any(|(payloads, _)| payloads.iter().any(|p| p == "b"))
    {
        let mut batch = Vec::new();
        src.recv_batch(&mut batch, 8).expect("source open");
        let mut reconnects = Vec::new();
        src.drain_reconnects(&mut reconnects);
        batches.push((payloads(&batch), reconnects.len()));
        assert!(
            start.elapsed() < DEADLINE,
            "no frame from the new connection"
        );
        thread::sleep(Duration::from_millis(1));
    }

    let drained = batches
        .iter()
        .position(|(_, reconnects)| *reconnects > 0)
        .expect("the reconnect is drained");
    assert!(drained < batches.len() - 1, "{batches:?}");
    assert_eq!(
        batches
            .iter()
            .map(|(_, reconnects)| reconnects)
            .sum::<usize>(),
        1
    );
}

#[test]
fn no_attempt_limit_keeps_retrying() {
    // the one connection drops at once and every reconnect meets a closed
    // port; with a 2 ms backoff a limit of any size would be spent long
    // before the 300 ms mark
    let server = Server::start(false, 1, |_, _| {});
    let mut config = server.config(&[]);
    config.reconnect_attempts = None;
    config.backoff_initial = Duration::from_millis(1);
    config.backoff_max = Duration::from_millis(2);
    config.connect_timeout = Duration::from_millis(50);
    let mut src = WebSocketSource::connect(config).expect("connect");
    server.join();
    let start = Instant::now();
    let mut out = Vec::new();
    while start.elapsed() < Duration::from_millis(300) {
        assert_eq!(src.recv_batch(&mut out, 8), Ok(0));
        thread::sleep(Duration::from_millis(1));
    }
    assert!(src.failed_reconnects() > 3, "refused attempts are counted");
}

fn message_size_cap(tls: bool) {
    let server = Server::start(tls, 1, |_, conn| {
        conn.send_text("ok");
        conn.send_text(&"x".repeat(64));
        conn.hold();
    });
    let mut config = server.config(&[]);
    config.max_message_size = 16;
    let mut src = WebSocketSource::connect(config).expect("connect");
    assert_eq!(payloads(&until_closed(&mut src)), ["ok"]);
    drop(src);
    server.join();
}

#[test]
fn message_over_size_cap_drops_connection_plain() {
    message_size_cap(false);
}

#[test]
fn message_over_size_cap_drops_connection_tls() {
    message_size_cap(true);
}

#[test]
fn channels_tag_their_own_stream() {
    let server = Server::start(false, 2, |index, conn| {
        conn.send_text(&format!("c{index}"));
        conn.hold();
    });
    let channels = vec![
        server.channel(StreamId(7), &[]),
        server.channel(StreamId(9), &[]),
    ];
    let mut src = WebSocketSource::connect(WebSocketConfig::new(channels)).expect("connect");
    let mut frames = collect(&mut src, 2);
    frames.sort_by_key(WebSocketFrame::stream);
    let tagged: Vec<_> = frames
        .iter()
        .map(|f| (f.stream(), f.payload().to_vec()))
        .collect();
    assert_eq!(
        tagged,
        [(StreamId(7), b"c0".to_vec()), (StreamId(9), b"c1".to_vec())]
    );
}

#[test]
fn channels_sharing_a_stream_are_refused() {
    // refused before any connect, so the port needs no server
    let channel = |stream| ChannelConfig {
        stream,
        connect: Connect::Fixed(ConnectPlan {
            url: "ws://127.0.0.1:1/".to_string(),
            headers: Vec::new(),
            subscribe: Vec::new(),
        }),
        keepalive: None,
    };
    let config = WebSocketConfig::new(vec![
        channel(StreamId(3)),
        channel(StreamId(4)),
        channel(StreamId(3)),
    ]);
    assert!(matches!(
        WebSocketSource::connect(config),
        Err(WebSocketError::DuplicateStream(StreamId(3)))
    ));
}

#[test]
fn debug_output_hides_credentials() {
    let fixed = ChannelConfig {
        stream: StreamId(0),
        connect: Connect::Fixed(ConnectPlan {
            url: "wss://feed.example/feed?token=tok-000".to_string(),
            headers: vec![("authorization".to_string(), "Bearer tok-123".to_string())],
            subscribe: vec![
                ClientMessage::Text(r#"{"login":"pw-456"}"#.to_string()),
                ClientMessage::Binary(Bytes::from_static(b"pw-789")),
            ],
        }),
        keepalive: Some(Keepalive {
            message: ClientMessage::Text("pw-keepalive".to_string()),
            interval: Duration::from_secs(1),
            timeout: Duration::from_secs(1),
        }),
    };
    let captured = "pw-planner".to_string();
    let planned = ChannelConfig {
        stream: StreamId(1),
        connect: Connect::Planned(Arc::new(move |_| {
            Err(format!("no plan for {captured}").into())
        })),
        keepalive: None,
    };

    let printed = format!("{:?}", WebSocketConfig::new(vec![fixed, planned]));

    for shown in ["feed.example/feed", "authorization", "Planned"] {
        assert!(printed.contains(shown), "{shown} missing from {printed}");
    }
    for secret in [
        "tok-000",
        "tok-123",
        "pw-456",
        "pw-789",
        "pw-planner",
        "pw-keepalive",
    ] {
        assert!(!printed.contains(secret), "{secret} in {printed}");
    }
}

#[test]
fn backoff_waits_without_blocking_the_call() {
    let (dropped_tx, dropped_rx) = mpsc::channel();
    let server = Server::start(false, 1, move |_, _| {
        dropped_tx.send(Instant::now()).expect("dropped");
    });
    let mut config = server.config(&[]);
    config.reconnect_attempts = Some(2);
    config.backoff_initial = Duration::from_millis(150);
    // the reconnects meet a closed port. Windows retries a refused loopback
    // SYN for about two seconds, so the connect budget, not the refusal, ends
    // each attempt there, and both stay under the bound below.
    config.connect_timeout = Duration::from_millis(60);
    let mut src = WebSocketSource::connect(config).expect("connect");

    let dropped_at = dropped_rx.recv().expect("server dropped the connection");
    let mut slowest = Duration::ZERO;
    let mut out = Vec::new();
    let closed_at = loop {
        let call = Instant::now();
        let result = src.recv_batch(&mut out, 8);
        slowest = slowest.max(call.elapsed());
        if result == Err(IngestError::Closed) {
            break Instant::now();
        }
        assert_eq!(result, Ok(0));
        assert!(
            call.duration_since(dropped_at) < DEADLINE,
            "source never closed"
        );
        thread::sleep(Duration::from_millis(2));
    };
    assert!(
        closed_at.duration_since(dropped_at) >= Duration::from_millis(150),
        "second attempt must wait out the backoff"
    );
    assert!(
        slowest < Duration::from_millis(100),
        "a call blocked for {slowest:?}"
    );
}

#[test]
fn flapping_connection_is_rate_limited_and_gives_up() {
    // A venue that accepts the upgrade and closes at once: the reconnect
    // waits out one backoff, and the second dud connection spends the single
    // attempt. Retrying at once, or resetting the count on each reconnect,
    // would end the test far from the 500 ms mark.
    let backoff = Duration::from_millis(500);
    let server = Server::start(false, 2, |_, conn| conn.close_and_wait());
    let mut config = server.config(&[]);
    config.reconnect_attempts = Some(1);
    config.backoff_initial = backoff;
    config.backoff_max = backoff;
    let start = Instant::now();
    let mut src = WebSocketSource::connect(config).expect("connect");
    assert_eq!(until_closed(&mut src), Vec::<WebSocketFrame>::new());
    let elapsed = start.elapsed();
    assert!(elapsed >= backoff, "reconnected after only {elapsed:?}");
    assert!(
        elapsed < backoff * 2,
        "second backoff was waited out: {elapsed:?}"
    );
    assert_eq!(server.join(), [true, true]);
}

/// Sends `msg {index}` after reading the subscribe message, then closes the
/// first connection and holds the others. Returns what the upgrade request
/// and the subscribe message carried.
fn plan_script(index: usize, conn: &mut Conn) -> (String, Option<String>, Message) {
    let seen = (
        conn.path().to_string(),
        conn.header("x-attempt"),
        conn.read(),
    );
    conn.send_text(&format!("msg {index}"));
    if index == 0 {
        conn.close_and_wait();
    } else {
        conn.hold();
    }
    seen
}

#[test]
fn planner_supplies_each_connect_and_counts_failed_attempts() {
    let server = Server::start_refusing(false, 3, |index| index == 1, plan_script);
    let (planner, log) = logged_planner(server.url(), |_| false);
    let mut config = server.config(&[]);
    config.channels[0] = ChannelConfig {
        stream: StreamId(3),
        connect: Connect::Planned(planner),
        keepalive: None,
    };
    config.reconnect_attempts = Some(5);
    config.backoff_initial = Duration::from_millis(1);
    let mut src = WebSocketSource::connect(config).expect("connect");

    assert_eq!(payloads(&collect(&mut src, 2)), ["msg 0", "msg 2"]);
    assert_eq!(src.failed_reconnects(), 1);
    drop(src);

    assert_eq!(
        indexes(&log),
        [(StreamId(3), 0), (StreamId(3), 1), (StreamId(3), 2)]
    );
    assert_eq!(
        server.join(),
        [
            (
                "/feed?n=0".to_string(),
                Some("0".to_string()),
                Message::text("sub 0")
            ),
            (
                "/feed?n=2".to_string(),
                Some("2".to_string()),
                Message::text("sub 2")
            ),
        ]
    );
}

#[test]
fn planner_counts_attempts_per_channel() {
    let first = Server::start(false, 2, plan_script);
    let second = Server::start(false, 1, |_, conn| {
        conn.read();
        conn.send_text("held");
        conn.hold();
    });
    let (planner_0, log_0) = logged_planner(first.url(), |_| false);
    let (planner_1, log_1) = logged_planner(second.url(), |_| false);
    let mut config = WebSocketConfig::new(vec![
        ChannelConfig {
            stream: StreamId(0),
            connect: Connect::Planned(planner_0),
            keepalive: None,
        },
        ChannelConfig {
            stream: StreamId(1),
            connect: Connect::Planned(planner_1),
            keepalive: None,
        },
    ]);
    config.reconnect_attempts = Some(3);
    config.backoff_initial = Duration::from_millis(1);
    let mut src = WebSocketSource::connect(config).expect("connect");

    let mut got = payloads(&collect(&mut src, 3));
    got.sort();
    assert_eq!(got, ["held", "msg 0", "msg 1"]);
    drop(src);
    first.join();
    second.join();

    assert_eq!(indexes(&log_0), [(StreamId(0), 0), (StreamId(0), 1)]);
    assert_eq!(indexes(&log_1), [(StreamId(1), 0)]);
}

#[test]
fn planner_error_on_reconnect_is_a_failed_attempt() {
    let server = Server::start(false, 2, plan_script);
    let (planner, log) = logged_planner(server.url(), |index| index == 1);
    let mut config = server.config(&[]);
    config.channels[0].connect = Connect::Planned(planner);
    config.reconnect_attempts = Some(5);
    config.backoff_initial = Duration::from_millis(100);
    let mut src = WebSocketSource::connect(config).expect("connect");

    assert_eq!(payloads(&collect(&mut src, 2)), ["msg 0", "msg 1"]);
    assert_eq!(src.failed_reconnects(), 1);
    drop(src);

    let paths: Vec<String> = server.join().into_iter().map(|(path, _, _)| path).collect();
    assert_eq!(paths, ["/feed?n=0", "/feed?n=2"]);
    let calls = log.lock().expect("plan log");
    assert_eq!(calls.len(), 3);
    // one failure doubles the 100 ms backoff
    let waited = calls[2].1 - calls[1].1;
    assert!(
        waited >= Duration::from_millis(200),
        "retried after {waited:?}"
    );
}

#[test]
fn planner_errors_spend_the_attempt_limit() {
    let server = Server::start(false, 1, plan_script);
    let (planner, log) = logged_planner(server.url(), |index| index > 0);
    let mut config = server.config(&[]);
    config.channels[0].connect = Connect::Planned(planner);
    config.reconnect_attempts = Some(2);
    config.backoff_initial = Duration::from_millis(10);
    let mut src = WebSocketSource::connect(config).expect("connect");

    let start = Instant::now();
    let mut out = Vec::new();
    loop {
        let result = src.recv_batch(&mut out, 8);
        let calls = log.lock().expect("plan log").len();
        if calls < 3 {
            assert!(result.is_ok(), "closed after {} failed plans", calls - 1);
        } else {
            assert!(matches!(result, Err(IngestError::Closed)), "{result:?}");
            break;
        }
        assert!(start.elapsed() < DEADLINE, "source never closed");
        thread::sleep(Duration::from_millis(1));
    }
    assert!(matches!(
        src.recv_batch(&mut out, 8),
        Err(IngestError::Closed)
    ));
    assert_eq!(log.lock().expect("plan log").len(), 3);
    drop(src);
    server.join();
}

#[test]
fn planner_error_on_first_connect_fails_connect() {
    let (planner, log) = logged_planner("ws://127.0.0.1:1/", |_| true);
    let config = WebSocketConfig::new(vec![ChannelConfig {
        stream: StreamId(5),
        connect: Connect::Planned(planner),
        keepalive: None,
    }]);

    let result = WebSocketSource::connect(config);

    assert!(
        matches!(
            result,
            Err(WebSocketError::Plan {
                stream: StreamId(5),
                ..
            })
        ),
        "{:?}",
        result.err()
    );
    assert_eq!(indexes(&log), [(StreamId(5), 0)]);
}

#[test]
fn urls_reach_logs_errors_and_debug_without_secrets() {
    let secrets = ["SECRET_Q", "SECRET_H", "SECRET_S"];
    let server = Server::start(false, 2, plan_script);
    let base = server.url().to_string();
    let planner: ConnectPlanner = Arc::new(move |attempt: ConnectAttempt| {
        if attempt.index == 1 {
            return Err("token not ready".into());
        }
        Ok(ConnectPlan {
            url: format!("{base}feed?token=SECRET_Q"),
            headers: vec![("authorization".to_string(), "SECRET_H".to_string())],
            subscribe: vec![ClientMessage::Text("SECRET_S".to_string())],
        })
    });
    let mut config = server.config(&[]);
    config.channels[0] = ChannelConfig {
        stream: StreamId(7),
        connect: Connect::Planned(planner),
        keepalive: None,
    };
    config.reconnect_attempts = Some(5);
    config.backoff_initial = Duration::from_millis(1);

    let (frames, events) = capture(|| {
        let mut src = WebSocketSource::connect(config).expect("connect");
        collect(&mut src, 2)
    });
    server.join();

    assert_eq!(payloads(&frames), ["msg 0", "msg 1"]);
    assert_no_secret(&events, &secrets);
    for message in [
        "websocket channel connected",
        "websocket channel reconnected",
    ] {
        let url = event(&events, message).field("url").expect("url field");
        assert!(
            url.contains("127.0.0.1") && url.contains("/feed"),
            "{message}: {url}"
        );
    }
    let failed = event(&events, "websocket reconnect failed");
    assert_eq!(failed.field("stream"), Some("7"));
    assert!(
        failed
            .field("err")
            .is_some_and(|err| err.contains("token not ready")),
        "{failed:?}"
    );

    // a closed port: the error names the path but not the token
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("free port")
        .port();
    let refused = WebSocketConfig::new(vec![ChannelConfig {
        stream: StreamId(0),
        connect: Connect::Fixed(ConnectPlan {
            url: format!("ws://127.0.0.1:{port}/feed?token=SECRET_Q"),
            headers: Vec::new(),
            subscribe: Vec::new(),
        }),
        keepalive: None,
    }]);
    let err = WebSocketSource::connect(refused)
        .err()
        .expect("closed port");
    for printed in [err.to_string(), format!("{err:?}")] {
        assert!(printed.contains("/feed"), "{printed}");
        assert!(!printed.contains("SECRET_Q"), "{printed}");
    }
}

fn text_keepalive(interval_ms: u64, timeout_ms: u64) -> Keepalive {
    Keepalive {
        message: ClientMessage::Text("ping".to_string()),
        interval: Duration::from_millis(interval_ms),
        timeout: Duration::from_millis(timeout_ms),
    }
}

/// Answers the first `answers` pings with `pong`, then reads until the client
/// goes away. Returns how many pings arrived.
fn answer_pings(conn: &mut Conn, answers: usize) -> usize {
    let mut pings = 0;
    while let Some(message) = conn.try_read() {
        if message == Message::text("ping") {
            pings += 1;
            if pings <= answers {
                conn.send_text("pong");
            }
        }
    }
    pings
}

#[test]
fn keepalive_goes_out_each_interval_and_replies_arrive_as_frames() {
    let pinged = Server::start(false, 1, |_, conn| answer_pings(conn, 5));
    let quiet = Server::start(false, 1, |_, conn| {
        std::iter::from_fn(|| conn.try_read()).collect::<Vec<_>>()
    });
    let mut config = WebSocketConfig::new(vec![
        pinged.channel(StreamId(0), &[]),
        quiet.channel(StreamId(1), &[ClientMessage::Text("sub".to_string())]),
    ]);
    config.channels[0].keepalive = Some(text_keepalive(50, 1000));
    let mut src = WebSocketSource::connect(config).expect("connect");

    let start = Instant::now();
    let mut frames = Vec::new();
    while frames.len() < 5 || start.elapsed() < Duration::from_millis(400) {
        src.recv_batch(&mut frames, 8).expect("source open");
        assert!(start.elapsed() < DEADLINE, "got {} pongs", frames.len());
        thread::sleep(Duration::from_millis(1));
    }
    let mut reconnects = Vec::new();
    src.drain_reconnects(&mut reconnects);
    drop(src);

    assert!(reconnects.is_empty(), "{reconnects:?}");
    assert_eq!(payloads(&frames), ["pong"; 5]);
    let seen: Vec<(StreamId, u64)> = frames.iter().map(|f| (f.stream(), f.venue_seq())).collect();
    assert_eq!(
        seen,
        (1..=5).map(|seq| (StreamId(0), seq)).collect::<Vec<_>>()
    );
    let pings = pinged.join()[0];
    assert!(pings >= 5, "{pings} pings");
    assert_eq!(quiet.join(), [vec![Message::text("sub")]]);
}

#[test]
fn zero_keepalive_interval_or_timeout_is_refused() {
    for (interval, timeout) in [(0, 1000), (1000, 0)] {
        // refused before any connect, so the port needs no server
        let mut config = WebSocketConfig::new(vec![ChannelConfig {
            stream: StreamId(2),
            connect: Connect::Fixed(ConnectPlan {
                url: "ws://127.0.0.1:1/".to_string(),
                headers: Vec::new(),
                subscribe: Vec::new(),
            }),
            keepalive: None,
        }]);
        config.channels[0].keepalive = Some(text_keepalive(interval, timeout));
        assert!(
            matches!(
                WebSocketSource::connect(config),
                Err(WebSocketError::InvalidKeepalive(StreamId(2)))
            ),
            "interval {interval} ms, timeout {timeout} ms"
        );
    }

    let server = Server::start(false, 1, |_, conn| conn.hold());
    let mut config = WebSocketConfig::new(vec![server.channel(StreamId(2), &[])]);
    config.channels[0].keepalive = Some(text_keepalive(1, 1));
    drop(WebSocketSource::connect(config).expect("1 ms interval and timeout"));
    server.join();
}

#[test]
fn unanswered_keepalive_drops_the_channel() {
    let server = Server::start(false, 2, |index, conn| {
        if index == 0 {
            conn.hold();
            0
        } else {
            answer_pings(conn, 1)
        }
    });
    let mut config = server.config(&[]);
    config.channels[0].keepalive = Some(text_keepalive(50, 100));
    config.reconnect_attempts = Some(3);
    config.backoff_initial = Duration::from_millis(1);

    let ((frames, reconnects), events) = capture(|| {
        let mut src = WebSocketSource::connect(config).expect("connect");
        let frames = collect(&mut src, 1);
        let mut reconnects = Vec::new();
        src.drain_reconnects(&mut reconnects);
        (frames, reconnects)
    });

    assert_eq!(
        reconnects,
        [Reconnect {
            stream: StreamId(0),
            skipped_seq: 1,
        }]
    );
    assert_eq!(payloads(&frames), ["pong"]);
    assert_eq!(frames[0].venue_seq(), 2);
    let lost = event(&events, "websocket channel lost");
    assert_eq!(lost.field("stream"), Some("0"));
    let err = lost.field("err").expect("err field");
    let waited = err
        .split("keepalive unanswered for ")
        .nth(1)
        .unwrap_or_else(|| panic!("no wait in {err}"));
    let waited_ms: f64 = if let Some(ms) = waited.strip_suffix("ms") {
        ms.parse().expect("milliseconds")
    } else {
        let secs: f64 = waited.trim_end_matches('s').parse().expect("seconds");
        secs * 1000.0
    };
    assert!(waited_ms >= 100.0, "{err}");
    assert_eq!(server.join(), [0, 1]);
}

#[test]
fn data_without_a_reply_keeps_the_channel() {
    let server = Server::start(false, 1, |_, conn| {
        for _ in 0..25 {
            conn.send_text("data");
            thread::sleep(Duration::from_millis(20));
        }
        // keepalives wait in the socket while the data goes out
        std::iter::from_fn(|| conn.try_read())
            .filter(|message| *message == Message::text("ping"))
            .count()
    });
    let mut config = server.config(&[]);
    config.channels[0].keepalive = Some(text_keepalive(50, 100));
    let mut src = WebSocketSource::connect(config).expect("connect");

    assert_eq!(payloads(&collect(&mut src, 25)), ["data"; 25]);
    let mut reconnects = Vec::new();
    src.drain_reconnects(&mut reconnects);
    drop(src);

    assert!(reconnects.is_empty(), "{reconnects:?}");
    let pings = server.join()[0];
    assert!(pings >= 5, "{pings} keepalives");
}

#[test]
fn keepalive_behind_a_full_socket_stays_queued() {
    const SIZE: usize = 4 << 20;
    let keepalive = Bytes::from(vec![0x5a; SIZE]);
    let expected = keepalive.clone();
    let server = Server::start(false, 1, move |_, conn| {
        // the client's keepalives back up while this side does not read
        for _ in 0..15 {
            conn.send_text("data");
            thread::sleep(Duration::from_millis(20));
        }
        // three keepalives are more than the kernel buffers of either side
        // hold, so at least one of them waited in the library's write buffer
        let mut received = Vec::new();
        while let Some(message) = conn.try_read() {
            if let Message::Binary(bytes) = message {
                received.push(bytes == expected);
                if received.len() == 3 {
                    conn.send_text("got");
                }
            }
        }
        received
    });
    let mut config = server.config(&[]);
    config.channels[0].keepalive = Some(Keepalive {
        message: ClientMessage::Binary(keepalive),
        interval: Duration::from_millis(50),
        timeout: Duration::from_secs(2),
    });
    let mut src = WebSocketSource::connect(config).expect("connect");

    let start = Instant::now();
    let mut frames = Vec::new();
    let mut slowest = Duration::ZERO;
    while !payloads(&frames).iter().any(|payload| payload == "got") {
        let poll = Instant::now();
        src.recv_batch(&mut frames, 8).expect("source open");
        slowest = slowest.max(poll.elapsed());
        assert!(start.elapsed() < DEADLINE, "no keepalive arrived");
        thread::sleep(Duration::from_millis(1));
    }
    let mut reconnects = Vec::new();
    src.drain_reconnects(&mut reconnects);
    drop(src);

    assert!(reconnects.is_empty(), "{reconnects:?}");
    assert!(
        slowest < Duration::from_millis(100),
        "a poll took {slowest:?}"
    );
    let received = server.join().remove(0);
    assert!(received.len() >= 3, "{received:?}");
    assert!(received.iter().all(|whole| *whole), "{received:?}");
}
