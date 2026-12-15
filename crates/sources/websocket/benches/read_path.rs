//! Read-path microbench over a local socket: cost of an empty poll and
//! messages per second through `recv_batch`, for `WebSocketSource` and for a
//! `SequencedSource` over a `WebSocketLink`. Custom harness (no criterion).
//! Full run: `cargo bench -p polaris-source-websocket --bench read_path`.
//! Smoke: `cargo bench -p polaris-source-websocket --bench read_path -- --test`.

use std::{io::Write, net::TcpListener, sync::mpsc, thread, time::Instant};

use bytes::Bytes;
use md_pipeline::{IngestSource, StreamId};
use prost::Message as _;
use source_sequenced::{
    SequencedConfig, SequencedSource,
    v1::{FeedMessage, Kind},
};
use source_websocket::{
    ChannelConfig, Connect, ConnectPlan, WebSocketConfig, WebSocketLink, WebSocketLinkConfig,
    WebSocketSource,
};

const PAYLOAD_LEN: u8 = 64;
const PAYLOAD: usize = PAYLOAD_LEN as usize;

/// Server that upgrades one client, then writes `messages` binary frames in
/// one burst once told to. Holds the connection until the client drops.
fn serve(messages: u32) -> (String, mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("ws://{}/", listener.local_addr().expect("addr"));
    let (go_tx, go_rx) = mpsc::channel::<()>();
    thread::spawn(move || {
        let (tcp, _) = listener.accept().expect("accept");
        let mut ws = tungstenite::accept(tcp).expect("upgrade");
        let mut burst = Vec::new();
        for _ in 0..messages {
            burst.extend_from_slice(&[0x82, PAYLOAD_LEN]);
            burst.extend_from_slice(&[b'x'; PAYLOAD]);
        }
        if go_rx.recv().is_ok() {
            ws.get_mut().write_all(&burst).expect("burst");
        }
        while ws.read().is_ok() {}
    });
    (url, go_tx)
}

/// Feed server that reads the subscribe request, then writes `messages`
/// feed messages of one payload each in one burst once told to.
fn serve_feed(messages: u32) -> (String, mpsc::Sender<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let url = format!("ws://{}/", listener.local_addr().expect("addr"));
    let (go_tx, go_rx) = mpsc::channel::<()>();
    thread::spawn(move || {
        let (tcp, _) = listener.accept().expect("accept");
        let mut ws = tungstenite::accept(tcp).expect("upgrade");
        ws.read().expect("subscribe request");
        let mut burst = Vec::new();
        for seq in 1..=u64::from(messages) {
            let encoded = FeedMessage {
                stream: 0,
                session: "s".into(),
                seq,
                kind: Kind::Data.into(),
                payloads: vec![Bytes::from_static(&[b'x'; PAYLOAD])],
                snapshot_last: false,
            }
            .encode_to_vec();
            let len = u8::try_from(encoded.len()).expect("short message");
            assert!(len < 126);
            burst.extend_from_slice(&[0x82, len]);
            burst.extend_from_slice(&encoded);
        }
        if go_rx.recv().is_ok() {
            ws.get_mut().write_all(&burst).expect("burst");
        }
        while ws.read().is_ok() {}
    });
    (url, go_tx)
}

/// A sequenced source over a link to `url`, subscribed before it returns.
fn sequenced(url: String) -> SequencedSource<WebSocketLink> {
    let link = WebSocketLink::new(WebSocketLinkConfig::new(url)).expect("link");
    let mut src = SequencedSource::new(link, &[StreamId(0)], SequencedConfig::default());
    src.recv_batch(&mut Vec::new(), 1).expect("subscribe");
    src
}

fn source(url: String) -> WebSocketSource {
    let channel = ChannelConfig {
        stream: StreamId(0),
        connect: Connect::Fixed(ConnectPlan {
            url,
            headers: Vec::new(),
            subscribe: Vec::new(),
        }),
        keepalive: None,
    };
    WebSocketSource::connect(WebSocketConfig::new(vec![channel])).expect("connect")
}

fn main() {
    let smoke = std::env::args().any(|a| a == "--test");
    let (polls, messages) = if smoke {
        (1_000, 1_000)
    } else {
        (200_000, 500_000)
    };

    let (url, _go) = serve(0);
    let mut src = source(url);
    let mut out = Vec::with_capacity(64);
    let t0 = Instant::now();
    for _ in 0..polls {
        let n = src.recv_batch(&mut out, 64).expect("idle poll");
        assert_eq!(n, 0);
    }
    let ns = t0.elapsed().as_secs_f64() * 1e9 / f64::from(polls);
    println!("empty_poll        {ns:>10.1} ns/poll ({polls} polls)");

    let (url, go) = serve(messages);
    let mut src = source(url);
    go.send(()).expect("go");
    let mut got = 0usize;
    let t0 = Instant::now();
    while got < usize::try_from(messages).expect("fits") {
        out.clear();
        got += src.recv_batch(&mut out, 64).expect("burst poll");
    }
    let secs = t0.elapsed().as_secs_f64();
    println!(
        "read_burst        {:>10.1} ns/msg, {:.2} Mmsg/s ({messages} x {PAYLOAD} B)",
        secs * 1e9 / f64::from(messages),
        f64::from(messages) / secs / 1e6,
    );

    let (url, _go) = serve_feed(0);
    let mut src = sequenced(url);
    let t0 = Instant::now();
    for _ in 0..polls {
        let n = src.recv_batch(&mut Vec::new(), 64).expect("idle poll");
        assert_eq!(n, 0);
    }
    let ns = t0.elapsed().as_secs_f64() * 1e9 / f64::from(polls);
    println!("seq_empty_poll    {ns:>10.1} ns/poll ({polls} polls)");

    let (url, go) = serve_feed(messages);
    let mut src = sequenced(url);
    let mut out = Vec::with_capacity(64);
    go.send(()).expect("go");
    let mut got = 0usize;
    let t0 = Instant::now();
    while got < usize::try_from(messages).expect("fits") {
        out.clear();
        got += src.recv_batch(&mut out, 64).expect("burst poll");
    }
    let secs = t0.elapsed().as_secs_f64();
    println!(
        "seq_read_burst    {:>10.1} ns/msg, {:.2} Mmsg/s ({messages} x {PAYLOAD} B)",
        secs * 1e9 / f64::from(messages),
        f64::from(messages) / secs / 1e6,
    );
}
