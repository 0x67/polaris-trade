//! `SequencedSource` over a `WebSocketLink` against a local feed server, plain
//! and over TLS.

use std::{
    thread,
    time::{Duration, Instant},
};

use bytes::Bytes;
use md_pipeline::{IngestFrame, IngestSource, StreamId};
use prost::Message as _;
use source_sequenced::{
    SequencedConfig, SequencedSource,
    testing::{LinkCase, run_link_cases},
    v1::{FeedMessage, Kind},
};
use source_websocket::{
    WebSocketLink,
    testing::{Server, feed_server},
};

fn run(tls: bool) {
    run_link_cases(&LinkCase::ALL, |scripts| {
        let (config, log) = feed_server(tls, scripts);
        (WebSocketLink::new(config).expect("link"), log)
    });
}

#[test]
fn websocket_link_matches_scripted_link() {
    run(false);
}

#[test]
fn websocket_link_matches_scripted_link_over_tls() {
    run(true);
}

/// A text message and a binary one that is not a `FeedMessage` are dropped,
/// and the link reads on without a new subscription.
#[test]
fn undecodable_messages_are_dropped() {
    let message = FeedMessage {
        stream: 0,
        session: "s1".into(),
        seq: 1,
        kind: Kind::Data.into(),
        payloads: vec![Bytes::from_static(b"d")],
        snapshot_last: false,
    };
    let server = Server::start(false, 1, move |_, conn| {
        conn.read();
        conn.send_text("not a feed message");
        conn.send_binary(&[0xff, 0xff]);
        conn.send_binary(&message.encode_to_vec());
        conn.hold();
    });
    let link = WebSocketLink::new(server.link_config()).expect("link");
    let mut src = SequencedSource::new(link, &[StreamId(0)], SequencedConfig::default());

    let mut out = Vec::new();
    let start = Instant::now();
    while out.is_empty() {
        src.recv_batch(&mut out, 8).expect("source open");
        assert!(start.elapsed() < Duration::from_secs(5), "no frame");
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(out[0].venue_seq(), 1);
    assert_eq!(out[0].payload(), b"d");
}
