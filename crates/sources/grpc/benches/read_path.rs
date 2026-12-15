//! Read-path microbench over a loopback gRPC call: cost of an empty poll and
//! messages per second through `recv_batch` of a `SequencedSource`. Custom
//! harness (no criterion).
//! Full run: `cargo bench -p polaris-source-grpc --bench read_path`.
//! Smoke: `cargo bench -p polaris-source-grpc --bench read_path -- --test`.

use std::time::Instant;

use bytes::Bytes;
use md_pipeline::{IngestSource, StreamId};
use source_grpc::{GrpcConfig, GrpcLink, testing::ScriptedServer};
use source_sequenced::{
    SequencedConfig, SequencedSource,
    testing::Script,
    v1::{FeedMessage, Kind},
};

static PAYLOAD: [u8; 64] = [b'x'; 64];

/// A source over a call that sends `messages`, then stays open and silent.
/// The call opens on the first `recv_batch`.
fn source(messages: u64) -> (ScriptedServer, SequencedSource<GrpcLink>) {
    let messages = (1..=messages)
        .map(|seq| FeedMessage {
            stream: 0,
            session: "s1".into(),
            seq,
            kind: Kind::Data.into(),
            payloads: vec![Bytes::from_static(&PAYLOAD)],
            snapshot_last: false,
        })
        .collect();
    let script = Script::Serve {
        messages,
        then_fail: false,
    };
    let server = ScriptedServer::start(vec![script]).expect("server");
    let link = GrpcLink::connect(GrpcConfig::new(server.endpoint())).expect("link");
    let src = SequencedSource::new(link, &[StreamId(0)], SequencedConfig::default());
    (server, src)
}

fn main() {
    let smoke = std::env::args().any(|a| a == "--test");
    let (polls, messages) = if smoke {
        (1_000, 1_000)
    } else {
        (200_000, 500_000)
    };

    let (_server, mut src) = source(0);
    let mut out = Vec::with_capacity(64);
    assert_eq!(src.recv_batch(&mut out, 64).expect("subscribe"), 0);
    let t0 = Instant::now();
    for _ in 0..polls {
        let n = src.recv_batch(&mut out, 64).expect("idle poll");
        assert_eq!(n, 0);
    }
    let ns = t0.elapsed().as_secs_f64() * 1e9 / f64::from(polls);
    println!("empty_poll        {ns:>10.1} ns/poll ({polls} polls)");

    let (_server, mut src) = source(messages);
    let mut got = 0u64;
    let t0 = Instant::now();
    while got < messages {
        out.clear();
        got += src.recv_batch(&mut out, 64).expect("burst poll") as u64;
    }
    let secs = t0.elapsed().as_secs_f64();
    #[expect(clippy::cast_precision_loss, reason = "a message count fits f64")]
    let count = messages as f64;
    println!(
        "read_burst        {:>10.1} ns/msg, {:.2} Mmsg/s ({messages} x {} B, call open included)",
        secs * 1e9 / count,
        count / secs / 1e6,
        PAYLOAD.len(),
    );
}
