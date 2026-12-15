//! `GrpcAcceptLink` against a scripted broker that dials in: the scenarios
//! every link with a subscribe that cannot fail passes, over plaintext and
//! over TLS with a token, then the calls the link refuses, the status that
//! ends a call, and the end of the thread.

use std::{
    net::{Ipv4Addr, SocketAddr, TcpListener},
    time::{Duration, Instant},
};

use source_grpc::{
    GrpcAcceptLink, GrpcError, GrpcListenConfig,
    testing::{Dial, dial_in, localhost_tls},
};
use source_sequenced::{
    SequencedLink,
    testing::{LinkCase, run_link_cases},
    v1::{Cursor, FeedMessage, SubscribeRequest, feed_client::FeedClient},
};
use tokio::{runtime::Runtime, sync::mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Code, Request, Status, Streaming, metadata::AsciiMetadataValue, transport::Endpoint};

const DEADLINE: Duration = Duration::from_secs(5);
const TOKEN: &str = "Bearer test-token";

/// The cases a broker that opens every call can meet: it has no subscribe to
/// refuse.
const CASES: [LinkCase; 5] = [
    LinkCase::BatchNumbering,
    LinkCase::GapAnswer,
    LinkCase::ImageWaitsForReset,
    LinkCase::ResumesAtTheCursor,
    LinkCase::IdleResubscribes,
];

fn loopback() -> GrpcListenConfig {
    GrpcListenConfig::new(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
}

fn plain(link: &GrpcAcceptLink) -> Dial {
    Dial {
        endpoint: format!("http://{}", link.local_addr()),
        ..Dial::default()
    }
}

fn cursor(session: &str, next_seq: u64) -> Cursor {
    Cursor {
        stream: 0,
        session: session.into(),
        next_seq,
    }
}

/// Open a `Publish` call on a runtime of the caller's.
async fn publish(
    endpoint: String,
    token: Option<&str>,
) -> Result<(mpsc::Sender<FeedMessage>, Streaming<SubscribeRequest>), Code> {
    let channel = Endpoint::from_shared(endpoint)
        .expect("endpoint")
        .connect()
        .await
        .expect("connect");
    let mut client = FeedClient::new(channel);
    let (tx, rx) = mpsc::channel(8);
    let mut request = Request::new(ReceiverStream::new(rx));
    if let Some(token) = token {
        let value = AsciiMetadataValue::try_from(token).expect("ascii token");
        request.metadata_mut().insert("authorization", value);
    }
    match client.publish(request).await {
        Ok(response) => Ok((tx, response.into_inner())),
        Err(status) => Err(status.code()),
    }
}

/// The next message of a call's response, failing the test past the deadline.
fn reply(
    rt: &Runtime,
    replies: &mut Streaming<SubscribeRequest>,
) -> Result<Option<SubscribeRequest>, Status> {
    rt.block_on(async { tokio::time::timeout(DEADLINE, replies.message()).await })
        .expect("a reply within the deadline")
}

fn runtime() -> Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime")
}

#[test]
fn accept_link_matches_scripted_link() {
    run_link_cases(&CASES, |scripts| {
        let link = GrpcAcceptLink::bind(loopback()).expect("bind");
        let log = dial_in(plain(&link), scripts);
        (link, log)
    });
}

#[test]
fn accept_link_matches_scripted_link_over_tls_with_a_token() {
    run_link_cases(&CASES, |scripts| {
        let tls = localhost_tls().expect("certificate");
        let root = tls.cert_pem.clone();
        let config = GrpcListenConfig {
            token: Some(TOKEN.into()),
            tls: Some(tls),
            ..loopback()
        };
        let link = GrpcAcceptLink::bind(config).expect("bind");
        let dial = Dial {
            endpoint: format!("https://localhost:{}", link.local_addr().port()),
            token: Some(TOKEN.into()),
            tls_root: Some(root),
        };
        let log = dial_in(dial, scripts);
        (link, log)
    });
}

#[test]
fn calls_the_link_refuses() {
    let unbound = GrpcListenConfig::new(SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)));
    assert!(
        matches!(GrpcAcceptLink::bind(unbound), Err(GrpcError::OpenBind(_))),
        "an open bind with no token"
    );

    let config = GrpcListenConfig {
        token: Some(TOKEN.into()),
        ..loopback()
    };
    let mut link = GrpcAcceptLink::bind(config).expect("bind");
    let endpoint = format!("http://{}", link.local_addr());
    let rt = runtime();
    assert_eq!(
        rt.block_on(publish(endpoint.clone(), Some(TOKEN))).err(),
        Some(Code::Unavailable),
        "a call before a subscribe"
    );

    link.subscribe(&[cursor("", 0)]).expect("subscribe");
    for token in [None, Some("Bearer wrong-token"), Some("Bearer test-toke")] {
        assert_eq!(
            rt.block_on(publish(endpoint.clone(), token)).err(),
            Some(Code::Unauthenticated),
            "token {token:?}"
        );
    }
    let (_tx, mut replies) = rt
        .block_on(publish(endpoint.clone(), Some(TOKEN)))
        .expect("call");
    let first = reply(&rt, &mut replies).expect("reply").expect("cursors");
    assert_eq!(first.cursors, [cursor("", 0)], "cursors of the subscribe");
    assert_eq!(
        rt.block_on(publish(endpoint, Some(TOKEN))).err(),
        Some(Code::AlreadyExists),
        "a second call while one is open"
    );
}

#[test]
fn a_subscribe_ends_the_call_with_aborted() {
    let mut link = GrpcAcceptLink::bind(loopback()).expect("bind");
    let endpoint = format!("http://{}", link.local_addr());
    let rt = runtime();
    link.subscribe(&[cursor("", 0)]).expect("subscribe");
    let (_tx, mut replies) = rt.block_on(publish(endpoint.clone(), None)).expect("call");
    reply(&rt, &mut replies).expect("reply").expect("cursors");

    link.subscribe(&[cursor("s1", 7)]).expect("resubscribe");
    let end = reply(&rt, &mut replies).expect_err("the call ends");
    assert_eq!(end.code(), Code::Aborted, "status that ends the call");
    let (_tx, mut replies) = rt.block_on(publish(endpoint, None)).expect("call again");
    let first = reply(&rt, &mut replies).expect("reply").expect("cursors");
    assert_eq!(first.cursors, [cursor("s1", 7)], "cursors of the new call");
}

#[test]
fn dropping_the_accept_link_frees_its_port() {
    let mut link = GrpcAcceptLink::bind(loopback()).expect("bind");
    let addr = link.local_addr();
    let rt = runtime();
    link.subscribe(&[cursor("", 0)]).expect("subscribe");
    let (_tx, mut replies) = rt
        .block_on(publish(format!("http://{addr}"), None))
        .expect("call");
    reply(&rt, &mut replies).expect("reply").expect("cursors");

    let start = Instant::now();
    drop(link);
    assert!(start.elapsed() < DEADLINE, "drop waited on the open call");
    TcpListener::bind(addr).expect("the port is free after the drop");
}

#[test]
fn a_call_the_broker_ends_frees_the_slot() {
    let mut link = GrpcAcceptLink::bind(loopback()).expect("bind");
    let endpoint = format!("http://{}", link.local_addr());
    let rt = runtime();
    link.subscribe(&[cursor("", 0)]).expect("subscribe");
    let (tx, mut replies) = rt.block_on(publish(endpoint.clone(), None)).expect("call");
    reply(&rt, &mut replies).expect("reply").expect("cursors");

    drop(tx);
    assert!(
        matches!(reply(&rt, &mut replies), Ok(None)),
        "the response ends with the call"
    );
    assert!(
        link.poll(&mut Vec::new(), 8).is_err(),
        "the end reaches the poll"
    );
    assert_eq!(
        rt.block_on(publish(endpoint, None)).err(),
        Some(Code::Unavailable),
        "the next call waits for a subscribe"
    );
}
