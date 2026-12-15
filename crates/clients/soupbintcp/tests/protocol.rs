//! One protocol table (`common::cases`) run through both APIs against local
//! mock server: sync `start`/`poll` over `MioTcp` parked on `ReadySet`, and
//! async `connect`/`recv` over tokio `TcpStream`. Every step asserts message
//! client yields, so both drivers stay on one state machine.

pub mod common;

use std::{
    net::SocketAddr,
    num::NonZeroUsize,
    time::{Duration, Instant},
};

use client_soupbintcp::{SoupBinClient, SoupBinError, SoupBinEvent};
use common::{Case, Got, LoginWant, Server, Step};
use transport_core::TransportError;
use transport_socket::{
    TcpConfig,
    mio::{MioTcp, ReadySet, ReadyToken},
    tokio::TcpStream,
};

/// Bound on any one step.
const STEP_LIMIT: Duration = Duration::from_secs(5);

fn tcp_config(case: &Case, addr: SocketAddr) -> TcpConfig {
    let mut cfg = TcpConfig::new(addr);
    cfg.send_buf = case.send_buf;
    cfg
}

fn padded(session: &str) -> [u8; 10] {
    format!("{session:<10}")
        .as_bytes()
        .try_into()
        .expect("10-byte session")
}

/// Parked sync loop: `poll`, and on `None` wait for readiness or next deadline.
struct SyncDriver {
    name: &'static str,
    client: SoupBinClient<MioTcp>,
    set: ReadySet,
    ready: Vec<transport_socket::mio::Ready>,
}

impl SyncDriver {
    fn next(&mut self) -> Result<Got, SoupBinError> {
        let limit = Instant::now() + STEP_LIMIT;
        loop {
            if let Some(msg) = self.client.poll(Instant::now())? {
                return Ok(msg.into());
            }
            let now = Instant::now();
            assert!(
                now < limit,
                "{}: no message within {STEP_LIMIT:?}",
                self.name
            );
            let until = self.client.next_deadline().min(limit);
            self.set
                .wait(Some(until.saturating_duration_since(now)), &mut self.ready)
                .expect("wait");
        }
    }
}

fn run_sync(case: &Case, addr: SocketAddr) {
    let name = case.name;
    let mut tcp = MioTcp::connect(&tcp_config(case, addr)).expect("connect");
    let mut set = ReadySet::new(NonZeroUsize::MIN).expect("ready set");
    set.register(&mut tcp, ReadyToken(0)).expect("register");
    let client = SoupBinClient::start(tcp, case.cfg.clone(), Instant::now()).expect("start");
    let mut d = SyncDriver {
        name,
        client,
        set,
        ready: Vec::new(),
    };
    for step in &case.client {
        match step {
            Step::Login(LoginWant::Accepted { session, sequence }) => {
                let want = Got::Event(SoupBinEvent::LoginAccepted {
                    session: padded(session),
                    sequence: *sequence,
                });
                assert_eq!(d.next().expect(name), want, "{name}");
                assert_eq!(d.client.session(), *session, "{name}");
                assert_eq!(d.client.next_expected_sequence(), *sequence, "{name}");
            }
            Step::Login(LoginWant::Rejected(reason)) => {
                let want = Got::Event(SoupBinEvent::LoginRejected { reason: *reason });
                assert_eq!(d.next().expect(name), want, "{name}");
            }
            Step::Login(LoginWant::TimedOut) => {
                let got = d.next();
                assert!(
                    matches!(got, Err(SoupBinError::LoginTimeout { .. })),
                    "{name}: {got:?}"
                );
            }
            Step::Next(want) => assert_eq!(&d.next().expect(name), want, "{name}"),
            Step::Send(payload) => d.client.queue_unsequenced(payload).expect(name),
            Step::Logout => d.client.queue_logout().expect(name),
            Step::Closed => {
                let got = d.next();
                assert!(
                    matches!(got, Err(SoupBinError::EndOfSession)),
                    "{name}: {got:?}"
                );
            }
            Step::PeerClosed => {
                let got = d.next();
                assert!(
                    matches!(
                        got,
                        Err(SoupBinError::Transport(TransportError::PeerClosed))
                    ),
                    "{name}: {got:?}"
                );
            }
        }
    }
}

/// Async loop: `recv` until next deadline, then `tick_heartbeat`.
async fn next_async(
    name: &str,
    client: &mut SoupBinClient<TcpStream>,
) -> Result<Got, SoupBinError> {
    let limit = Instant::now() + STEP_LIMIT;
    loop {
        let until = client.next_deadline().min(limit);
        if let Ok(result) = tokio::time::timeout_at(until.into(), client.recv()).await {
            return result.map(Got::from);
        }
        if let Some(event) = client.tick_heartbeat().await? {
            return Ok(Got::Event(event));
        }
        assert!(
            Instant::now() < limit,
            "{name}: no message within {STEP_LIMIT:?}"
        );
    }
}

async fn run_async(case: &Case, addr: SocketAddr) {
    let name = case.name;
    let tcp = TcpStream::connect(&tcp_config(case, addr))
        .await
        .expect("connect");
    let (Step::Login(login), rest) = case.client.split_first().expect("login step") else {
        panic!("{name}: first step must be login");
    };
    let connected = SoupBinClient::connect(tcp, case.cfg.clone()).await;
    let mut client = match (login, connected) {
        (LoginWant::Accepted { session, sequence }, Ok(client)) => {
            assert_eq!(client.session(), *session, "{name}");
            assert_eq!(client.next_expected_sequence(), *sequence, "{name}");
            client
        }
        // connect owns login; no client exists for later steps
        (LoginWant::Rejected(reason), Err(SoupBinError::LoginRejected { code })) => {
            assert_eq!(code, char::from(*reason).to_string(), "{name}");
            return;
        }
        (LoginWant::TimedOut, Err(SoupBinError::LoginTimeout { .. })) => return,
        (_, Err(e)) => panic!("{name}: connect failed: {e}"),
        (_, Ok(_)) => panic!("{name}: connect succeeded, expected failure"),
    };
    for step in rest {
        match step {
            Step::Login(_) => panic!("{name}: login only as first step"),
            Step::Next(want) => {
                assert_eq!(
                    &next_async(name, &mut client).await.expect(name),
                    want,
                    "{name}"
                );
            }
            Step::Send(payload) => client.send_unsequenced(payload).await.expect(name),
            Step::Logout => client.logout().await.expect(name),
            Step::Closed => {
                let got = next_async(name, &mut client).await;
                assert!(
                    matches!(got, Err(SoupBinError::EndOfSession)),
                    "{name}: {got:?}"
                );
            }
            Step::PeerClosed => {
                let got = next_async(name, &mut client).await;
                assert!(
                    matches!(
                        got,
                        Err(SoupBinError::Transport(TransportError::PeerClosed))
                    ),
                    "{name}: {got:?}"
                );
            }
        }
    }
}

// Both tables run every stream the build reads, plain and zlib with the
// `compressed` feature, in one process.
#[test]
fn table_over_mio_sync_poll() {
    for &compression in common::streams() {
        // names the stream when a case fails
        eprintln!("stream: {compression:?}");
        for mut case in common::cases(compression) {
            let server = Server::spawn(std::mem::take(&mut case.server), compression);
            run_sync(&case, server.addr);
            server.join(case.name);
        }
    }
}

#[tokio::test]
async fn table_over_tokio_async() {
    for &compression in common::streams() {
        eprintln!("stream: {compression:?}");
        for mut case in common::cases(compression) {
            let server = Server::spawn(std::mem::take(&mut case.server), compression);
            run_async(&case, server.addr).await;
            server.join(case.name);
        }
    }
}

// counters seen from the sync driver's thread; the mock server runs on its own
// thread, outside the local recorder
#[cfg(feature = "observability")]
#[test]
fn session_counters_follow_the_protocol_table() {
    use client_soupbintcp::Compression;
    use metrics_util::debugging::DebuggingRecorder;
    use transport_core::telemetry::set_metrics_enabled;

    // `name [labels] unit Counter(n)` for every series case `name` records, sorted
    fn counters(name: &str, gate: bool) -> Vec<String> {
        let mut case = common::cases(Compression::Plain)
            .into_iter()
            .find(|c| c.name == name)
            .expect("case in protocol table");
        set_metrics_enabled(gate);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let server = Server::spawn(std::mem::take(&mut case.server), Compression::Plain);
        metrics::with_local_recorder(&recorder, || {
            client_soupbintcp::describe_metrics();
            run_sync(&case, server.addr);
        });
        server.join(case.name);

        let mut series: Vec<String> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, unit, _, value)| {
                let labels: Vec<_> = key.key().labels().map(|l| (l.key(), l.value())).collect();
                format!("{} {labels:?} {unit:?} {value:?}", key.key().name())
            })
            .collect();
        series.sort_unstable();
        series
    }

    let session = |event: &str| {
        format!(
            r#"client.sessions [("protocol", "soupbintcp"), ("event", "{event}")] Some(Count) Counter(1)"#
        )
    };
    let heartbeat =
        r#"client.heartbeats [("protocol", "soupbintcp")] Some(Count) Counter(1)"#.to_owned();

    assert_eq!(
        counters("idle heartbeat both ways", true),
        [heartbeat, session("login")]
    );
    assert_eq!(
        counters("logout", true),
        [session("login"), session("logout")]
    );
    assert_eq!(
        counters("end of session", true),
        [session("eos"), session("login")]
    );
    assert_eq!(
        counters("idle heartbeat both ways", false),
        Vec::<String>::new()
    );
}
