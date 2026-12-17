//! Loopback pieces: a scripted exchange, a running [`Host`] and a downstream
//! client.

use std::{
    io::{Read, Write},
    net::{Shutdown, SocketAddr, TcpListener},
    num::NonZeroU32,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use client_soupbintcp::{
    Compression, PacketType, SoupBinClient, SoupBinClientConfig, SoupBinEvent, SoupBinMessage,
    codec::{self, LoginAccepted},
};
use flate2::write::ZlibEncoder;
use polaris_broadcast::{
    config::BroadcastConfig,
    host::{Host, HostError},
};
use transport_socket::{TcpConfig, mio::MioTcp};

use super::secrets::upstream_password;

pub const SESSION: [u8; 10] = *b"SESSION001";
// a step that takes longer has failed
const PATIENCE: Duration = Duration::from_secs(20);
// 2 length bytes, the type and a 46-byte Login Request
const LOGIN_PACKET_LEN: usize = 49;

/// One connection the exchange accepts.
pub struct Leg {
    /// Wait this long before the accept.
    pub pause: Duration,
    /// Sequence in the Login Accepted, and the first message sent.
    pub first: u64,
    /// Last message sent. The connection is closed after it unless this is
    /// the script's last leg, which stays open until the server closes.
    pub last: u64,
}

/// A `SoupBinTCP` server that follows a script, on its own thread.
pub struct Exchange {
    pub addr: SocketAddr,
    release: Sender<()>,
    thread: JoinHandle<Vec<(String, u64)>>,
}

impl Exchange {
    /// Run `legs` in order. Each leg sends its Login Accepted, then waits for
    /// one [`release`](Self::release) before its messages, whose payloads
    /// come from `payload`.
    pub fn start(legs: Vec<Leg>, payload: fn(u64) -> Vec<u8>) -> Self {
        Self::start_on(
            TcpListener::bind("127.0.0.1:0").expect("bind"),
            Compression::Plain,
            legs,
            payload,
        )
    }

    /// [`start`](Self::start) on a listener the test bound, writing the
    /// stream `compression` names: for zlib, one stream per connection.
    pub fn start_on(
        listener: TcpListener,
        compression: Compression,
        legs: Vec<Leg>,
        payload: fn(u64) -> Vec<u8>,
    ) -> Self {
        let addr = listener.local_addr().expect("local address");
        let (release, released) = mpsc::channel();
        let thread =
            thread::spawn(move || run_script(&listener, compression, &legs, payload, &released));
        Self {
            addr,
            release,
            thread,
        }
    }

    /// Let the next leg send its messages.
    pub fn release(&self) {
        self.release.send(()).expect("the exchange is running");
    }

    /// Requested session and sequence of every login, once the server has
    /// closed the last connection.
    pub fn logins(self) -> Vec<(String, u64)> {
        self.thread.join().expect("exchange thread")
    }
}

fn run_script(
    listener: &TcpListener,
    compression: Compression,
    legs: &[Leg],
    payload: fn(u64) -> Vec<u8>,
    released: &Receiver<()>,
) -> Vec<(String, u64)> {
    let mut logins = Vec::new();
    for (index, leg) in legs.iter().enumerate() {
        thread::sleep(leg.pause);
        let (mut stream, _) = listener.accept().expect("accept");
        stream
            .set_read_timeout(Some(PATIENCE))
            .expect("read timeout");

        let mut login = [0; LOGIN_PACKET_LEN];
        stream.read_exact(&mut login).expect("login request");
        let request = codec::parse_login_request(&login[3..]).expect("login request fields");
        logins.push((
            request.requested_session.to_owned(),
            request.requested_sequence,
        ));

        // the exchange's side of the connection
        let socket = stream.try_clone().expect("second handle");
        match compression {
            Compression::Plain => send_leg(socket, leg, payload, released),
            Compression::Zlib => send_leg(
                ZlibEncoder::new(socket, flate2::Compression::fast()),
                leg,
                payload,
                released,
            ),
        }

        if index + 1 < legs.len() {
            // Close this side only and read to the server's close below. A
            // close with the server's heartbeat unread is a reset, which can
            // drop messages the server has not read yet.
            let _ = stream.shutdown(Shutdown::Write);
        }
        // the client's heartbeats, until the server closes
        let mut rest = Vec::new();
        let _ = stream.read_to_end(&mut rest);
    }
    logins
}

// Login Accepted, then the leg's messages once released. Each flush ends a
// zlib block, so the client can inflate what was written.
fn send_leg<W: Write>(mut out: W, leg: &Leg, payload: fn(u64) -> Vec<u8>, released: &Receiver<()>) {
    let mut bytes = Vec::new();
    codec::encode_login_accepted(
        &mut bytes,
        &LoginAccepted {
            session: SESSION,
            sequence: leg.first,
        },
    );
    out.write_all(&bytes).expect("login accepted");
    out.flush().expect("login accepted");

    released.recv_timeout(PATIENCE).expect("release");
    bytes.clear();
    for sequence in leg.first..=leg.last {
        codec::encode_packet(&mut bytes, PacketType::SequencedData, &payload(sequence))
            .expect("packet");
    }
    out.write_all(&bytes).expect("messages");
    out.flush().expect("messages");
}

/// A [`Host`] that runs on its own thread until [`stop`](Self::stop).
pub struct RunningHost {
    pub addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: JoinHandle<Result<(), HostError>>,
}

impl RunningHost {
    /// Bind and run the host of the config `yaml`.
    pub fn start(yaml: &str) -> Self {
        Self::bind_held(yaml).0
    }

    /// Bind the host of the config `yaml` and run it once the sender is
    /// dropped, so a test can queue connections before the first turn.
    pub fn bind_held(yaml: &str) -> (Self, Sender<()>) {
        let config =
            BroadcastConfig::from_yaml(yaml, upstream_password("up-pass")).expect("config");
        let stop = Arc::new(AtomicBool::new(false));
        let (bound, addr) = mpsc::channel();
        let (release, held) = mpsc::channel();

        let flag = Arc::clone(&stop);
        // a host is built on the thread that runs it: its replay reader does
        // not move between threads
        let thread = thread::spawn(move || {
            let mut host = Host::bind(config)?;
            bound.send(host.local_addr()).expect("the test waits");
            // ends when the sender is dropped
            let _ = held.recv_timeout(PATIENCE);
            host.run(&flag)
        });
        let addr = addr.recv_timeout(PATIENCE).expect("the host binds");
        (Self { addr, stop, thread }, release)
    }

    /// What `run` returned once it ended, by itself or after
    /// [`stop`](Self::stop).
    pub fn join(self) -> Result<(), HostError> {
        let deadline = Instant::now() + PATIENCE;
        while !self.thread.is_finished() {
            assert!(Instant::now() < deadline, "the host kept running");
            thread::sleep(Duration::from_millis(5));
        }
        self.thread.join().expect("host thread")
    }

    /// Stop the host and return what `run` returned.
    pub fn stop(self) -> Result<(), HostError> {
        self.stop.store(true, Ordering::Relaxed);
        self.join()
    }
}

/// A logged-in `SoupBinClient` on a loopback socket.
pub struct Downstream {
    client: SoupBinClient<MioTcp>,
    /// Sequence of the Login Accepted.
    pub accepted: u64,
    /// Server Heartbeats received so far.
    pub heartbeats: usize,
}

impl Downstream {
    /// Log in as `username` and ask for `sequence`, with a socket receive
    /// buffer of `recv_buf` bytes when given. A login the server rejects
    /// because its store has no session yet is sent again.
    pub fn login(
        addr: SocketAddr,
        username: &str,
        password: &str,
        sequence: u64,
        recv_buf: Option<u32>,
    ) -> Self {
        let login = SoupBinClientConfig {
            username: username.into(),
            password: password.into(),
            requested_sequence_number: sequence,
            ..SoupBinClientConfig::default()
        };
        Self::login_as(addr, &login, recv_buf)
    }

    /// [`login`](Self::login) with the whole client config, for a client
    /// that reads the zlib stream.
    pub fn login_as(addr: SocketAddr, login: &SoupBinClientConfig, recv_buf: Option<u32>) -> Self {
        let deadline = Instant::now() + PATIENCE;
        let mut tcp = TcpConfig::new(addr);
        tcp.recv_buf = recv_buf.map(|bytes| NonZeroU32::new(bytes).expect("buffer size"));

        loop {
            let transport = MioTcp::connect(&tcp).expect("connect");
            let mut downstream = Self {
                client: SoupBinClient::start(transport, login.clone(), Instant::now())
                    .expect("login sent"),
                accepted: 0,
                heartbeats: 0,
            };
            match downstream.next_event(deadline) {
                SoupBinEvent::LoginAccepted { sequence, .. } => {
                    downstream.accepted = sequence;
                    return downstream;
                }
                SoupBinEvent::LoginRejected { reason: b'S' } => {
                    thread::sleep(Duration::from_millis(5));
                }
                other => panic!("login answered with {other:?}"),
            }
        }
    }

    /// Read until every message of `sequences` has arrived, in order, each
    /// with the payload `payload` gives it. Any other data fails.
    pub fn expect_messages(
        &mut self,
        sequences: impl IntoIterator<Item = u64>,
        payload: fn(u64) -> Vec<u8>,
    ) {
        let deadline = Instant::now() + PATIENCE;
        for expected in sequences {
            let (sequence, bytes) = self.next_message(deadline);
            assert_eq!(sequence, expected, "sequence");
            assert!(bytes == payload(expected), "payload of message {expected}");
        }
    }

    /// The next message, with Server Heartbeats counted on the way.
    pub fn next_message(&mut self, deadline: Instant) -> (u64, Vec<u8>) {
        loop {
            match self.client.poll(Instant::now()).expect("client poll") {
                Some(SoupBinMessage::Data(frame)) => {
                    return (frame.sequence(), frame.as_ref().to_vec());
                }
                Some(SoupBinMessage::Event(SoupBinEvent::HeartbeatReceived)) => {
                    self.heartbeats += 1;
                }
                Some(SoupBinMessage::Event(SoupBinEvent::HeartbeatSent)) => {}
                Some(SoupBinMessage::Event(event)) => panic!("{event:?} in place of a message"),
                None => wait(deadline),
            }
        }
    }

    /// The next event that is not a heartbeat; a message fails.
    pub fn next_event(&mut self, deadline: Instant) -> SoupBinEvent {
        loop {
            match self.client.poll(Instant::now()).expect("client poll") {
                Some(SoupBinMessage::Event(
                    SoupBinEvent::HeartbeatReceived | SoupBinEvent::HeartbeatSent,
                )) => {}
                Some(SoupBinMessage::Event(event)) => return event,
                Some(SoupBinMessage::Data(frame)) => {
                    panic!("message {} in place of an event", frame.sequence())
                }
                None => wait(deadline),
            }
        }
    }
}

fn wait(deadline: Instant) {
    assert!(Instant::now() < deadline, "timed out");
    thread::sleep(Duration::from_micros(200));
}
