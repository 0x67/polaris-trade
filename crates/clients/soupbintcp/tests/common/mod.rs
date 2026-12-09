//! Local mock `SoupBinTCP` server and protocol case table shared by tests.
//!
//! Server runs one scripted connection on std thread with blocking socket, so
//! same script serves sync client (no runtime) and async client. For
//! `Compression::Zlib` server writes are zlib-framed (one `Compress` state per
//! connection, matching client's persistent inflate); client writes always
//! arrive plain.

use std::{
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream},
    num::NonZeroU32,
    thread::{self, JoinHandle},
    time::Duration,
};

use client_soupbintcp::{
    Compression, PacketType, SoupBinClientConfig, SoupBinEvent, SoupBinMessage,
    codec::{self, LoginAccepted, LoginRequest},
};
use flate2::{Compress, FlushCompress};

/// Streams the client of this build reads: zlib only with `compressed`.
pub fn streams() -> &'static [Compression] {
    if cfg!(feature = "compressed") {
        &[Compression::Plain, Compression::Zlib]
    } else {
        &[Compression::Plain]
    }
}

/// One server action.
pub enum Srv {
    /// Read login request and assert it equals [`login_request`].
    Login,
    /// Write packet bytes, zlib-framed on a zlib session.
    Write(Vec<u8>),
    /// Read exactly these bytes from client.
    Expect(Vec<u8>),
    /// Stay silent.
    Pause(Duration),
    /// Close connection now, before client does.
    Close,
}

/// Scripted server bound to loopback.
pub struct Server {
    /// Address client connects to.
    pub addr: SocketAddr,
    handle: JoinHandle<()>,
}

impl Server {
    /// Accept one connection and run `script` on it, writing the stream
    /// `compression` names. Unless script closes,
    /// server then waits for client to close, so it never resets connection
    /// with unread bytes.
    ///
    /// # Panics
    ///
    /// When bind fails.
    pub fn spawn(script: Vec<Srv>, compression: Compression) -> Self {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind listener");
        let addr = listener.local_addr().expect("listener addr");
        let handle = thread::spawn(move || {
            let (sock, _) = listener.accept().expect("accept");
            sock.set_read_timeout(Some(Duration::from_secs(5)))
                .expect("read timeout");
            run(MockConn::new(sock, compression), script);
        });
        Self { addr, handle }
    }

    /// Wait for script to finish.
    ///
    /// # Panics
    ///
    /// When script assertion failed, naming `case`.
    pub fn join(self, case: &str) {
        assert!(self.handle.join().is_ok(), "{case}: server script failed");
    }
}

struct MockConn {
    sock: TcpStream,
    // set on a zlib session
    encoder: Option<Compress>,
}

impl MockConn {
    fn new(sock: TcpStream, compression: Compression) -> Self {
        Self {
            sock,
            encoder: (compression == Compression::Zlib)
                .then(|| Compress::new(flate2::Compression::default(), true)),
        }
    }

    fn write(&mut self, plain: &[u8]) {
        let Some(encoder) = &mut self.encoder else {
            self.sock.write_all(plain).expect("write plain");
            return;
        };
        // compress_vec writes only into reserved capacity, never grows vec
        let mut out = Vec::with_capacity(plain.len() + 128);
        encoder
            .compress_vec(plain, &mut out, FlushCompress::Sync)
            .expect("zlib compress");
        self.sock.write_all(&out).expect("write compressed");
    }

    fn expect(&mut self, want: &[u8]) {
        let mut got = vec![0u8; want.len()];
        self.sock.read_exact(&mut got).expect("read client bytes");
        assert!(
            got == want,
            "client sent {} bytes differing from expected",
            want.len()
        );
    }

    // client closing ends script; reset or timeout also count as done
    fn await_close(&mut self) {
        let mut buf = [0u8; 4096];
        loop {
            match self.sock.read(&mut buf) {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    }
}

fn run(mut conn: MockConn, script: Vec<Srv>) {
    for op in script {
        match op {
            Srv::Login => conn.expect(&login_request()),
            Srv::Write(bytes) => conn.write(&bytes),
            Srv::Expect(bytes) => conn.expect(&bytes),
            Srv::Pause(d) => thread::sleep(d),
            Srv::Close => return,
        }
    }
    conn.await_close();
}

/// One logical packet, through the encoder the client uses.
///
/// # Panics
///
/// When `ty` is not a protocol type byte or payload does not fit `u16` length.
pub fn packet(ty: u8, payload: &[u8]) -> Vec<u8> {
    let ty = PacketType::try_from(ty).expect("protocol packet type");
    let mut out = Vec::with_capacity(3 + payload.len());
    codec::encode_packet(&mut out, ty, payload).expect("packet fits u16 length");
    out
}

/// `Login Accepted` for `session` (up to 10 bytes) and `sequence`.
pub fn login_accepted(session: &str, sequence: u64) -> Vec<u8> {
    let mut id = [b' '; 10];
    id[..session.len()].copy_from_slice(session.as_bytes());

    let mut out = Vec::new();
    codec::encode_login_accepted(
        &mut out,
        &LoginAccepted {
            session: id,
            sequence,
        },
    );
    out
}

/// Login request [`config`] produces.
pub fn login_request() -> Vec<u8> {
    let mut out = Vec::new();
    codec::encode_login_request(
        &mut out,
        &LoginRequest {
            username: "user01",
            password: "pass12345",
            requested_session: "sess001",
            requested_sequence: 1,
        },
    );
    out
}

/// Config every case starts from: quiet timers, small buffers.
pub fn config() -> SoupBinClientConfig {
    SoupBinClientConfig {
        username: "user01".into(),
        password: "pass12345".into(),
        requested_session: "sess001".into(),
        requested_sequence_number: 1,
        login_timeout: Duration::from_secs(2),
        heartbeat_interval: Duration::from_secs(10),
        heartbeat_timeout: Duration::from_secs(10),
        max_frame_size: 64 * 1024,
        decode_buf_capacity: 4096,
        compression: Compression::Plain,
    }
}

/// Message client yielded, owned so drivers compare it after borrow ends.
#[derive(Debug, PartialEq, Eq)]
pub enum Got {
    /// Sequenced data: bytes and sequence.
    Data(Vec<u8>, u64),
    /// Lifecycle event.
    Event(SoupBinEvent),
}

impl From<SoupBinMessage<'_>> for Got {
    fn from(msg: SoupBinMessage<'_>) -> Self {
        match msg {
            SoupBinMessage::Data(frame) => Self::Data(frame.as_ref().to_vec(), frame.sequence()),
            SoupBinMessage::Event(event) => Self::Event(event),
        }
    }
}

/// Login answer each driver expects.
pub enum LoginWant {
    /// Accepted with this session and next sequence.
    Accepted {
        /// Session id, unpadded.
        session: &'static str,
        /// Next sequence.
        sequence: u64,
    },
    /// Rejected with this reason code.
    Rejected(u8),
    /// No answer within `login_timeout`.
    TimedOut,
}

/// One client step.
pub enum Step {
    /// First step: login outcome.
    Login(LoginWant),
    /// Next message client yields.
    Next(Got),
    /// Send unsequenced payload.
    Send(Vec<u8>),
    /// Log out.
    Logout,
    /// Next call fails with end of session.
    Closed,
    /// Next call fails with peer closed.
    PeerClosed,
}

/// One protocol case run through both APIs.
pub struct Case {
    /// Case name for failures.
    pub name: &'static str,
    /// Client config.
    pub cfg: SoupBinClientConfig,
    /// Client `SO_SNDBUF`, to force partial writes.
    pub send_buf: Option<NonZeroU32>,
    /// Server script.
    pub server: Vec<Srv>,
    /// Client steps, in order.
    pub client: Vec<Step>,
}

fn case(name: &'static str, server: Vec<Srv>, client: Vec<Step>) -> Case {
    Case {
        name,
        cfg: config(),
        send_buf: None,
        server,
        client,
    }
}

const ACCEPTED: Step = Step::Login(LoginWant::Accepted {
    session: "sess001",
    sequence: 1,
});

/// Protocol table for a server that writes `compression`: every case runs
/// through sync `poll` and async API.
pub fn cases(compression: Compression) -> Vec<Case> {
    let mut cases = plain_cases();
    for case in &mut cases {
        case.cfg.compression = compression;
    }
    cases
}

#[expect(clippy::too_many_lines, reason = "one literal row per protocol case")]
fn plain_cases() -> Vec<Case> {
    let big: Vec<Vec<u8>> = (0..12u8).map(|i| vec![i; 60_000]).collect();
    let big_wire: Vec<u8> = big.iter().flat_map(|p| packet(b'U', p)).collect();
    // ~64 KiB, one write: on a zlib stream one read inflates past `decode_buf_capacity`;
    // size leaves inflate output pending after staging empties
    let burst: Vec<Vec<u8>> = (0..64u8).map(|i| vec![i; 1000]).collect();
    let burst_wire: Vec<u8> = burst.iter().flat_map(|p| packet(b'S', p)).collect();
    vec![
        case(
            "login accepted after early server heartbeat",
            vec![
                Srv::Login,
                Srv::Write(packet(b'H', &[])),
                Srv::Write(login_accepted("sess001", 5)),
            ],
            vec![Step::Login(LoginWant::Accepted {
                session: "sess001",
                sequence: 5,
            })],
        ),
        case(
            "login rejected",
            vec![Srv::Login, Srv::Write(packet(b'J', b"A"))],
            vec![Step::Login(LoginWant::Rejected(b'A')), Step::Closed],
        ),
        Case {
            cfg: SoupBinClientConfig {
                login_timeout: Duration::from_millis(100),
                ..config()
            },
            ..case(
                "login timeout",
                vec![Srv::Login, Srv::Pause(Duration::from_millis(400))],
                vec![Step::Login(LoginWant::TimedOut)],
            )
        },
        case(
            "sequenced messages in order, debug dropped",
            vec![
                Srv::Login,
                Srv::Write(login_accepted("sess001", 7)),
                Srv::Write(packet(b'S', b"a")),
                Srv::Write(packet(b'+', b"debug")),
                Srv::Write(packet(b'S', b"b")),
                Srv::Write(packet(b'S', b"c")),
            ],
            vec![
                Step::Login(LoginWant::Accepted {
                    session: "sess001",
                    sequence: 7,
                }),
                Step::Next(Got::Data(b"a".to_vec(), 7)),
                Step::Next(Got::Data(b"b".to_vec(), 8)),
                Step::Next(Got::Data(b"c".to_vec(), 9)),
            ],
        ),
        case(
            "burst past decode buffer in one write",
            // logout keeps server reading, so a stalled client fails on its
            // read timeout instead of being woken by server close
            vec![
                Srv::Login,
                Srv::Write(login_accepted("sess001", 1)),
                Srv::Write(burst_wire),
                Srv::Expect(packet(b'O', &[])),
            ],
            [ACCEPTED]
                .into_iter()
                .chain(
                    burst
                        .into_iter()
                        .zip(1..)
                        .map(|(payload, seq)| Step::Next(Got::Data(payload, seq))),
                )
                .chain([Step::Logout, Step::Closed])
                .collect(),
        ),
        Case {
            cfg: SoupBinClientConfig {
                heartbeat_interval: Duration::from_millis(100),
                ..config()
            },
            ..case(
                "idle heartbeat both ways",
                vec![
                    Srv::Login,
                    Srv::Write(login_accepted("sess001", 1)),
                    Srv::Write(packet(b'H', &[])),
                    Srv::Expect(packet(b'R', &[])),
                ],
                vec![
                    ACCEPTED,
                    Step::Next(Got::Event(SoupBinEvent::HeartbeatReceived)),
                    Step::Next(Got::Event(SoupBinEvent::HeartbeatSent)),
                ],
            )
        },
        Case {
            cfg: SoupBinClientConfig {
                heartbeat_timeout: Duration::from_millis(100),
                ..config()
            },
            ..case(
                "heartbeat timeout",
                vec![
                    Srv::Login,
                    Srv::Write(login_accepted("sess001", 1)),
                    Srv::Pause(Duration::from_millis(400)),
                ],
                vec![
                    ACCEPTED,
                    Step::Next(Got::Event(SoupBinEvent::HeartbeatTimeout)),
                    Step::Closed,
                ],
            )
        },
        Case {
            send_buf: NonZeroU32::new(4096),
            ..case(
                "partial writes resumed byte-exact",
                vec![
                    Srv::Login,
                    Srv::Write(login_accepted("sess001", 1)),
                    Srv::Pause(Duration::from_millis(200)),
                    Srv::Expect(big_wire),
                    Srv::Write(packet(b'S', b"done")),
                ],
                [ACCEPTED]
                    .into_iter()
                    .chain(big.into_iter().map(Step::Send))
                    .chain([Step::Next(Got::Data(b"done".to_vec(), 1))])
                    .collect(),
            )
        },
        case(
            "logout",
            vec![
                Srv::Login,
                Srv::Write(login_accepted("sess001", 1)),
                Srv::Expect(packet(b'O', &[])),
            ],
            vec![ACCEPTED, Step::Logout, Step::Closed],
        ),
        case(
            "end of session",
            vec![
                Srv::Login,
                Srv::Write(login_accepted("sess001", 1)),
                Srv::Write(packet(b'S', b"last")),
                Srv::Write(packet(b'Z', &[])),
            ],
            vec![
                ACCEPTED,
                Step::Next(Got::Data(b"last".to_vec(), 1)),
                Step::Next(Got::Event(SoupBinEvent::EndOfSession)),
                Step::Closed,
            ],
        ),
        case(
            "peer close",
            vec![
                Srv::Login,
                Srv::Write(login_accepted("sess001", 1)),
                Srv::Close,
            ],
            vec![ACCEPTED, Step::PeerClosed],
        ),
    ]
}
