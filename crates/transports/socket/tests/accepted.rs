//! Streams built from an accepted connection: `MioTcpListener` under a
//! `ReadySet`, `from_accepted` on both backends carrying bytes both ways, and
//! accept options read back from kernel.
#![cfg(any(feature = "mio", feature = "tokio"))]

use std::{
    io::{Read, Write},
    net::{Ipv4Addr, SocketAddr, TcpListener, TcpStream as StdTcpStream},
    time::Duration,
};

use socket2::SockRef;
use transport_core::TransportError;
use transport_socket::TcpAcceptConfig;

// bound on every blocking wait; a lost wakeup fails instead of hanging CI
const WAIT: Duration = Duration::from_secs(5);

fn loopback() -> SocketAddr {
    SocketAddr::from((Ipv4Addr::LOCALHOST, 0))
}

// blocking client with a read bound, so a missing reply fails the test
fn client(addr: SocketAddr) -> StdTcpStream {
    let sock = StdTcpStream::connect(addr).expect("connect client");
    sock.set_read_timeout(Some(WAIT)).expect("read timeout");
    sock
}

fn read_exact<const N: usize>(sock: &mut StdTcpStream) -> [u8; N] {
    let mut got = [0; N];
    sock.read_exact(&mut got).expect("client read");
    got
}

// accepted pair over a std listener, for cases that do not test the listener
fn accepted_pair() -> (StdTcpStream, StdTcpStream) {
    let listener = TcpListener::bind(loopback()).expect("bind listener");
    let client = client(listener.local_addr().expect("listener addr"));
    let (server, _) = listener.accept().expect("accept");
    (client, server)
}

#[cfg(feature = "mio")]
mod mio {
    use std::{
        mem::MaybeUninit,
        num::{NonZeroU32, NonZeroUsize},
        time::Instant,
    };

    use transport_core::{StreamRecv, StreamTrySend};
    use transport_socket::mio::{MioTcp, MioTcpListener, ReadySet, ReadyToken};

    use super::*;

    const LISTENER: ReadyToken = ReadyToken(0);
    const STREAM: ReadyToken = ReadyToken(1);

    // block until `token` is reported readable
    fn wait_readable(set: &mut ReadySet, token: ReadyToken) {
        let deadline = Instant::now() + WAIT;
        let mut ready = Vec::new();
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            assert!(!left.is_zero(), "{token:?} not readable within {WAIT:?}");
            set.wait(Some(left), &mut ready).expect("wait");
            if ready.iter().any(|r| r.token == token && r.readable) {
                return;
            }
        }
    }

    #[test]
    fn listener_is_a_ready_source() {
        let mut listener = MioTcpListener::bind(loopback()).expect("bind");
        let addr = listener.local_addr().expect("local addr");
        let mut set = ReadySet::new(NonZeroUsize::new(4).unwrap()).expect("ready set");
        set.register(&mut listener, LISTENER).expect("register");
        assert!(
            listener
                .accept()
                .expect("accept on idle listener")
                .is_none(),
            "idle listener returned a connection"
        );

        let first = client(addr);
        let second = client(addr);
        wait_readable(&mut set, LISTENER);

        // edge-triggered: both connections may sit behind one report
        let mut peers = Vec::new();
        let deadline = Instant::now() + WAIT;
        while peers.len() < 2 {
            assert!(Instant::now() < deadline, "accepted {} of 2", peers.len());
            if let Some((_, peer)) = listener.accept().expect("accept") {
                peers.push(peer);
            }
        }
        peers.sort_unstable();
        let mut want = [
            first.local_addr().expect("first addr"),
            second.local_addr().expect("second addr"),
        ];
        want.sort_unstable();
        assert_eq!(peers, want);
        assert!(listener.accept().expect("accept after drain").is_none());
    }

    #[test]
    fn mio_stream_from_accepted_connection() {
        let mut listener = MioTcpListener::bind(loopback()).expect("bind");
        let mut set = ReadySet::new(NonZeroUsize::new(4).unwrap()).expect("ready set");
        set.register(&mut listener, LISTENER).expect("register");
        let mut client = client(listener.local_addr().expect("local addr"));

        wait_readable(&mut set, LISTENER);
        let (sock, peer) = listener.accept().expect("accept").expect("pending");
        assert_eq!(peer, client.local_addr().expect("client addr"));
        let mut tcp = MioTcp::from_accepted(sock, &TcpAcceptConfig::default()).expect("wrap");
        set.register(&mut tcp, STREAM).expect("register stream");

        // non-blocking: empty read is `Ok(0)`, never a block
        let mut buf = [MaybeUninit::uninit(); 16];
        assert_eq!(tcp.recv_into(&mut buf).expect("idle recv"), 0);

        client.write_all(b"ping").expect("client write");
        wait_readable(&mut set, STREAM);
        let n = tcp.recv_into(&mut buf).expect("recv");
        // SAFETY: `recv_into` returned `n`, so `buf[..n]` is initialised.
        let got: Vec<u8> = buf[..n]
            .iter()
            .map(|b| unsafe { b.assume_init() })
            .collect();
        assert_eq!(got, b"ping");

        assert_eq!(tcp.try_send(b"pong").expect("try_send"), 4);
        assert_eq!(&read_exact::<4>(&mut client), b"pong");
    }

    #[test]
    fn accept_config_is_applied() {
        // control: an accepted socket nobody configured
        let (_peer, control) = accepted_pair();
        let default_recv = SockRef::from(&control)
            .recv_buffer_size()
            .expect("control SO_RCVBUF");

        let (_client, server) = accepted_pair();
        let mut cfg = TcpAcceptConfig::default();
        cfg.nodelay = true;
        cfg.recv_buf = NonZeroU32::new(16 * 1024);
        let tcp = MioTcp::from_accepted(server, &cfg).expect("wrap");

        let sock = SockRef::from(&tcp);
        assert!(sock.tcp_nodelay().expect("TCP_NODELAY"), "nodelay not set");
        let recv = sock.recv_buffer_size().expect("SO_RCVBUF");
        // Linux reports double the request; either way it left the default
        assert!(
            recv != default_recv && recv >= 16 * 1024,
            "SO_RCVBUF {recv}, default {default_recv}"
        );
    }

    #[test]
    fn accept_config_is_validated_before_any_option() {
        let (_client, server) = accepted_pair();
        let mut cfg = TcpAcceptConfig::default();
        // one past what setsockopt takes as C `int`
        cfg.recv_buf = NonZeroU32::new(i32::MAX.unsigned_abs() + 1);
        match MioTcp::from_accepted(server, &cfg) {
            Err(TransportError::InvalidConfig { field, .. }) => assert_eq!(field, "recv_buf"),
            other => panic!("got {other:?}, want InvalidConfig on recv_buf"),
        }
    }
}

#[cfg(feature = "tokio")]
mod tokio_backend {
    use std::mem::MaybeUninit;

    use tokio::time::timeout;
    use transport_core::{AsyncReady, StreamRecv, StreamSend};
    use transport_socket::tokio::TcpStream;

    use super::*;

    #[tokio::test]
    async fn tokio_stream_from_accepted_connection() {
        let (mut client, server) = accepted_pair();
        let mut cfg = TcpAcceptConfig::default();
        cfg.nodelay = true;
        let mut tcp = TcpStream::from_accepted(server, &cfg).expect("wrap");
        assert!(
            SockRef::from(&tcp).tcp_nodelay().expect("TCP_NODELAY"),
            "nodelay not set"
        );

        client.write_all(b"ping").expect("client write");
        timeout(WAIT, tcp.ready())
            .await
            .expect("ready after client write")
            .expect("ready ok");
        let mut buf = [MaybeUninit::uninit(); 16];
        let n = tcp.recv_into(&mut buf).expect("recv");
        // SAFETY: `recv_into` returned `n`, so `buf[..n]` is initialised.
        let got: Vec<u8> = buf[..n]
            .iter()
            .map(|b| unsafe { b.assume_init() })
            .collect();
        assert_eq!(got, b"ping");

        tcp.send_all(b"pong").await.expect("send_all");
        assert_eq!(&read_exact::<4>(&mut client), b"pong");
    }

    #[test]
    fn tokio_from_accepted_outside_runtime_is_unavailable() {
        let (_client, server) = accepted_pair();
        match TcpStream::from_accepted(server, &TcpAcceptConfig::default()) {
            Err(TransportError::Unavailable { backend, .. }) => assert_eq!(backend, "tokio"),
            other => panic!("got {other:?}, want Unavailable"),
        }
    }
}
