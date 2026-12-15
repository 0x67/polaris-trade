//! A local scripted WebSocket server, for tests of the sources in this crate
//! and of what runs them. It accepts a fixed number of connections on
//! `127.0.0.1:0`, plain or over TLS with a self-signed certificate, and runs
//! one script per connection on its own thread.

#[cfg(feature = "sequenced")]
mod feed;

use std::{
    io::{Read, Write},
    net::TcpListener,
    sync::Arc,
    thread::{self, JoinHandle},
};

#[cfg(feature = "sequenced")]
pub use feed::feed_server;
use md_pipeline::StreamId;
use tungstenite::{
    Message, WebSocket,
    handshake::server::{Callback, ErrorResponse, Request, Response},
    http::{HeaderMap, HeaderValue, StatusCode, header::SEC_WEBSOCKET_PROTOCOL},
};

use crate::{ChannelConfig, ClientMessage, Connect, ConnectPlan, WebSocketConfig};

trait Stream: Read + Write + Send {}
impl<T: Read + Write + Send> Stream for T {}

/// Server side of one accepted connection, with the upgrade request's path
/// and headers.
pub struct Conn {
    ws: WebSocket<Box<dyn Stream>>,
    path: String,
    headers: HeaderMap,
}

impl Conn {
    /// Path and query of the upgrade request, such as `/feed?n=2`.
    #[must_use]
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Read the next message.
    ///
    /// # Panics
    ///
    /// When the read fails.
    pub fn read(&mut self) -> Message {
        self.ws.read().expect("server read")
    }

    /// Read the next message, or `None` once the client is gone.
    pub fn try_read(&mut self) -> Option<Message> {
        self.ws.read().ok()
    }

    /// Value of a header on the upgrade request.
    ///
    /// # Panics
    ///
    /// When the value is not ASCII.
    pub fn header(&self, name: &str) -> Option<String> {
        self.headers
            .get(name)
            .map(|value| value.to_str().expect("ascii header").to_string())
    }

    /// Send a text message.
    ///
    /// # Panics
    ///
    /// When the send fails.
    pub fn send_text(&mut self, text: &str) {
        self.ws.send(Message::text(text)).expect("server send");
    }

    /// Send a binary message.
    ///
    /// # Panics
    ///
    /// When the send fails.
    pub fn send_binary(&mut self, bytes: &[u8]) {
        self.ws
            .send(Message::binary(bytes.to_vec()))
            .expect("server send");
    }

    /// Write bytes below the WebSocket layer, to split or shape frames.
    ///
    /// # Panics
    ///
    /// When the write fails.
    pub fn write_raw(&mut self, bytes: &[u8]) {
        let stream = self.ws.get_mut();
        stream.write_all(bytes).expect("raw write");
        stream.flush().expect("raw flush");
    }

    /// Send a close frame and read until the client's reply ends the
    /// connection. True when the close handshake completed.
    ///
    /// # Panics
    ///
    /// When the close frame cannot be sent.
    pub fn close_and_wait(&mut self) -> bool {
        self.ws.close(None).expect("server close");
        loop {
            match self.ws.read() {
                Ok(_) => {}
                Err(tungstenite::Error::ConnectionClosed) => return true,
                Err(_) => return false,
            }
        }
    }

    /// Read until the client goes away.
    pub fn hold(&mut self) {
        while self.ws.read().is_ok() {}
    }
}

/// Keeps the upgrade request's path and headers for the script to check and
/// selects the first subprotocol the client offers, or turns the upgrade down
/// with `503 Service Unavailable`.
struct Upgrade<'a> {
    path: &'a mut String,
    headers: &'a mut HeaderMap,
    refuse: bool,
}

impl Callback for Upgrade<'_> {
    fn on_request(
        self,
        request: &Request,
        mut response: Response,
    ) -> Result<Response, ErrorResponse> {
        if self.refuse {
            let mut refusal = ErrorResponse::new(None);
            *refusal.status_mut() = StatusCode::SERVICE_UNAVAILABLE;
            return Err(refusal);
        }
        if let Some(path) = request.uri().path_and_query() {
            *self.path = path.to_string();
        }
        request.headers().clone_into(self.headers);
        // a client that offers subprotocols fails the handshake unless the
        // response selects one of them
        if let Some(offered) = request.headers().get(SEC_WEBSOCKET_PROTOCOL)
            && let Ok(list) = offered.to_str()
            && let Some(first) = list.split(',').map(str::trim).next()
            && let Ok(selected) = HeaderValue::from_str(first)
        {
            response
                .headers_mut()
                .insert(SEC_WEBSOCKET_PROTOCOL, selected);
        }
        Ok(response)
    }
}

/// Unmasked server text frame with a payload under 126 bytes.
///
/// # Panics
///
/// When the payload is 126 bytes or longer.
pub fn text_frame(payload: &[u8]) -> Vec<u8> {
    let len = u8::try_from(payload.len()).expect("short payload");
    assert!(len < 126);
    let mut frame = vec![0x81, len];
    frame.extend_from_slice(payload);
    frame
}

/// A running server and how a client reaches it.
pub struct Server<T> {
    url: String,
    tls: Option<Arc<rustls::ClientConfig>>,
    handle: JoinHandle<Vec<T>>,
}

impl<T: Send + 'static> Server<T> {
    /// Accept `conns` connections in turn and run `script(index, conn)` for
    /// each on its own thread. The listener closes right after the last
    /// accept, so a client that reconnects after it is refused.
    ///
    /// # Panics
    ///
    /// When the listener or the certificate cannot be set up.
    pub fn start(
        tls: bool,
        conns: usize,
        script: impl Fn(usize, &mut Conn) -> T + Send + Sync + 'static,
    ) -> Self {
        Self::start_refusing(tls, conns, |_| false, script)
    }

    /// As [`Server::start`], but connection `index` is turned down at the
    /// upgrade when `refuse(index)` holds, and runs no script.
    ///
    /// # Panics
    ///
    /// When the listener or the certificate cannot be set up.
    pub fn start_refusing(
        tls: bool,
        conns: usize,
        refuse: impl Fn(usize) -> bool + Send + 'static,
        script: impl Fn(usize, &mut Conn) -> T + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let port = listener.local_addr().expect("addr").port();
        // Named by the listener's address, not `localhost`: a client resolves
        // that to `::1` first, and on Windows each refused connect there costs
        // about two seconds.
        let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()])
            .expect("self-signed cert");
        let cert_der = cert.cert.der().clone();
        let mut roots = rustls::RootCertStore::empty();
        roots.add(cert_der.clone()).expect("trust cert");
        let client = rustls::ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server_cfg = Arc::new(
            rustls::ServerConfig::builder()
                .with_no_client_auth()
                .with_single_cert(
                    vec![cert_der],
                    rustls::pki_types::PrivateKeyDer::try_from(cert.signing_key.serialize_der())
                        .expect("key"),
                )
                .expect("server tls config"),
        );
        let handle = thread::spawn(move || {
            let script = Arc::new(script);
            let mut listener = Some(listener);
            let mut scripts = Vec::new();
            for index in 0..conns {
                let (tcp, _) = listener
                    .as_ref()
                    .expect("listener")
                    .accept()
                    .expect("accept");
                if index + 1 == conns {
                    listener = None;
                }
                let stream: Box<dyn Stream> = if tls {
                    let conn = rustls::ServerConnection::new(server_cfg.clone()).expect("tls conn");
                    Box::new(rustls::StreamOwned::new(conn, tcp))
                } else {
                    Box::new(tcp)
                };
                let script = script.clone();
                let refuse = refuse(index);
                scripts.push(thread::spawn(move || {
                    let mut path = String::new();
                    let mut headers = HeaderMap::new();
                    let upgrade = Upgrade {
                        path: &mut path,
                        headers: &mut headers,
                        refuse,
                    };
                    let upgraded = tungstenite::accept_hdr(stream, upgrade);
                    if refuse {
                        return None;
                    }
                    let mut conn = Conn {
                        ws: upgraded.expect("server upgrade"),
                        path,
                        headers,
                    };
                    Some(script(index, &mut conn))
                }));
            }
            scripts
                .into_iter()
                .filter_map(|script| script.join().expect("script thread"))
                .collect()
        });
        let (url, tls) = if tls {
            (format!("wss://127.0.0.1:{port}/"), Some(Arc::new(client)))
        } else {
            (format!("ws://127.0.0.1:{port}/"), None)
        };
        Server { url, tls, handle }
    }

    /// The URL a client connects to, ending in `/`, such as
    /// `ws://127.0.0.1:41234/`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// One channel on stream 0 that gives up on the first lost connection.
    #[must_use]
    pub fn config(&self, subscribe: &[ClientMessage]) -> WebSocketConfig {
        let mut config = WebSocketConfig::new(vec![self.channel(StreamId(0), subscribe)]);
        config.tls.clone_from(&self.tls);
        config.reconnect_attempts = Some(0);
        config
    }

    /// A channel to this server for `stream`.
    #[must_use]
    pub fn channel(&self, stream: StreamId, subscribe: &[ClientMessage]) -> ChannelConfig {
        ChannelConfig {
            stream,
            connect: Connect::Fixed(ConnectPlan {
                url: self.url.clone(),
                headers: Vec::new(),
                subscribe: subscribe.to_vec(),
            }),
            keepalive: None,
        }
    }

    /// Results of every script that ran, once the last one returned.
    ///
    /// # Panics
    ///
    /// When a script panicked.
    pub fn join(self) -> Vec<T> {
        self.handle.join().expect("server thread")
    }
}
