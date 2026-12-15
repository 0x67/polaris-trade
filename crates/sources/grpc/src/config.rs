//! Where a gRPC link connects, what it sends, and how much it holds.

#[cfg(feature = "listen")]
use std::net::SocketAddr;
use std::{fmt, num::NonZeroUsize, time::Duration};

const DEFAULT_QUEUE: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// Where a [`GrpcLink`](crate::GrpcLink) connects, what it sends with each
/// call, and how many messages it holds for the session.
///
/// `Debug` prints metadata names only, since the values can hold credentials.
#[derive(Clone, PartialEq, Eq)]
pub struct GrpcConfig {
    /// URL of the broker's `Feed` service, such as `http://10.0.0.5:50051`.
    /// An `https://` URL connects over TLS.
    pub endpoint: String,
    /// Metadata sent with every `Subscribe` call, as name and value, such as
    /// `authorization`.
    pub metadata: Vec<(String, String)>,
    /// PEM of the one root certificate an `https://` endpoint must chain to,
    /// in place of the platform root store. `None` trusts the platform roots.
    pub tls_root: Option<Vec<u8>>,
    /// Bound on each subscribe: the TCP connect and TLS handshake when there
    /// is no connection, and the broker's answer to the `Subscribe` call. A
    /// broker whose server holds the response headers back until its first
    /// message must send one within this bound.
    pub connect_timeout: Duration,
    /// Messages held between the call and the session's poll. While the queue
    /// is full the link stops reading the call, and HTTP/2 flow control
    /// stalls the broker.
    pub queue: NonZeroUsize,
}

impl GrpcConfig {
    /// `endpoint` with no metadata, the platform roots, a 5 s connect bound
    /// and room for 1024 messages.
    pub fn new(endpoint: impl Into<String>) -> Self {
        GrpcConfig {
            endpoint: endpoint.into(),
            metadata: Vec::new(),
            tls_root: None,
            connect_timeout: Duration::from_secs(5),
            queue: DEFAULT_QUEUE,
        }
    }
}

impl fmt::Debug for GrpcConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let names: Vec<&str> = self
            .metadata
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        f.debug_struct("GrpcConfig")
            .field("endpoint", &self.endpoint)
            .field("metadata", &names)
            .field("tls_root", &self.tls_root.is_some())
            .field("connect_timeout", &self.connect_timeout)
            .field("queue", &self.queue)
            .finish()
    }
}

#[cfg(feature = "listen")]
/// The certificate chain and key a listening link serves TLS with, both PEM.
#[derive(Clone, PartialEq, Eq)]
pub struct ListenTls {
    /// PEM certificate chain.
    pub cert_pem: Vec<u8>,
    /// PEM private key.
    pub key_pem: Vec<u8>,
}

#[cfg(feature = "listen")]
/// Where a [`GrpcAcceptLink`](crate::GrpcAcceptLink) listens for the broker's
/// `Publish` call, and how much it holds for the session.
///
/// `Debug` leaves the token and the key out.
#[derive(Clone, PartialEq, Eq)]
pub struct GrpcListenConfig {
    /// Address to listen on. An address off loopback needs `token`.
    pub bind: SocketAddr,
    /// The `authorization` metadata value every call must carry. `None` lets
    /// any call in, which only a loopback `bind` allows.
    pub token: Option<String>,
    /// Serve TLS with this certificate and key; `None` serves plaintext.
    pub tls: Option<ListenTls>,
    /// Messages held between the call and the session's poll. While the queue
    /// is full the link stops reading the call, and HTTP/2 flow control
    /// stalls the broker.
    pub queue: NonZeroUsize,
}

#[cfg(feature = "listen")]
impl GrpcListenConfig {
    /// Listen on `bind`, plaintext, with no token and room for 1024 messages.
    pub fn new(bind: SocketAddr) -> Self {
        GrpcListenConfig {
            bind,
            token: None,
            tls: None,
            queue: DEFAULT_QUEUE,
        }
    }
}

#[cfg(feature = "listen")]
impl fmt::Debug for GrpcListenConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GrpcListenConfig")
            .field("bind", &self.bind)
            .field("token", &self.token.is_some())
            .field("tls", &self.tls.is_some())
            .field("queue", &self.queue)
            .finish()
    }
}
