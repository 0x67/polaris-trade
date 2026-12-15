//! A scripted `Feed` server on a loopback port, for tests of [`GrpcLink`] and
//! of what runs it, and a scripted broker that dials a [`GrpcAcceptLink`].
//!
//! [`GrpcLink`]: crate::GrpcLink
//! [`GrpcAcceptLink`]: crate::GrpcAcceptLink

mod broker;

use std::{
    collections::VecDeque,
    io,
    net::{Ipv4Addr, TcpListener},
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

pub use broker::{Dial, dial_in};
use source_sequenced::{
    testing::{Script, SubscribeLog},
    v1::{
        FeedMessage, SubscribeRequest,
        feed_server::{Feed, FeedServer},
    },
};
use tokio::sync::{mpsc, oneshot};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request, Response, Status, Streaming,
    metadata::MetadataMap,
    transport::{Identity, Server, ServerTlsConfig, server::TcpIncoming},
};

use crate::{config::ListenTls, link::JoinOnDrop};

/// A `Feed` server on `127.0.0.1` that meets each `Subscribe` call with the
/// next [`Script`]. `Serve` sends its messages, then ends the call when
/// `then_fail` is set and otherwise keeps it open and silent. `Refuse`, or no
/// script left, answers `UNAVAILABLE`. `Publish` is not served.
///
/// Dropping the server stops it and closes every call.
pub struct ScriptedServer {
    endpoint: String,
    tls_root: Option<Vec<u8>>,
    state: Arc<State>,
    // dropping the sender stops the server thread, which `_thread` then joins
    _stop: oneshot::Sender<()>,
    _thread: JoinOnDrop,
}

struct State {
    scripts: Mutex<VecDeque<Script>>,
    log: SubscribeLog,
    metadata: Mutex<Vec<MetadataMap>>,
    sent: AtomicUsize,
    open: AtomicUsize,
}

impl ScriptedServer {
    /// Bind an ephemeral loopback port and serve `scripts`, one per call.
    ///
    /// # Errors
    ///
    /// When the port, the runtime or the server thread cannot be set up.
    pub fn start(scripts: Vec<Script>) -> io::Result<Self> {
        Self::spawn(scripts, None)
    }

    /// As [`ScriptedServer::start`], over TLS with a self-signed certificate
    /// for `127.0.0.1`. [`ScriptedServer::tls_root`] is the certificate a
    /// client must trust.
    ///
    /// # Errors
    ///
    /// When the certificate, the port, the runtime or the server thread
    /// cannot be set up.
    pub fn start_tls(scripts: Vec<Script>) -> io::Result<Self> {
        let tls = loopback_tls()?;
        let identity = Identity::from_pem(&tls.cert_pem, &tls.key_pem);
        Self::spawn(scripts, Some((identity, tls.cert_pem)))
    }

    fn spawn(scripts: Vec<Script>, tls: Option<(Identity, Vec<u8>)>) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))?;
        listener.set_nonblocking(true)?;
        let port = listener.local_addr()?.port();
        let (endpoint, builder, tls_root) = match tls {
            Some((identity, root)) => (
                format!("https://127.0.0.1:{port}"),
                Server::builder()
                    .tls_config(ServerTlsConfig::new().identity(identity))
                    .map_err(io::Error::other)?,
                Some(root),
            ),
            None => (format!("http://127.0.0.1:{port}"), Server::builder(), None),
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let incoming = {
            let _entered = runtime.enter();
            TcpIncoming::from(tokio::net::TcpListener::from_std(listener)?)
        };

        let state = Arc::new(State {
            scripts: Mutex::new(scripts.into()),
            log: SubscribeLog::default(),
            metadata: Mutex::default(),
            sent: AtomicUsize::new(0),
            open: AtomicUsize::new(0),
        });
        let service = FeedServer::new(Scripted(Arc::clone(&state)));
        let (stop, stopped) = oneshot::channel::<()>();
        let thread = thread::Builder::new()
            .name("scripted-feed-server".into())
            .spawn(move || {
                // dropping the runtime after the stop closes every connection
                runtime.block_on(async {
                    tokio::spawn(builder.serve_with_incoming(service, incoming));
                    let _ = stopped.await;
                });
            })?;

        Ok(ScriptedServer {
            endpoint,
            tls_root,
            state,
            _stop: stop,
            _thread: JoinOnDrop(Some(thread)),
        })
    }

    /// The URL a [`GrpcConfig`](crate::GrpcConfig) connects to.
    pub fn endpoint(&self) -> &str {
        &self.endpoint
    }

    /// The certificate a client must trust, for a server from
    /// [`ScriptedServer::start_tls`].
    pub fn tls_root(&self) -> Option<&[u8]> {
        self.tls_root.as_deref()
    }

    /// The metadata of every call the server accepted, in order.
    pub fn metadata(&self) -> Vec<MetadataMap> {
        self.state
            .metadata
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The cursors of every call the server accepted.
    pub fn log(&self) -> SubscribeLog {
        self.state.log.clone()
    }

    /// Messages handed to tonic so far, over every call. It stops growing
    /// while HTTP/2 flow control holds the server back.
    pub fn sent(&self) -> usize {
        self.state.sent.load(Ordering::SeqCst)
    }

    /// Calls accepted and not yet closed: a call closes when its script
    /// ends it or when the client goes away.
    pub fn open_calls(&self) -> usize {
        self.state.open.load(Ordering::SeqCst)
    }
}

struct Scripted(Arc<State>);

#[tonic::async_trait]
impl Feed for Scripted {
    type SubscribeStream = ReceiverStream<Result<FeedMessage, Status>>;
    type PublishStream = ReceiverStream<Result<SubscribeRequest, Status>>;

    async fn subscribe(
        &self,
        request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        let script = self
            .0
            .scripts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .pop_front();
        let Some(Script::Serve {
            messages,
            then_fail,
        }) = script
        else {
            return Err(Status::unavailable("the script refuses this call"));
        };

        self.0
            .metadata
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(request.metadata().clone());
        self.0.log.record(request.into_inner().cursors);
        self.0.open.fetch_add(1, Ordering::SeqCst);
        // one slot, so `sent` follows what tonic has taken
        let (tx, rx) = mpsc::channel(1);
        tokio::spawn(play(Arc::clone(&self.0), messages, then_fail, tx));
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    async fn publish(
        &self,
        _request: Request<Streaming<FeedMessage>>,
    ) -> Result<Response<Self::PublishStream>, Status> {
        Err(Status::unimplemented(
            "the scripted server serves Subscribe only",
        ))
    }
}

/// Send one call's messages, then end the call or hold it open until the
/// client goes away.
async fn play(
    state: Arc<State>,
    messages: Vec<FeedMessage>,
    then_fail: bool,
    tx: mpsc::Sender<Result<FeedMessage, Status>>,
) {
    for message in messages {
        if tx.send(Ok(message)).await.is_err() {
            break;
        }
        state.sent.fetch_add(1, Ordering::SeqCst);
    }
    if !then_fail {
        tx.closed().await;
    }
    state.open.fetch_sub(1, Ordering::SeqCst);
}

/// A fresh self-signed certificate for `127.0.0.1` and its key. The
/// certificate is also the root a client must trust. It names the address the
/// test servers listen on, not `localhost`, which a client resolves to `::1`
/// first.
///
/// # Errors
///
/// When the certificate cannot be generated.
pub fn loopback_tls() -> io::Result<ListenTls> {
    let cert = rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_owned()])
        .map_err(io::Error::other)?;
    Ok(ListenTls {
        cert_pem: cert.cert.pem().into_bytes(),
        key_pem: cert.signing_key.serialize_pem().into_bytes(),
    })
}
