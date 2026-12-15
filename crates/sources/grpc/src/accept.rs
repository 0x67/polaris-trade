//! [`GrpcAcceptLink`]: the broker's `Feed/Publish` call, served on a thread of
//! its own and read through the bounded queue.

use std::{
    net::{SocketAddr, TcpListener},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    thread,
};

use source_sequenced::{
    LinkError, SequencedLink,
    v1::{
        Cursor, FeedMessage, SubscribeRequest,
        feed_server::{Feed, FeedServer},
    },
};
use tokio::{
    runtime,
    sync::{mpsc, oneshot},
    task::AbortHandle,
};
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Request, Response, Status, Streaming,
    transport::{Identity, Server, ServerTlsConfig, server::TcpIncoming},
};

use crate::{
    config::GrpcListenConfig,
    error::GrpcError,
    inbox::{Delivery, Inbox, forward},
    link::JoinOnDrop,
};

/// The call the link is reading.
struct OpenCall {
    generation: u64,
    /// The call's response stream. It carried the cursors on accept; an
    /// `ABORTED` status on it ends the call.
    replies: mpsc::Sender<Result<SubscribeRequest, Status>>,
    reader: AbortHandle,
}

/// What the link and the server thread share.
#[derive(Default)]
struct Shared {
    generation: u64,
    cursors: Vec<Cursor>,
    /// A subscribe that no call has taken yet. Only then is a call accepted,
    /// so every call starts from the cursors of the latest subscribe.
    waiting: bool,
    open: Option<OpenCall>,
}

fn lock(shared: &Mutex<Shared>) -> MutexGuard<'_, Shared> {
    shared.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The polaris feed contract over a `Feed/Publish` call that the broker
/// opens, as the link of a [`SequencedSource`](source_sequenced::SequencedSource),
/// for a broker that cannot accept an inbound connection.
///
/// A thread named `polaris-grpc-feed` serves the call. One call is read at a
/// time; it is accepted only after a subscribe, and its first response
/// message is a `SubscribeRequest` with that subscribe's cursors. A later
/// subscribe ends the open call with `ABORTED`, and the broker calls again for
/// the new cursors; messages the ended call left in the queue never reach a
/// poll. `subscribe` never fails: with no call open it waits for the broker,
/// and the source's reconnect schedule only decides when to log.
///
/// Dropping the link stops the server and joins the thread.
pub struct GrpcAcceptLink {
    shared: Arc<Mutex<Shared>>,
    local_addr: SocketAddr,
    inbox: Inbox,
    generation: u64,
    // dropping the sender stops the server; `_thread` then joins its thread
    _stop: oneshot::Sender<()>,
    _thread: JoinOnDrop,
}

impl GrpcAcceptLink {
    /// Listen on `config.bind` and start the thread that serves the broker's
    /// call.
    ///
    /// # Errors
    ///
    /// [`GrpcError::OpenBind`] for an address off loopback with no token,
    /// [`GrpcError::Bind`] when the socket cannot be opened,
    /// [`GrpcError::Tls`] when the certificate or key does not load, and
    /// [`GrpcError::Spawn`] when the thread cannot start.
    pub fn bind(config: GrpcListenConfig) -> Result<Self, GrpcError> {
        if config.token.is_none() && !config.bind.ip().is_loopback() {
            return Err(GrpcError::OpenBind(config.bind));
        }
        let listener = TcpListener::bind(config.bind).map_err(GrpcError::Bind)?;
        listener.set_nonblocking(true).map_err(GrpcError::Bind)?;
        let local_addr = listener.local_addr().map_err(GrpcError::Bind)?;
        let server = match &config.tls {
            Some(tls) => Server::builder()
                .tls_config(
                    ServerTlsConfig::new()
                        .identity(Identity::from_pem(&tls.cert_pem, &tls.key_pem)),
                )
                .map_err(GrpcError::Tls)?,
            None => Server::builder(),
        };

        let (deliver, deliveries) = mpsc::channel(config.queue.get());
        let shared = Arc::new(Mutex::new(Shared::default()));
        let service = FeedServer::new(Publish {
            shared: Arc::clone(&shared),
            token: config.token,
            deliver,
        });
        let (stop, stopped) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("polaris-grpc-feed".into())
            .spawn(move || serve(server, service, listener, stopped))
            .map_err(GrpcError::Spawn)?;
        tracing::info!(%local_addr, "listening for the broker's feed call");

        Ok(GrpcAcceptLink {
            shared,
            local_addr,
            inbox: Inbox::new(deliveries),
            generation: 0,
            _stop: stop,
            _thread: JoinOnDrop(Some(thread)),
        })
    }

    /// The address the link listens on, with the port the system chose for
    /// port 0.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }
}

impl SequencedLink for GrpcAcceptLink {
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError> {
        let mut shared = lock(&self.shared);
        shared.generation += 1;
        shared.cursors = cursors.to_vec();
        shared.waiting = true;
        if let Some(call) = shared.open.take() {
            call.reader.abort();
            // best effort: the call ends when `replies` drops either way, and
            // ABORTED tells the broker to call again
            let _ = call.replies.try_send(Err(Status::aborted(
                "polaris asks for a new position; call again",
            )));
        }
        self.generation = shared.generation;
        self.inbox.clear();
        Ok(())
    }

    #[inline]
    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError> {
        self.inbox.poll(self.generation, out, max)
    }
}

/// Serve until the link drops its stop sender, then close every call.
fn serve(
    server: Server,
    service: FeedServer<Publish>,
    listener: TcpListener,
    stopped: oneshot::Receiver<()>,
) {
    let runtime = match runtime::Builder::new_current_thread().enable_all().build() {
        Ok(runtime) => runtime,
        Err(err) => {
            tracing::error!(%err, "cannot start the gRPC feed runtime");
            return;
        }
    };
    runtime.block_on(async {
        let listener = match tokio::net::TcpListener::from_std(listener) {
            Ok(listener) => listener,
            Err(err) => {
                tracing::error!(%err, "cannot listen for the broker's feed call");
                return;
            }
        };
        tokio::spawn(async move {
            let incoming = TcpIncoming::from(listener);
            if let Err(err) = server.serve_with_incoming(service, incoming).await {
                tracing::error!(%err, "the gRPC feed server stopped");
            }
        });
        let _ = stopped.await;
    });
    // an open call must not hold the thread
    runtime.shutdown_background();
}

/// The `Feed` service of a listening link: `Publish` only.
struct Publish {
    shared: Arc<Mutex<Shared>>,
    token: Option<String>,
    deliver: mpsc::Sender<Delivery>,
}

/// Equal without an early exit, so the time taken says nothing about how
/// much of a guessed token was right.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[tonic::async_trait]
impl Feed for Publish {
    type SubscribeStream = ReceiverStream<Result<FeedMessage, Status>>;
    type PublishStream = ReceiverStream<Result<SubscribeRequest, Status>>;

    async fn subscribe(
        &self,
        _request: Request<SubscribeRequest>,
    ) -> Result<Response<Self::SubscribeStream>, Status> {
        Err(Status::unimplemented("this feed listens for Publish calls"))
    }

    async fn publish(
        &self,
        request: Request<Streaming<FeedMessage>>,
    ) -> Result<Response<Self::PublishStream>, Status> {
        if let Some(token) = &self.token {
            let sent = request.metadata().get("authorization");
            if !sent.is_some_and(|sent| same(sent.as_bytes(), token.as_bytes())) {
                tracing::warn!("feed call refused: wrong or missing token");
                return Err(Status::unauthenticated("wrong or missing token"));
            }
        }

        let mut shared = lock(&self.shared);
        if shared.open.is_some() {
            tracing::warn!("feed call refused: another call is open");
            return Err(Status::already_exists("a Publish call is already open"));
        }
        if !shared.waiting {
            return Err(Status::unavailable(
                "no subscription is waiting; call again",
            ));
        }
        // room for the cursors now and the status that may end the call later
        let (replies, responses) = mpsc::channel(2);
        let first = SubscribeRequest {
            cursors: shared.cursors.clone(),
        };
        if replies.try_send(Ok(first)).is_err() {
            return Err(Status::internal("cannot queue the cursors"));
        }
        let generation = shared.generation;
        let reader = tokio::spawn(read(
            Arc::clone(&self.shared),
            request.into_inner(),
            generation,
            self.deliver.clone(),
        ));
        shared.waiting = false;
        shared.open = Some(OpenCall {
            generation,
            replies,
            reader: reader.abort_handle(),
        });
        tracing::info!(generation, "feed call accepted");
        Ok(Response::new(ReceiverStream::new(responses)))
    }
}

/// Queue the call's messages, then free the slot for the broker's next call.
async fn read(
    shared: Arc<Mutex<Shared>>,
    call: Streaming<FeedMessage>,
    generation: u64,
    deliver: mpsc::Sender<Delivery>,
) {
    forward(call, generation, deliver).await;
    let mut shared = lock(&shared);
    if shared
        .open
        .as_ref()
        .is_some_and(|call| call.generation == generation)
    {
        shared.open = None;
    }
}
