//! [`GrpcLink`]: the `Feed/Subscribe` call, run on a thread of its own and
//! read through a bounded queue.

use std::{sync::mpsc as std_mpsc, thread, time::Duration};

use source_sequenced::{
    LinkError, SequencedLink,
    v1::{Cursor, FeedMessage, SubscribeRequest, feed_client::FeedClient},
};
use tokio::{runtime, sync::mpsc, task::JoinHandle};
use tonic::{
    Request,
    metadata::{AsciiMetadataKey, AsciiMetadataValue, MetadataMap},
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

use crate::{
    config::GrpcConfig,
    error::GrpcError,
    inbox::{Delivery, Inbox, forward, stopped},
};

/// A subscribe handed to the feed thread.
struct Subscribe {
    generation: u64,
    cursors: Vec<Cursor>,
}

/// The polaris feed contract over the `polaris.feed.v1.Feed/Subscribe` call,
/// as the link of a [`SequencedSource`](source_sequenced::SequencedSource).
///
/// A thread named `polaris-grpc-feed` runs the call. `subscribe` drops the
/// current call and blocks until the broker answers the new one, so a refused
/// call is a failed subscribe; it waits at most `connect_timeout`. `poll`
/// never blocks: it takes the messages the thread has queued and skips those
/// left from a call that a later subscribe replaced. A call that ends or
/// fails reaches `poll` as a [`LinkError`] after the messages before it.
///
/// Dropping the link ends the call and joins the thread, also inside a
/// host's tokio runtime.
pub struct GrpcLink {
    // the channels drop before `_thread`, which joins the feed thread they end
    subscribes: mpsc::UnboundedSender<Subscribe>,
    opened: std_mpsc::Receiver<Result<(), LinkError>>,
    inbox: Inbox,
    generation: u64,
    _thread: JoinOnDrop,
}

/// Joins a thread on drop.
pub(crate) struct JoinOnDrop(pub(crate) Option<thread::JoinHandle<()>>);

impl Drop for JoinOnDrop {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take()
            && handle.join().is_err()
        {
            tracing::error!("a gRPC source thread panicked");
        }
    }
}

impl GrpcLink {
    /// Start the feed thread for `config.endpoint`. The connection opens on
    /// the first subscribe, and again on a later one after it fails.
    ///
    /// # Errors
    ///
    /// [`GrpcError::Endpoint`] when the endpoint is not a URL,
    /// [`GrpcError::Metadata`] when a metadata name or value is not valid,
    /// [`GrpcError::Tls`] when the TLS settings do not apply, and
    /// [`GrpcError::Spawn`] when the thread cannot start.
    pub fn connect(config: GrpcConfig) -> Result<Self, GrpcError> {
        let metadata = metadata(&config.metadata)?;
        let https = config.endpoint.starts_with("https://");
        let mut endpoint = Endpoint::from_shared(config.endpoint)
            .map_err(GrpcError::Endpoint)?
            .connect_timeout(config.connect_timeout);
        if https {
            let tls = match &config.tls_root {
                Some(pem) => ClientTlsConfig::new().ca_certificate(Certificate::from_pem(pem)),
                None => ClientTlsConfig::new().with_native_roots(),
            };
            endpoint = endpoint.tls_config(tls).map_err(GrpcError::Tls)?;
        }
        let (subscribes, commands) = mpsc::unbounded_channel();
        let (replies, opened) = std_mpsc::channel();
        let (deliver, deliveries) = mpsc::channel(config.queue.get());

        let feed = Feed {
            endpoint,
            metadata,
            open_timeout: config.connect_timeout,
            replies,
            deliver,
        };
        let thread = thread::Builder::new()
            .name("polaris-grpc-feed".into())
            .spawn(move || feed.run(commands))
            .map_err(GrpcError::Spawn)?;

        Ok(GrpcLink {
            subscribes,
            opened,
            inbox: Inbox::new(deliveries),
            generation: 0,
            _thread: JoinOnDrop(Some(thread)),
        })
    }
}

impl SequencedLink for GrpcLink {
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError> {
        self.generation += 1;
        self.inbox.clear();
        let subscribe = Subscribe {
            generation: self.generation,
            cursors: cursors.to_vec(),
        };
        if self.subscribes.send(subscribe).is_err() {
            return Err(stopped());
        }
        // the thread answers every subscribe within the open bound
        self.opened.recv().unwrap_or_else(|_| Err(stopped()))
    }

    #[inline]
    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError> {
        self.inbox.poll(self.generation, out, max)
    }
}

/// Metadata for every call, values marked sensitive so they stay out of logs.
fn metadata(pairs: &[(String, String)]) -> Result<MetadataMap, GrpcError> {
    let mut map = MetadataMap::new();
    for (name, value) in pairs {
        let invalid = || GrpcError::Metadata { name: name.clone() };
        let key = AsciiMetadataKey::from_bytes(name.as_bytes()).map_err(|_| invalid())?;
        let mut value = AsciiMetadataValue::try_from(value.as_str()).map_err(|_| invalid())?;
        value.set_sensitive(true);
        map.append(key, value);
    }
    Ok(map)
}

/// What the feed thread holds.
struct Feed {
    endpoint: Endpoint,
    metadata: MetadataMap,
    open_timeout: Duration,
    replies: std_mpsc::Sender<Result<(), LinkError>>,
    deliver: mpsc::Sender<Delivery>,
}

impl Feed {
    /// Open a call for each subscribe, aborting the one before, until the
    /// link drops its sender.
    fn run(self, mut commands: mpsc::UnboundedReceiver<Subscribe>) {
        let runtime = match runtime::Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => runtime,
            Err(err) => {
                tracing::error!(%err, "cannot start the gRPC feed runtime");
                return;
            }
        };

        runtime.block_on(async {
            let channel = self.endpoint.connect_lazy();
            let mut call: Option<JoinHandle<()>> = None;
            while let Some(subscribe) = commands.recv().await {
                if let Some(old) = &call {
                    old.abort();
                }
                call = Some(tokio::spawn(open(
                    FeedClient::new(channel.clone()),
                    subscribe,
                    self.metadata.clone(),
                    self.open_timeout,
                    self.replies.clone(),
                    self.deliver.clone(),
                )));
            }
        });

        // a name lookup still in flight must not hold the thread
        runtime.shutdown_background();
    }
}

/// Open the call for `subscribe`, answer the waiting subscribe, then queue the
/// call's messages until it ends or a later subscribe aborts it.
async fn open(
    mut client: FeedClient<Channel>,
    subscribe: Subscribe,
    metadata: MetadataMap,
    open_timeout: Duration,
    replies: std_mpsc::Sender<Result<(), LinkError>>,
    deliver: mpsc::Sender<Delivery>,
) {
    let mut request = Request::new(SubscribeRequest {
        cursors: subscribe.cursors,
    });
    *request.metadata_mut() = metadata;
    let opened = match tokio::time::timeout(open_timeout, client.subscribe(request)).await {
        Ok(Ok(response)) => Ok(response.into_inner()),
        Ok(Err(status)) => Err(LinkError::Transport(Box::new(status))),
        Err(_) => Err(LinkError::Transport(Box::new(GrpcError::Timeout(
            open_timeout,
        )))),
    };
    let (reply, call) = match opened {
        Ok(call) => (Ok(()), Some(call)),
        Err(err) => (Err(err), None),
    };
    // a failed send means the link is gone
    if replies.send(reply).is_err() {
        return;
    }
    if let Some(call) = call {
        forward(call, subscribe.generation, deliver).await;
    }
}
