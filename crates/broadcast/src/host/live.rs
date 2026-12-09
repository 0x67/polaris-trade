//! The exchange as upstream: the driver, and a thread per connect so a slow
//! handshake does not stop the loop.

use std::{
    net::SocketAddr,
    sync::mpsc::{self, Receiver, TryRecvError},
    thread,
    time::Instant,
};

use transport_core::TransportError;
use transport_socket::{
    TcpConfig,
    mio::{MioTcp, ReadySet},
};

use super::UPSTREAM;
use crate::{BroadcastError, SequenceStore, SoupBinUpstream, UpstreamConfig, UpstreamStep};

type Dialed = Result<MioTcp, TransportError>;

pub(super) struct Live {
    upstream: SoupBinUpstream<MioTcp>,
    endpoint: TcpConfig,
    // result of the connect that is running
    dialing: Option<Receiver<Dialed>>,
}

impl Live {
    pub(super) fn new(
        endpoint: SocketAddr,
        config: UpstreamConfig,
        now: Instant,
    ) -> Result<Self, BroadcastError> {
        Ok(Self {
            upstream: SoupBinUpstream::new(config, now)?,
            endpoint: TcpConfig::new(endpoint),
            dialing: None,
        })
    }

    pub(super) fn next_deadline(&self) -> Option<Instant> {
        self.upstream.next_deadline()
    }

    /// Take a finished connect, then let the driver read. True while the
    /// driver has more to read without a readiness report.
    pub(super) fn poll(
        &mut self,
        now: Instant,
        store: &mut SequenceStore,
        ready: &mut ReadySet,
    ) -> Result<bool, BroadcastError> {
        self.take_dialed(now, store, ready);

        match self.upstream.poll(now, store)? {
            UpstreamStep::Idle => Ok(false),
            UpstreamStep::Progress => Ok(true),
            UpstreamStep::Dial => {
                self.dialing = Some(dial(self.endpoint.clone()));
                Ok(false)
            }
        }
    }

    fn take_dialed(&mut self, now: Instant, store: &SequenceStore, ready: &mut ReadySet) {
        let Some(dialing) = &self.dialing else {
            return;
        };
        let dialed = match dialing.try_recv() {
            Err(TryRecvError::Empty) => return,
            Ok(dialed) => dialed,
            // the thread ended without a result: it could not start, or it
            // panicked
            Err(TryRecvError::Disconnected) => Err(TransportError::Io {
                stage: "connect",
                error: std::io::Error::other("the connect thread ended without a result"),
            }),
        };
        self.dialing = None;

        let registered = dialed.and_then(|mut transport| {
            ready.register(&mut transport, UPSTREAM)?;
            Ok(transport)
        });
        match registered {
            Ok(transport) => self.upstream.attach(transport, now, store),
            Err(err) => {
                tracing::warn!(endpoint = %self.endpoint.remote, %err, "upstream connect failed");
                self.upstream.dial_failed(now);
            }
        }
    }
}

// `MioTcp::connect` blocks for up to the connect timeout
fn dial(endpoint: TcpConfig) -> Receiver<Dialed> {
    let (result, dialed) = mpsc::channel();
    let spawned = thread::Builder::new()
        .name("upstream-connect".into())
        .spawn(move || {
            // nobody receives once the host has stopped
            let _ = result.send(MioTcp::connect(&endpoint));
        });
    if let Err(err) = spawned {
        // the sender is gone with the closure, so the host sees a failed dial
        tracing::warn!(%err, "upstream connect thread could not start");
    }
    dialed
}
