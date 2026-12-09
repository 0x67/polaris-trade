//! The standalone server's loop: one thread accepts clients, stores what the
//! upstream sends and serves every session, woken by socket readiness.

mod live;
mod replay;

use std::{
    collections::TryReserveError,
    net::SocketAddr,
    num::NonZeroUsize,
    path::PathBuf,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};

use transport_core::TransportError;
use transport_socket::{
    TcpAcceptConfig,
    mio::{MioTcp, MioTcpListener, Ready, ReadySet, ReadyToken},
};

use self::{live::Live, replay::ReplayFile};
use crate::{
    BroadcastError, Readiness, SequenceStore, Server, SlotId,
    config::{BroadcastConfig, Upstream},
};

const LISTENER: ReadyToken = ReadyToken(0);
const UPSTREAM: ReadyToken = ReadyToken(1);
// slot `n` is registered under token `n + FIRST_SLOT`
const FIRST_SLOT: usize = 2;
// longest sleep, so a stop request and a finished dial are seen this soon
const MAX_WAIT: Duration = Duration::from_millis(50);
const EVENTS_PER_WAIT: NonZeroUsize = NonZeroUsize::new(1024).unwrap();

/// Why a [`Host`] could not start or stopped.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum HostError {
    /// The listen address could not be bound, or the readiness poll failed.
    #[error(transparent)]
    Transport(#[from] TransportError),
    /// The memory of the config's `capacity` could not be reserved.
    #[error("cannot reserve the store: {0}")]
    Capacity(#[from] TryReserveError),
    /// The upstream ended the run: the exchange refused the login as not
    /// authorized, skipped messages, or sent one the store cannot hold.
    #[error("upstream: {0}")]
    Upstream(#[from] BroadcastError),
    /// The replay file cannot be used: it cannot be opened or read to its
    /// end, is a container this server does not replay, has more than one
    /// stream, or has a message the store cannot hold.
    #[error("cannot replay {}: {reason}", path.display())]
    Replay {
        /// The file.
        path: PathBuf,
        /// What is wrong with it.
        reason: String,
    },
}

enum Source {
    Live(Box<Live>),
    Replay(ReplayFile),
}

/// A listening server with its store and its upstream.
pub struct Host {
    ready: ReadySet,
    listener: MioTcpListener,
    local_addr: SocketAddr,
    accepted: TcpAcceptConfig,
    server: Server<MioTcp>,
    store: SequenceStore,
    source: Source,
    // the last accept failed with connections still queued
    accept_retry: bool,
}

impl Host {
    /// Listen on the config's address and open its upstream: a replay file is
    /// opened here, an exchange is dialled by [`run`](Self::run).
    ///
    /// # Errors
    ///
    /// [`HostError::Capacity`] when the store cannot be reserved;
    /// [`HostError::Transport`] when the address cannot be bound;
    /// [`HostError::Replay`] when the replay file cannot be opened or is a
    /// container this server does not replay.
    pub fn bind(config: BroadcastConfig) -> Result<Self, HostError> {
        let mut store = SequenceStore::try_with_capacity(config.capacity)?;
        let source = match config.upstream {
            Upstream::Live { endpoint, config } => {
                Source::Live(Box::new(Live::new(endpoint, config, Instant::now())?))
            }
            Upstream::Replay { path } => Source::Replay(ReplayFile::open(path, &mut store)?),
        };

        let mut ready = ReadySet::new(EVENTS_PER_WAIT)?;
        let mut listener = MioTcpListener::bind(config.listen)?;
        ready.register(&mut listener, LISTENER)?;
        let local_addr = listener.local_addr()?;
        tracing::info!(%local_addr, "listening");

        // a session writes whole spans of the store, so waiting to fill a
        // segment only delays the newest message
        let mut accepted = TcpAcceptConfig::default();
        accepted.nodelay = true;

        Ok(Self {
            ready,
            listener,
            local_addr,
            accepted,
            server: Server::new(config.accounts, config.limits),
            store,
            source,
            accept_retry: false,
        })
    }

    /// The bound address, with the port the system picked when the config
    /// asked for port 0.
    #[must_use]
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Serve until `stop` is set, which is seen within 50 ms.
    ///
    /// # Errors
    ///
    /// [`HostError::Upstream`] when the exchange refuses the login as not
    /// authorized, skips messages or sends one the store cannot hold;
    /// [`HostError::Replay`] when the replay file cannot be read to its end,
    /// has a second stream or has a message the store cannot hold;
    /// [`HostError::Transport`] when the readiness poll fails.
    pub fn run(&mut self, stop: &AtomicBool) -> Result<(), HostError> {
        let mut reports = Vec::new();
        // work is left that no readiness report will announce
        let mut pending = false;

        while !stop.load(Ordering::Relaxed) {
            let wait = if pending {
                Duration::ZERO
            } else {
                self.wait(Instant::now())
            };
            self.ready.wait(Some(wait), &mut reports)?;

            let now = Instant::now();
            if self.accept_retry {
                self.accept_pending(now);
            }
            self.mark(&reports, now);
            pending = match &mut self.source {
                Source::Live(live) => live.poll(now, &mut self.store, &mut self.ready)?,
                Source::Replay(file) => file.poll(&mut self.store)?,
            };
            pending |= self.server.poll(now, &self.store);
        }
        Ok(())
    }

    // time to the earliest deadline, at most `MAX_WAIT`
    fn wait(&self, now: Instant) -> Duration {
        let upstream = match &self.source {
            Source::Live(live) => live.next_deadline(),
            Source::Replay(_) => None,
        };
        [self.server.next_deadline(), upstream]
            .into_iter()
            .flatten()
            .min()
            .map_or(MAX_WAIT, |deadline| {
                deadline.saturating_duration_since(now).min(MAX_WAIT)
            })
    }

    fn mark(&mut self, reports: &[Ready], now: Instant) {
        for report in reports {
            match report.token {
                LISTENER => self.accept_pending(now),
                // polled every turn
                UPSTREAM => {}
                ReadyToken(token) => self.server.mark_ready(
                    SlotId(token - FIRST_SLOT),
                    Readiness {
                        readable: report.readable,
                        writable: report.writable,
                    },
                ),
            }
        }
    }

    // the listener reports once per burst of connections, so take them all
    fn accept_pending(&mut self, now: Instant) {
        let mut refused = 0_usize;
        loop {
            let (stream, peer) = match self.listener.accept() {
                Ok(Some(accepted)) => accepted,
                Ok(None) => {
                    self.accept_retry = false;
                    break;
                }
                Err(err) => {
                    // No report comes for the connections still queued, so
                    // `run` tries again each turn. It waits in between: out of
                    // file descriptors, an accept at once would fail the same.
                    if !self.accept_retry {
                        tracing::warn!(%err, "accept failed, trying again each turn");
                    }
                    self.accept_retry = true;
                    break;
                }
            };
            let Some(slot) = self.server.next_slot() else {
                // dropping the stream closes it
                refused += 1;
                continue;
            };

            let registered =
                MioTcp::from_accepted(stream, &self.accepted).and_then(|mut client| {
                    self.ready
                        .register(&mut client, ReadyToken(slot.0 + FIRST_SLOT))?;
                    Ok(client)
                });
            match registered {
                Ok(client) => {
                    tracing::debug!(%peer, slot = slot.0, "client connected");
                    self.server.accept(client, now);
                }
                Err(err) => tracing::warn!(%peer, %err, "client socket setup failed"),
            }
        }

        if refused > 0 {
            tracing::warn!(refused, "connections refused at the connection limit");
        }
    }
}
