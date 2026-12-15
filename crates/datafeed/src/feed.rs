//! Pull-based feed sessions. A host builds a [`FeedSession`] in code and calls
//! [`FeedSession::poll`] from its own loop to take normalized records; a
//! [`SinkSession`] publishes them in place into an `OutputSink` it owns, as
//! the binary does through [`crate::app::run_config`].
//!
//! Each poll advances the source by at most one batch through the same
//! [`crate::session`] step the batch runner loops over.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use md_pipeline::{DynAdapter, EgressClock, EgressSequencer, IngestSource, OutputSink};

use crate::{
    ConfigError, FeedError, app,
    config::{DatafeedConfig, SinkKind, SourceConfig, TapConfig, default_resolution_tokens},
    iteration,
    live::LiveFeed,
    record::{OwnedRecord, RecordQueue},
    replay::{ReplayFeed, ReplayInput},
    restart::RestartState,
    session::{self, SessionError, SessionState, SessionStats, Step, StepBuffers},
    stream::{self, AnyStream, StreamSource},
    tap::AnyTap,
    venue::VenueDescriptor,
    wiring,
};

/// The source-independent half of a session: adapter, engine state, resume
/// points, and capture tap. A live reconnect keeps it; a replay from sequence
/// 1 rebuilds the adapter and state.
pub(crate) struct Engine {
    pub(crate) adapter: Box<dyn DynAdapter>,
    pub(crate) state: SessionState,
    pub(crate) restart: RestartState,
    pub(crate) tap: AnyTap,
}

/// Whether a source keeps feeding after one advance.
pub(crate) enum Progress {
    Running,
    Ended,
}

/// Runs one [`session::step`]. When the source closes, or `stop` is set after
/// the batch, it also flushes the open OHLCV bars, as [`session::run`] does on
/// return, and reports that this source's run ended.
pub(crate) fn run_batch<Src, S, C>(
    source: &mut Src,
    buffers: &mut StepBuffers<Src::Frame>,
    seq: &mut EgressSequencer<S, C>,
    engine: &mut Engine,
    stop: &AtomicBool,
) -> Result<bool, SessionError>
where
    Src: IngestSource,
    S: OutputSink,
    C: EgressClock,
{
    let step = session::step(
        source,
        &mut *engine.adapter,
        seq,
        &mut engine.tap,
        &mut engine.state,
        &mut engine.restart,
        buffers,
    )?;
    let ended = match step {
        Step::Routed => stop.load(Ordering::Relaxed),
        Step::Retry => false,
        Step::Closed => true,
    };
    if ended {
        session::flush_bars(&mut engine.state, seq)?;
    }
    Ok(ended)
}

#[expect(
    clippy::large_enum_variant,
    reason = "one per session, built once; boxing only adds a deref per poll"
)]
enum Feed<S: OutputSink> {
    Replay(ReplayFeed<S>),
    Live(LiveFeed<S>),
    Stream(AnyStream<S>),
}

/// One venue feed, live or replay, that publishes every record in place into
/// the `OutputSink` it owns, with no handoff copy; the binary runs one over
/// its configured sink. Built with [`FeedSessionBuilder::build_with_sink`].
/// The caller polls until [`FeedError::Closed`], then calls
/// [`close`](Self::close). Blocking, async runtimes, a drop without `close`,
/// and `Send` work as on a [`FeedSession`], which wraps one over its record
/// queue.
pub struct SinkSession<S: OutputSink> {
    config: DatafeedConfig,
    engine: Engine,
    feed: Feed<S>,
    stop: Arc<AtomicBool>,
    ended: bool,
}

impl<S: OutputSink> SinkSession<S> {
    /// Takes one step and publishes what it routes to the sink: a frame
    /// batch, a live dial, or at most 50 ms of a reconnect wait. `Ok(())`
    /// while the source runs, even when the step published nothing.
    ///
    /// # Errors
    ///
    /// Once the source ends, [`FeedError::Closed`], or the fault that ended
    /// it (sink, tap, anchor, adapter, or source) once and then `Closed`. The
    /// records routed before the end are already in the sink.
    pub fn poll(&mut self) -> Result<(), FeedError> {
        if self.ended {
            return Err(FeedError::Closed);
        }
        let progress = match &mut self.feed {
            Feed::Replay(feed) => feed.advance(&mut self.engine, &self.stop),
            Feed::Live(feed) => feed.advance(&mut self.engine, &self.config, &self.stop),
            Feed::Stream(feed) => feed.advance(&mut self.engine, &self.config, &self.stop),
        };
        match progress {
            Ok(Progress::Running) => Ok(()),
            Ok(Progress::Ended) => {
                self.ended = true;
                Err(FeedError::Closed)
            }
            Err(err) => {
                self.ended = true;
                Err(err)
            }
        }
    }

    /// Counters since the engine state was last built: session start, or a
    /// live reconnect that replays from sequence 1.
    pub fn stats(&self) -> &SessionStats {
        self.engine.state.stats()
    }

    /// Finishes the capture tap: closes the open file and writes its manifest.
    ///
    /// # Errors
    ///
    /// [`FeedError::Tap`] when the capture cannot be finished.
    pub fn close(self) -> Result<(), FeedError> {
        tracing::info!(venue = self.config.venue.name, stats = ?self.stats(), "feed session closed");
        self.engine.tap.finish()?;
        Ok(())
    }

    fn sink(&self) -> &S {
        match &self.feed {
            Feed::Replay(feed) => feed.sink(),
            Feed::Live(feed) => feed.sink(),
            Feed::Stream(feed) => feed.sink(),
        }
    }
}

/// One venue feed, live or replay, built with [`FeedSession::builder`]. The
/// host calls [`poll`](Self::poll) until [`FeedError::Closed`], then
/// [`close`](Self::close) to finish the capture tap; a drop without `close`
/// leaves the open capture file unfinished. A poll can block: a paced replay
/// sleeps its pacing delays, and a live dial waits for connect and login on a
/// thread of its own. Polling, closing or dropping it inside an async runtime
/// does not panic, though a blocking poll holds that runtime's thread. Not
/// `Send`: the adapter is a `Box<dyn DynAdapter>`, and replay shares its
/// egress clock through an `Rc`.
pub struct FeedSession {
    session: SinkSession<RecordQueue>,
    /// The end of the source, held back until the records routed before it
    /// are handed out.
    held: Option<FeedError>,
}

impl FeedSession {
    /// Starts a session for `venue` reading from `source`. Every other
    /// setting takes the value a config file gets when it leaves the key out.
    pub fn builder(venue: &'static VenueDescriptor, source: SourceConfig) -> FeedSessionBuilder {
        FeedSessionBuilder::from(DatafeedConfig {
            venue,
            plugin: None,
            venue_id: 0,
            session_midnight_ns: 0,
            source,
            sink: SinkKind::Null,
            taps: TapConfig::default(),
            ohlcv_resolutions: default_resolution_tokens(),
            iteration: 0,
            order_capacity: 0,
            observability: None,
        })
    }

    /// Appends up to `max` records to `out` and returns how many; `Ok(0)`
    /// means nothing is ready yet. With nothing queued, it first takes one
    /// step: a frame batch, a live dial, or at most 50 ms of a reconnect wait.
    /// Records past `max` stay queued for the next call.
    ///
    /// # Errors
    ///
    /// A fault that ends the source (sink, tap, anchor, adapter, or source)
    /// returns once, after the records routed before it; then every call
    /// returns [`FeedError::Closed`].
    #[inline]
    pub fn poll(&mut self, out: &mut Vec<OwnedRecord>, max: usize) -> Result<usize, FeedError> {
        let queue = self.session.sink();
        if !queue.is_empty() {
            return Ok(queue.drain_into(out, max));
        }
        if let Some(end) = self.held.take() {
            return Err(end);
        }
        let start = out.len();
        queue.lend(out);
        let polled = self.session.poll();
        let routed = self.session.sink().reclaim(out, start, max);
        match polled {
            Ok(()) => Ok(routed.min(max)),
            Err(end) if routed > 0 => {
                self.held = Some(end);
                Ok(routed.min(max))
            }
            Err(end) => Err(end),
        }
    }

    /// Counters since the engine state was last built: session start, or a
    /// live reconnect that replays from sequence 1.
    pub fn stats(&self) -> &SessionStats {
        self.session.stats()
    }

    /// Finishes the capture tap: closes the open file and writes its manifest.
    ///
    /// # Errors
    ///
    /// [`FeedError::Tap`] when the capture cannot be finished.
    pub fn close(self) -> Result<(), FeedError> {
        self.session.close()
    }
}

/// Assembles a [`FeedSession`] or [`SinkSession`] in code, with no config
/// file. It covers the session part of a [`DatafeedConfig`]: venue, source,
/// venue id, session anchor, capture taps, and OHLCV resolutions. The file's
/// `sink` and `observability` keys belong to the binary: a host takes records
/// from [`FeedSession::poll`] or passes its own sink to
/// [`build_with_sink`](Self::build_with_sink), and the library installs no
/// metrics recorder.
#[must_use]
pub struct FeedSessionBuilder {
    config: DatafeedConfig,
    stop: Arc<AtomicBool>,
}

impl From<DatafeedConfig> for FeedSessionBuilder {
    /// A builder holding a decoded config file's settings.
    fn from(config: DatafeedConfig) -> Self {
        FeedSessionBuilder {
            config,
            stop: Arc::new(AtomicBool::new(false)),
        }
    }
}

impl FeedSessionBuilder {
    /// Registry id stamped on every record header. On MDC1 replay `0` adopts
    /// the capture header's venue id.
    pub fn venue_id(mut self, venue_id: u16) -> Self {
        self.config.venue_id = venue_id;
        self
    }

    /// Epoch-ns UTC of the trade date's midnight in the venue's zone. `0`
    /// derives it: from the capture date on MDC1 replay, from each frame's
    /// receive time on a live source, which refuses any other value.
    pub fn session_midnight_ns(mut self, session_midnight_ns: u64) -> Self {
        self.config.session_midnight_ns = session_midnight_ns;
        self
    }

    /// Iteration of the venue's document, an id from
    /// [`VenueDescriptor::iterations`]. `0` resolves it: from the capture
    /// header on MDC1 replay, else the venue's newest. A live source refuses
    /// any other value.
    pub fn iteration(mut self, iteration: u8) -> Self {
        self.config.iteration = iteration;
        self
    }

    /// Raw capture tap settings. The default writes no capture.
    pub fn taps(mut self, taps: TapConfig) -> Self {
        self.config.taps = taps;
        self
    }

    /// OHLCV bar widths as duration tokens (`"1s"`, `"5m"`, `"1h"`).
    pub fn ohlcv_resolutions(mut self, tokens: Vec<String>) -> Self {
        self.config.ohlcv_resolutions = tokens;
        self
    }

    /// Resting orders the book reserves room for at start, so its order
    /// tables do not rehash mid-session. The default, `0`, reserves nothing.
    pub fn order_capacity(mut self, orders: usize) -> Self {
        self.config.order_capacity = orders;
        self
    }

    /// A flag the host sets to end the session: polled after each frame
    /// batch, through a live reconnect wait, and while a live dial is open.
    /// The session then flushes its open bars and ends as if the source
    /// closed.
    pub fn stop(mut self, stop: Arc<AtomicBool>) -> Self {
        self.stop = stop;
        self
    }

    /// Validates the settings and opens the source: a replay opens its file
    /// now, a live source dials on the first [`FeedSession::poll`], and a
    /// broker feed connects now (opaque WebSocket) or subscribes on the first
    /// poll (the polaris feed contract).
    ///
    /// # Errors
    ///
    /// [`FeedError::Config`] for settings that contradict each other or an
    /// MDC1 capture header, [`FeedError::Source`] for a replay or a broker
    /// feed that does not open, [`FeedError::Runtime`] when a live source's
    /// tokio runtime does not start, and [`FeedError::Plugin`] when a plugin
    /// does not build its adapter.
    pub fn build(self) -> Result<FeedSession, FeedError> {
        Ok(FeedSession {
            session: self.build_with_sink(RecordQueue::default())?,
            held: None,
        })
    }

    /// As [`build`](Self::build), for a session that publishes into `sink`.
    ///
    /// # Errors
    ///
    /// As [`build`](Self::build), and [`ConfigError::HostSourceMismatch`] for
    /// [`SourceConfig::Host`], which only
    /// [`build_with_source`](Self::build_with_source) runs.
    pub fn build_with_sink<S: OutputSink>(self, sink: S) -> Result<SinkSession<S>, FeedError> {
        self.build_feed(|config| {
            Ok(match &config.source {
                SourceConfig::Live { .. } | SourceConfig::LiveDual { .. } => {
                    Feed::Live(LiveFeed::new(config, sink)?)
                }
                SourceConfig::Replay {
                    path,
                    format,
                    base_ts,
                    step_ns,
                    load,
                    pacing,
                } => {
                    let input = ReplayInput {
                        path,
                        format: *format,
                        base_ts: *base_ts,
                        step_ns: *step_ns,
                        load: *load,
                        pacing,
                    };
                    Feed::Replay(ReplayFeed::open(config, input, sink)?)
                }
                SourceConfig::WebSocket { .. }
                | SourceConfig::Grpc { .. }
                | SourceConfig::GrpcListen { .. } => {
                    stream::refuse_set_anchor(config)?;
                    Feed::Stream(AnyStream::open(config, sink)?)
                }
                SourceConfig::Host => {
                    return Err(ConfigError::HostSourceMismatch { kind: "host" }.into());
                }
            })
        })
    }

    /// As [`build_with_sink`](Self::build_with_sink), for a session over
    /// `source`, a transport the host brings. It runs under the live rules,
    /// and its resets and losses are handled as on a broker feed. The
    /// builder's source must be [`SourceConfig::Host`].
    ///
    /// # Errors
    ///
    /// As [`build`](Self::build), and [`ConfigError::HostSourceMismatch`] when
    /// the builder's source is another kind.
    pub fn build_with_source<Src, S>(
        self,
        source: Src,
        sink: S,
    ) -> Result<SinkSession<S>, FeedError>
    where
        Src: StreamSource + 'static,
        S: OutputSink + 'static,
    {
        self.build_feed(|config| {
            if !matches!(config.source, SourceConfig::Host) {
                return Err(ConfigError::HostSourceMismatch {
                    kind: config.source.kind(),
                }
                .into());
            }
            stream::refuse_set_anchor(config)?;
            Ok(Feed::Stream(AnyStream::host(source, sink)))
        })
    }

    /// Settles the config, builds the tap, has `open` open the source, then
    /// builds the engine.
    fn build_feed<S: OutputSink>(
        self,
        open: impl FnOnce(&DatafeedConfig) -> Result<Feed<S>, FeedError>,
    ) -> Result<SinkSession<S>, FeedError> {
        let FeedSessionBuilder { mut config, stop } = self;
        app::reconcile_replay_capture(&mut config)?;
        if !matches!(config.source, SourceConfig::Replay { .. }) {
            config.iteration = iteration::live(config.venue, config.iteration)?;
        }
        let tap = wiring::build_tap(&config)?;
        let feed = open(&config)?;
        let engine = Engine {
            adapter: (config.venue.make)(&config)?,
            state: SessionState::from_config(&config)?,
            restart: RestartState::default(),
            tap,
        };
        let source = match &feed {
            Feed::Replay(_) => "replay",
            Feed::Live(_) => "live",
            Feed::Stream(_) => config.source.kind(),
        };
        tracing::info!(venue = config.venue.name, source, "feed session started");
        Ok(SinkSession {
            config,
            engine,
            feed,
            stop,
            ended: false,
        })
    }
}
