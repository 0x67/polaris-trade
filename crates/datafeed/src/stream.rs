//! Stream feeds: a broker's feed over WebSocket or gRPC, or a transport a host
//! brings, run under the live rules. A stream source can ask for a rebuild (an
//! image, or a new session at the broker) and report messages it accepted as
//! lost; the feed rebuilds the adapter and engine state before the next frame,
//! starting a new capture part, and publishes one `GapDetected` control record
//! per loss before the frames after it.

mod any;
#[cfg(test)]
mod tests;

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

use md_events::{Control, ControlKind, RecordFlags, RecordHeader, rtype};
use md_pipeline::{EgressSequencer, IngestSource, OutputSink, StreamId, SystemClock};

pub(crate) use self::any::AnyStream;
use crate::{
    ConfigError, FeedError,
    config::DatafeedConfig,
    feed::{Engine, Progress, run_batch},
    obs,
    session::{self, SessionState, StepBuffers},
    source::SourceError,
};

const BATCH_SIZE: usize = 64;

/// Refuses a set `session_midnight_ns`: a stream source dates each trade date
/// from its frames' receive time, as a live one does.
pub(crate) fn refuse_set_anchor(config: &DatafeedConfig) -> Result<(), ConfigError> {
    if config.session_midnight_ns == 0 {
        return Ok(());
    }
    Err(ConfigError::LiveAnchorSet {
        session_midnight_ns: config.session_midnight_ns,
    })
}

/// A run of venue messages a stream source accepted as lost: the broker
/// answered a re-request past them, an image replaced them, or a connection
/// dropped them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loss {
    /// Stream the messages were on.
    pub stream: StreamId,
    /// First missing sequence.
    pub first_seq: u64,
    /// How many are missing; `None` when the source cannot tell.
    pub count: Option<u64>,
}

/// What the datafeed needs from a stream transport beyond [`IngestSource`].
/// Each method has a default for a source that never asks for a rebuild,
/// loses nothing it can report, and never reconnects.
pub trait StreamSource: IngestSource {
    /// True once when the adapter and engine state must be rebuilt before the
    /// next frame: an image, or a new session at the broker. A source with a
    /// pending reset should hold its frames until this is called.
    fn take_reset(&mut self) -> bool {
        false
    }

    /// Moves out the losses accepted since the last call, oldest first. The
    /// session calls it before every batch, so a source that ends a batch at
    /// a loss has each loss published before the frames after it.
    fn drain_losses(&mut self, _out: &mut Vec<Loss>) {}

    /// Failed reconnect attempts since the source was built, a running total.
    fn failed_reconnects(&self) -> u64 {
        0
    }
}

/// One step of a stream feed, with the source's type erased so a session can
/// hold a feed over any source.
pub(crate) trait Advance<S> {
    /// Takes one step: a pending rebuild, the losses since the last step, then
    /// one frame batch.
    fn advance(
        &mut self,
        engine: &mut Engine,
        config: &DatafeedConfig,
        stop: &AtomicBool,
    ) -> Result<Progress, FeedError>;

    fn sink(&self) -> &S;
}

/// A stream source with the egress sequencer and step buffers it feeds.
pub(crate) struct StreamFeed<S: OutputSink, Src: StreamSource> {
    source: Src,
    seq: EgressSequencer<S, SystemClock>,
    buffers: StepBuffers<Src::Frame>,
    losses: Vec<Loss>,
    /// The source's failed reconnects already added to the counter.
    failed_reconnects: u64,
    /// Source kind, for the counter label and the log.
    kind: &'static str,
}

impl<S: OutputSink, Src: StreamSource> StreamFeed<S, Src> {
    pub(crate) fn new(source: Src, sink: S, kind: &'static str) -> Self {
        StreamFeed {
            source,
            seq: EgressSequencer::new(sink, SystemClock),
            buffers: StepBuffers::new(BATCH_SIZE),
            losses: Vec::new(),
            failed_reconnects: 0,
            kind,
        }
    }
}

impl<S: OutputSink, Src: StreamSource> Advance<S> for StreamFeed<S, Src> {
    // A source that closes while `stop` is clear has given up on its
    // reconnect attempts, which a supervisor must tell from a requested stop.
    fn advance(
        &mut self,
        engine: &mut Engine,
        config: &DatafeedConfig,
        stop: &AtomicBool,
    ) -> Result<Progress, FeedError> {
        if self.source.take_reset() {
            // the bars hold trades that happened; publish them, as a live
            // source does when it closes before a replay from 1
            session::flush_bars(&mut engine.state, &mut self.seq)?;
            engine.tap.end_part()?;
            engine.adapter = (config.venue.make)(config)?;
            engine.state = SessionState::from_config(config)?;
            tracing::info!(
                venue = config.venue.name,
                source = self.kind,
                "feed reset; adapter and engine state rebuilt"
            );
        }
        self.source.drain_losses(&mut self.losses);
        for loss in self.losses.drain(..) {
            let gap = gap_record(config.venue_id, loss);
            session::publish_control(&mut self.seq, loss.stream, gap)?;
        }
        let failed = self.source.failed_reconnects();
        if failed > self.failed_reconnects {
            obs::record_reconnect_failures(self.kind, failed - self.failed_reconnects);
            self.failed_reconnects = failed;
        }

        if !run_batch(
            &mut self.source,
            &mut self.buffers,
            &mut self.seq,
            engine,
            stop,
        )? {
            return Ok(Progress::Running);
        }
        if stop.load(Ordering::Relaxed) {
            return Ok(Progress::Ended);
        }
        tracing::error!(
            venue = config.venue.name,
            source = self.kind,
            "feed closed before the session was stopped"
        );
        Err(SourceError::FeedLost { kind: self.kind }.into())
    }

    fn sink(&self) -> &S {
        self.seq.sink()
    }
}

/// Words of a control record, the header's `length` unit.
const CONTROL_LENGTH: u8 = (size_of::<Control>() / 4) as u8;

/// A `GapDetected` control record for `loss`: `venue_seq` is the first missing
/// sequence and `aux` the count, or 0 when the source cannot tell.
fn gap_record(venue: u16, loss: Loss) -> Control {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
    Control {
        hdr: RecordHeader {
            length: CONTROL_LENGTH,
            rtype: rtype::CONTROL,
            venue,
            instrument_id: 0,
            ts_event: now,
            ts_recv: now,
            ts_egress: 0,
            venue_seq: loss.first_seq,
            egress_seq: 0,
            flags: RecordFlags::NONE,
            _pad: [0; 6],
        },
        aux: loss.count.unwrap_or(0),
        kind: ControlKind::GapDetected,
        _pad: [0; 7],
    }
}
