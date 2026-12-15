//! The ingest source over any transport that delivers feed messages.

use std::{
    collections::VecDeque,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use md_pipeline::{IngestError, IngestSource, StreamId};

use crate::{
    error::LinkError,
    frame::SequencedFrame,
    tracker::{Loss, Tracker, Verdict},
    v1::{Cursor, FeedMessage},
};

/// A transport that delivers feed messages: gRPC as client or server, a
/// WebSocket, or a host's own.
pub trait SequencedLink {
    /// Drop the current subscription, if any, and open a new one at `cursors`.
    /// Nothing from the old subscription may arrive after this returns. A
    /// transport that cannot replay keeps its subscription and returns `Ok(())`.
    ///
    /// # Errors
    ///
    /// [`LinkError`] when the subscription cannot be opened.
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError>;

    /// Append up to `max` ready messages to `out`. `Ok(0)` when none are
    /// ready. Never blocks.
    ///
    /// # Errors
    ///
    /// [`LinkError`] when the subscription is gone.
    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError>;
}

/// Retry schedule and liveness bound of a [`SequencedSource`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequencedConfig {
    /// `None`: retry until the source is dropped. `Some(n)`: report
    /// [`IngestError::Closed`] after `n` failed attempts in a row.
    pub reconnect_attempts: Option<u32>,
    /// Wait after the first failure; each later one doubles it.
    pub backoff_initial: Duration,
    /// Longest wait between attempts.
    pub backoff_max: Duration,
    /// Silence longer than this, with no message of any kind, is a lost
    /// subscription.
    pub idle_timeout: Duration,
}

impl Default for SequencedConfig {
    /// No attempt limit, 100 ms to 5 s backoff, 15 s idle bound.
    fn default() -> Self {
        SequencedConfig {
            reconnect_attempts: None,
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(15),
        }
    }
}

/// `failures` counts attempts in a row with no message delivered since: a
/// subscribe adds one, failed or not, and a delivered message clears it.
enum Link {
    Up { failures: u32, last_recv: Instant },
    Down { failures: u32, retry_at: Instant },
}

/// Ingest source over a [`SequencedLink`]: it turns feed messages into frames
/// through a [`Tracker`], answers a gap with one fresh subscription, holds the
/// frames behind an image or a new session until the session takes the reset,
/// and resubscribes with backoff when the link fails or falls silent. A
/// message that records a loss ends the batch, so a caller that drains the
/// losses between batches sees each loss before the frames after it.
pub struct SequencedSource<L> {
    link: L,
    tracker: Tracker,
    config: SequencedConfig,
    state: Link,
    /// Messages polled and not yet handled, from `next` on.
    polled: Vec<FeedMessage>,
    next: usize,
    /// Frames of handled messages that did not fit, or wait for a reset or
    /// for the next batch after a loss.
    held: VecDeque<SequencedFrame>,
    reset: bool,
    /// Losses the tracker accepted, until the caller drains them.
    losses: Vec<Loss>,
    failed_reconnects: u64,
    fault_logged: bool,
    closed: bool,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX))
}

impl<L: SequencedLink> SequencedSource<L> {
    /// A source for `streams` over `link`, which subscribes on the first
    /// [`recv_batch`](IngestSource::recv_batch).
    pub fn new(link: L, streams: &[StreamId], config: SequencedConfig) -> Self {
        SequencedSource {
            link,
            tracker: Tracker::new(streams),
            config,
            state: Link::Down {
                failures: 0,
                retry_at: Instant::now(),
            },
            polled: Vec::new(),
            next: 0,
            held: VecDeque::new(),
            reset: false,
            losses: Vec::new(),
            failed_reconnects: 0,
            fault_logged: false,
            closed: false,
        }
    }

    /// True once since the last call when the adapter and engine state must be
    /// rebuilt before the next frame. Until it is taken, `recv_batch` returns
    /// `Ok(0)`.
    pub fn take_reset(&mut self) -> bool {
        core::mem::take(&mut self.reset)
    }

    /// Move out the losses accepted since the last call, oldest first.
    pub fn drain_losses(&mut self, out: &mut Vec<Loss>) {
        let start = out.len();
        out.append(&mut self.losses);
        for loss in &out[start..] {
            tracing::warn!(
                stream = loss.stream.0,
                first_seq = loss.first_seq,
                count = ?loss.count,
                "feed messages lost"
            );
        }
    }

    /// Failed subscribe attempts since the source was built.
    pub fn failed_reconnects(&self) -> u64 {
        self.failed_reconnects
    }

    fn backoff(&self, failures: u32) -> Duration {
        self.config
            .backoff_initial
            .saturating_mul(1 << failures.min(16))
            .min(self.config.backoff_max)
    }

    fn spent(&self, failures: u32) -> bool {
        self.config
            .reconnect_attempts
            .is_some_and(|limit| failures >= limit)
    }

    fn lose(&mut self, failures: u32, now: Instant) {
        self.polled.clear();
        self.next = 0;
        self.state = Link::Down {
            failures,
            retry_at: now + self.backoff(failures),
        };
        if self.spent(failures) {
            tracing::error!(failures, "feed gave up");
            self.closed = true;
        }
    }

    /// Open a subscription at the tracker's cursors. False when it failed and
    /// the link is down.
    fn subscribe(&mut self, failures: u32) -> bool {
        self.polled.clear();
        self.next = 0;
        let subscribed = self.link.subscribe(&self.tracker.cursors());
        // read after the call, which may block until the broker answers: the
        // idle bound and the backoff start from its end
        let now = Instant::now();
        match subscribed {
            Ok(()) => {
                self.tracker.subscribed();
                self.state = Link::Up {
                    failures: failures + 1,
                    last_recv: now,
                };
                true
            }
            Err(err) => {
                let failures = failures + 1;
                self.failed_reconnects += 1;
                let delay = self.backoff(failures);
                tracing::warn!(%err, failures, retry_in = ?delay, "feed subscribe failed");
                self.state = Link::Down {
                    failures,
                    retry_at: now + delay,
                };
                if self.spent(failures) {
                    tracing::error!(failures, "feed gave up");
                    self.closed = true;
                }
                false
            }
        }
    }

    /// Refill `polled` from the link, subscribing first when a retry is due.
    /// False when nothing new is ready.
    fn fill(&mut self, budget: usize) -> bool {
        if let Link::Down { failures, retry_at } = self.state
            && (self.closed || Instant::now() < retry_at || !self.subscribe(failures))
        {
            return false;
        }
        let Link::Up {
            failures,
            last_recv,
        } = self.state
        else {
            return false;
        };
        self.polled.clear();
        self.next = 0;
        let polled = self.link.poll(&mut self.polled, budget);
        let now = Instant::now();
        match polled {
            Ok(0) => {
                let silent = now.saturating_duration_since(last_recv);
                if silent > self.config.idle_timeout {
                    tracing::warn!(silent = ?silent, "feed silent past its idle bound");
                    self.lose(failures, now);
                }
                false
            }
            Ok(_) => {
                self.state = Link::Up {
                    failures: 0,
                    last_recv: now,
                };
                true
            }
            Err(err) => {
                tracing::warn!(%err, "feed subscription lost");
                self.lose(failures, now);
                false
            }
        }
    }

    /// Handle the next polled message and append its frames to `out` up to
    /// `budget`, holding the rest. Returns how many went to `out`.
    fn handle(&mut self, out: &mut Vec<SequencedFrame>, budget: usize) -> usize {
        let message = &self.polled[self.next];
        self.next += 1;
        let verdict = self.tracker.accept(message);
        self.reset |= self.tracker.take_reset();
        let losses = self.losses.len();
        self.tracker.drain_losses(&mut self.losses);
        let lost = self.losses.len() > losses;
        let (skip, first_seq) = match verdict {
            Verdict::Deliver { skip, first_seq } => (skip, first_seq),
            Verdict::Image { .. } => (0, 0),
            Verdict::Skip => {
                self.log_first_fault();
                return 0;
            }
            Verdict::Resubscribe => {
                let stream = message.stream;
                let expected = self
                    .tracker
                    .cursors()
                    .iter()
                    .find(|c| c.stream == stream)
                    .map_or(0, |c| c.next_seq);
                tracing::warn!(stream, expected, "feed gap, subscribing again");
                if let Link::Up { failures, .. } = self.state {
                    self.subscribe(failures);
                }
                return 0;
            }
        };

        let ts_recv = now_ns();
        // the tracker delivers declared streams only, and those fit a u16
        let stream = StreamId(u16::try_from(message.stream).unwrap_or(u16::MAX));
        let frames = message.payloads[skip..]
            .iter()
            .enumerate()
            .map(|(i, payload)| SequencedFrame {
                payload: payload.clone(),
                ts_recv,
                stream,
                venue_seq: if first_seq == 0 {
                    0
                } else {
                    first_seq + i as u64
                },
            });
        // held frames end the batch, and the reset gate holds them longer
        if self.reset || lost {
            self.held.extend(frames);
            return 0;
        }
        let before = out.len();
        let mut frames = frames;
        out.extend(frames.by_ref().take(budget));
        self.held.extend(frames);
        out.len() - before
    }

    fn log_first_fault(&mut self) {
        let faults = self.tracker.counters().protocol_faults;
        if faults > 0 && !self.fault_logged {
            self.fault_logged = true;
            tracing::warn!(
                faults,
                "feed message broke the feed contract and was dropped"
            );
        }
    }
}

impl<L: SequencedLink> IngestSource for SequencedSource<L> {
    type Frame = SequencedFrame;

    // A pending reset stops the batch at the message that caused it, so no
    // frame from after an image or a session change reaches the adapter
    // before the session rebuilds it.
    fn recv_batch(&mut self, out: &mut Vec<Self::Frame>, max: usize) -> Result<usize, IngestError> {
        if self.reset {
            return Ok(0);
        }
        let take = max.min(self.held.len());
        out.extend(self.held.drain(..take));
        let mut n = take;
        while n < max && !self.reset && self.held.is_empty() {
            if self.next == self.polled.len() && !self.fill(max - n) {
                break;
            }
            n += self.handle(out, max - n);
        }
        if self.closed && n == 0 && self.held.is_empty() {
            return Err(IngestError::Closed);
        }
        Ok(n)
    }
}
