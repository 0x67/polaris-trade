//! Per-stream sequence state of one feed subscription: which payloads of a
//! message reach the adapter, when a gap needs a fresh subscription, and which
//! losses the session must publish. It does no I/O and reads no clock, so one
//! table of tests covers every transport.

use md_pipeline::StreamId;

use crate::v1::{Cursor, FeedMessage, Kind};

#[cfg(test)]
mod tests;

/// What the source does with one message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// Emit payloads `skip..` as frames. The first has `venue_seq`
    /// `first_seq`, and each later one is one higher.
    Deliver {
        /// Leading payloads already delivered.
        skip: usize,
        /// Sequence of the first payload emitted.
        first_seq: u64,
    },
    /// Emit every payload with `venue_seq` 0, after the pending reset is taken.
    Image {
        /// The image's last chunk: the next `DATA` follows it.
        last: bool,
    },
    /// Nothing to emit: a heartbeat, a full duplicate, a protocol fault, or a
    /// stream the tracker was not built with.
    Skip,
    /// Drop this message and every later one from the subscription, then open
    /// a fresh subscription at [`Tracker::cursors`].
    Resubscribe,
}

/// A run of messages the source accepted as lost.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Loss {
    /// Stream the messages were on.
    pub stream: StreamId,
    /// First missing sequence.
    pub first_seq: u64,
    /// How many are missing; `None` when the source cannot tell.
    pub count: Option<u64>,
}

/// Running totals since the tracker was built.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TrackerCounters {
    /// Gaps answered with a fresh subscription, tail gaps included.
    pub rerequests: u64,
    /// Payloads dropped because their sequence was already delivered.
    pub duplicates: u64,
    /// Sequences accepted as lost, where the count is known.
    pub lost: u64,
    /// Images started.
    pub snapshots: u64,
    /// Streams that started a session after an earlier one.
    pub session_changes: u64,
    /// Messages the contract forbids: `DATA` inside an image, `DATA` with no
    /// payload or at sequence 0, and an unknown kind.
    pub protocol_faults: u64,
    /// Messages on a stream the tracker was not built with.
    pub undeclared: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Phase {
    /// No message yet: the stream starts wherever the server starts it.
    Joining,
    /// Every sequence below `next` was delivered or accepted as lost.
    InOrder,
    /// A fresh subscription is open, and its first message on this stream is
    /// the server's answer to the cursor.
    Answering,
    /// Inside an image; `next` is already one past the image's sequence.
    Image,
    /// The session ended, and the next message starts a new one.
    Ended,
}

#[derive(Debug)]
struct StreamState {
    id: StreamId,
    session: String,
    next: u64,
    phase: Phase,
}

/// Per-stream sequence state of one feed subscription.
#[derive(Debug)]
pub struct Tracker {
    streams: Vec<StreamState>,
    /// Session id of the last session change that asked for a reset, so the
    /// streams of a venue moving to one new session rebuild the session once.
    reset_session: Option<String>,
    reset: bool,
    losses: Vec<Loss>,
    counters: TrackerCounters,
}

impl Tracker {
    /// A tracker for `streams`; messages on any other stream are skipped.
    #[must_use]
    pub fn new(streams: &[StreamId]) -> Self {
        Tracker {
            streams: streams
                .iter()
                .map(|&id| StreamState {
                    id,
                    session: String::new(),
                    next: 0,
                    phase: Phase::Joining,
                })
                .collect(),
            reset_session: None,
            reset: false,
            losses: Vec::new(),
            counters: TrackerCounters::default(),
        }
    }

    /// Decide what happens to `message` and move its stream's state.
    #[inline]
    pub fn accept(&mut self, message: &FeedMessage) -> Verdict {
        let Some(index) = self.position(message.stream) else {
            self.counters.undeclared += 1;
            return Verdict::Skip;
        };
        match message.kind() {
            Kind::Data => self.data(index, message),
            Kind::Snapshot => self.snapshot(index, message),
            Kind::Heartbeat => self.heartbeat(index, message),
            Kind::EndOfSession => {
                self.streams[index].phase = Phase::Ended;
                Verdict::Skip
            }
            Kind::Unspecified => self.fault(),
        }
    }

    /// Cursors for a subscribe: each stream's session and next expected
    /// sequence, or no session and sequence 0 (the server's current position)
    /// for a stream that has not started one.
    #[must_use]
    pub fn cursors(&self) -> Vec<Cursor> {
        self.streams
            .iter()
            .map(|stream| match stream.phase {
                Phase::Joining | Phase::Ended => Cursor {
                    stream: u32::from(stream.id.0),
                    session: String::new(),
                    next_seq: 0,
                },
                Phase::InOrder | Phase::Answering | Phase::Image => Cursor {
                    stream: u32::from(stream.id.0),
                    session: stream.session.clone(),
                    next_seq: stream.next,
                },
            })
            .collect()
    }

    /// A fresh subscription is open: each stream's next message is the
    /// server's answer to its cursor. An image still in progress is cut
    /// short, which loses an unknown part of it.
    pub fn subscribed(&mut self) {
        for stream in &mut self.streams {
            match stream.phase {
                Phase::InOrder => stream.phase = Phase::Answering,
                Phase::Image => {
                    self.losses.push(Loss {
                        stream: stream.id,
                        first_seq: stream.next.saturating_sub(1),
                        count: None,
                    });
                    stream.phase = Phase::Answering;
                }
                Phase::Joining | Phase::Answering | Phase::Ended => {}
            }
        }
    }

    /// True once since the last call when an image or a session change needs
    /// the adapter and engine state rebuilt.
    pub fn take_reset(&mut self) -> bool {
        core::mem::take(&mut self.reset)
    }

    /// Move out the losses accepted since the last call, oldest first.
    pub fn drain_losses(&mut self, out: &mut Vec<Loss>) {
        out.append(&mut self.losses);
    }

    /// Totals since the tracker was built.
    #[must_use]
    pub fn counters(&self) -> &TrackerCounters {
        &self.counters
    }

    fn position(&self, stream: u32) -> Option<usize> {
        let id = u16::try_from(stream).ok()?;
        self.streams.iter().position(|s| s.id.0 == id)
    }

    fn fault(&mut self) -> Verdict {
        self.counters.protocol_faults += 1;
        Verdict::Skip
    }

    /// Start `session` on the stream if it has none yet, its last one ended,
    /// or the id changed. Only an end or a change asks for a reset, and only
    /// once per new session id across streams.
    fn enter_session(&mut self, index: usize, session: &str) {
        let stream = &mut self.streams[index];
        let restart = match stream.phase {
            Phase::Joining => false,
            Phase::Ended => true,
            Phase::InOrder | Phase::Answering | Phase::Image => stream.session != session,
        };
        if stream.phase != Phase::Joining && !restart {
            return;
        }
        session.clone_into(&mut stream.session);
        stream.next = 0;
        stream.phase = Phase::Joining;
        if restart {
            self.counters.session_changes += 1;
            if self.reset_session.as_deref() != Some(session) {
                self.reset = true;
                self.reset_session = Some(session.to_owned());
            }
        }
    }

    fn data(&mut self, index: usize, message: &FeedMessage) -> Verdict {
        let seq = message.seq;
        let Some(end) = seq.checked_add(message.payloads.len() as u64) else {
            return self.fault();
        };
        if seq == 0 || end == seq {
            return self.fault();
        }
        self.enter_session(index, &message.session);

        let stream = &mut self.streams[index];
        let next = stream.next;
        match stream.phase {
            Phase::Image => self.fault(),
            Phase::InOrder if seq > next => {
                self.counters.rerequests += 1;
                Verdict::Resubscribe
            }
            Phase::Answering if seq > next => {
                self.counters.lost += seq - next;
                self.losses.push(Loss {
                    stream: stream.id,
                    first_seq: next,
                    count: Some(seq - next),
                });
                stream.next = end;
                stream.phase = Phase::InOrder;
                Verdict::Deliver {
                    skip: 0,
                    first_seq: seq,
                }
            }
            Phase::Joining | Phase::Ended => {
                stream.next = end;
                stream.phase = Phase::InOrder;
                Verdict::Deliver {
                    skip: 0,
                    first_seq: seq,
                }
            }
            Phase::InOrder | Phase::Answering => {
                stream.phase = Phase::InOrder;
                if end <= next {
                    self.counters.duplicates += end - seq;
                    return Verdict::Skip;
                }
                stream.next = end;
                self.counters.duplicates += next - seq;
                let payloads = message.payloads.len();
                Verdict::Deliver {
                    // below the payload count, so the conversion cannot fail
                    skip: usize::try_from(next - seq).unwrap_or(payloads),
                    first_seq: next,
                }
            }
        }
    }

    fn snapshot(&mut self, index: usize, message: &FeedMessage) -> Verdict {
        self.enter_session(index, &message.session);

        let stream = &mut self.streams[index];
        if stream.phase != Phase::Image {
            let had_position = matches!(stream.phase, Phase::InOrder | Phase::Answering);
            if had_position && stream.next <= message.seq {
                let missing = message.seq - stream.next + 1;
                self.counters.lost += missing;
                self.losses.push(Loss {
                    stream: stream.id,
                    first_seq: stream.next,
                    count: Some(missing),
                });
            }
            self.counters.snapshots += 1;
            self.reset = true;
            stream.phase = Phase::Image;
        }
        stream.next = message.seq.saturating_add(1);
        if message.snapshot_last {
            stream.phase = Phase::InOrder;
        }
        Verdict::Image {
            last: message.snapshot_last,
        }
    }

    /// A heartbeat's sequence is the last one the server sent in its session;
    /// one at or past `next` means the tail of a quiet stream went missing.
    fn heartbeat(&mut self, index: usize, message: &FeedMessage) -> Verdict {
        let stream = &mut self.streams[index];
        if stream.session != message.session {
            return Verdict::Skip;
        }
        let seq = message.seq;
        match stream.phase {
            Phase::InOrder if seq >= stream.next => {
                self.counters.rerequests += 1;
                Verdict::Resubscribe
            }
            Phase::Answering => {
                if seq >= stream.next {
                    let missing = seq - stream.next + 1;
                    self.counters.lost += missing;
                    self.losses.push(Loss {
                        stream: stream.id,
                        first_seq: stream.next,
                        count: Some(missing),
                    });
                    stream.next = seq.saturating_add(1);
                }
                stream.phase = Phase::InOrder;
                Verdict::Skip
            }
            Phase::Joining | Phase::InOrder | Phase::Image | Phase::Ended => Verdict::Skip,
        }
    }
}
