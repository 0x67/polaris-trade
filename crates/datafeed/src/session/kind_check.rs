//! Counts frames whose message type the session's iteration does not have.
//!
//! A venue withdraws and adds message types between revisions of its
//! document. A frame of a type outside the resolved iteration means the
//! session runs under the wrong one, so it is counted and logged. The frame
//! still goes to the adapter, which decodes it as it always has.

use md_pipeline::{IngestFrame, StreamId};

use crate::venue::VenueDescriptor;

/// The type bytes, per stream, that the venue has in some iteration but not in
/// the session's. A byte the venue never had is left to the adapter.
pub(super) struct KindCheck {
    venue: &'static str,
    iteration: u8,
    streams: Vec<StreamKinds>,
}

struct StreamKinds {
    stream: StreamId,
    outside: [bool; 256],
    /// bytes already logged, so each is reported once per session state
    warned: [bool; 256],
}

impl KindCheck {
    /// `None` when there is nothing to check: the venue has one set of message
    /// types (`is_live` unset), the iteration is unresolved (0), or every type
    /// the venue has is in `iteration`.
    pub(super) fn new(venue: &VenueDescriptor, iteration: u8) -> Option<Self> {
        let is_live = venue.is_live?;
        if iteration == 0 {
            return None;
        }

        let streams: Vec<StreamKinds> = venue
            .streams
            .iter()
            .map(|&stream| {
                let mut outside = [false; 256];
                for byte in 0..=u8::MAX {
                    let known = venue
                        .iterations
                        .iter()
                        .any(|entry| is_live(stream, byte, entry.id));
                    outside[usize::from(byte)] = known && !is_live(stream, byte, iteration);
                }
                StreamKinds {
                    stream,
                    outside,
                    warned: [false; 256],
                }
            })
            .collect();

        let any_outside = streams
            .iter()
            .any(|kinds| kinds.outside.iter().any(|&outside| outside));
        any_outside.then_some(KindCheck {
            venue: venue.name,
            iteration,
            streams,
        })
    }

    /// Counts each frame of the batch whose type byte is outside the
    /// iteration, and logs the first of each type per stream.
    pub(super) fn observe_batch<F: IngestFrame>(&mut self, frames: &[F]) {
        for frame in frames {
            let Some(&kind) = frame.payload().first() else {
                continue;
            };
            let stream = frame.stream();
            let Some(kinds) = self.streams.iter_mut().find(|kinds| kinds.stream == stream) else {
                continue;
            };

            if kinds.outside[usize::from(kind)] {
                kinds.report(self.venue, self.iteration, kind);
            }
        }
    }
}

impl StreamKinds {
    // A session under the right iteration never gets here.
    #[cold]
    fn report(&mut self, venue: &'static str, iteration: u8, kind: u8) {
        crate::obs::record_kind_out_of_iteration(self.stream, kind);
        if !std::mem::replace(&mut self.warned[usize::from(kind)], true) {
            tracing::warn!(
                venue,
                stream = self.stream.0,
                kind = %kind.escape_ascii(),
                iteration,
                "message type is not in the session's iteration; the capture may belong to another"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::venue::{Iteration, NASDAQ};

    // Stream 0 had `A` in iteration 1 only and has `S` in both. Stream 1 has
    // `A` in both. No stream ever had `Z`.
    fn is_live(stream: StreamId, msg_type: u8, iteration: u8) -> bool {
        match (stream.0, msg_type) {
            (0, b'A') => iteration == 1,
            (0, b'S') | (1, b'A') => true,
            _ => false,
        }
    }

    static TWO_FEEDS: VenueDescriptor = VenueDescriptor {
        name: "test-two-kind-sets",
        streams: &[StreamId(0), StreamId(1)],
        iterations: &[
            Iteration {
                id: 1,
                doc_version: "1.0",
                effective: 0,
            },
            Iteration {
                id: 2,
                doc_version: "2.0",
                effective: 0,
            },
        ],
        is_live: Some(is_live),
        ..NASDAQ
    };

    fn outside(check: &KindCheck, stream: u16, byte: u8) -> bool {
        check
            .streams
            .iter()
            .find(|kinds| kinds.stream == StreamId(stream))
            .expect("stream is listed")
            .outside[usize::from(byte)]
    }

    // Only a type the venue has in another iteration is evidence of a wrong
    // iteration. A byte no iteration has is an unknown message, which the
    // adapter already reports, and each stream answers for its own feed.
    #[test]
    fn marks_only_types_the_stream_has_in_another_iteration() {
        let check = KindCheck::new(&TWO_FEEDS, 2).expect("iteration 2 lacks a type");

        assert!(outside(&check, 0, b'A'));
        assert!(!outside(&check, 0, b'S'));
        assert!(!outside(&check, 0, b'Z'));
        assert!(!outside(&check, 1, b'A'));
    }

    // The frame loop pays for the check only when it can fire.
    #[test]
    fn is_absent_when_nothing_can_be_outside() {
        assert!(KindCheck::new(&TWO_FEEDS, 1).is_none());
        assert!(KindCheck::new(&TWO_FEEDS, 0).is_none());
        assert!(KindCheck::new(&NASDAQ, 1).is_none());
    }
}
