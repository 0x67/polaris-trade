//! The frame a sequenced source emits.

use bytes::Bytes;
use md_pipeline::{IngestFrame, StreamId};

/// One payload of a feed message: the bytes as received, the receive time of
/// its message, its stream, and its sequence, or 0 for a payload of an image.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SequencedFrame {
    pub(crate) payload: Bytes,
    pub(crate) ts_recv: u64,
    pub(crate) stream: StreamId,
    pub(crate) venue_seq: u64,
}

impl SequencedFrame {
    /// Take the payload without a copy, to keep it past the frame.
    #[inline]
    pub fn into_payload(self) -> Bytes {
        self.payload
    }
}

impl IngestFrame for SequencedFrame {
    #[inline]
    fn payload(&self) -> &[u8] {
        &self.payload
    }
    #[inline]
    fn ts_recv(&self) -> u64 {
        self.ts_recv
    }
    #[inline]
    fn stream(&self) -> StreamId {
        self.stream
    }
    #[inline]
    fn venue_seq(&self) -> u64 {
        self.venue_seq
    }
}
