//! Zlib delivery: everything a session sends goes through one deflate stream.
//!
//! Each client has its own stream, so a compressed session cannot send from
//! the store's arena. It deflates into a buffer of its own and refills that
//! buffer once the socket has taken all of it.

use std::{mem, time::Instant};

use flate2::{Compress, FlushCompress};
use transport_core::{StreamRecv, StreamTrySend};

use super::{ClientSession, CloseCause, MAX_SEND_PER_POLL, State, close_cause};
use crate::SequenceStore;

const OUTPUT_CAPACITY: usize = 64 * 1024;
// Bytes deflated per refill. Input that does not compress grows by a tenth
// at most, so half the output buffer has room for the whole chunk and its
// flush, and one call leaves nothing inside the compressor.
const INPUT_CHUNK: usize = OUTPUT_CAPACITY / 2;

/// One client's zlib stream and its deflated bytes not yet written.
pub(super) struct Deflater {
    compress: Compress,
    // `out[sent..filled]` waits for the socket
    out: Box<[u8]>,
    sent: usize,
    filled: usize,
}

impl Deflater {
    pub(super) fn new() -> Self {
        Self {
            // the fastest level: every client's stream is deflated on its
            // own, so the cost grows with the number of clients
            compress: Compress::new(flate2::Compression::fast(), true),
            out: vec![0; OUTPUT_CAPACITY].into_boxed_slice(),
            sent: 0,
            filled: 0,
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.sent == self.filled
    }

    // Deflate the front of `input` into the empty buffer, with a sync flush
    // so the client can inflate all of it. Returns the input bytes taken;
    // `None` when the compressor failed or took nothing.
    fn fill(&mut self, input: &[u8]) -> Option<usize> {
        let input = &input[..input.len().min(INPUT_CHUNK)];
        let (taken, filled) = (self.compress.total_in(), self.compress.total_out());
        self.compress
            .compress(input, &mut self.out, FlushCompress::Sync)
            .ok()?;

        self.sent = 0;
        self.filled = moved(self.compress.total_out(), filled, self.out.len());
        let taken = moved(self.compress.total_in(), taken, input.len());
        (taken > 0).then_some(taken)
    }
}

// bytes moved since `start`, within the slice bound `limit`
fn moved(total: u64, start: u64, limit: usize) -> usize {
    usize::try_from(total - start).map_or(limit, |bytes| bytes.min(limit))
}

impl<T: StreamRecv + StreamTrySend> ClientSession<T> {
    // the control packet, deflated once the bytes before it are written
    pub(super) fn write_control_deflated(&mut self, now: Instant) {
        if !self.send_deflated(now) || self.control.is_empty() {
            return;
        }

        // taken so the session can close while the packet is borrowed
        let mut control = mem::take(&mut self.control);
        if let Some(taken) = self.deflate(&control) {
            control.drain(..taken);
        }
        self.control = control;
        self.send_deflated(now);
    }

    // arena bytes from `offset`, a chunk at a time while the socket takes
    // each one whole
    pub(super) fn write_data_deflated(&mut self, now: Instant, store: &SequenceStore, offset: u64) {
        let mut offset = offset;
        let mut budget = MAX_SEND_PER_POLL;

        // `write_control_deflated` ran first: a control packet it could not
        // deflate left bytes in the buffer, so data never overtakes it
        while self.writable && self.send_deflated(now) {
            let pending = store.read_from(offset);
            let chunk = &pending[..pending.len().min(budget)];
            if chunk.is_empty() {
                break;
            }
            let Some(taken) = self.deflate(chunk) else {
                break;
            };

            offset += taken as u64;
            budget -= taken;
            self.state = State::Streaming { offset };
        }
    }

    // Write the deflated bytes left in the buffer. True once it is empty and
    // can be refilled.
    fn send_deflated(&mut self, now: Instant) -> bool {
        let (Some(transport), Some(deflater)) = (self.transport.as_mut(), self.deflater.as_mut())
        else {
            return false;
        };
        if deflater.is_empty() {
            return true;
        }
        if !self.writable {
            return false;
        }

        match transport.try_send(&deflater.out[deflater.sent..deflater.filled]) {
            Ok(sent) => {
                if sent > 0 {
                    self.last_send = now;
                }
                deflater.sent += sent;
                if !deflater.is_empty() {
                    self.writable = false;
                }
                deflater.is_empty()
            }
            Err(err) => {
                self.close(close_cause(&err));
                false
            }
        }
    }

    // Refill the empty buffer from `input`. Returns the bytes taken; `None`
    // closed the session.
    fn deflate(&mut self, input: &[u8]) -> Option<usize> {
        let taken = self.deflater.as_mut()?.fill(input);
        if taken.is_none() {
            tracing::error!("deflate failed, closing the client");
            self.close(CloseCause::Io);
        }
        taken
    }
}
