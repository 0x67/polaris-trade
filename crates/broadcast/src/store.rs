//! One upstream session held in memory as finished Sequenced Data packets.
//!
//! The arena is `Length[2 BE] | 'S' | payload` per message, back to back, so a
//! send to a client is a slice of it with no framing and no copy per message.
//! A reader keeps a byte offset into the arena as its position.

use std::{collections::TryReserveError, fmt};

use client_soupbintcp::{PacketType, codec};

use crate::BroadcastError;

// messages per index entry: 8 bytes of index per 64 messages, and a lookup
// steps over at most 63 length prefixes
const INDEX_STRIDE: u64 = 64;
const LENGTH_PREFIX: usize = 2;

/// Room reserved before the first append, so a normal session never waits on
/// a reallocation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Capacity {
    /// Messages in one session.
    pub messages: u64,
    /// Bytes of one session as packets: each message's payload plus 3.
    pub bytes: u64,
}

impl Default for Capacity {
    /// 32 million messages and 1 GiB, about twice a busy equities day.
    fn default() -> Self {
        Self {
            messages: 32_000_000,
            bytes: 1 << 30,
        }
    }
}

/// What [`SequenceStore::append`] did with a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Appended {
    /// The message is the newest in the store.
    Stored,
    /// The sequence was stored before; the store is unchanged.
    Repeat,
}

/// Every message of one upstream session, in sequence order from 1.
///
/// Any source appends through [`append`](Self::append); the store reads no
/// payload and does no I/O. [`epoch`](Self::epoch) changes on every
/// [`start_session`](Self::start_session), so a reader holding an offset from
/// an earlier session can tell that the offset is stale.
pub struct SequenceStore {
    // upstream session id, space padded; `None` before the first session
    session: Option<[u8; 10]>,
    epoch: u32,
    arena: Vec<u8>,
    // arena offset of sequences 1, 65, 129, ...
    index: Vec<usize>,
    next_sequence: u64,
    ended: bool,
    grew: bool,
}

// a derived `Debug` would print the whole arena, a gigabyte on a full day
impl fmt::Debug for SequenceStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SequenceStore")
            .field("session", &self.session)
            .field("epoch", &self.epoch)
            .field("next_sequence", &self.next_sequence)
            .field("ended", &self.ended)
            .field("arena_bytes", &self.arena.len())
            .finish_non_exhaustive()
    }
}

impl SequenceStore {
    /// Empty store with `capacity` reserved and no session.
    ///
    /// # Panics
    ///
    /// When the reservation exceeds what the allocator can give.
    #[must_use]
    pub fn with_capacity(capacity: Capacity) -> Self {
        Self::try_with_capacity(capacity)
            .unwrap_or_else(|err| panic!("cannot reserve the store: {err}"))
    }

    /// [`with_capacity`](Self::with_capacity) for a caller that reports a
    /// reservation it cannot get, such as one read from a config.
    ///
    /// # Errors
    ///
    /// When the reservation exceeds what the allocator can give.
    pub fn try_with_capacity(capacity: Capacity) -> Result<Self, TryReserveError> {
        let entries = capacity.messages.div_ceil(INDEX_STRIDE);
        let mut arena = Vec::new();
        arena.try_reserve_exact(saturating_usize(capacity.bytes))?;
        let mut index = Vec::new();
        index.try_reserve_exact(saturating_usize(entries))?;

        Ok(Self {
            session: None,
            epoch: 0,
            arena,
            index,
            next_sequence: 1,
            ended: false,
            grew: false,
        })
    }

    /// Start an empty session under `session`, with the next sequence at 1 and
    /// a new epoch. Reserved memory is kept.
    pub fn start_session(&mut self, session: [u8; 10]) {
        self.arena.clear();
        self.index.clear();
        self.session = Some(session);
        self.epoch += 1;
        self.next_sequence = 1;
        self.ended = false;
        self.grew = false;
    }

    /// Mark the session ended: its messages stay readable and every later
    /// append is refused until the next [`start_session`](Self::start_session).
    pub fn end_session(&mut self) {
        self.ended = self.session.is_some();
    }

    /// Store `payload` as message `sequence` of the live session. A sequence
    /// below [`next_sequence`](Self::next_sequence), 0 included, is a
    /// [`Appended::Repeat`].
    ///
    /// # Errors
    ///
    /// [`BroadcastError::NoSession`] before the first session and after
    /// [`end_session`](Self::end_session); [`BroadcastError::SequenceGap`] when
    /// `sequence` is above [`next_sequence`](Self::next_sequence);
    /// [`BroadcastError::Wire`] when `payload` does not fit a packet. Nothing
    /// is stored on error.
    #[inline]
    pub fn append(&mut self, sequence: u64, payload: &[u8]) -> Result<Appended, BroadcastError> {
        if self.session.is_none() || self.ended {
            return Err(BroadcastError::NoSession);
        }
        if sequence < self.next_sequence {
            return Ok(Appended::Repeat);
        }
        if sequence > self.next_sequence {
            return Err(BroadcastError::SequenceGap {
                expected: self.next_sequence,
                got: sequence,
            });
        }

        let offset = self.arena.len();
        let reserved = (self.arena.capacity(), self.index.capacity());
        codec::encode_packet(&mut self.arena, PacketType::SequencedData, payload)?;
        if (sequence - 1).is_multiple_of(INDEX_STRIDE) {
            self.index.push(offset);
        }
        self.next_sequence += 1;

        if reserved != (self.arena.capacity(), self.index.capacity()) && !self.grew {
            self.grew = true;
            warn_grown(sequence, reserved.0);
        }
        Ok(Appended::Stored)
    }

    /// Session id of the newest session, space padded; `None` before the first.
    #[must_use]
    pub fn session(&self) -> Option<&[u8; 10]> {
        self.session.as_ref()
    }

    /// Count of sessions started so far.
    #[must_use]
    pub fn epoch(&self) -> u32 {
        self.epoch
    }

    /// Whether the newest session has ended.
    #[must_use]
    pub fn ended(&self) -> bool {
        self.ended
    }

    /// Sequence the next stored message takes: 1 when empty.
    #[must_use]
    pub fn next_sequence(&self) -> u64 {
        self.next_sequence
    }

    /// Arena offset just past the newest message.
    #[must_use]
    pub fn end_offset(&self) -> u64 {
        self.arena.len() as u64
    }

    /// Arena offset where message `sequence` starts, or
    /// [`end_offset`](Self::end_offset) for
    /// [`next_sequence`](Self::next_sequence). `None` for 0 and for a sequence
    /// beyond the next one.
    ///
    /// Steps over at most 63 length prefixes, so call it at login, not per
    /// message.
    #[must_use]
    pub fn offset_of(&self, sequence: u64) -> Option<u64> {
        if sequence == 0 || sequence > self.next_sequence {
            return None;
        }
        if sequence == self.next_sequence {
            return Some(self.end_offset());
        }

        let entry = usize::try_from((sequence - 1) / INDEX_STRIDE).ok()?;
        let mut offset = *self.index.get(entry)?;
        for _ in 0..(sequence - 1) % INDEX_STRIDE {
            offset = self.next_packet(offset);
        }
        Some(offset as u64)
    }

    /// Sequence of the first message that starts at or after `offset`:
    /// [`next_sequence`](Self::next_sequence) at or past
    /// [`end_offset`](Self::end_offset).
    ///
    /// A binary search over the index plus the same walk as
    /// [`offset_of`](Self::offset_of); not for the per-message path.
    #[must_use]
    pub fn sequence_at(&self, offset: u64) -> u64 {
        let Ok(offset) = usize::try_from(offset) else {
            return self.next_sequence;
        };
        let entries = self.index.partition_point(|&start| start <= offset);
        let Some(entry) = entries.checked_sub(1) else {
            return self.next_sequence;
        };

        let mut at = self.index[entry];
        let mut sequence = entry as u64 * INDEX_STRIDE + 1;
        while at < offset && at < self.arena.len() {
            at = self.next_packet(at);
            sequence += 1;
        }
        sequence
    }

    /// Packets from `offset` to the newest message; empty at or past
    /// [`end_offset`](Self::end_offset).
    #[inline]
    #[must_use]
    pub fn read_from(&self, offset: u64) -> &[u8] {
        usize::try_from(offset)
            .ok()
            .and_then(|start| self.arena.get(start..))
            .unwrap_or_default()
    }

    // offset of the packet after the one at `offset`
    fn next_packet(&self, offset: usize) -> usize {
        let length = u16::from_be_bytes([self.arena[offset], self.arena[offset + 1]]);
        offset + LENGTH_PREFIX + usize::from(length)
    }
}

// a reservation no allocator can give fails in `Vec::with_capacity`, not here
fn saturating_usize(value: u64) -> usize {
    usize::try_from(value).unwrap_or(usize::MAX)
}

#[cold]
fn warn_grown(sequence: u64, reserved_bytes: usize) {
    tracing::warn!(
        sequence,
        reserved_bytes,
        "sequence store grew past its reserved capacity"
    );
}

#[cfg(test)]
mod tests;
