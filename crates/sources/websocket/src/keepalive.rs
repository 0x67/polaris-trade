//! When a channel's keepalive goes out and when its silence ends the channel.
//! Pure state over the times the source passes in, so the rules hold without
//! a socket.

use std::time::{Duration, Instant};

use crate::config::Keepalive;

/// Keepalive timer of one connection.
#[derive(Debug)]
pub(crate) struct KeepaliveState {
    next_send: Instant,
    /// The first send no message has followed yet.
    unanswered_since: Option<Instant>,
    /// The last keepalive is still in the library's write buffer.
    queued: bool,
}

/// What the source does for a channel after reading it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeepaliveAction {
    /// Nothing is due.
    Wait,
    /// Flush the keepalive still in the write buffer.
    Flush,
    /// Write the keepalive and flush it.
    Send,
    /// No message arrived for `waited` since the first unanswered send.
    Expired { waited: Duration },
}

impl KeepaliveState {
    /// Timer of a connection that finished connecting at `now`.
    pub(crate) fn started(now: Instant, keepalive: &Keepalive) -> Self {
        KeepaliveState {
            next_send: now + keepalive.interval,
            unanswered_since: None,
            queued: false,
        }
    }

    /// `delivered`: the poll read at least one message. `drained`: the poll
    /// read until the socket had nothing more, so silence can be judged.
    pub(crate) fn step(
        &mut self,
        now: Instant,
        delivered: bool,
        drained: bool,
        keepalive: &Keepalive,
    ) -> KeepaliveAction {
        if delivered {
            self.unanswered_since = None;
        }

        if drained
            && let Some(since) = self.unanswered_since
            && now >= since + keepalive.timeout
        {
            return KeepaliveAction::Expired {
                waited: now - since,
            };
        }

        // a keepalive behind a stalled socket holds the next one back, so
        // the library's unbounded write buffer cannot pile them up
        if self.queued {
            KeepaliveAction::Flush
        } else if now >= self.next_send {
            KeepaliveAction::Send
        } else {
            KeepaliveAction::Wait
        }
    }

    /// The keepalive was handed to the library, flushed or not.
    pub(crate) fn sent(&mut self, now: Instant, keepalive: &Keepalive) {
        self.next_send = now + keepalive.interval;
        self.unanswered_since.get_or_insert(now);
    }

    /// A write or flush returned `WouldBlock`.
    pub(crate) fn blocked(&mut self) {
        self.queued = true;
    }

    /// A flush completed.
    pub(crate) fn flushed(&mut self) {
        self.queued = false;
    }
}

#[cfg(test)]
mod tests;
