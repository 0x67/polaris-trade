//! The bounded queue between a feed thread and the session's poll, shared by
//! both gRPC links.

use source_sequenced::{LinkError, v1::FeedMessage};
use tokio::sync::mpsc::{self, error::TryRecvError};
use tonic::Streaming;

use crate::error::GrpcError;

/// A message of a call, or the end of the call, tagged with the subscribe
/// the call belongs to.
pub(crate) struct Delivery {
    generation: u64,
    item: Result<FeedMessage, LinkError>,
}

pub(crate) fn stopped() -> LinkError {
    LinkError::Transport(Box::new(GrpcError::Stopped))
}

/// Queue a call's messages, then its end, tagged with `generation`, until the
/// call ends or the session drops the queue. A full queue suspends the read,
/// so HTTP/2 flow control stalls the sender.
pub(crate) async fn forward(
    mut call: Streaming<FeedMessage>,
    generation: u64,
    deliver: mpsc::Sender<Delivery>,
) {
    loop {
        let item = match call.message().await {
            Ok(Some(message)) => Ok(message),
            Ok(None) => Err(LinkError::Ended),
            Err(status) => Err(LinkError::Transport(Box::new(status))),
        };
        let end = item.is_err();
        if deliver.send(Delivery { generation, item }).await.is_err() || end {
            return;
        }
    }
}

/// The session's end of the queue.
pub(crate) struct Inbox {
    deliveries: mpsc::Receiver<Delivery>,
    /// The end of the call, held back while the messages before it go out.
    ended: Option<LinkError>,
}

impl Inbox {
    pub(crate) fn new(deliveries: mpsc::Receiver<Delivery>) -> Self {
        Inbox {
            deliveries,
            ended: None,
        }
    }

    /// Forget an end held from a call that a new subscribe replaced.
    pub(crate) fn clear(&mut self) {
        self.ended = None;
    }

    /// Take up to `max` queued messages of `generation`, skipping those a
    /// replaced call left behind. Never blocks. A call's end comes after the
    /// messages queued before it, on the next call when this one handed out
    /// messages.
    #[inline]
    pub(crate) fn poll(
        &mut self,
        generation: u64,
        out: &mut Vec<FeedMessage>,
        max: usize,
    ) -> Result<usize, LinkError> {
        if let Some(end) = self.ended.take() {
            return Err(end);
        }
        let mut n = 0;
        while n < max {
            let delivery = match self.deliveries.try_recv() {
                Ok(delivery) => delivery,
                Err(TryRecvError::Disconnected) if n == 0 => return Err(stopped()),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => break,
            };
            if delivery.generation != generation {
                continue;
            }
            match delivery.item {
                Ok(message) => {
                    out.push(message);
                    n += 1;
                }
                Err(end) if n == 0 => return Err(end),
                Err(end) => {
                    self.ended = Some(end);
                    break;
                }
            }
        }
        Ok(n)
    }
}
