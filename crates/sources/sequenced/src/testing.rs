//! A link that plays scripted subscriptions, and the scenarios every link
//! passes under a [`SequencedSource`], for tests of links and of what runs
//! them.
//!
//! [`SequencedSource`]: crate::SequencedSource

mod cases;

use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, PoisonError},
};

pub use cases::{LinkCase, run_link_cases};

use crate::{
    error::LinkError,
    source::SequencedLink,
    v1::{Cursor, FeedMessage},
};

/// What one subscribe call meets.
#[derive(Clone, Debug)]
pub enum Script {
    /// The subscribe fails: the server turns the request down.
    Refuse,
    /// The subscribe succeeds, and `poll` hands out `messages` in order. Once
    /// they run out, `poll` returns `Ok(0)` for good, or fails once when
    /// `then_fail` is set.
    Serve {
        /// Messages of this subscription.
        messages: Vec<FeedMessage>,
        /// End the subscription with [`LinkError::Ended`] after the last one.
        then_fail: bool,
    },
}

/// The cursors of every subscribe a server accepted, in order. Clones share
/// one log, so a server thread records into it while the test reads it.
#[derive(Clone, Debug, Default)]
pub struct SubscribeLog(Arc<Mutex<Vec<Vec<Cursor>>>>);

impl SubscribeLog {
    /// Record an accepted subscribe.
    pub fn record(&self, cursors: Vec<Cursor>) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(cursors);
    }

    /// Every subscribe so far.
    #[must_use]
    pub fn calls(&self) -> Vec<Vec<Cursor>> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// A [`SequencedLink`] that meets each subscribe with the next [`Script`].
/// With no script left, a subscribe fails.
#[derive(Debug)]
pub struct ScriptedLink {
    scripts: VecDeque<Script>,
    serving: VecDeque<FeedMessage>,
    then_fail: bool,
    log: SubscribeLog,
}

impl ScriptedLink {
    /// A link that plays `scripts`, one per subscribe call.
    #[must_use]
    pub fn new(scripts: Vec<Script>) -> Self {
        ScriptedLink {
            scripts: scripts.into(),
            serving: VecDeque::new(),
            then_fail: false,
            log: SubscribeLog::default(),
        }
    }

    /// A handle that reads the subscribe calls after the link moves into a
    /// source.
    #[must_use]
    pub fn log(&self) -> SubscribeLog {
        self.log.clone()
    }
}

impl SequencedLink for ScriptedLink {
    fn subscribe(&mut self, cursors: &[Cursor]) -> Result<(), LinkError> {
        self.serving.clear();
        self.then_fail = false;
        match self.scripts.pop_front() {
            Some(Script::Serve {
                messages,
                then_fail,
            }) => {
                self.log.record(cursors.to_vec());
                self.serving = messages.into();
                self.then_fail = then_fail;
                Ok(())
            }
            Some(Script::Refuse) | None => Err(LinkError::Ended),
        }
    }

    fn poll(&mut self, out: &mut Vec<FeedMessage>, max: usize) -> Result<usize, LinkError> {
        if self.serving.is_empty() && self.then_fail {
            self.then_fail = false;
            return Err(LinkError::Ended);
        }
        let n = max.min(self.serving.len());
        out.extend(self.serving.drain(..n));
        Ok(n)
    }
}
