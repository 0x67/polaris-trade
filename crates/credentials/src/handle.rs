//! What readers hold: the current fields of one credential, read from memory.

use std::{
    sync::{
        Arc, Condvar, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, SystemTime},
};

use crate::{CredentialError, Fields, Secret};

/// How often [`CredentialHandle::wait_ready`] checks its stop flag.
const STOP_CHECK: Duration = Duration::from_secs(1);

/// A reader's view of one credential. Clones share one state, which the
/// renewal publishes new token fields to; a read never waits for a renewal.
#[derive(Clone)]
pub struct CredentialHandle {
    shared: Arc<Shared>,
}

struct Shared {
    name: String,
    statics: Arc<Fields>,
    state: Mutex<TokenState>,
    published: Condvar,
}

#[derive(Clone)]
pub(crate) enum TokenState {
    /// No token yet: the first login hasn't succeeded.
    Missing,
    Valid(Tokens),
    /// A reader reported that the provider refused these tokens.
    Refused(Tokens),
}

impl TokenState {
    /// The published tokens, refused or not.
    pub(crate) fn tokens(&self) -> Option<&Tokens> {
        match self {
            Self::Missing => None,
            Self::Valid(tokens) | Self::Refused(tokens) => Some(tokens),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Tokens {
    pub(crate) fields: Arc<Fields>,
    pub(crate) generation: u64,
    /// When these fields replaced the previous ones, the start of their
    /// lifetime for the renewal schedule.
    pub(crate) published_at: SystemTime,
}

/// One read: the static fields and the token fields of one generation.
#[derive(Clone, Debug)]
pub struct Current {
    statics: Arc<Fields>,
    tokens: Arc<Fields>,
    generation: u64,
}

impl Current {
    /// The token field with this label, else the static field.
    #[must_use]
    pub fn field(&self, label: &str) -> Option<&Secret> {
        self.tokens
            .get(label)
            .or_else(|| self.statics.get(label))
            .map(|field| &field.value)
    }
}

/// How [`CredentialHandle::wait_ready`] ended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WaitOutcome {
    /// A read would succeed.
    Ready,
    /// The stop flag was set first.
    Stopped,
}

impl CredentialHandle {
    /// A handle with `statics` and no token yet, so reads fail with
    /// `LoginInProgress` until the first publish.
    pub(crate) fn new(name: String, statics: Arc<Fields>) -> Self {
        let shared = Shared {
            name,
            statics,
            state: Mutex::new(TokenState::Missing),
            published: Condvar::new(),
        };
        Self {
            shared: Arc::new(shared),
        }
    }

    /// The credential's name.
    #[must_use]
    pub fn name(&self) -> &str {
        &self.shared.name
    }

    /// The current fields, from memory.
    ///
    /// # Errors
    ///
    /// [`CredentialError::LoginInProgress`] before the first login,
    /// [`CredentialError::Refused`] after a reader reported the current tokens
    /// refused, and [`CredentialError::Expired`] from the instant any token
    /// field expires. Each names the credential.
    pub fn read(&self, now: SystemTime) -> Result<Current, CredentialError> {
        self.current(&self.state(), now)
    }

    /// Marks `current`'s tokens refused, so reads fail with `Refused` until the
    /// next publish. A report about tokens that a publish has replaced does
    /// nothing.
    pub fn report_refused(&self, current: &Current) {
        let newly_refused = {
            let mut state = self.state();
            match &*state {
                TokenState::Valid(tokens) if tokens.generation == current.generation => {
                    let tokens = tokens.clone();
                    *state = TokenState::Refused(tokens);
                    true
                }
                _ => false,
            }
        };

        // logged after the unlock: a subscriber may write to a file
        if newly_refused {
            tracing::warn!(credential = %self.shared.name, "token refused");
        }
    }

    /// Blocks until a read at the system time would succeed, or `stop` is
    /// set. Checks `stop` every second.
    pub fn wait_ready(&self, stop: &AtomicBool) -> WaitOutcome {
        let mut state = self.state();
        loop {
            if stop.load(Ordering::Relaxed) {
                return WaitOutcome::Stopped;
            }
            if self.current(&state, SystemTime::now()).is_ok() {
                return WaitOutcome::Ready;
            }
            state = self
                .shared
                .published
                .wait_timeout(state, STOP_CHECK)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }

    /// Replaces the token fields with `tokens`, published at `at`, one
    /// generation on, and wakes every `wait_ready`.
    pub(crate) fn publish(&self, tokens: Fields, at: SystemTime) {
        {
            let mut state = self.state();
            let generation = state.tokens().map_or(1, |current| current.generation + 1);
            *state = TokenState::Valid(Tokens {
                fields: Arc::new(tokens),
                generation,
                published_at: at,
            });
        }
        self.shared.published.notify_all();
    }

    /// A copy of the token state, for the renewal's checks.
    pub(crate) fn snapshot(&self) -> TokenState {
        self.state().clone()
    }

    /// The state, also after a panic in another holder: every write replaces
    /// the whole state, so none leaves it half done.
    fn state(&self) -> MutexGuard<'_, TokenState> {
        self.shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn current(&self, state: &TokenState, now: SystemTime) -> Result<Current, CredentialError> {
        let credential = || self.shared.name.clone();
        let tokens = match state {
            TokenState::Missing => {
                return Err(CredentialError::LoginInProgress {
                    credential: credential(),
                });
            }
            TokenState::Refused(_) => {
                return Err(CredentialError::Refused {
                    credential: credential(),
                });
            }
            TokenState::Valid(tokens) => tokens,
        };

        if tokens
            .fields
            .earliest_expiry()
            .is_some_and(|expiry| now >= expiry)
        {
            return Err(CredentialError::Expired {
                credential: credential(),
            });
        }
        Ok(Current {
            statics: Arc::clone(&self.shared.statics),
            tokens: Arc::clone(&tokens.fields),
            generation: tokens.generation,
        })
    }
}

#[cfg(test)]
mod tests;
