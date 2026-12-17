//! Renews one credential when its schedule says, stores the new token fields
//! and then publishes them to readers.

use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{
    Credential, CredentialError, CredentialHandle, Fields, KeychainFailure, RenewError, TokenStore,
    handle::TokenState,
    renew::{Attempt, Clock, Renew, SystemClock},
    schedule::{Due, Schedule, Timing, Trigger, after_prompt},
};

/// The renewal of one credential. Load each credential name once per process:
/// two renewals of one name would each renew it.
pub struct Renewal<R, S, C = SystemClock> {
    handle: CredentialHandle,
    statics: Arc<Fields>,
    store: S,
    renew: R,
    timing: Timing,
    clock: C,
    schedule: Schedule,
    /// The published tokens failed to save, and the next poll saves them.
    unsaved: bool,
    /// The generation whose expiry was logged.
    expired_generation: Option<u64>,
}

impl<R: Renew, S: TokenStore> Renewal<R, S> {
    /// A renewal that calls `renew` when the credential is due. Stored tokens
    /// are published at once; without them, reads say a login is in progress
    /// until the first renewal succeeds.
    ///
    /// # Errors
    ///
    /// [`CredentialError::Timing`] when `timing.margin` isn't longer than
    /// `timing.approval_limit`, since a login that waits its whole approval
    /// limit would then end after the tokens expire.
    pub fn new(
        credential: Credential<S>,
        renew: R,
        timing: Timing,
    ) -> Result<Self, CredentialError> {
        Self::with_clock(credential, renew, timing, SystemClock)
    }
}

impl<R: Renew + Send + 'static, S: TokenStore> Renewal<R, S> {
    /// Moves the renewal to a thread named `renew-<credential>`, which calls
    /// [`poll`](Self::poll) with the system time and parks until the time it
    /// returns. A host with no renewable credential starts none.
    ///
    /// # Errors
    ///
    /// The thread can't be started.
    pub fn spawn(mut self) -> io::Result<RenewalThread> {
        let stop = Arc::new(AtomicBool::new(false));
        let stopped = Arc::clone(&stop);
        let thread = thread::Builder::new()
            .name(format!("renew-{}", self.handle.name()))
            .spawn(move || {
                while !stopped.load(Ordering::Relaxed) {
                    let next = self.poll(SystemTime::now());
                    let wait = next.duration_since(SystemTime::now()).unwrap_or_default();
                    thread::park_timeout(wait);
                }
            })?;

        Ok(RenewalThread {
            stop,
            thread: thread.thread().clone(),
        })
    }
}

/// The thread a [`Renewal`] runs on. Dropping it asks the thread to stop and
/// doesn't wait: a renewal call in progress finishes first, or ends with the
/// process.
#[must_use = "dropping it stops the renewal thread"]
pub struct RenewalThread {
    stop: Arc<AtomicBool>,
    thread: thread::Thread,
}

impl Drop for RenewalThread {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.unpark();
    }
}

impl<R: Renew, S: TokenStore, C: Clock> Renewal<R, S, C> {
    pub(crate) fn with_clock(
        credential: Credential<S>,
        renew: R,
        timing: Timing,
        clock: C,
    ) -> Result<Self, CredentialError> {
        let Credential {
            config,
            statics,
            tokens,
            store,
        } = credential;
        if timing.margin <= timing.approval_limit {
            return Err(CredentialError::Timing {
                credential: config.name,
            });
        }

        let handle = CredentialHandle::new(config.name, Arc::clone(&statics));
        if let Some(tokens) = tokens {
            handle.publish(tokens, clock.now());
        }
        Ok(Self {
            handle,
            statics,
            store,
            renew,
            timing,
            clock,
            schedule: Schedule::default(),
            unsaved: false,
            expired_generation: None,
        })
    }

    /// A handle for readers, sharing the fields this renewal publishes.
    #[must_use]
    pub fn handle(&self) -> CredentialHandle {
        self.handle.clone()
    }

    /// Runs a due renewal and returns when to call again, at most
    /// `check_interval` later. Calls the store and the provider, so call it on
    /// a thread that no reader waits for.
    pub fn poll(&mut self, now: SystemTime) -> SystemTime {
        let state = self.handle.snapshot();
        self.log_expiry(&state, now);
        let due = self.schedule.due(&state, now, &self.timing);

        // another process may have renewed since: a retried save would
        // overwrite its tokens, and a call would renew them a second time
        if (self.unsaved || matches!(due, Due::Now(_))) && self.adopt_newer_stored() {
            return self.next_poll_after_work();
        }
        if self.unsaved {
            self.save_published();
        }

        let Due::Now(trigger) = due else {
            return self.next_poll(due, now);
        };
        self.renew_now(trigger);
        self.next_poll_after_work()
    }

    /// Logs the first poll after a generation's earliest expiry, from which
    /// reads fail with `Expired`.
    fn log_expiry(&mut self, state: &TokenState, now: SystemTime) {
        let Some(tokens) = state.tokens() else {
            return;
        };
        let expired = tokens
            .fields
            .earliest_expiry()
            .is_some_and(|expiry| now >= expiry);
        if expired && self.expired_generation != Some(tokens.generation) {
            self.expired_generation = Some(tokens.generation);
            tracing::error!(credential = %self.handle.name(), "credential expired");
        }
    }

    /// Publishes stored tokens that expire later than the published ones.
    /// A failed re-read counts as no stored tokens.
    fn adopt_newer_stored(&mut self) -> bool {
        let credential = self.handle.name();
        let stored = match self.store.load(credential) {
            Ok(stored) => stored,
            Err(error) => {
                tracing::warn!(credential = %credential, %error, "token store re-read failed");
                return false;
            }
        };

        let published = self
            .handle
            .snapshot()
            .tokens()
            .and_then(|tokens| tokens.fields.earliest_expiry());
        let Some(stored) = stored.filter(|stored| stored.earliest_expiry() > published) else {
            return false;
        };

        let expires_unix = stored.earliest_expiry().map(unix_seconds);
        self.handle.publish(stored, self.clock.now());
        self.schedule.renewed();
        self.unsaved = false;
        tracing::info!(credential = %credential, expires_unix, "stored tokens adopted");
        true
    }

    fn renew_now(&mut self, trigger: Trigger) {
        let current = self
            .handle
            .snapshot()
            .tokens()
            .map(|tokens| Arc::clone(&tokens.fields));
        let credential = self.handle.name();
        tracing::info!(credential = %credential, trigger = ?trigger, "renewal started");

        let mut attempt = Attempt {
            credential,
            statics: &self.statics,
            tokens: current.as_deref(),
            trigger,
            timing: &self.timing,
            clock: &mut self.clock,
        };
        let result = self.renew.renew(&mut attempt);

        let at = self.clock.now();
        match result {
            Ok(fields) => self.publish_renewed(fields, current.as_deref(), at),
            Err(error) => self.back_off(&error, at),
        }
    }

    /// Stores `fields` over the current tokens, then publishes them.
    fn publish_renewed(&mut self, fields: Fields, current: Option<&Fields>, at: SystemTime) {
        let tokens = match current {
            Some(current) => fields.merged_over(current),
            None => fields,
        };
        self.save(&tokens);

        let expires_unix = tokens.earliest_expiry().map(unix_seconds);
        self.handle.publish(tokens, at);
        self.schedule.renewed();
        tracing::info!(
            credential = %self.handle.name(),
            expires_unix,
            "credential renewed"
        );
    }

    /// Readers keep the current fields; the log level says whether they
    /// still can.
    fn back_off(&mut self, error: &RenewError, at: SystemTime) {
        let retry_unix = unix_seconds(self.schedule.failed(error, at, &self.timing));
        let credential = self.handle.name();
        if !after_prompt(error) && self.handle.read(at).is_ok() {
            tracing::warn!(credential = %credential, %error, retry_unix, "renewal failed");
        } else {
            tracing::error!(credential = %credential, %error, retry_unix, "renewal failed");
        }
    }

    fn save_published(&mut self) {
        if let Some(tokens) = self.handle.snapshot().tokens() {
            self.save(&tokens.fields);
        }
    }

    /// A failed save is retried at the next poll, except one too long for the
    /// Keychain, which would fail again; those tokens stay in memory only.
    fn save(&mut self, tokens: &Fields) {
        let credential = self.handle.name();
        match self.store.save(credential, tokens) {
            Ok(()) => self.unsaved = false,
            Err(CredentialError::Keychain {
                failure: KeychainFailure::TooLong { .. },
                ..
            }) => {
                self.unsaved = false;
                tracing::warn!(
                    credential = %credential,
                    "tokens too long for the Keychain are kept in memory only"
                );
            }
            Err(error) => {
                self.unsaved = true;
                tracing::error!(credential = %credential, %error, "token save failed");
            }
        }
    }

    /// The due time after a call or an adoption, counted from the clock: a
    /// login can take its whole approval limit.
    fn next_poll_after_work(&self) -> SystemTime {
        let now = self.clock.now();
        let due = self
            .schedule
            .due(&self.handle.snapshot(), now, &self.timing);
        self.next_poll(due, now)
    }

    /// The due time, at most `check_interval` from `now`. A renewal still due
    /// right after one ran waits a whole interval, so a provider that returns
    /// expired tokens isn't called in a loop.
    fn next_poll(&self, due: Due, now: SystemTime) -> SystemTime {
        let latest = now + self.timing.check_interval;
        match due {
            Due::At(at) => at.min(latest),
            Due::Now(_) | Due::Never => latest,
        }
    }
}

fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

#[cfg(test)]
mod tests;
