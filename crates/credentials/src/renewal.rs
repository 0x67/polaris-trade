//! Renews one credential when its schedule says, stores the new token fields
//! and then publishes them to readers.

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use crate::{
    Credential, CredentialError, CredentialHandle, Fields, KeychainFailure, RenewError, TokenStore,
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
        if self.unsaved {
            self.save_published();
        }

        let trigger = match self
            .schedule
            .due(&self.handle.snapshot(), now, &self.timing)
        {
            Due::Now(trigger) => trigger,
            due => return self.next_poll(due, now),
        };
        self.renew_now(trigger);

        // count from the call's end: a login can take its whole approval limit
        let now = self.clock.now();
        let due = self
            .schedule
            .due(&self.handle.snapshot(), now, &self.timing);
        self.next_poll(due, now)
    }

    fn renew_now(&mut self, trigger: Trigger) {
        let current = self
            .handle
            .snapshot()
            .tokens()
            .map(|tokens| Arc::clone(&tokens.fields));
        let credential = self.handle.name();
        tracing::info!(credential = %credential, trigger = ?trigger, "renewal started");

        let mut attempt = Attempt::new(
            credential,
            &self.statics,
            current.as_deref(),
            trigger,
            &mut self.clock,
        );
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
