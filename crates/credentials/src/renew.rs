//! What a provider writes to renew a credential, and the view of the
//! credential that its renewal call gets.

use std::{
    thread,
    time::{Duration, SystemTime},
};

use crate::{Field, Fields, RenewError, schedule::Trigger};

/// A provider's renewal call: a refresh, or a login that may wait for a 2FA
/// prompt.
pub trait Renew {
    /// Runs the provider's requests and returns the token fields to store,
    /// each with its expiry. A label it doesn't return keeps its current value.
    ///
    /// # Errors
    ///
    /// The [`RenewError`] that says why the call failed, which sets how long
    /// the renewal waits before it calls again.
    fn renew(&mut self, attempt: &mut Attempt<'_>) -> Result<Fields, RenewError>;
}

/// The time a renewal reads and sleeps by.
pub trait Clock {
    /// The current time.
    fn now(&self) -> SystemTime;

    /// Blocks the calling thread for `duration`.
    fn sleep(&mut self, duration: Duration);
}

/// [`SystemTime::now`] and [`thread::sleep`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }

    fn sleep(&mut self, duration: Duration) {
        thread::sleep(duration);
    }
}

/// One renewal call's view of the credential.
pub struct Attempt<'a> {
    credential: &'a str,
    statics: &'a Fields,
    tokens: Option<&'a Fields>,
    trigger: Trigger,
    clock: &'a mut dyn Clock,
}

impl<'a> Attempt<'a> {
    pub(crate) fn new(
        credential: &'a str,
        statics: &'a Fields,
        tokens: Option<&'a Fields>,
        trigger: Trigger,
        clock: &'a mut dyn Clock,
    ) -> Self {
        Self {
            credential,
            statics,
            tokens,
            trigger,
            clock,
        }
    }

    /// The credential's name.
    #[must_use]
    pub fn credential(&self) -> &str {
        self.credential
    }

    /// The token field with this label, else the static field, expired or
    /// refused ones included.
    #[must_use]
    pub fn field(&self, label: &str) -> Option<&Field> {
        self.tokens
            .and_then(|tokens| tokens.get(label))
            .or_else(|| self.statics.get(label))
    }

    /// The renewal's time, for the expiries of the returned fields.
    #[must_use]
    pub fn now(&self) -> SystemTime {
        self.clock.now()
    }

    /// Waits on the renewal's clock, such as between two probes of a 2FA
    /// prompt.
    pub fn sleep(&mut self, duration: Duration) {
        self.clock.sleep(duration);
    }

    /// Why the renewal is due.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the refresh-or-login helper reads it")
    )]
    pub(crate) fn trigger(&self) -> Trigger {
        self.trigger
    }
}

#[cfg(test)]
mod tests;
