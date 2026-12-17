//! What a provider writes to renew a credential, the view of the credential
//! that its renewal call gets, and the helpers it builds the call from.

use std::{
    thread,
    time::{Duration, SystemTime},
};

use crate::{
    Field, Fields, RenewError, TokenStore, label,
    schedule::{Timing, Trigger},
};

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
    pub(crate) credential: &'a str,
    pub(crate) statics: &'a Fields,
    pub(crate) tokens: Option<&'a Fields>,
    pub(crate) trigger: Trigger,
    /// When the last renewal in this process succeeded.
    pub(crate) last_renewed: Option<SystemTime>,
    pub(crate) timing: &'a Timing,
    pub(crate) store: &'a dyn TokenStore,
    pub(crate) clock: &'a mut dyn Clock,
}

impl Attempt<'_> {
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

    /// Stored tokens newer than this attempt's, as after another process
    /// renewed them.
    fn reload_newer(&self) -> Option<Fields> {
        newer_stored(self.store, self.credential, self.tokens)
    }

    /// Whether the last renewal succeeded less than `replaced_window` ago.
    fn renewed_recently(&self) -> bool {
        self.last_renewed.is_some_and(|at| {
            self.now()
                .duration_since(at)
                .map_or(true, |since| since < self.timing.replaced_window)
        })
    }
}

/// The stored tokens of `credential` when their earliest expiry is later
/// than that of `published`, as after another process renewed them. A failed
/// re-read logs a warning and counts as no stored tokens.
pub(crate) fn newer_stored(
    store: &dyn TokenStore,
    credential: &str,
    published: Option<&Fields>,
) -> Option<Fields> {
    let stored = match store.load(credential) {
        Ok(stored) => stored?,
        Err(error) => {
            tracing::warn!(credential = %credential, %error, "token store re-read failed");
            return None;
        }
    };
    let published = published.and_then(Fields::earliest_expiry);
    (stored.earliest_expiry() > published).then_some(stored)
}

/// Refreshes with an unexpired `refresh` field, else logs in.
///
/// A refused refresh re-reads the store and returns newer stored tokens, as
/// after another process renewed them. Otherwise it logs in, unless the last
/// renewal succeeded less than `replaced_window` ago: another session on the
/// same account and platform is then likely active, and the call returns
/// [`RenewError::SessionReplaced`]. Without a usable `refresh` field, an
/// attempt triggered by a refused token within that window returns it too. A
/// refresh that fails another way returns its error without a login, so a
/// refresh endpoint that is down doesn't send a 2FA prompt.
///
/// # Errors
///
/// The error of `refresh` or `login`, or [`RenewError::SessionReplaced`].
pub fn refresh_or_login(
    attempt: &mut Attempt<'_>,
    refresh: impl FnOnce(&mut Attempt<'_>) -> Result<Fields, RenewError>,
    login: impl FnOnce(&mut Attempt<'_>) -> Result<Fields, RenewError>,
) -> Result<Fields, RenewError> {
    let now = attempt.now();
    let refreshable = attempt
        .field(label::REFRESH)
        .is_some_and(|field| field.expires.is_none_or(|expires| now < expires));

    if refreshable {
        match refresh(attempt) {
            Err(RenewError::RefreshRefused) => {}
            result => return result,
        }
        if let Some(stored) = attempt.reload_newer() {
            return Ok(stored);
        }
        if attempt.renewed_recently() {
            return Err(RenewError::SessionReplaced);
        }
    } else if attempt.trigger == Trigger::Refused && attempt.renewed_recently() {
        return Err(RenewError::SessionReplaced);
    }
    login(attempt)
}

/// A 2FA probe's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Probe<T> {
    /// The prompt was approved. `T` is whatever the provider needs next, such
    /// as the tokens the probe returned.
    Approved(T),
    /// No answer yet.
    Pending,
    /// The prompt was declined.
    Refused,
}

/// Calls `probe` every `probe_interval` until it returns
/// [`Probe::Approved`] or [`Probe::Refused`], or `approval_limit` passes.
/// The time and the sleep between probes come from the attempt's clock.
///
/// # Errors
///
/// [`RenewError::ApprovalRefused`] for a declined prompt,
/// [`RenewError::ApprovalUnanswered`] once `approval_limit` passes, and the
/// first error `probe` returns.
pub fn wait_for_approval<T>(
    attempt: &mut Attempt<'_>,
    mut probe: impl FnMut() -> Result<Probe<T>, RenewError>,
) -> Result<T, RenewError> {
    let limit = attempt.timing.approval_limit;
    let deadline = attempt.now() + limit;
    loop {
        match probe()? {
            Probe::Approved(value) => return Ok(value),
            Probe::Refused => return Err(RenewError::ApprovalRefused),
            Probe::Pending => {}
        }
        if attempt.now() >= deadline {
            return Err(RenewError::ApprovalUnanswered { limit });
        }
        attempt.sleep(attempt.timing.probe_interval);
    }
}

#[cfg(test)]
mod tests;
