//! When a renewal is due and how long to wait after a failed one. No I/O and
//! no clock reads: every function takes its times.

use std::time::{Duration, SystemTime};

use crate::{RenewError, handle::TokenState};

/// How a renewal paces its checks, logins and retries.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// The longest wait between two checks of a renewal. Default 1 min.
    pub check_interval: Duration,
    /// How long before the earliest token expiry a renewal is due. A token
    /// that lives less than twice this is renewed at half its lifetime.
    /// Default 30 min.
    pub margin: Duration,
    /// How long a login waits for the 2FA prompt to be answered. Default 5 min.
    pub approval_limit: Duration,
    /// How often a login asks whether the prompt was answered. Default 5 s.
    pub probe_interval: Duration,
    /// The wait after a failed request, a refused refresh token or a response
    /// without a needed field. Default 15 s, doubling to 15 min.
    pub retry: Backoff,
    /// The wait after a refused login, a refused or unanswered prompt or a
    /// replaced session, so the phone isn't prompted again at once. Default
    /// 15 min, doubling to 2 h.
    pub after_prompt: Backoff,
    /// A refusal within this time of the last renewal means another session
    /// logged in on the same account. Default 10 min.
    pub replaced_window: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self {
            check_interval: Duration::from_mins(1),
            margin: Duration::from_mins(30),
            approval_limit: Duration::from_mins(5),
            probe_interval: Duration::from_secs(5),
            retry: Backoff {
                first: Duration::from_secs(15),
                max: Duration::from_mins(15),
            },
            after_prompt: Backoff {
                first: Duration::from_mins(15),
                max: Duration::from_hours(2),
            },
            replaced_window: Duration::from_mins(10),
        }
    }
}

/// A wait that doubles with each failure in a row.
#[derive(Clone, Copy, Debug)]
pub struct Backoff {
    /// The shortest wait.
    pub first: Duration,
    /// The longest wait.
    pub max: Duration,
}

/// Why a renewal is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Trigger {
    /// No login has succeeded yet.
    NoToken,
    /// The earliest token field expires soon, or has expired.
    Expiring,
    /// A reader reported the current tokens refused.
    Refused,
}

/// When the next renewal is due.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Due {
    At(SystemTime),
    Now(Trigger),
    /// No token field expires, so only a refusal makes a renewal due.
    Never,
}

/// A credential's renewal state between checks.
#[derive(Default)]
pub(crate) struct Schedule {
    status: Status,
    /// When the last renewal, or adoption of stored tokens, succeeded.
    last_renewed: Option<SystemTime>,
}

#[derive(Default)]
enum Status {
    #[default]
    Waiting,
    /// The last renewal failed; `wait` is how long the retry waits.
    Backoff {
        retry_at: SystemTime,
        wait: Duration,
    },
}

impl Schedule {
    /// A retry time in the future first, then the token state: no token or
    /// refused tokens are due now, valid ones at `margin` before the earliest
    /// expiry or at half their lifetime, whichever is later.
    pub(crate) fn due(&self, state: &TokenState, now: SystemTime, timing: &Timing) -> Due {
        if let Status::Backoff { retry_at, .. } = self.status
            && now < retry_at
        {
            return Due::At(retry_at);
        }

        let tokens = match state {
            TokenState::Missing => return Due::Now(Trigger::NoToken),
            TokenState::Refused(_) => return Due::Now(Trigger::Refused),
            TokenState::Valid(tokens) => tokens,
        };
        let Some(earliest) = tokens.fields.earliest_expiry() else {
            return Due::Never;
        };

        // tokens that were already expired when published are due at once
        let lifetime = earliest
            .duration_since(tokens.published_at)
            .unwrap_or_default();
        let renew_at = earliest - timing.margin.min(lifetime / 2);
        if now < renew_at {
            Due::At(renew_at)
        } else {
            Due::Now(Trigger::Expiring)
        }
    }

    /// A renewal succeeded at `at`, so the next failure starts from the
    /// shortest wait.
    pub(crate) fn renewed(&mut self, at: SystemTime) {
        self.status = Status::Waiting;
        self.last_renewed = Some(at);
    }

    /// When the last renewal succeeded, `None` before the first one in this
    /// process.
    pub(crate) fn last_renewed(&self) -> Option<SystemTime> {
        self.last_renewed
    }

    /// A renewal failed at `at`: doubles the previous wait, keeps it within
    /// the error's backoff and returns the retry time.
    pub(crate) fn failed(
        &mut self,
        error: &RenewError,
        at: SystemTime,
        timing: &Timing,
    ) -> SystemTime {
        let backoff = if after_prompt(error) {
            timing.after_prompt
        } else {
            timing.retry
        };
        let previous = match self.status {
            Status::Waiting => Duration::ZERO,
            Status::Backoff { wait, .. } => wait,
        };

        let wait = previous
            .saturating_mul(2)
            .max(backoff.first)
            .min(backoff.max);
        let retry_at = at + wait;
        self.status = Status::Backoff { retry_at, wait };
        retry_at
    }
}

/// Whether `error` failed a login or its 2FA prompt, which waits from the
/// longer minimum and always logs at `error`.
pub(crate) fn after_prompt(error: &RenewError) -> bool {
    match error {
        RenewError::Request { .. }
        | RenewError::RefreshRefused
        | RenewError::MissingField { .. } => false,
        RenewError::LoginRefused
        | RenewError::ApprovalRefused
        | RenewError::ApprovalUnanswered { .. }
        | RenewError::SessionReplaced => true,
    }
}

#[cfg(test)]
mod tests;
