//! A token field's expiry, read from the token itself or from the provider's
//! response.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::Deserialize;
use zeroize::Zeroizing;

use crate::Secret;

/// The one claim read from a JWT payload; the parser skips the others
/// without copying them.
#[derive(Deserialize)]
struct Claims {
    exp: f64,
}

/// The `exp` claim of a JWT, read without checking the signature, as the
/// expiry only schedules the renewal. `None` when the token isn't a JWT with a
/// numeric `exp` within the range of [`SystemTime`]. A fractional `exp` is
/// rounded down.
#[must_use]
pub fn from_jwt(token: &Secret) -> Option<SystemTime> {
    let mut segments = token.expose().split('.');
    let (Some(_), Some(payload), Some(_), None) = (
        segments.next(),
        segments.next(),
        segments.next(),
        segments.next(),
    ) else {
        return None;
    };

    let json = Zeroizing::new(URL_SAFE_NO_PAD.decode(payload).ok()?);
    let claims: Claims = serde_json::from_slice(&json).ok()?;
    let seconds = Duration::try_from_secs_f64(claims.exp.floor()).ok()?;
    UNIX_EPOCH.checked_add(seconds)
}

/// `requested_at` plus `seconds`, `None` past the range of [`SystemTime`].
/// Pass the time the request was sent, so the network delay makes the expiry
/// early rather than late.
#[must_use]
pub fn from_expires_in(requested_at: SystemTime, seconds: u64) -> Option<SystemTime> {
    requested_at.checked_add(Duration::from_secs(seconds))
}

#[cfg(test)]
mod tests;
