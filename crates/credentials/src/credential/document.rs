//! The token document of a Keychain item: a credential's token fields as JSON,
//! then base64url without padding. The item holds one line with no space or
//! quote, and it never starts with `-`, since the JSON starts with `{`.

use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::{Field, Fields};
use crate::{CredentialError, Secret};

#[derive(Serialize)]
struct Written<'a> {
    value: &'a str,
    /// Unix seconds, rounded down.
    expires: Option<u64>,
}

#[derive(Deserialize)]
struct Read {
    value: String,
    expires: Option<f64>,
}

/// `tokens` as a document.
pub(crate) fn encode(tokens: &Fields) -> Zeroizing<String> {
    let entries: BTreeMap<&str, Written<'_>> = tokens
        .by_label
        .iter()
        .map(|(label, field)| {
            let written = Written {
                value: field.value.expose(),
                expires: field.expires.map(unix_seconds),
            };
            (label.as_str(), written)
        })
        .collect();
    let json = Zeroizing::new(
        serde_json::to_vec(&entries).expect("a map of strings and numbers always serializes"),
    );
    Zeroizing::new(URL_SAFE_NO_PAD.encode(json.as_slice()))
}

/// The token fields in `text`, the document stored for `credential`. A
/// parser's message can quote the document, and so a token, so every failure
/// is the same `Malformed`.
pub(crate) fn decode(credential: &str, text: &str) -> Result<Fields, CredentialError> {
    let malformed = || CredentialError::Malformed {
        credential: credential.to_owned(),
    };

    let json = Zeroizing::new(URL_SAFE_NO_PAD.decode(text).map_err(|_| malformed())?);
    let entries: BTreeMap<String, Read> = serde_json::from_slice(&json).map_err(|_| malformed())?;

    let mut tokens = Fields::default();
    for (label, entry) in entries {
        let expires = match entry.expires {
            None => None,
            Some(seconds) => Some(from_unix_seconds(seconds).ok_or_else(malformed)?),
        };
        tokens.insert(
            label,
            Field {
                value: Secret::new(entry.value),
                expires,
            },
        );
    }
    Ok(tokens)
}

fn unix_seconds(time: SystemTime) -> u64 {
    time.duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// `seconds` after the epoch, rounded down to a whole second, or `None` for a
/// negative, non-finite or unrepresentable count.
fn from_unix_seconds(seconds: f64) -> Option<SystemTime> {
    let since = Duration::try_from_secs_f64(seconds).ok()?;
    UNIX_EPOCH.checked_add(Duration::from_secs(since.as_secs()))
}

#[cfg(test)]
mod tests;
