//! The macOS Keychain through `/usr/bin/security`. A rebuilt binary loses
//! access to the items an earlier build wrote in-process, while the tool keeps
//! reading them, so every call goes through it.

use std::{
    io::Write as _,
    process::{Command, Stdio},
};

use zeroize::{Zeroize, Zeroizing};

use crate::{
    CredentialError, KeychainFailure, Secret,
    lookup::{Source, into_secret},
};

/// The service of the items a developer adds by hand, one per secret name.
pub(crate) const STATIC_SERVICE: &str = "polaris";

/// The service of the token documents, one item per credential.
pub(crate) const TOKEN_SERVICE: &str = "polaris.tokens";

/// Run by absolute path, so a `PATH` entry can't stand in for it.
const SECURITY: &str = "/usr/bin/security";

/// Longest value `save` writes, in bytes. `security -i` reads one line of
/// about 4,096 characters and stores a longer one cut short. Values up to
/// 3,907 characters came back whole, and this leaves room for the command and
/// a 64-byte account.
const VALUE_LIMIT: usize = 3_840;

/// What `security` writes to stderr, and nothing else, for a missing item.
const NOT_FOUND: &[u8] =
    b"security: SecKeychainSearchCopyNext: The specified item could not be found in the keychain.\n";

/// What a `security` call came to.
#[derive(Debug, PartialEq, Eq)]
enum Outcome {
    Found,
    Missing,
    Failed(KeychainFailure),
}

/// The value of the generic password item with `service` and `account`, or
/// `None` when there is no such item.
///
/// `-w` would print a value with a non-ASCII byte as hex, which can't be told
/// from a value that is hex text, so the value comes from the `password:` line
/// that `-g` writes to stderr. Stderr is cleared once read and never kept.
pub(crate) fn find(
    service: &'static str,
    account: &str,
) -> Result<Option<Secret>, CredentialError> {
    let failed = |failure| CredentialError::Keychain {
        service,
        account: account.to_owned(),
        failure,
    };

    let output = Command::new(SECURITY)
        .args(["find-generic-password", "-s", service, "-a", account, "-g"])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .output()
        .map_err(|error| failed(KeychainFailure::Spawn { kind: error.kind() }))?;
    let mut stderr = output.stderr;

    let found = match classify(output.status.code(), &stderr) {
        Outcome::Found => match password_from(&stderr) {
            Some(value) => into_secret(value, account, Source::Keychain).map(Some),
            None => Err(failed(KeychainFailure::UnknownFormat)),
        },
        Outcome::Missing => Ok(None),
        Outcome::Failed(failure) => Err(failed(failure)),
    };

    stderr.zeroize();
    found
}

/// Stores `value` as the generic password item with `service` and `account`,
/// replacing one already there, then reads it back to compare.
///
/// The value reaches `security -i` on stdin, which keeps it out of the process
/// list. It must have no space or quote, since the tool splits its line on
/// them, and must not start with `-`.
pub(crate) fn save(
    service: &'static str,
    account: &str,
    value: &str,
) -> Result<(), CredentialError> {
    let failed = |failure| CredentialError::Keychain {
        service,
        account: account.to_owned(),
        failure,
    };
    let spawn_failed =
        |error: std::io::Error| failed(KeychainFailure::Spawn { kind: error.kind() });

    // checked before the tool runs: a line over its limit would replace the
    // stored value with a cut one
    let line = add_command(service, account, value).map_err(failed)?;

    let mut child = Command::new(SECURITY)
        .arg("-i")
        .stdin(Stdio::piped())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(spawn_failed)?;
    // stdin drops after the write, which ends the tool's input
    let written = child
        .stdin
        .take()
        .map_or(Ok(()), |mut stdin| stdin.write_all(line.as_bytes()));
    let status = child.wait().map_err(spawn_failed)?;
    written.map_err(spawn_failed)?;
    if let Outcome::Failed(failure) = classify(status.code(), b"") {
        return Err(failed(failure));
    }

    match find(service, account)? {
        Some(stored) if stored.expose() == value => Ok(()),
        _ => Err(failed(KeychainFailure::ReadBack)),
    }
}

/// The `security -i` line that stores `value`, or `TooLong` for a value the
/// tool would store cut short.
fn add_command(
    service: &'static str,
    account: &str,
    value: &str,
) -> Result<Zeroizing<String>, KeychainFailure> {
    if value.len() > VALUE_LIMIT {
        return Err(KeychainFailure::TooLong {
            len: value.len(),
            limit: VALUE_LIMIT,
        });
    }

    let parts = [
        "add-generic-password -U -s ",
        service,
        " -a ",
        account,
        " -w ",
        value,
        "\n",
    ];
    // sized up front, so no reallocation leaves a copy of the value behind
    let mut line = Zeroizing::new(String::with_capacity(
        parts.iter().map(|part| part.len()).sum(),
    ));
    for part in parts {
        line.push_str(part);
    }
    Ok(line)
}

/// The value in the `password:` line of `-g`: `password: "<text>"` for plain
/// printable text, `password: 0x<HEX>  "<escaped>"` otherwise, and nothing
/// after the colon for an empty value.
fn password_from(stderr: &[u8]) -> Option<Vec<u8>> {
    let rest = stderr
        .split(|&byte| byte == b'\n')
        .find_map(|line| line.strip_prefix(b"password: "))?;
    if rest.is_empty() {
        return Some(Vec::new());
    }
    if let Some(hex) = rest.strip_prefix(b"0x") {
        let digits = hex.split(u8::is_ascii_whitespace).next()?;
        return decode_hex(digits);
    }
    rest.strip_prefix(b"\"")?
        .strip_suffix(b"\"")
        .map(<[u8]>::to_vec)
}

fn decode_hex(digits: &[u8]) -> Option<Vec<u8>> {
    let (pairs, []) = digits.as_chunks::<2>() else {
        return None;
    };
    pairs
        .iter()
        .map(|&[high, low]| {
            let high = char::from(high).to_digit(16)?;
            let low = char::from(low).to_digit(16)?;
            u8::try_from(high * 16 + low).ok()
        })
        .collect()
}

/// The exit status and stderr of a `security` call, to found, missing or
/// failed. Exit 44 is both a missing item and an unreachable Keychain; only
/// the not-found line alone means missing. Exit 161 is a sandbox refusal.
fn classify(exit: Option<i32>, stderr: &[u8]) -> Outcome {
    match exit {
        Some(0) => Outcome::Found,
        Some(44) if stderr == NOT_FOUND => Outcome::Missing,
        Some(exit @ (44 | 161)) => Outcome::Failed(KeychainFailure::Unreachable { exit }),
        exit => Outcome::Failed(KeychainFailure::Exit { exit }),
    }
}

#[cfg(test)]
mod tests;
