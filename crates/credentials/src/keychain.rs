//! The macOS Keychain through `/usr/bin/security`. A rebuilt binary loses
//! access to the items an earlier build wrote in-process, while the tool keeps
//! reading them, so every call goes through it.

use std::process::{Command, Stdio};

use crate::{
    CredentialError, KeychainFailure, Secret,
    lookup::{Source, into_secret},
};

/// The service of the items a developer adds by hand, one per secret name.
pub(crate) const STATIC_SERVICE: &str = "polaris";

/// Run by absolute path, so a `PATH` entry can't stand in for it.
const SECURITY: &str = "/usr/bin/security";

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
/// `None` when there is no such item. The tool's stderr is read only to tell
/// a missing item from an unreachable Keychain, and is never kept.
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
        .args(["find-generic-password", "-s", service, "-a", account, "-w"])
        .stdin(Stdio::null())
        .output()
        .map_err(|error| failed(KeychainFailure::Spawn { kind: error.kind() }))?;

    match classify(output.status.code(), &output.stderr) {
        Outcome::Found => {
            let mut value = output.stdout;
            // `-w` ends the value with a newline
            if value.last() == Some(&b'\n') {
                value.pop();
            }
            into_secret(value, account, Source::Keychain).map(Some)
        }
        Outcome::Missing => Ok(None),
        Outcome::Failed(failure) => Err(failed(failure)),
    }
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
