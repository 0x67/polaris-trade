use std::{io, path::PathBuf, time::Duration};

use crate::Source;

/// Why a secret or credential could not be read, stored or used. No message
/// holds a value, a provider response or a tool's output.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum CredentialError {
    /// The name can't be looked up.
    #[error(
        "secret name {name:?} is not usable: use at most 64 letters, digits, '_', '.' and '-', not starting with '.'"
    )]
    InvalidName {
        /// The name as given.
        name: String,
    },
    /// No source has the name.
    #[error(
        "secret {name} is not in the environment, in $CREDENTIALS_DIRECTORY or in the macOS Keychain"
    )]
    NotFound {
        /// The name looked up.
        name: String,
    },
    /// The value isn't UTF-8.
    #[error("secret {name} from {found_in} is not valid UTF-8")]
    NotUnicode {
        /// The name looked up.
        name: String,
        /// The source that had the value.
        found_in: Source,
    },
    /// The file for the name in `$CREDENTIALS_DIRECTORY` exists but can't be read.
    #[error("secret {name}: cannot read {}: {error}", path.display())]
    CredentialsFile {
        /// The name looked up.
        name: String,
        /// The file that failed.
        path: PathBuf,
        /// Why the read failed.
        #[source]
        error: io::Error,
    },
    /// A `/usr/bin/security` call failed.
    #[error("macOS Keychain {service}/{account}: {failure}")]
    Keychain {
        /// The item's service.
        service: &'static str,
        /// The item's account: a secret's name, or a credential's label.
        account: String,
        /// How the call failed.
        failure: KeychainFailure,
    },
    /// The stored token document doesn't decode.
    #[error("credential {credential}: the stored tokens are malformed")]
    Malformed {
        /// The credential's label.
        credential: String,
    },
    /// The credential has no token yet.
    #[error("credential {credential}: a login is in progress")]
    LoginInProgress {
        /// The credential's label.
        credential: String,
    },
    /// A reader reported that the provider refused the current token.
    #[error("credential {credential}: the provider refused the current token; a renewal is due")]
    Refused {
        /// The credential's label.
        credential: String,
    },
    /// A token field is past its expiry.
    #[error("credential {credential}: the token fields have expired")]
    Expired {
        /// The credential's label.
        credential: String,
    },
    /// The renewal timing can't work: the margin must outlast a 2FA wait.
    #[error("credential {credential}: the renewal margin must be longer than the approval limit")]
    Timing {
        /// The credential's label.
        credential: String,
    },
}

/// How a `/usr/bin/security` call failed. The tool's output is never kept.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum KeychainFailure {
    /// The Keychain can't be read, such as from a sandbox or a locked keychain.
    #[error("the Keychain is unreachable (exit {exit})")]
    Unreachable {
        /// The tool's exit status.
        exit: i32,
    },
    /// The tool failed with an exit status the crate doesn't classify, or
    /// was ended by a signal.
    #[error("security failed: {}", exit_text(*exit))]
    Exit {
        /// The tool's exit status, `None` when a signal ended it.
        exit: Option<i32>,
    },
    /// The tool could not be started.
    #[error("security could not be run: {kind}")]
    Spawn {
        /// Why the spawn failed.
        kind: io::ErrorKind,
    },
    /// The value doesn't fit one `security -i` command line.
    #[error("the value is {len} characters, over the {limit}-character limit of `security -i`")]
    TooLong {
        /// The value's length.
        len: usize,
        /// The longest value accepted.
        limit: usize,
    },
    /// The tool's `password:` line is in a form the crate doesn't read.
    #[error("security printed the password in an unknown form")]
    UnknownFormat,
    /// The value read back after a write differs from the value written.
    #[error("the value read back differs from the value written")]
    ReadBack,
}

/// Why a provider's renewal call failed. It carries no response text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RenewError {
    /// The request failed: no response, or an HTTP error status.
    #[error("request failed, HTTP status {status:?}")]
    Request {
        /// The HTTP status, if a response arrived.
        status: Option<u16>,
    },
    /// The provider refused the refresh token.
    #[error("the provider refused the refresh token")]
    RefreshRefused,
    /// The provider refused the login.
    #[error("the provider refused the login")]
    LoginRefused,
    /// The user refused the 2FA prompt.
    #[error("the 2FA prompt was refused")]
    ApprovalRefused,
    /// The 2FA prompt timed out.
    #[error("the 2FA prompt got no answer within {}s", limit.as_secs())]
    ApprovalUnanswered {
        /// How long the prompt was waited on.
        limit: Duration,
    },
    /// The provider ended this session, which happens when another session
    /// logs in on the same account and platform.
    #[error("another session on the same account and platform may be active")]
    SessionReplaced,
    /// The response lacks a field the credential needs.
    #[error("the response has no usable {label} field")]
    MissingField {
        /// The field's label.
        label: &'static str,
    },
}

fn exit_text(exit: Option<i32>) -> String {
    exit.map_or_else(
        || "ended by a signal".to_owned(),
        |code| format!("exit status {code}"),
    )
}
