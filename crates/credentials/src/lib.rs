#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! Secrets by name and renewable credentials for polaris hosts.
//!
//! [`lookup`] reads a secret by name from the process environment, from
//! `$CREDENTIALS_DIRECTORY` or, on macOS, from the Keychain. [`Secret`] holds a password, key or token. It
//! prints `[REDACTED]`, has no serde impls, and overwrites its bytes when
//! dropped. [`CredentialError`] names the secret or credential that failed and
//! never holds a value.

mod error;
#[cfg(target_os = "macos")]
mod keychain;
mod lookup;
mod secret;
#[cfg(test)]
mod test_support;

pub use error::{CredentialError, KeychainFailure, RenewError};
pub use lookup::{Source, lookup};
pub use secret::Secret;
