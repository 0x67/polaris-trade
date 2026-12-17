#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! Secrets by name and renewable credentials for polaris hosts.
//!
//! [`Secret`] holds a password, key or token. It prints `[REDACTED]`, has no
//! serde impls, and overwrites its bytes when dropped. [`CredentialError`]
//! names the secret or credential that failed and never holds a value.

mod error;
mod secret;

pub use error::{CredentialError, KeychainFailure, RenewError};
pub use secret::Secret;
