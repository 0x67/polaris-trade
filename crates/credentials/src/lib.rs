#![cfg_attr(not(test), deny(clippy::print_stdout, clippy::print_stderr))]
//! Secrets by name and renewable credentials for polaris hosts.
//!
//! [`lookup`] reads a secret by name from the process environment, from
//! `$CREDENTIALS_DIRECTORY` or, on macOS, from the Keychain. [`Secret`] holds a password, key or token. It
//! prints `[REDACTED]`, has no serde impls, and overwrites its bytes when
//! dropped. [`CredentialError`] names the secret or credential that failed and
//! never holds a value.
//!
//! [`Fields`] are a credential's values by label. A [`TokenStore`] keeps its
//! token fields between processes: [`MemoryOnly`] in production, and on macOS
//! the [`Keychain`] store for local development.
//!
//! A host loads each renewable login at start with [`Credential::load`].
//! Readers hold a [`CredentialHandle`], which gives the current fields from
//! memory as a [`Current`] and never waits for a renewal. [`Timing`] sets when
//! a renewal is due, by default 30 minutes before the earliest token expiry or
//! at half the lifetime of a shorter token, and how long it waits after a
//! failure. A provider renews a credential by implementing [`Renew`], whose
//! call reads the credential's fields through an [`Attempt`].

mod credential;
mod error;
mod handle;
#[cfg(target_os = "macos")]
mod keychain;
mod lookup;
mod renew;
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "the renewal asks the schedule when to renew")
)]
mod schedule;
mod secret;
mod store;
#[cfg(test)]
mod test_support;

pub use credential::{Credential, CredentialConfig, Field, Fields, StaticField, label};
pub use error::{CredentialError, KeychainFailure, RenewError};
pub use handle::{CredentialHandle, Current, WaitOutcome};
pub use lookup::{Source, lookup};
pub use renew::{Attempt, Clock, Renew, SystemClock};
pub use schedule::{Backoff, Timing};
pub use secret::Secret;
#[cfg(target_os = "macos")]
pub use store::Keychain;
pub use store::{MemoryOnly, TokenStore};
