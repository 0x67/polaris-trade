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
//! A host loads each renewable login at start with [`Credential::load`] and
//! hands it to a [`Renewal`] with the provider's [`Renew`] call, which reads
//! the credential's fields through an [`Attempt`]. [`Renewal::spawn`] runs it
//! on a thread of its own, or a host that owns a thread calls
//! [`Renewal::poll`] there; a due poll runs the call, stores the returned
//! tokens and then publishes them. Readers hold a
//! [`CredentialHandle`], which gives the current fields from memory as a
//! [`Current`] and never waits for a renewal. [`Timing`] sets when a renewal
//! is due, by default 30 minutes before the earliest token expiry or at half
//! the lifetime of a shorter token, and how long it waits after a failure.
//! [`expiry`] reads a returned token's expiry from its JWT `exp` claim or from
//! an `expires_in` value.

mod credential;
mod error;
pub mod expiry;
mod handle;
#[cfg(target_os = "macos")]
mod keychain;
mod lookup;
mod renew;
mod renewal;
mod schedule;
mod secret;
mod store;
#[cfg(test)]
mod test_support;

pub use credential::{Credential, CredentialConfig, Field, Fields, StaticField, label};
pub use error::{CredentialError, KeychainFailure, RenewError};
pub use handle::{CredentialHandle, Current, WaitOutcome};
pub use lookup::{Source, lookup};
pub use renew::{Attempt, Clock, Probe, Renew, SystemClock, refresh_or_login, wait_for_approval};
pub use renewal::{Renewal, RenewalThread};
pub use schedule::{Backoff, Timing};
pub use secret::Secret;
#[cfg(target_os = "macos")]
pub use store::Keychain;
pub use store::{MemoryOnly, TokenStore};
