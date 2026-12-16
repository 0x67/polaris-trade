//! Where a credential's token fields persist between processes.

use crate::{CredentialError, Fields};
#[cfg(target_os = "macos")]
use crate::{credential::document, keychain};

/// Where a credential's token fields persist between processes. A host picks
/// one at build time: [`Keychain`] on a developer's Mac, [`MemoryOnly`]
/// elsewhere.
pub trait TokenStore: Send + 'static {
    /// The stored token fields of `credential`, `None` when none are stored.
    ///
    /// # Errors
    ///
    /// [`CredentialError::Malformed`] for stored fields that don't decode, and
    /// the store's own read errors.
    fn load(&self, credential: &str) -> Result<Option<Fields>, CredentialError>;

    /// Stores `tokens` as the token fields of `credential`, replacing any.
    ///
    /// # Errors
    ///
    /// The store's own write errors.
    fn save(&self, credential: &str, tokens: &Fields) -> Result<(), CredentialError>;
}

/// For production: the token fields stay in the process, so a restart logs in
/// again.
#[derive(Clone, Copy, Debug, Default)]
pub struct MemoryOnly;

impl TokenStore for MemoryOnly {
    fn load(&self, _credential: &str) -> Result<Option<Fields>, CredentialError> {
        Ok(None)
    }

    fn save(&self, _credential: &str, _tokens: &Fields) -> Result<(), CredentialError> {
        Ok(())
    }
}

/// For local development on macOS: one Keychain item per credential, with
/// service `polaris.tokens` and the credential's name as account.
#[cfg(target_os = "macos")]
#[derive(Clone, Copy, Debug, Default)]
pub struct Keychain;

#[cfg(target_os = "macos")]
impl TokenStore for Keychain {
    fn load(&self, credential: &str) -> Result<Option<Fields>, CredentialError> {
        keychain::find(keychain::TOKEN_SERVICE, credential)?
            .map(|text| document::decode(credential, text.expose()))
            .transpose()
    }

    fn save(&self, credential: &str, tokens: &Fields) -> Result<(), CredentialError> {
        keychain::save(
            keychain::TOKEN_SERVICE,
            credential,
            &document::encode(tokens),
        )
    }
}
