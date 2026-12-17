//! A renewable credential: its fields, the values a host reads to connect,
//! and its load at start.

use std::{collections::BTreeMap, ffi::OsString, sync::Arc, time::SystemTime};

use crate::{
    CredentialError, Secret, TokenStore,
    lookup::{Sources, check_name},
};

#[cfg(any(target_os = "macos", test))]
pub(crate) mod document;

/// Labels of the common fields. A provider may use others.
pub mod label {
    /// The login name.
    pub const USERNAME: &str = "username";
    /// The login password.
    pub const PASSWORD: &str = "password";
    /// A trading PIN.
    pub const PIN: &str = "pin";
    /// An access token.
    pub const ACCESS: &str = "access";
    /// A refresh token.
    pub const REFRESH: &str = "refresh";
}

/// One value of a credential, and when it stops working.
#[derive(Clone, Debug)]
pub struct Field {
    /// The value.
    pub value: Secret,
    /// `None` for a field that doesn't expire, such as a password.
    pub expires: Option<SystemTime>,
}

/// A credential's fields by label. `Debug` prints each value as `[REDACTED]`.
#[derive(Clone, Debug, Default)]
pub struct Fields {
    by_label: BTreeMap<String, Field>,
}

impl Fields {
    /// Sets the field under `label`, replacing one already there.
    pub fn insert(&mut self, label: impl Into<String>, field: Field) {
        self.by_label.insert(label.into(), field);
    }

    /// The field under `label`.
    #[must_use]
    pub fn get(&self, label: &str) -> Option<&Field> {
        self.by_label.get(label)
    }

    /// When the first field stops working, `None` when no field expires.
    pub(crate) fn earliest_expiry(&self) -> Option<SystemTime> {
        self.by_label
            .values()
            .filter_map(|field| field.expires)
            .min()
    }

    /// These fields over `base`: a label in both keeps this field, and a label
    /// only in `base` keeps that one.
    pub(crate) fn merged_over(mut self, base: &Fields) -> Fields {
        for (label, field) in &base.by_label {
            self.by_label
                .entry(label.clone())
                .or_insert_with(|| field.clone());
        }
        self
    }
}

/// What a host declares for one renewable login.
#[derive(Clone, Debug)]
pub struct CredentialConfig {
    /// The credential's name: the account of its token item and the
    /// `credential` field of its log events. Checked like a lookup name.
    pub name: String,
    /// Who issues the tokens, for the logs.
    pub provider: String,
    /// The login account at the provider, for the logs.
    pub account: String,
    /// The fields read once at start, by lookup name.
    pub static_fields: Vec<StaticField>,
}

/// A field read once at start through [`lookup`](crate::lookup), such as
/// `password` from `BROKER_PASSWORD`.
#[derive(Clone, Debug)]
pub struct StaticField {
    /// The label it is read under.
    pub label: String,
    /// The secret name it is looked up by.
    pub lookup: String,
}

/// A renewable credential as loaded at start: its static fields and the token
/// fields its store had.
pub struct Credential<S> {
    pub(crate) config: CredentialConfig,
    pub(crate) statics: Arc<Fields>,
    pub(crate) tokens: Option<Fields>,
    pub(crate) store: S,
}

impl<S: TokenStore> Credential<S> {
    /// Looks up each static field and reads the stored token fields. Stored
    /// fields that don't decode log a warning and load as none, which costs a
    /// login. Load a credential name once per process.
    ///
    /// # Errors
    ///
    /// [`CredentialError::InvalidName`] for the credential's name, the first
    /// lookup error of a static field, and a store error other than
    /// [`CredentialError::Malformed`].
    pub fn load(config: CredentialConfig, store: S) -> Result<Self, CredentialError> {
        Self::load_from(config, store, &Sources::process())
    }

    fn load_from<E: Fn(&str) -> Option<OsString>>(
        config: CredentialConfig,
        store: S,
        sources: &Sources<E>,
    ) -> Result<Self, CredentialError> {
        // the name is the account of a Keychain item
        check_name(&config.name)?;

        let mut statics = Fields::default();
        for field in &config.static_fields {
            let (value, _) = sources.find(&field.lookup)?;
            statics.insert(
                field.label.clone(),
                Field {
                    value,
                    expires: None,
                },
            );
        }

        let tokens = match store.load(&config.name) {
            Ok(tokens) => tokens,
            Err(CredentialError::Malformed { .. }) => {
                tracing::warn!(
                    credential = %config.name,
                    "stored tokens are malformed; the credential logs in again"
                );
                None
            }
            Err(error) => return Err(error),
        };

        tracing::info!(
            credential = %config.name,
            provider = %config.provider,
            account = %config.account,
            tokens = if tokens.is_some() { "stored" } else { "none" },
            "credential loaded"
        );
        Ok(Self {
            config,
            statics: Arc::new(statics),
            tokens,
            store,
        })
    }
}

#[cfg(test)]
mod tests;
