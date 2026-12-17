//! The fields of a credential: the values a host reads to connect, by label.

use std::{collections::BTreeMap, time::SystemTime};

use crate::Secret;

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
}
