//! A stand-in for `polaris_credentials::lookup` that knows one secret.

use polaris_credentials::{CredentialError, Secret};

/// A lookup that finds `UPSTREAM_PASSWORD` as `value` and no other name.
pub fn upstream_password(value: &'static str) -> impl Fn(&str) -> Result<Secret, CredentialError> {
    move |name| match name {
        "UPSTREAM_PASSWORD" => Ok(Secret::new(value.to_owned())),
        _ => Err(CredentialError::NotFound {
            name: name.to_owned(),
        }),
    }
}
