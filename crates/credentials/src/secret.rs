use std::fmt;

use zeroize::Zeroize;

/// What `Debug` and `Display` print in place of a secret's value.
const REDACTED: &str = "[REDACTED]";

/// A secret value: a password, an API key or a token.
///
/// `Debug` and `Display` print `[REDACTED]`. Neither serde trait is
/// implemented, so a struct that derives one can't hold a `Secret`:
///
/// ```compile_fail
/// #[derive(serde::Serialize)]
/// struct Login {
///     password: polaris_credentials::Secret,
/// }
/// ```
///
/// ```compile_fail
/// #[derive(serde::Deserialize)]
/// struct Login {
///     password: polaris_credentials::Secret,
/// }
/// ```
///
/// There is no `PartialEq` either, so code can't compare secrets with `==`.
/// Dropping a `Secret`, or any clone of it, overwrites its bytes with zeros.
#[derive(Clone)]
pub struct Secret(String);

impl Secret {
    /// Takes ownership of `value`.
    #[must_use]
    pub fn new(value: String) -> Self {
        Self(value)
    }

    /// The value. A copy the caller makes of it is not cleared on drop.
    #[must_use]
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl Drop for Secret {
    fn drop(&mut self) {
        self.0.zeroize();
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

impl fmt::Display for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(REDACTED)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_and_display_print_the_marker() {
        #[derive(Debug)]
        #[expect(dead_code, reason = "read only through Debug")]
        struct Login {
            user: &'static str,
            password: Secret,
        }

        let secret = Secret::new("s3cr3t-value".to_owned());
        let login = Login {
            user: "USER01",
            password: secret.clone(),
        };

        assert_eq!(format!("{secret:?}"), REDACTED);
        assert_eq!(format!("{secret:#?}"), REDACTED);
        assert_eq!(format!("{secret}"), REDACTED);
        let nested = format!("{login:?}");
        assert!(
            nested.contains("USER01") && nested.contains(REDACTED),
            "{nested}"
        );
        assert!(!nested.contains("s3cr3t-value"), "{nested}");
    }
}
