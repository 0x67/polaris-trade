use std::{ffi::OsString, fmt, fs, io, path::PathBuf};

use zeroize::Zeroize;

#[cfg(target_os = "macos")]
use crate::keychain;
use crate::{CredentialError, Secret};

/// The variable systemd sets to the directory of a unit's `LoadCredential=`
/// files.
const CREDENTIALS_DIRECTORY: &str = "CREDENTIALS_DIRECTORY";

/// Longest name accepted, in bytes.
const MAX_NAME_LEN: usize = 64;

/// Reads the Keychain item of a name.
pub(crate) type KeychainRead = fn(&str) -> Result<Option<Secret>, CredentialError>;

/// The Keychain step of [`lookup`]: the item with service `polaris` on macOS,
/// nothing elsewhere.
#[cfg(target_os = "macos")]
const KEYCHAIN: KeychainRead = |name| keychain::find(keychain::STATIC_SERVICE, name);
#[cfg(not(target_os = "macos"))]
const KEYCHAIN: KeychainRead = |_| Ok(None);

/// Looks `name` up in the process environment, then in
/// `$CREDENTIALS_DIRECTORY/<name>` when that variable is set, then on macOS in
/// the Keychain item with service `polaris` and account `name`. Logs the
/// source that answered at `info`, without the value.
///
/// An environment value is taken whole. A file loses one trailing newline
/// (`\n` or `\r\n`), the one `echo` and most editors add.
///
/// # Errors
///
/// [`CredentialError::InvalidName`] for a name that is empty, longer than 64
/// bytes, starts with `.` or has a character other than an ASCII letter, a
/// digit, `_`, `.` and `-`. [`CredentialError::NotFound`] when no source has
/// the name, [`CredentialError::NotUnicode`] for a value that isn't UTF-8, and
/// [`CredentialError::CredentialsFile`] for a file that exists but can't be
/// read. On macOS, [`CredentialError::Keychain`] when the Keychain can't be
/// read.
pub fn lookup(name: &str) -> Result<Secret, CredentialError> {
    Sources::process().find(name).map(|(secret, _)| secret)
}

/// Where a secret was found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Source {
    /// The process environment.
    Environment,
    /// A file in `$CREDENTIALS_DIRECTORY`.
    CredentialsDirectory,
    /// A macOS Keychain item with service `polaris`.
    Keychain,
}

impl fmt::Display for Source {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Environment => "environment",
            Self::CredentialsDirectory => "credentials_directory",
            Self::Keychain => "keychain",
        })
    }
}

/// The sources a lookup reads, in order. Tests pass a fake environment, a
/// temporary directory and a fake Keychain.
pub(crate) struct Sources<E> {
    pub(crate) env: E,
    pub(crate) credentials_dir: Option<PathBuf>,
    pub(crate) keychain: KeychainRead,
}

impl Sources<fn(&str) -> Option<OsString>> {
    /// The sources of this process, as they are at the call.
    pub(crate) fn process() -> Self {
        Self {
            env: |name| std::env::var_os(name),
            credentials_dir: std::env::var_os(CREDENTIALS_DIRECTORY)
                .filter(|dir| !dir.is_empty())
                .map(PathBuf::from),
            keychain: KEYCHAIN,
        }
    }
}

impl<E: Fn(&str) -> Option<OsString>> Sources<E> {
    /// The value of `name` from the first source that has it, and that source.
    pub(crate) fn find(&self, name: &str) -> Result<(Secret, Source), CredentialError> {
        // the name becomes a file name under the credentials directory
        check_name(name)?;

        let (secret, source) = if let Some(value) = (self.env)(name) {
            let source = Source::Environment;
            (
                into_secret(value.into_encoded_bytes(), name, source)?,
                source,
            )
        } else if let Some(bytes) = self.read_file(name)? {
            let source = Source::CredentialsDirectory;
            (into_secret(bytes, name, source)?, source)
        } else if let Some(secret) = (self.keychain)(name)? {
            (secret, Source::Keychain)
        } else {
            return Err(CredentialError::NotFound {
                name: name.to_owned(),
            });
        };

        tracing::info!(name, %source, "secret found");
        Ok((secret, source))
    }

    /// The content of `<credentials_dir>/<name>` without one trailing newline,
    /// or `None` when there is no directory or no such file.
    fn read_file(&self, name: &str) -> Result<Option<Vec<u8>>, CredentialError> {
        let Some(dir) = &self.credentials_dir else {
            return Ok(None);
        };
        let path = dir.join(name);
        match fs::read(&path) {
            Ok(mut bytes) => {
                drop_trailing_newline(&mut bytes);
                Ok(Some(bytes))
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(CredentialError::CredentialsFile {
                name: name.to_owned(),
                path,
                error,
            }),
        }
    }
}

/// Refuses a name that can't be a file name under the credentials directory
/// or a Keychain account.
pub(crate) fn check_name(name: &str) -> Result<(), CredentialError> {
    let allowed = |byte: u8| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b'-');
    if name.is_empty()
        || name.len() > MAX_NAME_LEN
        || name.starts_with('.')
        || !name.bytes().all(allowed)
    {
        return Err(CredentialError::InvalidName {
            name: name.to_owned(),
        });
    }
    Ok(())
}

fn drop_trailing_newline(bytes: &mut Vec<u8>) {
    if bytes.ends_with(b"\r\n") {
        bytes.truncate(bytes.len() - 2);
    } else if bytes.ends_with(b"\n") {
        bytes.pop();
    }
}

/// Moves `bytes` into a `Secret` without a copy, or clears them when they
/// aren't UTF-8.
pub(crate) fn into_secret(
    bytes: Vec<u8>,
    name: &str,
    source: Source,
) -> Result<Secret, CredentialError> {
    String::from_utf8(bytes).map(Secret::new).map_err(|error| {
        error.into_bytes().zeroize();
        CredentialError::NotUnicode {
            name: name.to_owned(),
            found_in: source,
        }
    })
}

#[cfg(test)]
mod tests;
